"""Run the GH Archive pipeline for an inclusive range of UTC archive hours."""

import argparse
import copy
import json
import subprocess
import tempfile
import uuid
from contextlib import suppress
from datetime import timedelta
from itertools import groupby
from pathlib import Path
from urllib.parse import urlsplit

from gh_ecosystem import spark_submit
from gh_ecosystem.deployment import resolve_target
from gh_ecosystem.profiling import ACTIVE_PROFILE, STAGE_HOURS, PipelineProfile, measured
from gh_ecosystem.raw_store import load_staged_rows, stage_s3
from gh_ecosystem.ingest import (
    EXPERIMENT_COLUMNS, INGEST_ERRORS, MANIFEST_COLUMNS, _manifest_writer, acquire_sample, load_config,
    parse_hour, read_csv, utc_now, write_csv,
)


def range_hours(start, end):
    first = parse_hour(start)
    last = parse_hour(end)
    if first > last:
        raise ValueError(f"FROM ({start}) must be at or before TO ({end})")
    count = (last - first) // timedelta(hours=1) + 1
    hours = (first + timedelta(hours=index) for index in range(count))
    return [f"{hour:%Y-%m-%d}-{hour.hour}" for hour in hours]


def ingest_range(config, hours):
    remaining = config["capacity"]["raw_budget_bytes"]
    if type(remaining) is not int or remaining <= 0:
        raise ValueError("capacity.raw_budget_bytes must be a positive integer")
    raw_dir = Path(config["storage"]["raw_dir"])
    cached_sizes = {path.name: path.stat().st_size for path in raw_dir.glob("*.json.gz")}
    remaining -= sum(cached_sizes.values())
    if remaining < 0:
        raise ValueError(f"Raw cache already exceeds capacity.raw_budget_bytes; free space in {raw_dir}")
    rows = []
    for hour in hours:
        token = STAGE_HOURS.set([hour])
        try:
            available = remaining + cached_sizes.get(f"{hour}.json.gz", 0)
            _, row, _, cached = measured(
                "raw.acquire_hash", lambda: acquire_sample(config, hour, max_bytes=available),
            )
        except INGEST_ERRORS as error:
            raise RuntimeError(f"Ingest failed for {hour}: {error}") from error
        finally:
            STAGE_HOURS.reset(token)
        print(f"Ingest {hour}: {'reused verified archive' if cached else 'downloaded'}", flush=True)
        if ACTIVE_PROFILE.get() is not None:
            ACTIVE_PROFILE.get().cache(cached)
        remaining = available - int(row["compressed_bytes"])
        rows.append(row)
    return rows


def kubectl(config, *arguments, cwd=spark_submit.ROOT, check=True):
    target = resolve_target(config)
    target.require_active_context()
    result = subprocess.run(target.kubectl(*arguments), cwd=cwd,
                            capture_output=True, timeout=config["spark"]["job_timeout_seconds"])
    if check and result.returncode:
        detail = (result.stderr or result.stdout).decode(errors="replace").strip()
        raise RuntimeError(detail or f"kubectl exited with status {result.returncode}")
    return result


def minio_command(config, *arguments, pod="deploy/minio", check=True):
    return kubectl(
        config, "exec", pod, "--", "sh", "-ec",
        'settings=$(mktemp -d); trap \'rm -rf "$settings"\' EXIT; '
        'endpoint=$1; shift; '
        'mc --config-dir "$settings" alias set pipeline "$endpoint" "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null; '
        'mc --config-dir "$settings" --json "$@"',
        "sh", config["storage"]["s3_endpoint"], *arguments, check=check,
    )


def upload_minio(config, target, row):
    pod = kubectl(config, "get", "pods", "-l", "app=minio", "--field-selector=status.phase=Running",
                  "-o", "jsonpath={.items[0].metadata.name}").stdout.decode().strip()
    if not pod:
        raise RuntimeError("No running MinIO pod; check make up")
    remote = kubectl(config, "exec", pod, "--", "mktemp").stdout.decode().strip()
    archive = Path(row["local_path"])
    try:
        kubectl(config, "cp", archive.name, f"{pod}:{remote}", cwd=archive.parent)
        checksum = kubectl(config, "exec", pod, "--", "sha256sum", remote).stdout.decode().split()
        if not checksum or checksum[0] != row["sha256"]:
            raise ValueError("copied archive SHA-256 does not match manifest")
        minio_command(config, "cp", "--attr", f"X-Amz-Meta-Sha256={row['sha256']}", remote, target, pod=pod)
    finally:
        with suppress(OSError, subprocess.TimeoutExpired):
            kubectl(config, "exec", pod, "--", "rm", "-f", "--", remote, check=False)


def matches_minio(result, row):
    if result.returncode:
        return False
    for line in result.stdout.splitlines():
        try:
            found = json.loads(line)
        except (ValueError, UnicodeError):
            continue
        if not isinstance(found, dict) or "size" not in found or not isinstance(found.get("metadata"), dict):
            continue
        metadata = {key.lower(): value for key, value in found["metadata"].items()}
        if found["size"] == int(row["compressed_bytes"]) and metadata.get("x-amz-meta-sha256") == row["sha256"]:
            return True
    return False


def stage_raw(config, rows):
    backend = config["storage"].get("backend", "minio")
    if backend == "aws_s3":
        stage_s3(config, rows)
        return
    if backend != "minio":
        raise ValueError("storage.backend must be minio or aws_s3")
    raw = urlsplit(config["storage"]["spark_raw_dir"])
    if raw.scheme not in ("s3", "s3a"):
        if "://" in config["storage"]["spark_raw_dir"] or not config["spark"]["master"].startswith("local"):
            raise ValueError("Cluster Spark raw storage requires storage.spark_raw_dir to be an S3 URI")
        return
    if not raw.netloc or raw.query or raw.fragment:
        raise ValueError("Invalid storage.spark_raw_dir S3 URI")
    for row in rows:
        hour = row["hour"]
        target = f"pipeline/{raw.netloc}{raw.path.rstrip('/')}/{hour}.json.gz"
        try:
            if matches_minio(minio_command(config, "stat", target, check=False), row):
                print(f"Stage raw {hour}: reused verified object", flush=True)
                continue
            upload_minio(config, target, row)
            if not matches_minio(minio_command(config, "stat", target), row):
                raise ValueError("uploaded object size or SHA-256 metadata does not match manifest")
        except (OSError, ValueError, RuntimeError, KeyError, subprocess.TimeoutExpired) as error:
            raise RuntimeError(f"Stage raw failed for {hour}: {error}") from error
        print(f"Stage raw {hour}: uploaded and verified", flush=True)


def submit_job(config, config_path, job):
    if config["spark"]["master"].startswith("local"):
        env, names = spark_submit.local_environment(config)
        result = measured(job + ".local_execute", lambda: spark_submit.docker_submit(
            config, config_path, None, env, names, job=job,
        ))
    else:
        result = measured(job + ".submit_wait", lambda: spark_submit.cluster_submit(config, job=job))

    def verify():
        summary = spark_submit.verify_trino(config, result, job=job)
        print(f"Verified Spark/Iceberg/Trino ({job}): {summary}", flush=True)
        return result

    measured(job + ".verify", verify)
    return result


def run_stage(config, config_path, job, rows):
    scope = f"{rows[0]['hour']} to {rows[-1]['hour']}"
    print(f"Starting {job} for {scope}", flush=True)
    token = STAGE_HOURS.set([row["hour"] for row in rows])
    try:
        return submit_job(config, config_path, job)
    except (OSError, ValueError, RuntimeError, KeyError) as error:
        raise RuntimeError(f"{job.title()} failed for {scope}: {error}") from error
    finally:
        STAGE_HOURS.reset(token)


def build_bronze_range(config, config_path, rows):
    manifest = Path(config["inspection"]["manifest_path"])
    range_events = 0
    local = config["spark"]["master"].startswith("local")
    temporary_parent = spark_submit.ROOT / "data/runtime" if local else manifest.parent
    temporary_parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="pipeline-", dir=temporary_parent) as directory:
        scoped_manifest = Path(directory) / manifest.name
        scoped_config = copy.deepcopy(config)
        if local:
            # The local Spark container mounts the checkout at /workspace.
            Path(directory).chmod(0o755)
            runtime_manifest = scoped_manifest.relative_to(spark_submit.ROOT)
        else:
            runtime_manifest = scoped_manifest
        scoped_config["inspection"]["manifest_path"] = runtime_manifest.as_posix()
        # Bronze materializes replacements on disk. Bound each job by the archive's UTC day.
        for _, day in groupby(rows, key=lambda row: row["hour"][:10]):
            batch = list(day)
            write_csv(scoped_manifest, MANIFEST_COLUMNS, batch)
            if local:
                scoped_manifest.chmod(0o644)
            bronze = run_stage(scoped_config, config_path, "bronze", batch)
            range_events += bronze["total_events"]
    return {**bronze, "total_events": range_events}


def build_range(config, config_path, rows):
    results = {"bronze": build_bronze_range(config, config_path, rows)}
    for job in ("silver", "gold"):
        results[job] = run_stage(config, config_path, job, rows)
    return results


def data_file_bytes(config, table):
    namespace, name = spark_submit._trino_table_name(config, table).rsplit(".", 1)
    files_table = f'{namespace}."{name[1:-1]}$files"'
    query = f"SELECT coalesce(sum(file_size_in_bytes), 0) FROM {files_table} WHERE content = 0"
    return int(spark_submit.trino_query(config, query)[0][0])


def record_run(config, config_path, rows, results, *, run_id=None):
    path = Path(config["inspection"]["experiments_path"])
    existing = read_csv(path, EXPERIMENT_COLUMNS)
    if run_id is not None and any(row["run_id"] == run_id for row in existing):
        # Backfill can resume after the ledger was written but before its checkpoint was updated.
        return
    bronze, silver, gold = (results[job] for job in ("bronze", "silver", "gold"))
    gold_tables = list(gold["tables"].values()) if "tables" in gold else [gold["table"]]
    tables = list(dict.fromkeys([bronze["table"], *silver["tables"].values(), *gold_tables]))
    sizes = {".".join(table.split(".")[-2:]): data_file_bytes(config, table) for table in tables}
    measurements = [
        ("raw.verified_hours", len(rows), "hours"),
        ("raw.compressed_bytes", sum(int(row["compressed_bytes"]) for row in rows), "bytes"),
        ("bronze.range_events", bronze["total_events"], "events"),
        ("bronze.snapshot_events", bronze["trino_count"], "events"),
        ("silver.snapshot_events", silver["trino_events_count"], "events"),
        ("gold.snapshot_rows", gold["trino_row_count"], "rows"),
        ("gold.snapshot_events", gold["trino_event_count"], "events"),
        ("curated.active_data_bytes", sum(sizes.values()), "bytes"),
        *((f"{table}.active_data_bytes", size, "bytes") for table, size in sizes.items()),
    ]
    profile = ACTIVE_PROFILE.get()
    if run_id is None:
        run_id = profile.evidence["run_id"] if profile is not None else str(uuid.uuid4())
    recorded_at = profile.evidence["recorded_at"] if profile is not None else utc_now()
    scope = f"{rows[0]['source_url']} .. {rows[-1]['source_url']}"
    additions = [{"experiment_id": "ISSUE-18", "run_id": run_id, "recorded_at": recorded_at,
                  "config": config_path.as_posix(), "source_file": scope,
                  "metric": metric, "value": value, "unit": unit}
                 for metric, value, unit in measurements]
    write_csv(path, EXPERIMENT_COLUMNS, existing + additions)
    print(f"Recorded ISSUE-18 run {run_id} in {path}", flush=True)


def prepare_raw(config, hours):
    profile = ACTIVE_PROFILE.get()
    if config["storage"].get("raw_input", "download") == "pre_staged":
        rows = measured("raw.verify_staged", lambda: load_staged_rows(config, hours))
        if profile is not None:
            profile.inputs(rows)
    else:
        rows = ingest_range(config, hours)
        if profile is not None:
            profile.inputs(rows)
        measured("raw.stage_verify", lambda: stage_raw(config, rows))
    return rows


def main(argv=None, *, backfill=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--from", dest="start", required=True)
    parser.add_argument("--to", dest="end", required=True)
    parser.add_argument("--config", required=True, type=Path)
    args = parser.parse_args(argv)
    try:
        hours = range_hours(args.start, args.end)
    except ValueError as error:
        parser.error(str(error))
    try:
        config = load_config(args.config)
        target = resolve_target(config)
        if target.mode == "aws" and config["deployment"].get("warehouse_scope") == "demo":
            from gh_ecosystem.demo import validate_demo_config
            validate_demo_config(config)
        target.require_active_context()
        backend = config["storage"].get("backend", "minio")
        input_mode = config["storage"].get("raw_input", "download")
        if backend not in {"minio", "aws_s3"} or input_mode not in {"download", "pre_staged"}:
            raise ValueError("Unknown raw storage backend or input mode")
        if target.mode == "aws" and backend != "aws_s3":
            raise ValueError("AWS deployment requires the aws_s3 raw backend")
        if target.mode == "aws":
            spark_submit.require_aws_catalog_credentials(config, target)
        from gh_ecosystem.aws_credentials import admit_raw
        admit_raw(config)
        if input_mode == "pre_staged" and backend != "aws_s3":
            raise ValueError("Pre-staged input requires the aws_s3 raw backend")
        if input_mode == "download":
            config["storage"]["raw_dir"] = str(spark_submit.host_path(config["storage"]["raw_dir"]))
        for key in ("manifest_path", "experiments_path"):
            config["inspection"][key] = str(spark_submit.host_path(config["inspection"][key]))
        read_csv(config["inspection"]["experiments_path"], EXPERIMENT_COLUMNS)
        manifest = Path(config["inspection"]["manifest_path"])
        with _manifest_writer(manifest.with_name(manifest.name + ".pipeline")), \
                PipelineProfile(config, args.config, hours):
            if backfill is not None:
                backfill(config, args.config, hours)
            else:
                rows = prepare_raw(config, hours)
                results = build_range(config, args.config, rows)
                measured("pipeline.record_verify", lambda: record_run(config, args.config, rows, results))
    except (OSError, ValueError, RuntimeError, KeyError, subprocess.TimeoutExpired) as error:
        target_name = "backfill" if backfill is not None else "all"
        parser.exit(1, f"make {target_name}: {error}\n")


if __name__ == "__main__":
    raise SystemExit(main())
