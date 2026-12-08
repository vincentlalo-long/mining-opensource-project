"""EXP-001: Raw JSON vs Parquet/Iceberg storage, scan, and analytical query benchmark."""

import argparse
import base64
import gzip
import importlib.util
import json
import os
import shutil
import statistics
import subprocess
import sys
import tempfile
import time
from pathlib import Path

# Avoid shadowing stdlib `platform` with `gh_ecosystem/platform.py` when run via spark-submit.
_PKG_DIR = str(Path(__file__).resolve().parent)
if sys.path and sys.path[0] == _PKG_DIR:
    sys.path.pop(0)

import uuid

from gh_ecosystem.bronze import ROOT, select_sources
from gh_ecosystem.ingest import load_config, parse_hour
from gh_ecosystem.platform import CLUSTER, NAMESPACE, SPARK_IMAGE
from gh_ecosystem.spark_runtime import create_spark, sql_identifier
from gh_ecosystem.spark_submit import docker_config, host_path, parse_result, spark_arguments


DEFAULT_FROM_HOUR = "2024-01-01-0"
DEFAULT_TO_HOUR = "2024-01-01-23"
DEFAULT_EVENT_TYPE = "PushEvent"
DEFAULT_LIMIT = 20
DEFAULT_WARM_RUNS = 2


def _exp_settings(config, environ=None):
    environ = os.environ if environ is None else environ
    experiments_cfg = config.get("experiments") if isinstance(config, dict) else None
    exp_cfg = experiments_cfg.get("exp_001") if isinstance(experiments_cfg, dict) else None
    exp_cfg = exp_cfg if isinstance(exp_cfg, dict) else {}

    from_hour = environ.get("EXP_001_FROM") or exp_cfg.get("from_hour") or DEFAULT_FROM_HOUR
    to_hour = environ.get("EXP_001_TO") or exp_cfg.get("to_hour") or DEFAULT_TO_HOUR
    event_type = environ.get("EXP_001_EVENT_TYPE") or exp_cfg.get("event_type") or DEFAULT_EVENT_TYPE
    limit = int(environ.get("EXP_001_LIMIT") or exp_cfg.get("limit") or DEFAULT_LIMIT)
    warm_runs = int(environ.get("EXP_001_WARM_RUNS") or exp_cfg.get("warm_runs") or DEFAULT_WARM_RUNS)
    if limit <= 0:
        raise ValueError(f"limit must be positive, got {limit}")
    if warm_runs <= 0:
        raise ValueError(f"warm_runs must be positive, got {warm_runs}")
    return {
        "from_hour": from_hour,
        "to_hour": to_hour,
        "event_type": event_type,
        "limit": limit,
        "warm_runs": warm_runs,
    }


def resolve_scope_sources(config, *, from_hour=None, to_hour=None, environ=None):
    """Select verified raw sources within [from_hour, to_hour] (inclusive)."""
    settings = _exp_settings(config, environ=environ)
    start_hour = from_hour or settings["from_hour"]
    end_hour = to_hour or settings["to_hour"]
    start_key = parse_hour(start_hour)
    end_key = parse_hour(end_hour)
    if start_key > end_key:
        raise ValueError(f"Invalid hour range: {start_hour} > {end_hour}")

    sources = select_sources(config)
    scoped = [s for s in sources if start_key <= parse_hour(s["hour"]) <= end_key]
    if not scoped:
        raise ValueError(f"No verified raw archives in range {start_hour}..{end_hour}")
    return scoped


def _stream_uncompressed_bytes(path):
    total = 0
    with gzip.open(path, "rb") as stream:
        while chunk := stream.read(1024 * 1024):
            total += len(chunk)
    return total


def measure_raw_storage(sources):
    """Return compressed and uncompressed raw JSON byte totals for the scoped hours."""
    compressed_bytes = 0
    uncompressed_bytes = 0
    for source in sources:
        local_path = Path(host_path(source["path"]))
        if not local_path.is_file():
            raise FileNotFoundError(f"Raw archive not found for benchmark: {local_path}")
        compressed_bytes += local_path.stat().st_size
        uncompressed_bytes += _stream_uncompressed_bytes(local_path)

    return {
        "compressed_bytes": compressed_bytes,
        "uncompressed_bytes": uncompressed_bytes,
        "archive_count": len(sources),
    }


def measure_iceberg_storage(spark, table_name, source_files):
    """Return active Parquet file count and total bytes in Iceberg for the scoped source_files."""
    from pyspark.sql import functions as F

    scoped_df = spark.table(table_name).where(F.col("source_file").isin(source_files))
    touched_files = [row[0] for row in scoped_df.select(F.input_file_name()).distinct().collect()]
    if not touched_files:
        raise ValueError(f"No rows found in {table_name} for the scoped source_files")

    files_df = spark.table(f"{table_name}.files")
    matched = files_df.where(F.col("file_path").isin(touched_files))
    agg = matched.agg(
        F.count("*").alias("file_count"),
        F.coalesce(F.sum("file_size_in_bytes"), F.lit(0)).alias("storage_bytes"),
        F.coalesce(F.sum("record_count"), F.lit(0)).alias("record_count"),
    ).collect()[0]

    file_count = int(agg["file_count"])
    storage_bytes = int(agg["storage_bytes"])
    if file_count == 0 or storage_bytes == 0:
        raise ValueError(f"Iceberg metadata returned 0 bytes for {len(touched_files)} touched files")

    return {
        "file_count": file_count,
        "storage_bytes": storage_bytes,
        "record_count": int(agg["record_count"]),
    }


def build_analytical_query(view_name, *, event_type=DEFAULT_EVENT_TYPE, limit=DEFAULT_LIMIT):
    """Representative analytical query (filter + group-by + distinct count + top-N)."""
    escaped_type = event_type.replace("'", "''")
    return (
        "SELECT repo_id, COUNT(*) AS event_count, COUNT(DISTINCT actor_id) AS unique_actors "
        f"FROM {view_name} "
        f"WHERE event_type = '{escaped_type}' AND repo_id IS NOT NULL "
        "GROUP BY repo_id "
        "ORDER BY event_count DESC, repo_id ASC "
        f"LIMIT {int(limit)}"
    )


def _extract_scan_bytes(df):
    """Best-effort extraction of physical bytes read from Spark's executed plan metrics."""
    try:
        plan = df._jdf.queryExecution().executedPlan()
        stack = [plan]
        total = 0
        found = False
        while stack:
            node = stack.pop()
            metrics = node.metrics()
            for key in ("bytesRead", "fileSize"):
                if metrics.contains(key):
                    value = int(metrics.get(key).get().value())
                    if value > 0:
                        total += value
                        found = True
            children = node.children()
            for idx in range(children.size()):
                stack.append(children.apply(idx))
        return total if found else None
    except Exception:
        return None


def _time_noop_scan(df):
    started = time.perf_counter()
    df.write.format("noop").mode("overwrite").save()
    elapsed = time.perf_counter() - started
    return elapsed, _extract_scan_bytes(df)


def _time_query(spark, sql_text, *, warm_runs=DEFAULT_WARM_RUNS):
    started = time.perf_counter()
    cold_rows = [tuple(r) for r in spark.sql(sql_text).collect()]
    cold_seconds = time.perf_counter() - started

    warm_times = []
    for _ in range(warm_runs):
        t0 = time.perf_counter()
        spark.sql(sql_text).collect()
        warm_times.append(time.perf_counter() - t0)

    return {
        "cold_seconds": cold_seconds,
        "warm_seconds": statistics.median(warm_times),
        "rows": cold_rows,
    }


def _metric(metric, value, unit):
    return {"metric": metric, "value": value, "unit": unit, "source_file": None}


def compute_comparison_metrics(
    *,
    raw_storage,
    iceberg_storage,
    raw_event_count,
    iceberg_event_count,
    raw_full_scan_seconds,
    iceberg_full_scan_seconds,
    raw_projected_scan_seconds,
    iceberg_projected_scan_seconds,
    raw_query_cold_seconds,
    raw_query_warm_seconds,
    iceberg_query_cold_seconds,
    iceberg_query_warm_seconds,
    result_parity,
    raw_physical_bytes=None,
    iceberg_physical_bytes=None,
):
    """Assemble validated metric dicts from raw and Iceberg benchmark observations."""
    if raw_event_count <= 0 or iceberg_event_count <= 0:
        raise ValueError("Benchmark event counts must be positive")
    if iceberg_storage["storage_bytes"] <= 0 or raw_storage["compressed_bytes"] <= 0:
        raise ValueError("Benchmark storage byte counts must be positive")

    measurements = [
        _metric("raw_json_gz.storage_bytes", raw_storage["compressed_bytes"], "bytes"),
        _metric("raw_json.uncompressed_bytes", raw_storage["uncompressed_bytes"], "bytes"),
        _metric("iceberg_parquet.storage_bytes", iceberg_storage["storage_bytes"], "bytes"),
        _metric("iceberg_parquet.file_count", iceberg_storage["file_count"], "count"),
        _metric(
            "storage.compression_ratio_vs_gz",
            raw_storage["compressed_bytes"] / iceberg_storage["storage_bytes"],
            "ratio",
        ),
        _metric(
            "storage.compression_ratio_vs_raw",
            raw_storage["uncompressed_bytes"] / iceberg_storage["storage_bytes"],
            "ratio",
        ),
        _metric("raw_json.event_count", raw_event_count, "events"),
        _metric("iceberg_parquet.event_count", iceberg_event_count, "events"),
        _metric(
            "raw_json.bytes_per_event",
            raw_storage["uncompressed_bytes"] / raw_event_count,
            "bytes",
        ),
        _metric(
            "iceberg_parquet.bytes_per_event",
            iceberg_storage["storage_bytes"] / iceberg_event_count,
            "bytes",
        ),
        _metric("raw_json.full_scan_seconds", raw_full_scan_seconds, "seconds"),
        _metric("iceberg_parquet.full_scan_seconds", iceberg_full_scan_seconds, "seconds"),
        _metric("raw_json.projected_scan_seconds", raw_projected_scan_seconds, "seconds"),
        _metric("iceberg_parquet.projected_scan_seconds", iceberg_projected_scan_seconds, "seconds"),
        _metric(
            "raw_json.scan_events_per_sec",
            raw_event_count / raw_full_scan_seconds,
            "events/s",
        ),
        _metric(
            "iceberg_parquet.scan_events_per_sec",
            iceberg_event_count / iceberg_full_scan_seconds,
            "events/s",
        ),
        _metric(
            "raw_json.scan_mb_per_sec",
            (raw_storage["compressed_bytes"] / 1_000_000) / raw_full_scan_seconds,
            "MB/s",
        ),
        _metric(
            "iceberg_parquet.scan_mb_per_sec",
            (iceberg_storage["storage_bytes"] / 1_000_000) / iceberg_full_scan_seconds,
            "MB/s",
        ),
        _metric("raw_json.query_cold_seconds", raw_query_cold_seconds, "seconds"),
        _metric("raw_json.query_warm_seconds", raw_query_warm_seconds, "seconds"),
        _metric("iceberg_parquet.query_cold_seconds", iceberg_query_cold_seconds, "seconds"),
        _metric("iceberg_parquet.query_warm_seconds", iceberg_query_warm_seconds, "seconds"),
        _metric(
            "query.speedup_warm",
            raw_query_warm_seconds / iceberg_query_warm_seconds,
            "ratio",
        ),
        _metric("query.result_parity", 1 if result_parity else 0, "boolean"),
    ]

    if raw_physical_bytes is not None and iceberg_physical_bytes is not None and iceberg_physical_bytes > 0:
        measurements.extend([
            _metric("raw_json.physical_bytes_read", raw_physical_bytes, "bytes"),
            _metric("iceberg_parquet.physical_bytes_read", iceberg_physical_bytes, "bytes"),
            _metric("scan.reduction_ratio", raw_physical_bytes / iceberg_physical_bytes, "ratio"),
        ])

    return tuple(measurements)


def _kube_command():
    if shutil.which("kubectl"):
        probe = subprocess.run(
            ["kubectl", "config", "current-context"],
            cwd=ROOT,
            text=True,
            capture_output=True,
            check=False,
        )
        if probe.returncode == 0 and probe.stdout.strip() == f"k3d-{CLUSTER}":
            return ["kubectl", "-n", NAMESPACE]
    node = f"k3d-{CLUSTER}-server-0"
    inspect = subprocess.run(
        ["docker", "inspect", node], cwd=ROOT, text=True, capture_output=True, check=False
    )
    if inspect.returncode == 0:
        return ["docker", "exec", node, "kubectl", "-n", NAMESPACE]
    return None


def _cluster_env_and_ips(config):
    env = os.environ.copy()
    kube_cmd = _kube_command()
    if kube_cmd is not None:
        for section, fields, secret, secret_keys in (
            ("storage", ("s3_access_key_env", "s3_secret_key_env"), "minio-credentials", ("MINIO_ROOT_USER", "MINIO_ROOT_PASSWORD")),
            ("iceberg", ("jdbc_user_env", "jdbc_password_env"), "postgres-credentials", ("POSTGRES_USER", "POSTGRES_PASSWORD")),
        ):
            missing = [f for f in fields if not env.get(config[section][f])]
            if missing:
                res = subprocess.run(
                    [*kube_cmd, "get", "secret", secret, "-o", "json"],
                    cwd=ROOT, text=True, capture_output=True, check=False,
                )
                if res.returncode == 0:
                    values = json.loads(res.stdout)["data"]
                    for f, key in zip(fields, secret_keys):
                        if f in missing:
                            env[config[section][f]] = base64.b64decode(values[key]).decode()

    required = [
        config[section][field]
        for section, fields in (
            ("storage", ("s3_access_key_env", "s3_secret_key_env")),
            ("iceberg", ("jdbc_user_env", "jdbc_password_env")),
        )
        for field in fields
    ]
    missing = [k for k in required if not env.get(k)]
    if missing:
        raise ValueError("Missing credential variables: " + ", ".join(missing) + "; set them or start k3d")

    ips = None
    network = ["--add-host=host.docker.internal:host-gateway"]
    if kube_cmd is not None:
        ips = {}
        for service in ("minio", "postgres"):
            res = subprocess.run(
                [*kube_cmd, "get", "service", service, "-o", "jsonpath={.spec.clusterIP}"],
                cwd=ROOT, text=True, capture_output=True, check=True,
            )
            ips[service] = res.stdout.strip()
        network = ["--network", f"container:k3d-{CLUSTER}-server-0"]
    return env, required, ips, network


def _run_in_spark_container(config):
    """Execute EXP-001 inside the pinned Spark Docker image when pyspark is absent on the host."""
    if subprocess.run(["docker", "image", "inspect", SPARK_IMAGE], capture_output=True, check=False).returncode:
        raise ValueError(f"Missing {SPARK_IMAGE}; run make up to build the Spark runtime")

    env, credential_names, ips, network = _cluster_env_and_ips(config)
    adapted = docker_config(config, ips)
    runtime_dir = ROOT / "data/runtime"
    runtime_dir.mkdir(parents=True, exist_ok=True)
    # Avoid tempfile.TemporaryDirectory here: on Windows it creates 0700 ACLs that Docker bind mounts map to --x--x--x.
    temp_dir = runtime_dir / f"exp001-{uuid.uuid4().hex}"
    temp_dir.mkdir(parents=True, exist_ok=True)
    try:
        cfg_file = temp_dir / "config.json"
        cfg_file.write_text(json.dumps(adapted), encoding="utf-8")
        temp_dir.chmod(0o755)
        cfg_file.chmod(0o644)

        command = [
            "docker", "run", "--rm", *network,
            "--env", "TZ=UTC",
            "--env", "PYTHONPATH=/workspace/src",
            "--mount", f"type=bind,src={ROOT},dst=/workspace",
            "-w", "/workspace",
        ]
        for key in credential_names:
            command += ["--env", key]
        for key in ("EXP_001_FROM", "EXP_001_TO", "EXP_001_EVENT_TYPE", "EXP_001_LIMIT", "EXP_001_WARM_RUNS"):
            if key in env:
                command += ["--env", key]
        spark_args = list(spark_arguments(config))
        if config["spark"]["master"].startswith("local"):
            idx = spark_args.index("--driver-memory")
            spark_args[idx + 1] = "2g"
        command += [
            SPARK_IMAGE,
            "/opt/spark/bin/spark-submit",
            *spark_args,
            "--conf", "spark.sql.parquet.columnarReaderBatchSize=256",
            "/workspace/src/gh_ecosystem/bench_storage_scan.py",
            "--config", "/workspace/" + cfg_file.relative_to(ROOT).as_posix(),
        ]
        completed = subprocess.run(
            command, cwd=ROOT, env=env, text=True, capture_output=True, check=True
        )
        return parse_result(completed.stdout, marker="EXP001_RESULT=")
    finally:
        shutil.rmtree(temp_dir, ignore_errors=True)


def run_storage_scan_benchmark(config, config_path, *, spark=None):
    """Run EXP-001 comparing Raw JSON vs Parquet/Iceberg storage, scan, and query latency."""
    if spark is None and importlib.util.find_spec("pyspark") is None:
        return _run_in_spark_container(config)

    from pyspark.sql import functions as F

    settings = _exp_settings(config)
    sources = resolve_scope_sources(
        config, from_hour=settings["from_hour"], to_hour=settings["to_hour"]
    )
    raw_storage = measure_raw_storage(sources)
    raw_paths = [str(Path(host_path(s["path"]))) for s in sources]
    source_files = [s["source_file"] for s in sources]

    catalog = sql_identifier(config["iceberg"]["catalog_name"])
    bronze_events_table = f"{catalog}.{sql_identifier('bronze')}.{sql_identifier('events')}"

    owns_spark = spark is None
    active_spark = create_spark(config, app_name="gh-exp-001-storage-scan") if owns_spark else spark
    try:
        iceberg_storage = measure_iceberg_storage(active_spark, bronze_events_table, source_files)

        raw_df = active_spark.read.json(raw_paths)
        raw_projected_df = raw_df.select(
            F.col("type").alias("event_type"),
            F.col("repo.id").cast("long").alias("repo_id"),
            F.col("actor.id").cast("long").alias("actor_id"),
        )
        raw_projected_df.createOrReplaceTempView("exp001_raw_events")

        iceberg_df = active_spark.table(bronze_events_table).where(F.col("source_file").isin(source_files))
        iceberg_df.select("event_type", "repo_id", "actor_id").createOrReplaceTempView(
            "exp001_iceberg_events"
        )

        raw_event_count = raw_df.count()
        iceberg_event_count = iceberg_df.count()

        raw_full_scan_seconds, _ = _time_noop_scan(raw_df)
        iceberg_full_scan_seconds, _ = _time_noop_scan(iceberg_df)

        raw_proj_filter = raw_projected_df.where(F.col("event_type") == settings["event_type"])
        iceberg_proj_filter = iceberg_df.select("event_type", "repo_id", "actor_id").where(
            F.col("event_type") == settings["event_type"]
        )
        raw_projected_scan_seconds, raw_phys = _time_noop_scan(raw_proj_filter)
        iceberg_projected_scan_seconds, iceberg_phys = _time_noop_scan(iceberg_proj_filter)

        raw_sql = build_analytical_query(
            "exp001_raw_events", event_type=settings["event_type"], limit=settings["limit"]
        )
        iceberg_sql = build_analytical_query(
            "exp001_iceberg_events", event_type=settings["event_type"], limit=settings["limit"]
        )
        raw_query = _time_query(active_spark, raw_sql, warm_runs=settings["warm_runs"])
        iceberg_query = _time_query(active_spark, iceberg_sql, warm_runs=settings["warm_runs"])

        measurements = compute_comparison_metrics(
            raw_storage=raw_storage,
            iceberg_storage=iceberg_storage,
            raw_event_count=raw_event_count,
            iceberg_event_count=iceberg_event_count,
            raw_full_scan_seconds=raw_full_scan_seconds,
            iceberg_full_scan_seconds=iceberg_full_scan_seconds,
            raw_projected_scan_seconds=raw_projected_scan_seconds,
            iceberg_projected_scan_seconds=iceberg_projected_scan_seconds,
            raw_query_cold_seconds=raw_query["cold_seconds"],
            raw_query_warm_seconds=raw_query["warm_seconds"],
            iceberg_query_cold_seconds=iceberg_query["cold_seconds"],
            iceberg_query_warm_seconds=iceberg_query["warm_seconds"],
            result_parity=(raw_query["rows"] == iceberg_query["rows"]),
            raw_physical_bytes=raw_phys,
            iceberg_physical_bytes=iceberg_phys,
        )

        scope_label = f"{sources[0]['source_file']} .. {sources[-1]['source_file']}" if len(sources) > 1 else sources[0]["source_file"]
        return {
            "status": "success",
            "source_file": scope_label,
            "measurements": list(measurements),
            "summary": f"EXP-001 raw JSON vs Parquet/Iceberg ({len(sources)}h, {settings['event_type']})",
        }
    finally:
        if owns_spark:
            active_spark.stop()


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", required=True, type=Path)
    parser.add_argument("--output-json", type=Path, default=None)
    args = parser.parse_args(argv)

    config = load_config(args.config)
    payload = run_storage_scan_benchmark(config, args.config)
    encoded = json.dumps(payload)
    if args.output_json is not None:
        args.output_json.parent.mkdir(parents=True, exist_ok=True)
        args.output_json.write_text(encoded, encoding="utf-8")
    print("EXP001_RESULT=" + encoded, flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
