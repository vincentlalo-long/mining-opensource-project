"""Fault injection and recovery helpers for EXP-024 (Issue #24, make fault)."""

from __future__ import annotations

import argparse
import json
import math
import os
import re
import sys
import tempfile
import time
import uuid
from pathlib import Path

from gh_ecosystem import experiments, spark_submit
from gh_ecosystem.deployment import resolve_target
from gh_ecosystem.experiments import ExperimentResult, Measurement, resolve_experiments_path
from gh_ecosystem.ingest import load_config, utc_now
from gh_ecosystem.platform import NAMESPACE


EXPERIMENT_ID = "EXP-024"
WORKER_LABEL = "app=spark-worker"

_ACTIVE_EXECUTION_RE = re.compile(
    r"(granted executor|added executor|starting task|running task)",
    re.IGNORECASE,
)
_FAULT_LOG_RE = re.compile(
    r"(executorlost|lost executor|removing executor|executor .* lost|lost task|worker removed|disassociated)",
    re.IGNORECASE,
)


def _require_nonempty_str(value: object, *, field: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{field} must be a non-empty string")
    return value


def _require_int_count(value: object, *, table: str, field: str) -> int:
    if value is None or isinstance(value, (bool, float)):
        raise ValueError(f"Missing or invalid {field} for {table}: {value!r}")
    try:
        return int(value)
    except (TypeError, ValueError) as error:
        raise ValueError(f"Missing or invalid {field} for {table}: {value!r}") from error


def _require_finite_number(value: object, *, field: str) -> float:
    if value is None or isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{field} must be a finite number, got {value!r}")
    number = float(value)
    if not math.isfinite(number):
        raise ValueError(f"{field} must be a finite number, got {value!r}")
    return number


def _first_matching_line(logs: str, pattern: re.Pattern[str]) -> str | None:
    if not isinstance(logs, str):
        raise ValueError(f"logs must be a string, got {type(logs).__name__}")
    for line in logs.splitlines():
        stripped = line.strip()
        if stripped and pattern.search(stripped):
            return stripped
    return None


def validate_fault_config(config: dict) -> None:
    """Ensure config targets a Spark cluster master and defines a positive job timeout."""
    if not isinstance(config, dict):
        raise ValueError(f"Config must be a dict, got {type(config).__name__}")
    spark = config.get("spark")
    if not isinstance(spark, dict):
        raise ValueError("Config is missing the 'spark' section")

    master = spark.get("master")
    if not isinstance(master, str) or not master.startswith("spark://"):
        raise ValueError(
            "Fault injection requires a cluster Spark master starting with 'spark://' "
            f"(use CONFIG=config/contract-cluster.example.yml); got {master!r}"
        )

    timeout = spark.get("job_timeout_seconds")
    if (
        isinstance(timeout, bool)
        or not isinstance(timeout, (int, float))
        or not math.isfinite(timeout)
        or timeout <= 0
    ):
        raise ValueError(f"spark.job_timeout_seconds must be > 0, got {timeout!r}")


def parse_ready_worker_pods(pods_payload: dict) -> list[str]:
    """Return sorted names of Running, Ready=True, non-terminating worker pods."""
    if not isinstance(pods_payload, dict):
        raise ValueError(f"pods_payload must be a dict, got {type(pods_payload).__name__}")
    items = pods_payload.get("items", [])
    if not isinstance(items, list):
        raise ValueError("pods_payload['items'] must be a list")

    ready: list[str] = []
    for pod in items:
        if not isinstance(pod, dict):
            continue
        metadata = pod.get("metadata") or {}
        status = pod.get("status") or {}
        if not isinstance(metadata, dict) or not isinstance(status, dict):
            continue
        if metadata.get("deletionTimestamp"):
            continue
        if status.get("phase") != "Running":
            continue
        conditions = status.get("conditions") or []
        is_ready = any(
            isinstance(cond, dict) and cond.get("type") == "Ready" and cond.get("status") == "True"
            for cond in conditions
        )
        if not is_ready:
            continue
        name = metadata.get("name")
        if isinstance(name, str) and name:
            ready.append(name)
    return sorted(ready)


def _parse_kube_json(result: object) -> dict:
    raw_stdout = getattr(result, "stdout", None)
    payload_text = raw_stdout.strip() if isinstance(raw_stdout, str) else ""
    return json.loads(payload_text or "{}")


def list_ready_worker_pods() -> list[str]:
    """Return sorted names of Ready, non-terminating Spark worker pods in NAMESPACE."""
    result = spark_submit.kube("get", "pods", "-l", WORKER_LABEL, "-o", "json", capture=True)
    return parse_ready_worker_pods(_parse_kube_json(result))


def detect_active_execution(logs: str) -> str | None:
    """Return the first driver log line indicating active executor or task execution."""
    return _first_matching_line(logs, _ACTIVE_EXECUTION_RE)


def detect_fault_in_logs(logs: str) -> str | None:
    """Return the first driver log line indicating executor or task loss."""
    return _first_matching_line(logs, _FAULT_LOG_RE)


def extract_gold_counts(result: dict) -> dict[str, dict[str, int]]:
    """Extract Trino-verified row and event counts keyed by unquoted Gold table name."""
    if not isinstance(result, dict):
        raise ValueError(f"Gold result must be a dict, got {type(result).__name__}")

    top_table = _require_nonempty_str(result.get("table"), field="result['table']").replace("`", "")
    counts: dict[str, dict[str, int]] = {
        top_table: {
            "row_count": _require_int_count(
                result.get("trino_row_count"), table=top_table, field="trino_row_count"
            ),
            "event_count": _require_int_count(
                result.get("trino_event_count"), table=top_table, field="trino_event_count"
            ),
        }
    }

    for section_name in ("community_tables", "mandatory_tables"):
        section = result.get(section_name)
        if section is None:
            continue
        if not isinstance(section, dict):
            raise ValueError(f"result[{section_name!r}] must be a dict")
        for details in section.values():
            if not isinstance(details, dict):
                raise ValueError(f"Entries in result[{section_name!r}] must be dicts")
            table = _require_nonempty_str(
                details.get("table"), field=f"{section_name}['table']"
            ).replace("`", "")
            entry: dict[str, int] = {
                "row_count": _require_int_count(
                    details.get("trino_row_count"), table=table, field="trino_row_count"
                )
            }
            if "event_count" in details or details.get("trino_event_count") is not None:
                entry["event_count"] = _require_int_count(
                    details.get("trino_event_count"), table=table, field="trino_event_count"
                )
            counts[table] = entry

    return counts


def check_idempotency(faulted_counts: dict, rerun_counts: dict) -> None:
    """Verify every Gold table has identical row and event counts across faulted and clean runs."""
    if not isinstance(faulted_counts, dict) or not isinstance(rerun_counts, dict):
        raise ValueError("Gold idempotency mismatch: count payloads must be dicts")

    faulted_keys = sorted(faulted_counts)
    rerun_keys = sorted(rerun_counts)
    mismatches: list[str] = []

    missing_in_rerun = sorted(set(faulted_keys) - set(rerun_keys))
    extra_in_rerun = sorted(set(rerun_keys) - set(faulted_keys))
    if missing_in_rerun:
        mismatches.append(f"missing in rerun={missing_in_rerun}")
    if extra_in_rerun:
        mismatches.append(f"extra in rerun={extra_in_rerun}")

    for table in sorted(set(faulted_keys) & set(rerun_keys)):
        if faulted_counts[table] != rerun_counts[table]:
            mismatches.append(
                f"{table}: faulted={faulted_counts[table]!r} != rerun={rerun_counts[table]!r}"
            )

    if mismatches:
        raise ValueError("Gold idempotency mismatch: " + "; ".join(mismatches))


def evidence_path_for_config(config: dict) -> Path:
    """Place issue_24_fault.json alongside the configured experiments.csv file."""
    return resolve_experiments_path(config).parent / "issue_24_fault.json"


def _resolve_gold_summary_counts(evidence: dict) -> tuple[int, int, int]:
    after_fault = evidence.get("after_fault_counts")
    if not isinstance(after_fault, dict) or not after_fault:
        raise ValueError("evidence['after_fault_counts'] must be a non-empty dict")

    volume_entry = next(
        (
            entry
            for table_name, entry in after_fault.items()
            if table_name == "event_volume_daily" or table_name.endswith(".event_volume_daily")
        ),
        None,
    )
    if not isinstance(volume_entry, dict):
        raise ValueError("evidence['after_fault_counts'] is missing event_volume_daily")

    table_count = len(after_fault)
    event_count = _require_int_count(
        volume_entry.get("event_count"), table="event_volume_daily", field="event_count"
    )
    metric_row_count = _require_int_count(
        volume_entry.get("row_count"), table="event_volume_daily", field="row_count"
    )
    return table_count, event_count, metric_row_count


def build_fault_experiment_result(evidence: dict) -> ExperimentResult:
    """Convert verified fault-injection evidence into an ExperimentResult for EXP-024."""
    if not isinstance(evidence, dict):
        raise ValueError(f"evidence must be a dict, got {type(evidence).__name__}")
    if evidence.get("status") != "success":
        raise ValueError(f"Fault evidence status must be 'success', got {evidence.get('status')!r}")
    if evidence.get("idempotent") is not True:
        raise ValueError("Fault evidence must have idempotent=True")

    source_table = _require_nonempty_str(evidence.get("source_table"), field="evidence['source_table']")
    run_id = _require_nonempty_str(evidence.get("run_id"), field="evidence['run_id']")
    recorded_at = _require_nonempty_str(evidence.get("recorded_at"), field="evidence['recorded_at']")

    detection_seconds = _require_finite_number(
        evidence.get("detection_seconds"), field="evidence['detection_seconds']"
    )
    worker_ready_seconds = _require_finite_number(
        evidence.get("worker_ready_seconds"), field="evidence['worker_ready_seconds']"
    )
    recovery_seconds = _require_finite_number(
        evidence.get("recovery_seconds"), field="evidence['recovery_seconds']"
    )
    total_wall_seconds = _require_finite_number(
        evidence.get("total_wall_seconds"), field="evidence['total_wall_seconds']"
    )
    rerun_wall_seconds = _require_finite_number(
        evidence.get("rerun_wall_seconds"), field="evidence['rerun_wall_seconds']"
    )
    gold_table_count, gold_event_count, gold_metric_row_count = _resolve_gold_summary_counts(evidence)

    measurements = (
        Measurement(metric="fault.detection_seconds", value=detection_seconds, unit="seconds"),
        Measurement(metric="fault.worker_ready_seconds", value=worker_ready_seconds, unit="seconds"),
        Measurement(metric="fault.recovery_seconds", value=recovery_seconds, unit="seconds"),
        Measurement(metric="fault.total_wall_seconds", value=total_wall_seconds, unit="seconds"),
        Measurement(metric="fault.rerun_wall_seconds", value=rerun_wall_seconds, unit="seconds"),
        Measurement(metric="fault.gold_table_count", value=gold_table_count, unit="tables"),
        Measurement(metric="fault.gold_event_count", value=gold_event_count, unit="events"),
        Measurement(metric="fault.gold_metric_row_count", value=gold_metric_row_count, unit="rows"),
        Measurement(metric="fault.idempotent", value=1, unit="boolean"),
    )
    summary = (
        f"worker recovery={recovery_seconds:.2f}s across {gold_table_count} gold tables "
        f"({gold_event_count} events, idempotent=True)"
    )
    return ExperimentResult(
        source_file=source_table,
        measurements=measurements,
        summary=summary,
        run_id=run_id,
        recorded_at=recorded_at,
    )


def _submit_fault_gold_job(config: dict, name: str) -> None:
    """Create the fault-test Gold driver Job and its owner-referenced ConfigMap."""
    inputs = spark_submit.cluster_configmap(config, name, None, "pending", job="gold")
    job_manifest = spark_submit.cluster_job(config, name, None, job="gold")
    spark_submit.kube("create", "-f", "-", input_text=json.dumps(job_manifest))
    try:
        job_obj = _parse_kube_json(spark_submit.kube("get", "job", name, "-o", "json", capture=True))
        uid = job_obj["metadata"]["uid"]
        owner_refs = inputs.setdefault("metadata", {}).setdefault("ownerReferences", [])
        if owner_refs:
            owner_refs[0]["uid"] = uid
        else:
            owner_refs.append({"apiVersion": "batch/v1", "kind": "Job", "name": name, "uid": uid})
        spark_submit.kube("create", "-f", "-", input_text=json.dumps(inputs))
    except Exception:
        spark_submit.kube("delete", "job", name, "--ignore-not-found=true", check=False)
        raise


def _read_job_status_and_logs(name: str) -> tuple[dict, str]:
    job_payload = _parse_kube_json(spark_submit.kube("get", "job", name, "-o", "json", capture=True))
    status = job_payload.get("status")
    if not isinstance(status, dict):
        status = {}

    logs_res = spark_submit.kube("logs", f"job/{name}", capture=True, check=False)
    returncode = getattr(logs_res, "returncode", 0)
    raw_logs = getattr(logs_res, "stdout", None)
    logs = raw_logs if returncode == 0 and isinstance(raw_logs, str) else ""
    return status, logs


def _wait_for_replacement_worker(
    initial_workers: set[str],
    job_name: str,
    *,
    deadline: float,
    poll_interval: float,
    monotonic,
    sleep,
) -> tuple[str, float]:
    while True:
        replacement = next((pod for pod in list_ready_worker_pods() if pod not in initial_workers), None)
        if replacement is not None:
            return replacement, monotonic()
        if monotonic() >= deadline:
            raise TimeoutError(
                f"Faulted Gold driver Job {job_name} exceeded spark.job_timeout_seconds waiting for replacement worker pod"
            )
        sleep(poll_interval)


def run_faulted_gold_job(
    config: dict,
    *,
    poll_interval: float = 2.0,
    monotonic=time.monotonic,
    sleep=time.sleep,
) -> dict:
    """Submit a Gold driver Job on k3d, kill one Ready worker mid-run, and measure recovery."""
    validate_fault_config(config)
    workers = list_ready_worker_pods()
    if not workers:
        raise RuntimeError(f"No Ready spark-worker pod found in namespace '{NAMESPACE}'; run make up first")
    initial_workers = set(workers)
    target_pod = workers[0]

    name = f"fault-gold-{uuid.uuid4().hex[:8]}"
    _submit_fault_gold_job(config, name)

    t_started = monotonic()
    deadline = t_started + float(config["spark"]["job_timeout_seconds"])
    t_injected: float | None = None
    t_detected: float | None = None
    t_worker_ready: float | None = None
    pre_inject_log_len = 0
    active_line: str | None = None
    fault_line: str | None = None
    replacement_pod: str | None = None

    while monotonic() < deadline:
        status, logs = _read_job_status_and_logs(name)

        if status.get("failed"):
            raise RuntimeError(
                f"Faulted Gold driver Job {name} failed; inspect kubectl -n {NAMESPACE} logs job/{name}\n{logs[-2000:]}"
            )

        if status.get("succeeded"):
            if t_injected is None:
                raise RuntimeError(f"Gold driver Job {name} completed before worker fault could be injected")
            t_completed = monotonic()
            if t_worker_ready is None or replacement_pod is None:
                replacement_pod, t_worker_ready = _wait_for_replacement_worker(
                    initial_workers,
                    name,
                    deadline=deadline,
                    poll_interval=poll_interval,
                    monotonic=monotonic,
                    sleep=sleep,
                )
            if t_detected is None:
                final_fault = detect_fault_in_logs(logs[pre_inject_log_len:])
                if final_fault is not None:
                    fault_line = final_fault
                    t_detected = t_completed
                else:
                    fault_line = None
                    t_detected = t_worker_ready if t_worker_ready is not None else t_completed

            gold_result = spark_submit.parse_result(logs, marker=spark_submit.job_spec("gold")["marker"])
            gold_result["driver_job"] = name
            return {
                "driver_job": name,
                "gold_result": gold_result,
                "killed_worker_pod": target_pod,
                "replacement_worker_pod": replacement_pod,
                "active_execution_line": active_line,
                "fault_detected_line": fault_line,
                "detection_seconds": max(0.0, t_detected - t_injected),
                "worker_ready_seconds": max(0.0, t_worker_ready - t_injected),
                "recovery_seconds": max(0.0, t_completed - t_injected),
                "total_wall_seconds": max(0.0, t_completed - t_started),
                "driver_log_excerpt": logs[-4000:],
            }

        if t_injected is None:
            active_match = detect_active_execution(logs)
            if active_match is not None:
                active_line = active_match
                pre_inject_log_len = len(logs)
                spark_submit.kube("delete", "pod", target_pod, "--wait=false", capture=True)
                t_injected = monotonic()
        else:
            if t_detected is None:
                detected_match = detect_fault_in_logs(logs[pre_inject_log_len:])
                if detected_match is not None:
                    fault_line = detected_match
                    t_detected = monotonic()

            if t_worker_ready is None:
                replacement = next(
                    (pod for pod in list_ready_worker_pods() if pod not in initial_workers),
                    None,
                )
                if replacement is not None:
                    replacement_pod = replacement
                    t_worker_ready = monotonic()

        sleep(poll_interval)

    raise TimeoutError(f"Faulted Gold driver Job {name} exceeded spark.job_timeout_seconds")


def _write_json_atomic(path: Path, payload: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    content = json.dumps(payload, indent=2, ensure_ascii=False) + "\n"
    temporary = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w", encoding="utf-8", dir=path.parent, delete=False
        ) as stream:
            temporary = Path(stream.name)
            stream.write(content)
            stream.flush()
        os.replace(temporary, path)
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)


def run_fault_experiment(config_path: str | Path, *, poll_interval: float = 2.0) -> dict:
    """Run fault injection + clean Gold idempotency re-run and record EXP-024 evidence."""
    config = load_config(config_path)
    if resolve_target(config).mode == "aws":
        from gh_ecosystem.worker_fault import run_fault_experiment as run_worker_fault
        return run_worker_fault(config, config_path, poll_interval=poll_interval)
    validate_fault_config(config)

    csv_path = resolve_experiments_path(config)
    if csv_path.exists():
        experiments._check_experiment_header(csv_path)

    faulted = run_faulted_gold_job(config, poll_interval=poll_interval)
    spark_submit.verify_trino(config, faulted["gold_result"], job="gold")
    after_fault_counts = extract_gold_counts(faulted["gold_result"])

    rerun_started = time.perf_counter()
    rerun_result = spark_submit.cluster_submit(config, None, job="gold")
    rerun_wall_seconds = time.perf_counter() - rerun_started
    spark_submit.verify_trino(config, rerun_result, job="gold")
    after_rerun_counts = extract_gold_counts(rerun_result)

    check_idempotency(after_fault_counts, after_rerun_counts)

    evidence = {
        "experiment_id": EXPERIMENT_ID,
        "run_id": str(uuid.uuid4()),
        "recorded_at": utc_now(),
        "config": Path(config_path).as_posix(),
        "status": "success",
        "idempotent": True,
        "source_table": faulted["gold_result"]["source_table"],
        "driver_job": faulted["driver_job"],
        "rerun_driver_job": rerun_result.get("driver_job"),
        "killed_worker_pod": faulted["killed_worker_pod"],
        "replacement_worker_pod": faulted["replacement_worker_pod"],
        "active_execution_line": faulted.get("active_execution_line"),
        "fault_detected_line": faulted.get("fault_detected_line"),
        "detection_seconds": faulted["detection_seconds"],
        "worker_ready_seconds": faulted["worker_ready_seconds"],
        "recovery_seconds": faulted["recovery_seconds"],
        "total_wall_seconds": faulted["total_wall_seconds"],
        "rerun_wall_seconds": rerun_wall_seconds,
        "after_fault_counts": after_fault_counts,
        "after_rerun_counts": after_rerun_counts,
        "driver_log_excerpt": faulted.get("driver_log_excerpt", ""),
    }

    exp_result = build_fault_experiment_result(evidence)
    evidence_path = evidence_path_for_config(config)
    outcome = experiments.record_measurements(
        EXPERIMENT_ID,
        config,
        config_path,
        exp_result,
        run_id=evidence["run_id"],
        recorded_at=evidence["recorded_at"],
    )
    _write_json_atomic(evidence_path, evidence)
    outcome["evidence_path"] = evidence_path.as_posix()
    outcome["detection_seconds"] = evidence["detection_seconds"]
    outcome["worker_ready_seconds"] = evidence["worker_ready_seconds"]
    outcome["recovery_seconds"] = evidence["recovery_seconds"]
    outcome["total_wall_seconds"] = evidence["total_wall_seconds"]
    outcome["rerun_wall_seconds"] = evidence["rerun_wall_seconds"]
    outcome["driver_job"] = evidence["driver_job"]
    outcome["rerun_driver_job"] = evidence["rerun_driver_job"]
    outcome["killed_worker_pod"] = evidence["killed_worker_pod"]
    outcome["replacement_worker_pod"] = evidence["replacement_worker_pod"]
    outcome["idempotent"] = True
    return outcome


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", required=True, type=Path)
    args = parser.parse_args(argv)
    try:
        outcome = run_fault_experiment(args.config)
        print(
            f"Recorded {outcome['experiment_id']} run {outcome['run_id']} "
            f"(recovery={outcome['recovery_seconds']:.2f}s, {outcome['rows_written']} rows) "
            f"in {outcome['experiments_path']} (evidence={outcome['evidence_path']})"
        )
        return 0
    except (OSError, ValueError, RuntimeError, TimeoutError, KeyError) as error:
        print(f"make fault: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
