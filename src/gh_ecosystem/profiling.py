"""Opt-in pipeline stage evidence with explicit limits on resource attribution."""

import hashlib
import json
import os
import sys
import tempfile
import time
import uuid
from contextvars import ContextVar
from pathlib import Path
from urllib.parse import urlsplit, urlunsplit

from gh_ecosystem.ingest import utc_now


# Context variables are per-context, not per-thread. Deferred parallel work must
# propagate them with contextvars.copy_context() or profiling silently no-ops.
ACTIVE_PROFILE = ContextVar("pipeline_profile", default=None)
STAGE_HOURS = ContextVar("pipeline_stage_hours", default=None)

# Result fields that identify what a stage produced without copying payloads or secrets.
OUTPUT_FIELDS = (
    "table", "table_count", "total_events", "snapshot_id", "driver_job",
    "trino_count", "trino_events_count", "trino_row_count",
    "bronze_records_read", "silver_events_written", "duplicates_removed",
    "conflicts_detected", "push_events_written", "typed_events",
    "gold_rows_written", "gold_events_aggregated", "trino_event_count",
    "tables", "mandatory_tables", "community_tables",
    "total_metric_rows", "total_event_count",
)


def _redact_url(value):
    """Drop credentials, query strings and fragments from a recorded source URL."""
    if not isinstance(value, str):
        return None
    try:
        parts = urlsplit(value)
        host = parts.hostname or ""
        if parts.port:
            host = f"{host}:{parts.port}"
        return urlunsplit((parts.scheme, host, parts.path, "", ""))
    except ValueError:
        return None


def _scope(hours):
    """Compactly describe one contiguous stage's hours for the results ledger."""
    if not hours:
        return ""
    return hours[0] if len(hours) == 1 else f"{hours[0]}..{hours[-1]}"


def measured(name, operation):
    profile = ACTIVE_PROFILE.get()
    if profile is None:
        return operation()
    started = time.perf_counter()
    record = {"name": name, "status": "failed", "hours": STAGE_HOURS.get() or profile.evidence["hours"]}
    try:
        result = operation()
    except Exception as error:
        record["error_type"] = type(error).__name__
        raise
    else:
        record["status"] = "success"
        if isinstance(result, dict):
            # Snapshot now: later verification mutates the nested result dicts.
            try:
                selected = json.loads(json.dumps({key: result[key] for key in OUTPUT_FIELDS if key in result}))
            except (TypeError, ValueError):
                record["output_digest"] = None
                record["output_digest_kind"] = "unavailable_non_json_result"
            else:
                record["output"] = selected
                record["output_digest"] = hashlib.sha256(
                    json.dumps(selected, sort_keys=True).encode()
                ).hexdigest()
                record["output_digest_kind"] = "result_metadata_sha256"
        return result
    finally:
        record["seconds"] = time.perf_counter() - started
        record["hours"] = list(record["hours"])
        profile.evidence["stages"].append(record)


class PipelineProfile:
    def __init__(self, config, config_path, hours):
        self.config = config
        self.enabled = False
        self.path = None
        section = config.get("profiling")
        if section is not None:
            if not isinstance(section, dict):
                raise ValueError("profiling must be a mapping")
            evidence_dir = section.get("evidence_dir")
            if evidence_dir not in (None, ""):
                if not isinstance(evidence_dir, str):
                    raise ValueError("profiling.evidence_dir must be a string")
                self.enabled = True
                self.evidence_dir = Path(evidence_dir)
        self.evidence = {
            "run_id": str(uuid.uuid4()), "recorded_at": utc_now(),
            "config": Path(config_path).as_posix(), "hours": list(hours), "status": "running", "stages": [],
            "inputs": [], "input_digest": None,
            "cache": {"reused": 0, "downloaded": 0},
            "settings": {key: config["spark"].get(key) for key in (
                "master", "executor_instances", "executor_cores", "executor_memory", "shuffle_partitions",
            )},
            "resources": {
                "executor_shuffle_bytes": None, "executor_spill_bytes": None,
                "executor_peak_rss_bytes": None,
                "startup_seconds": None, "compute_seconds": None,
                "unavailable_reason": "Submission wait includes startup and execution; executor event metrics require the AWS pilot.",
            },
            "optimizations": {
                "multi_day_bronze": "retain_daily_pending_aws_pilot",
                "parallel_ingestion": "retain_sequential_pending_aws_pilot",
            },
        }

    def __enter__(self):
        if self.enabled:
            self.evidence_dir.mkdir(parents=True, exist_ok=True)
            self.path = self.evidence_dir / (self.evidence["run_id"] + ".json")
        self.token = ACTIVE_PROFILE.set(self if self.enabled else None)
        return self

    def inputs(self, rows):
        self.evidence["inputs"] = [
            {**{key: row.get(key) for key in ("hour", "sha256", "compressed_bytes")},
             "source_url": _redact_url(row.get("source_url"))} for row in rows
        ]
        self.evidence["input_digest"] = hashlib.sha256(
            json.dumps(self.evidence["inputs"], sort_keys=True).encode()
        ).hexdigest()

    def cache(self, reused):
        self.evidence["cache"]["reused" if reused else "downloaded"] += 1

    def sample_resources(self, *, driver_heap_used_bytes, scratch_bytes):
        resources = self.evidence["resources"]
        for name, value in (("driver_heap_sample_peak_bytes", driver_heap_used_bytes),
                            ("scratch_sample_peak_bytes", scratch_bytes)):
            if type(value) is not int or value < 0:
                raise ValueError("Resource samples must be non-negative integer bytes")
            resources[name] = max(resources.get(name, 0), value)

    def __exit__(self, error_type, error, traceback):
        ACTIVE_PROFILE.reset(self.token)
        if not self.enabled:
            return
        try:
            failed = error_type is not None or any(s["status"] == "failed" for s in self.evidence["stages"])
            self.evidence["status"] = "failed" if failed else "success"
            self._publish()
        except Exception as publish_error:
            # Evidence is diagnostic: its publication must never change the pipeline result.
            print(f"profiling: evidence not published ({type(publish_error).__name__})",
                  file=sys.stderr, flush=True)

    def _publish(self):
        temporary = None
        try:
            with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=self.path.parent, delete=False) as out:
                temporary = Path(out.name)
                json.dump(self.evidence, out, indent=2)
                out.write("\n")
            os.replace(temporary, self.path)
            temporary = None
        finally:
            if temporary is not None:
                temporary.unlink(missing_ok=True)
        if not self.evidence["stages"]:
            return
        from gh_ecosystem.experiments import append_experiment_rows

        rows = [{
            "experiment_id": "AWS-005", "run_id": self.evidence["run_id"],
            "recorded_at": self.evidence["recorded_at"], "config": self.evidence["config"],
            "source_file": _scope(stage["hours"]),
            "metric": f"pipeline.{stage['name']}.{stage['status']}.seconds",
            "value": stage["seconds"], "unit": "seconds",
        } for stage in self.evidence["stages"]]
        append_experiment_rows(Path(self.config["inspection"]["experiments_path"]), rows)
