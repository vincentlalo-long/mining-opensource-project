"""Record reproducible experiment measurements in an append-only CSV."""

from __future__ import annotations

import argparse
import csv
import errno
import hashlib
import io
import math
import os
import re
import sys
import tempfile
import time
import uuid
from collections.abc import Callable, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta
from decimal import Decimal
from pathlib import Path

from gh_ecosystem.ingest import EXPERIMENT_COLUMNS, load_config, utc_now
from gh_ecosystem.partition_experiment import run_partition_experiment
from gh_ecosystem.scale_experiment import run_scale_experiment
from gh_ecosystem.spark_submit import host_path
from gh_ecosystem.worker_experiment import run_worker_experiment


EXPERIMENT_ID_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$", re.ASCII)
WINDOWS_LOCK_RETRY_SECONDS = 0.02


@dataclass(frozen=True)
class Measurement:
    metric: str
    value: int | float | Decimal
    unit: str
    source_file: str | None = None


@dataclass(frozen=True)
class ExperimentResult:
    source_file: str
    measurements: Sequence[Measurement]
    summary: str = ""
    run_id: str | None = None
    recorded_at: str | None = None


@dataclass(frozen=True)
class ExperimentSpec:
    experiment_id: str
    description: str
    runner: Callable[[dict, Path], ExperimentResult]


def _require_text(value, *, field):
    if not isinstance(value, str):
        raise ValueError(f"{field} must be a string, got {type(value).__name__}")
    if not value or value != value.strip() or "\r" in value or "\n" in value:
        raise ValueError(f"{field} must be non-empty single-line text without surrounding whitespace")
    return value


def validate_experiment_id(experiment_id):
    if not isinstance(experiment_id, str) or not EXPERIMENT_ID_PATTERN.fullmatch(experiment_id):
        raise ValueError(f"Invalid experiment id: {experiment_id!r}")
    return experiment_id


def validate_numeric_value(value, *, metric):
    if isinstance(value, bool):
        raise ValueError(f"Metric {metric!r} requires a finite numeric value, got {value!r}")
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ValueError(f"Metric {metric!r} requires a finite numeric value, got {value!r}")
        return value
    if isinstance(value, Decimal):
        if not value.is_finite():
            raise ValueError(f"Metric {metric!r} requires a finite numeric value, got {value!r}")
        return value
    raise ValueError(f"Metric {metric!r} requires a finite numeric value, got {value!r}")


def resolve_experiments_path(config):
    inspection = config.get("inspection") if isinstance(config, dict) else None
    if not isinstance(inspection, dict):
        raise ValueError("Config is missing the inspection section")
    raw = inspection.get("experiments_path")
    _require_text(raw, field="inspection.experiments_path")
    return Path(host_path(raw))


def build_rows(
    experiment_id,
    *,
    run_id,
    recorded_at,
    config_label,
    source_file,
    measurements,
):
    validate_experiment_id(experiment_id)
    _require_text(run_id, field="run_id")
    _require_text(config_label, field="config")
    _require_text(source_file, field="source_file")
    _require_text(recorded_at, field="recorded_at")
    try:
        parsed_at = datetime.fromisoformat(recorded_at.replace("Z", "+00:00"))
    except ValueError as error:
        raise ValueError(f"recorded_at must be an ISO-8601 UTC timestamp: {recorded_at!r}") from error
    if parsed_at.tzinfo is None or parsed_at.utcoffset() != timedelta(0):
        raise ValueError(f"recorded_at must be an ISO-8601 UTC timestamp: {recorded_at!r}")

    if isinstance(measurements, (str, bytes)) or not isinstance(measurements, Sequence):
        raise ValueError("measurements must be a non-empty sequence of Measurement")
    if not measurements:
        raise ValueError("measurements must not be empty")

    rows = []
    for measurement in measurements:
        if not isinstance(measurement, Measurement):
            raise ValueError(f"Expected Measurement, got {type(measurement).__name__}")
        metric = _require_text(measurement.metric, field="metric")
        unit = _require_text(measurement.unit, field="unit")
        row_source = source_file if measurement.source_file is None else measurement.source_file
        _require_text(row_source, field="source_file")
        value = validate_numeric_value(measurement.value, metric=metric)
        rows.append(dict(zip(EXPERIMENT_COLUMNS, (
            experiment_id, run_id, recorded_at, config_label, row_source, metric, value, unit,
        ))))
    return rows


def _lock_file_path(csv_path):
    digest = hashlib.sha256(str(csv_path.resolve()).encode("utf-8")).hexdigest()[:16]
    return Path(tempfile.gettempdir()) / f"gh-ecosystem-experiments-{digest}.lock"


def _open_lock_stream(lock_path):
    flags = os.O_RDWR | os.O_CREAT
    if hasattr(os, "O_NOFOLLOW"):
        flags |= os.O_NOFOLLOW
    return os.fdopen(os.open(lock_path, flags, 0o600), "a+b")


def _retry_nonblocking_lock(locking, fd, *, mode, sleep=time.sleep, max_attempts=None):
    attempts = 0
    while True:
        try:
            locking(fd, mode, 1)
            return
        except OSError as error:
            if error.errno not in (errno.EACCES, errno.EDEADLK):
                raise
            attempts += 1
            if max_attempts is not None and attempts >= max_attempts:
                raise
            sleep(WINDOWS_LOCK_RETRY_SECONDS)


@contextmanager
def _experiments_lock(csv_path):
    lock_path = _lock_file_path(csv_path)
    with _open_lock_stream(lock_path) as stream:
        if os.name == "nt":
            import msvcrt

            stream.seek(0)
            _retry_nonblocking_lock(msvcrt.locking, stream.fileno(), mode=msvcrt.LK_NBLCK)
        else:
            import fcntl

            fcntl.flock(stream.fileno(), fcntl.LOCK_EX)
        try:
            yield
        finally:
            if os.name == "nt":
                import msvcrt

                stream.seek(0)
                msvcrt.locking(stream.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                import fcntl

                fcntl.flock(stream.fileno(), fcntl.LOCK_UN)


def _serialize_rows(rows, *, include_header=False):
    buffer = io.StringIO()
    writer = csv.DictWriter(buffer, fieldnames=EXPERIMENT_COLUMNS, lineterminator="\n")
    if include_header:
        writer.writeheader()
    writer.writerows(rows)
    return buffer.getvalue()


def _check_experiment_header(csv_path):
    with Path(csv_path).open(newline="", encoding="utf-8") as stream:
        header = next(csv.reader(stream), None)
    if header != EXPERIMENT_COLUMNS:
        raise ValueError(f"Unexpected CSV header: {csv_path}")


def append_experiment_rows(csv_path, rows):
    csv_path = Path(csv_path)
    if isinstance(rows, (str, bytes)) or not isinstance(rows, Sequence) or not rows:
        raise ValueError("rows must be a non-empty sequence of experiment row dicts")
    for row in rows:
        if not isinstance(row, dict) or set(row) != set(EXPERIMENT_COLUMNS):
            raise ValueError("Every row must contain exactly the experiment columns")

    payload = _serialize_rows(rows)

    with _experiments_lock(csv_path):
        if csv_path.exists():
            _check_experiment_header(csv_path)
            needs_newline = False
            if csv_path.stat().st_size > 0:
                with csv_path.open("rb") as probe:
                    probe.seek(-1, os.SEEK_END)
                    needs_newline = probe.read(1) != b"\n"
            with csv_path.open("a", newline="", encoding="utf-8") as stream:
                stream.write(("\n" if needs_newline else "") + payload)
                stream.flush()
            return

        csv_path.parent.mkdir(parents=True, exist_ok=True)
        temporary = None
        try:
            with tempfile.NamedTemporaryFile(
                mode="w", encoding="utf-8", newline="", dir=csv_path.parent, delete=False
            ) as stream:
                temporary = Path(stream.name)
                stream.write(_serialize_rows(rows, include_header=True))
                stream.flush()
            os.replace(temporary, csv_path)
        finally:
            if temporary is not None:
                temporary.unlink(missing_ok=True)


def record_measurements(experiment_id, config, config_path, result, *, run_id=None, recorded_at=None):
    """Validate and append one result; callers running long benchmarks should check the header first."""
    if not isinstance(result, ExperimentResult):
        raise ValueError(f"Expected ExperimentResult, got {type(result).__name__}")
    csv_path = resolve_experiments_path(config)
    effective_run_id = run_id if run_id is not None else str(uuid.uuid4())
    effective_recorded_at = recorded_at if recorded_at is not None else utc_now()
    config_label = Path(config_path).as_posix()
    rows = build_rows(
        experiment_id,
        run_id=effective_run_id,
        recorded_at=effective_recorded_at,
        config_label=config_label,
        source_file=result.source_file,
        measurements=result.measurements,
    )
    append_experiment_rows(csv_path, rows)
    return {
        "experiment_id": experiment_id,
        "run_id": effective_run_id,
        "recorded_at": effective_recorded_at,
        "config": config_label,
        "experiments_path": csv_path.as_posix(),
        "rows_written": len(rows),
        "summary": result.summary,
    }


def run_noop_experiment(config, config_path):
    """Real network-free no-op measurement used to verify the experiment harness."""
    started = time.perf_counter()
    elapsed = time.perf_counter() - started
    return ExperimentResult(
        source_file="harness:noop",
        measurements=(
            Measurement(metric="noop.wall_seconds", value=elapsed, unit="seconds"),
            Measurement(metric="noop.status", value=1, unit="boolean"),
        ),
        summary="no-op harness check",
    )


def run_storage_scan_experiment(config, config_path):
    """Run EXP-001: Raw JSON vs Parquet/Iceberg storage, scan, and query benchmark."""
    from gh_ecosystem.bench_storage_scan import run_storage_scan_benchmark

    payload = run_storage_scan_benchmark(config, config_path)
    if isinstance(payload, ExperimentResult):
        return payload
    return ExperimentResult(
        source_file=payload["source_file"],
        measurements=tuple(
            Measurement(
                metric=m["metric"],
                value=m["value"],
                unit=m["unit"],
                source_file=m.get("source_file"),
            )
            for m in payload["measurements"]
        ),
        summary=payload.get("summary", ""),
    )


EXPERIMENTS = {
    "EXP-025": ExperimentSpec(
        experiment_id="EXP-025",
        description="Pinned analytical aggregation under an explicitly selected worker profile",
        runner=run_worker_experiment,
    ),
    "EXP-001": ExperimentSpec(
        experiment_id="EXP-001",
        description="Raw JSON vs Parquet/Iceberg storage, scan and analytical query benchmark",
        runner=run_storage_scan_experiment,
    ),
    "EXP-002": ExperimentSpec(
        experiment_id="EXP-002",
        description="Real no-op harness verification",
        runner=run_noop_experiment,
    ),
    "EXP-022": ExperimentSpec(
        experiment_id="EXP-022",
        description="Partition layout A/B (day vs day+event_type) and Iceberg compaction benchmark (#22)",
        runner=run_partition_experiment,
    ),
    "EXP-023": ExperimentSpec(
        experiment_id="EXP-023",
        description="Multi-scale (10M -> 50M -> 100M+ events) Spark benchmark and execution-plan analysis (#23)",
        runner=run_scale_experiment,
    ),
}


def run_experiment(experiment_id, config_path, *, registry=None):
    validate_experiment_id(experiment_id)
    specs = EXPERIMENTS if registry is None else registry
    if experiment_id not in specs:
        registered = ", ".join(sorted(specs)) or "(none)"
        raise ValueError(f"Unknown experiment {experiment_id!r}; registered experiments: {registered}")

    spec = specs[experiment_id]
    if not isinstance(spec, ExperimentSpec):
        raise ValueError(
            f"Experiment {experiment_id!r} registry entry must be an ExperimentSpec, got {type(spec).__name__}"
        )

    config = load_config(config_path)
    csv_path = resolve_experiments_path(config)
    if csv_path.exists():
        _check_experiment_header(csv_path)

    result = spec.runner(config, Path(config_path))
    if not isinstance(result, ExperimentResult):
        raise ValueError(f"Experiment {experiment_id!r} returned {type(result).__name__}, expected ExperimentResult")
    return record_measurements(
        experiment_id,
        config,
        config_path,
        result,
        run_id=result.run_id,
        recorded_at=result.recorded_at,
    )


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--id", dest="experiment_id", required=True)
    parser.add_argument("--config", required=True, type=Path)
    args = parser.parse_args(argv)
    try:
        outcome = run_experiment(args.experiment_id, args.config)
        print(
            f"Recorded {outcome['experiment_id']} run {outcome['run_id']} "
            f"({outcome['rows_written']} rows) in {outcome['experiments_path']}"
        )
        return 0
    except (OSError, ValueError, RuntimeError, KeyError, TypeError) as error:
        print(f"make exp: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    # Prevent double-import class identity mismatches when run via `python -m gh_ecosystem.experiments`.
    if hasattr(sys.modules.get(__name__), "ExperimentResult"):
        sys.modules["gh_ecosystem.experiments"] = sys.modules[__name__]
    raise SystemExit(main())
