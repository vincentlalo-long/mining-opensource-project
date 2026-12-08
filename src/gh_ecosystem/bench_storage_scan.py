"""EXP-001: Raw JSON vs Parquet/Iceberg storage, scan, and analytical query benchmark."""

import argparse
import copy
import gzip
import json
import math
import os
import statistics
import time
from pathlib import Path

from gh_ecosystem.bronze import select_sources
from gh_ecosystem.ingest import load_config, parse_hour
from gh_ecosystem.spark_runtime import create_spark, sql_identifier
from gh_ecosystem.spark_submit import host_path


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


def _spark_source_path(path):
    """Preserve URI schemes (e.g. s3a://) for Spark while resolving local host paths."""
    if "://" in path:
        return path
    return str(Path(host_path(path)))


def _measure_local_gzip_bytes(local_path):
    if not local_path.is_file():
        raise FileNotFoundError(f"Raw archive not found for benchmark: {local_path}")
    return local_path.stat().st_size, _stream_uncompressed_bytes(local_path)


def _measure_hadoop_gzip_bytes(spark, uri_path):
    """Measure compressed and uncompressed byte sizes for an s3a:// (or Hadoop FS) gzip archive."""
    sc = spark.sparkContext
    jvm = sc._jvm
    conf = sc._jsc.hadoopConfiguration()
    uri = jvm.java.net.URI(uri_path)
    fs = jvm.org.apache.hadoop.fs.FileSystem.get(uri, conf)
    hpath = jvm.org.apache.hadoop.fs.Path(uri)
    if not fs.exists(hpath):
        raise FileNotFoundError(f"Raw archive not found on Hadoop FS: {uri_path}")
    compressed = int(fs.getFileStatus(hpath).getLen())
    uncompressed = 0
    buf = sc._gateway.new_array(jvm.byte, 1024 * 1024)
    raw_stream = fs.open(hpath)
    gzip_stream = None
    try:
        gzip_stream = jvm.java.util.zip.GZIPInputStream(raw_stream, 1024 * 1024)
        while True:
            read_bytes = gzip_stream.read(buf)
            if read_bytes == -1:
                break
            uncompressed += read_bytes
    finally:
        if gzip_stream is not None:
            gzip_stream.close()
        else:
            raw_stream.close()
    return compressed, uncompressed


def measure_raw_storage(sources, *, spark=None, config=None):
    """Return compressed and uncompressed raw JSON byte totals for the scoped hours."""
    compressed_bytes = 0
    uncompressed_bytes = 0
    local_raw_dir = None
    if config and isinstance(config.get("storage"), dict) and config["storage"].get("raw_dir"):
        local_raw_dir = Path(host_path(config["storage"]["raw_dir"]))

    for source in sources:
        source_path = source["path"]
        if "://" not in source_path:
            comp, uncomp = _measure_local_gzip_bytes(Path(host_path(source_path)))
        elif local_raw_dir is not None and (local_raw_dir / f"{source['hour']}.json.gz").is_file():
            comp, uncomp = _measure_local_gzip_bytes(local_raw_dir / f"{source['hour']}.json.gz")
        elif spark is not None:
            comp, uncomp = _measure_hadoop_gzip_bytes(spark, source_path)
        else:
            raise FileNotFoundError(
                f"Raw archive not found locally for {source_path} and no Spark session is available"
            )
        compressed_bytes += comp
        uncompressed_bytes += uncomp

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


def _validate_scope_parity(raw_event_count, iceberg_event_count, iceberg_record_count):
    """Ensure raw JSON and Iceberg/Parquet measurements cover the exact same event scope."""
    if raw_event_count != iceberg_event_count:
        raise ValueError(
            f"Scope parity mismatch between raw JSON and Iceberg: "
            f"raw_event_count={raw_event_count} != iceberg_event_count={iceberg_event_count}"
        )
    if iceberg_record_count != iceberg_event_count:
        raise ValueError(
            f"Iceberg file scope parity mismatch: touched Parquet files contain "
            f"record_count={iceberg_record_count} != scoped iceberg_event_count={iceberg_event_count}"
        )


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
    if (
        iceberg_storage["storage_bytes"] <= 0
        or iceberg_storage["file_count"] <= 0
        or raw_storage["compressed_bytes"] <= 0
        or raw_storage["uncompressed_bytes"] <= 0
    ):
        raise ValueError("Benchmark storage byte and file counts must be positive")
    _validate_scope_parity(raw_event_count, iceberg_event_count, iceberg_storage.get("record_count"))
    for name, value in (
        ("raw_full_scan_seconds", raw_full_scan_seconds),
        ("iceberg_full_scan_seconds", iceberg_full_scan_seconds),
        ("raw_projected_scan_seconds", raw_projected_scan_seconds),
        ("iceberg_projected_scan_seconds", iceberg_projected_scan_seconds),
        ("raw_query_cold_seconds", raw_query_cold_seconds),
        ("raw_query_warm_seconds", raw_query_warm_seconds),
        ("iceberg_query_cold_seconds", iceberg_query_cold_seconds),
        ("iceberg_query_warm_seconds", iceberg_query_warm_seconds),
    ):
        if not math.isfinite(value) or value <= 0:
            raise ValueError(f"{name} must be positive and finite, got {value}")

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


def _submit_spark_job(config, config_path):
    """Dispatch EXP-001 through spark_submit (local Docker or k3d cluster)."""
    from gh_ecosystem import spark_submit

    settings = _exp_settings(config)
    adapted = copy.deepcopy(config)
    experiments_cfg = adapted.get("experiments")
    if not isinstance(experiments_cfg, dict):
        experiments_cfg = {}
        adapted["experiments"] = experiments_cfg
    experiments_cfg["exp_001"] = settings

    if adapted["spark"]["master"].startswith("local"):
        env, names = spark_submit.local_environment(adapted)
        return spark_submit.docker_submit(adapted, config_path, None, env, names, job="exp-001")
    return spark_submit.cluster_submit(adapted, None, job="exp-001")


def run_storage_scan_benchmark(config, config_path, *, spark=None):
    """Run EXP-001 via spark_submit, or in-process when a SparkSession is explicitly injected."""
    if spark is None:
        return _submit_spark_job(config, config_path)
    return execute_storage_scan_benchmark(config, spark=spark)


def execute_storage_scan_benchmark(config, *, spark=None):
    """Execute EXP-001 inside Spark comparing Raw JSON vs Parquet/Iceberg storage, scan, and query latency."""
    from pyspark.sql import functions as F

    settings = _exp_settings(config)
    sources = resolve_scope_sources(
        config, from_hour=settings["from_hour"], to_hour=settings["to_hour"]
    )
    raw_paths = [_spark_source_path(s["path"]) for s in sources]
    source_files = [s["source_file"] for s in sources]

    catalog = sql_identifier(config["iceberg"]["catalog_name"])
    bronze_events_table = f"{catalog}.{sql_identifier('bronze')}.{sql_identifier('events')}"

    owns_spark = spark is None
    active_spark = create_spark(config, app_name="gh-exp-001-storage-scan") if owns_spark else spark
    try:
        raw_storage = measure_raw_storage(sources, spark=active_spark, config=config)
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
        _validate_scope_parity(raw_event_count, iceberg_event_count, iceberg_storage["record_count"])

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
    payload = execute_storage_scan_benchmark(config)
    encoded = json.dumps(payload)
    if args.output_json is not None:
        args.output_json.parent.mkdir(parents=True, exist_ok=True)
        args.output_json.write_text(encoded, encoding="utf-8")
    print("EXP001_RESULT=" + encoded, flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
