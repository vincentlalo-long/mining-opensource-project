"""Issue #22 (EXP-022): Partition layout A/B (day vs day+event_type) and Iceberg compaction benchmark."""

import argparse
import json
import statistics
import time
import uuid
from collections import defaultdict
from datetime import date, timedelta
from pathlib import Path

from gh_ecosystem.bronze import bronze_schema, resolve_path
from gh_ecosystem.ingest import load_config, utc_now
from gh_ecosystem.silver.driver import _location_clause
from gh_ecosystem.spark_runtime import create_spark, sql_identifier


EXPERIMENT_ID = "EXP-022"
EXPERIMENTS_NAMESPACE = "experiments"
SMALL_FILE_THRESHOLD_BYTES = 1024 * 1024  # 1 MiB
TARGET_FILE_SIZE_BYTES = 128 * 1024 * 1024  # 128 MiB
DEFAULT_TIMED_RUNS = 3

LAYOUT_STATES = (
    "day_raw",
    "day_compacted",
    "day_type_raw",
    "day_type_compacted",
)
QUERY_NAMES = (
    "q_day_all",
    "q_day_selective_type",
    "q_day_dominant_type",
)


def _qualified_table(catalog_name, namespace, entity):
    return ".".join(sql_identifier(part) for part in (catalog_name, namespace, entity))


def summarize_layout_files(files, *, small_file_threshold_bytes=SMALL_FILE_THRESHOLD_BYTES):
    """Pure-Python summary of Iceberg data files and partition size skew."""
    if not files:
        raise ValueError("Cannot summarize an empty data file list")

    sizes = []
    partition_bytes = defaultdict(int)
    partition_files = defaultdict(int)
    partition_records = defaultdict(int)
    total_records = 0

    for entry in files:
        size = int(entry["file_size_in_bytes"])
        records = int(entry.get("record_count", 0))
        if size < 0 or records < 0:
            raise ValueError(f"Negative file size or record count: {entry!r}")
        key = str(entry["partition_key"])
        sizes.append(size)
        partition_bytes[key] += size
        partition_files[key] += 1
        partition_records[key] += records
        total_records += records

    file_count = len(sizes)
    total_bytes = sum(sizes)
    avg_file_bytes = total_bytes / file_count
    min_file_bytes = min(sizes)
    max_file_bytes = max(sizes)
    small_file_count = sum(1 for size in sizes if size < small_file_threshold_bytes)
    small_file_ratio = small_file_count / file_count

    partition_count = len(partition_bytes)
    avg_partition_bytes = total_bytes / partition_count if partition_count else 0.0
    max_partition_bytes = max(partition_bytes.values())
    min_partition_bytes = min(partition_bytes.values())
    partition_skew_ratio = (
        max_partition_bytes / avg_partition_bytes if avg_partition_bytes > 0 else 1.0
    )
    max_partition_share = max_partition_bytes / total_bytes if total_bytes > 0 else 0.0

    partitions_ranked = sorted(
        (
            {
                "partition": key,
                "file_count": partition_files[key],
                "total_bytes": partition_bytes[key],
                "record_count": partition_records[key],
            }
            for key in partition_bytes
        ),
        key=lambda item: (-item["total_bytes"], item["partition"]),
    )

    return {
        "partition_count": partition_count,
        "file_count": file_count,
        "total_records": total_records,
        "total_bytes": total_bytes,
        "avg_file_bytes": avg_file_bytes,
        "min_file_bytes": min_file_bytes,
        "max_file_bytes": max_file_bytes,
        "small_file_threshold_bytes": small_file_threshold_bytes,
        "small_file_count": small_file_count,
        "small_file_ratio": small_file_ratio,
        "min_partition_bytes": min_partition_bytes,
        "max_partition_bytes": max_partition_bytes,
        "partition_skew_ratio": partition_skew_ratio,
        "max_partition_share": max_partition_share,
        "largest_partitions": partitions_ranked[:5],
        "smallest_partitions": list(reversed(partitions_ranked[-5:])),
    }


def choose_query_targets(day_type_counts):
    """Deterministically choose target day, dominant event type and selective event type."""
    if not day_type_counts:
        raise ValueError("Cannot choose query targets from empty silver.events counts")

    by_day = defaultdict(dict)
    for row in day_type_counts:
        event_date = str(row["event_date"])
        event_type = str(row["event_type"])
        count = int(row["event_count"])
        if count <= 0:
            continue
        by_day[event_date][event_type] = by_day[event_date].get(event_type, 0) + count

    if not by_day:
        raise ValueError("No positive event counts available to select query targets")

    # Pick the UTC day with the most events (tie-break earliest date).
    target_day = sorted(
        by_day.keys(),
        key=lambda day: (-sum(by_day[day].values()), day),
    )[0]
    day_counts = by_day[target_day]

    if "PushEvent" in day_counts:
        dominant_type = "PushEvent"
    else:
        dominant_type = sorted(day_counts.items(), key=lambda item: (-item[1], item[0]))[0][0]

    if "ForkEvent" in day_counts and "ForkEvent" != dominant_type:
        selective_type = "ForkEvent"
    else:
        candidates = [(etype, cnt) for etype, cnt in day_counts.items() if etype != dominant_type]
        if candidates:
            selective_type = sorted(candidates, key=lambda item: (item[1], item[0]))[0][0]
        else:
            selective_type = dominant_type

    return {
        "target_day": target_day,
        "target_day_events": sum(day_counts.values()),
        "dominant_event_type": dominant_type,
        "dominant_event_count": day_counts[dominant_type],
        "selective_event_type": selective_type,
        "selective_event_count": day_counts[selective_type],
    }


def _partition_key_label(partition_row, layout):
    if partition_row is None:
        return "unpartitioned"
    data = partition_row.asDict(recursive=False) if hasattr(partition_row, "asDict") else dict(partition_row)
    day_val = data.get("created_at_day")
    day_str = day_val.isoformat() if isinstance(day_val, date) else str(day_val)
    if layout == "day":
        return f"day={day_str}"
    return f"day={day_str}/event_type={data.get('event_type')}"


def _collect_table_files(spark, table, layout):
    rows = spark.table(table + ".files").select(
        "file_path", "file_size_in_bytes", "record_count", "partition"
    ).collect()
    entries = []
    for row in rows:
        part = row["partition"].asDict(recursive=False) if row["partition"] is not None else {}
        day_val = part.get("created_at_day")
        day_str = day_val.isoformat() if isinstance(day_val, date) else str(day_val)
        entries.append({
            "file_path": row["file_path"],
            "file_size_in_bytes": int(row["file_size_in_bytes"]),
            "record_count": int(row["record_count"]),
            "partition_day": day_str,
            "partition_event_type": part.get("event_type"),
            "partition_key": _partition_key_label(part, layout),
        })
    return entries


def _partition_pruned_file_totals(file_entries, *, layout, target_day, event_type=None):
    matched = []
    for entry in file_entries:
        if entry["partition_day"] != target_day:
            continue
        if layout == "day_type" and event_type is not None and entry["partition_event_type"] != event_type:
            continue
        matched.append(entry)
    return len(matched), sum(entry["file_size_in_bytes"] for entry in matched)


def _extract_spark_scan_metrics(df):
    """Inspect executed Spark physical plan (unwrapping AQE stages) for BatchScan metrics & excerpt."""
    jexec = df._jdf.queryExecution()
    executed = jexec.executedPlan()
    root_plan = executed.finalPhysicalPlan() if "AdaptiveSparkPlan" in str(executed.nodeName()) else executed
    plan_text = str(root_plan.toString())

    metrics = {}
    batch_scan_lines = []
    visited = set()
    stack = [root_plan]
    while stack:
        node = stack.pop()
        node_id = str(node.hashCode())
        if node_id in visited:
            continue
        visited.add(node_id)
        name = str(node.nodeName())
        if "BatchScan" in name:
            batch_scan_lines.append(str(node.simpleString(200)))
            jmetrics = node.metrics()
            iterator = jmetrics.iterator()
            while iterator.hasNext():
                pair = iterator.next()
                key = str(pair._1())
                val = int(pair._2().value())
                metrics[key] = metrics.get(key, 0) + val
        if "QueryStage" in name:
            stack.append(node.plan())
        children = node.children()
        size = children.size()
        for idx in range(size):
            stack.append(children.apply(idx))

    if batch_scan_lines:
        excerpt = "\n".join(batch_scan_lines) + "\n---\n" + plan_text[:1200]
    else:
        excerpt = plan_text[:1500]
    return excerpt, metrics


def _build_query_df(spark, table, query_name, targets):
    from pyspark.sql import functions as F

    day_start = targets["target_day"] + " 00:00:00"
    next_day = (date.fromisoformat(targets["target_day"]) + timedelta(days=1)).isoformat() + " 00:00:00"
    base = spark.table(table).where(
        (F.col("created_at") >= F.lit(day_start).cast("timestamp"))
        & (F.col("created_at") < F.lit(next_day).cast("timestamp"))
    )

    if query_name == "q_day_all":
        return (
            base.groupBy("event_type")
            .agg(
                F.count(F.lit(1)).cast("bigint").alias("event_count"),
                F.countDistinct("repo_id").cast("bigint").alias("active_repos"),
            )
            .orderBy("event_type")
        )
    if query_name == "q_day_selective_type":
        return (
            base.where(F.col("event_type") == F.lit(targets["selective_event_type"]))
            .groupBy("repo_id")
            .agg(
                F.count(F.lit(1)).cast("bigint").alias("event_count"),
                F.countDistinct("actor_id").cast("bigint").alias("unique_contributors"),
            )
            .orderBy(F.desc("event_count"), F.asc("repo_id"))
            .limit(50)
        )
    if query_name == "q_day_dominant_type":
        return (
            base.where(F.col("event_type") == F.lit(targets["dominant_event_type"]))
            .groupBy("repo_id")
            .agg(
                F.count(F.lit(1)).cast("bigint").alias("event_count"),
                F.countDistinct("actor_id").cast("bigint").alias("unique_contributors"),
            )
            .orderBy(F.desc("event_count"), F.asc("repo_id"))
            .limit(50)
        )
    raise ValueError(f"Unsupported query name: {query_name!r}")


def _benchmark_queries(spark, table, layout, file_entries, targets, *, timed_runs=DEFAULT_TIMED_RUNS):
    if timed_runs < 1:
        raise ValueError("timed_runs must be >= 1")

    query_filters = {
        "q_day_all": None,
        "q_day_selective_type": targets["selective_event_type"],
        "q_day_dominant_type": targets["dominant_event_type"],
    }
    results = {}

    for query_name in QUERY_NAMES:
        event_type_filter = query_filters[query_name]
        # Warmup pass avoids counting one-time classloading / codegen overhead.
        warmup_df = _build_query_df(spark, table, query_name, targets)
        warmup_rows = warmup_df.collect()

        latencies = []
        last_rows = warmup_rows
        last_df = warmup_df
        for _ in range(timed_runs):
            df = _build_query_df(spark, table, query_name, targets)
            started = time.perf_counter()
            rows = df.collect()
            latencies.append(time.perf_counter() - started)
            last_rows = rows
            last_df = df

        plan_text, spark_metrics = _extract_spark_scan_metrics(last_df)
        part_files, part_bytes = _partition_pruned_file_totals(
            file_entries,
            layout=layout,
            target_day=targets["target_day"],
            event_type=event_type_filter,
        )
        # Prefer Iceberg BatchScanExec actual counters when reported, otherwise Iceberg manifest pruning.
        files_scanned = spark_metrics.get("resultDataFiles", part_files)
        scan_bytes = spark_metrics.get(
            "totalDataFileSize",
            spark_metrics.get("totalDataFileSizeInBytes", part_bytes),
        )
        skipped_files = spark_metrics.get("skippedDataFiles", max(len(file_entries) - files_scanned, 0))

        matched_events = sum(int(row["event_count"]) for row in last_rows)
        results[query_name] = {
            "files_scanned": int(files_scanned),
            "skipped_files": int(skipped_files),
            "scan_bytes": int(scan_bytes),
            "partition_matched_files": int(part_files),
            "partition_matched_bytes": int(part_bytes),
            "rows_returned": len(last_rows),
            "top_result_events": int(matched_events),
            "latency_seconds": float(statistics.median(latencies)),
            "min_latency_seconds": float(min(latencies)),
            "max_latency_seconds": float(max(latencies)),
            "all_latencies_seconds": [float(x) for x in latencies],
            "spark_scan_metrics": spark_metrics,
            "plan_excerpt": plan_text[:1500],
        }
    return results


def _recreate_layout_table(spark, config, schema, entity, partition_clause):
    catalog = sql_identifier(config["iceberg"]["catalog_name"])
    namespace = f"{catalog}.{sql_identifier(EXPERIMENTS_NAMESPACE)}"
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {namespace}")
    table = f"{namespace}.{sql_identifier(entity)}"
    columns = ", ".join(
        f"{sql_identifier(field.name)} {field.dataType.simpleString()}" + ("" if field.nullable else " NOT NULL")
        for field in schema
    )
    spark.sql(f"DROP TABLE IF EXISTS {table} PURGE")
    spark.sql(
        f"CREATE TABLE {table} ({columns}) USING iceberg "
        f"PARTITIONED BY ({partition_clause})"
        f"{_location_clause(config, 'silver', entity)} "
        "TBLPROPERTIES ("
        "'format-version'='2', "
        "'write.format.default'='parquet', "
        "'write.distribution-mode'='none'"
        ")"
    )
    return table


def _compact_table(spark, catalog_name, entity, *, target_file_size_bytes=TARGET_FILE_SIZE_BYTES):
    catalog = sql_identifier(catalog_name)
    started = time.perf_counter()
    row = spark.sql(
        f"CALL {catalog}.system.rewrite_data_files("
        f"table => '{EXPERIMENTS_NAMESPACE}.{entity}', "
        "strategy => 'binpack', "
        f"options => map('min-input-files', '2', 'target-file-size-bytes', '{int(target_file_size_bytes)}')"
        ")"
    ).first()
    elapsed = time.perf_counter() - started
    data = row.asDict(recursive=False) if row is not None else {}
    return {
        "compaction_seconds": float(elapsed),
        "target_file_size_bytes": int(target_file_size_bytes),
        "rewritten_data_files_count": int(data.get("rewritten_data_files_count", 0)),
        "added_data_files_count": int(data.get("added_data_files_count", 0)),
        "rewritten_bytes_count": int(data.get("rewritten_bytes_count", 0)),
    }


def run_partition_benchmark(config_path, *, spark=None, timed_runs=DEFAULT_TIMED_RUNS):
    """Build day vs (day, event_type) Iceberg layouts, compact both, and benchmark pruning/skew."""
    from pyspark import StorageLevel
    from pyspark.sql import functions as F

    config = load_config(config_path)
    contract = load_config(resolve_path(config["inspection"]["contract_path"]))
    schema = bronze_schema(contract)
    catalog_name = config["iceberg"]["catalog_name"]
    silver_table = _qualified_table(catalog_name, "silver", "events")
    write_tasks = max(int(config["spark"]["shuffle_partitions"]), 4)

    owns_session = spark is None
    spark = create_spark(config, app_name="gh-exp-022") if owns_session else spark
    source_df = None

    try:
        source_df = spark.table(silver_table).persist(StorageLevel.DISK_ONLY)
        day_type_rows = [
            {
                "event_date": str(r["event_date"]),
                "event_type": str(r["event_type"]),
                "event_count": int(r["event_count"]),
            }
            for r in (
                source_df.select(F.to_date("created_at").alias("event_date"), F.col("event_type"))
                .groupBy("event_date", "event_type")
                .agg(F.count(F.lit(1)).cast("bigint").alias("event_count"))
                .collect()
            )
        ]
        if not day_type_rows:
            raise ValueError(f"No rows found in {silver_table.replace('`', '')}")

        total_events = sum(row["event_count"] for row in day_type_rows)
        distinct_days = sorted({row["event_date"] for row in day_type_rows})
        distinct_types = sorted({row["event_type"] for row in day_type_rows})
        targets = choose_query_targets(day_type_rows)

        layout_specs = (
            ("day", "exp_022_day", "days(created_at)"),
            ("day_type", "exp_022_day_type", "days(created_at), event_type"),
        )
        states = {}
        builds = {}
        compactions = {}
        tables = {}

        for layout, entity, partition_clause in layout_specs:
            table = _recreate_layout_table(spark, config, schema, entity, partition_clause)
            tables[layout] = table.replace("`", "")

            build_started = time.perf_counter()
            source_df.repartition(write_tasks).writeTo(table).overwrite(F.lit(True))
            build_seconds = time.perf_counter() - build_started
            spark.catalog.refreshTable(table)

            raw_count = spark.table(table).count()
            if raw_count != total_events:
                raise ValueError(
                    f"Layout {layout!r} row count mismatch before compaction: expected={total_events}, actual={raw_count}"
                )
            builds[layout] = {
                "table": table.replace("`", ""),
                "partition_spec": partition_clause,
                "write_tasks": write_tasks,
                "build_seconds": float(build_seconds),
            }

            raw_files = _collect_table_files(spark, table, layout)
            raw_summary = summarize_layout_files(raw_files)
            raw_queries = _benchmark_queries(
                spark, table, layout, raw_files, targets, timed_runs=timed_runs
            )
            states[f"{layout}_raw"] = {
                "table": table.replace("`", ""),
                "layout": layout,
                "compacted": False,
                "files": raw_summary,
                "queries": raw_queries,
            }

            compaction = _compact_table(spark, catalog_name, entity)
            spark.catalog.refreshTable(table)
            compacted_count = spark.table(table).count()
            if compacted_count != total_events:
                raise ValueError(
                    f"Layout {layout!r} row count mismatch after compaction: "
                    f"expected={total_events}, actual={compacted_count}"
                )
            compactions[layout] = compaction

            compacted_files = _collect_table_files(spark, table, layout)
            compacted_summary = summarize_layout_files(compacted_files)
            compacted_queries = _benchmark_queries(
                spark, table, layout, compacted_files, targets, timed_runs=timed_runs
            )
            states[f"{layout}_compacted"] = {
                "table": table.replace("`", ""),
                "layout": layout,
                "compacted": True,
                "files": compacted_summary,
                "queries": compacted_queries,
            }

        # Cross-check query results are identical across all 4 states.
        for query_name in QUERY_NAMES:
            observed_rows = {states[state]["queries"][query_name]["rows_returned"] for state in LAYOUT_STATES}
            observed_events = {states[state]["queries"][query_name]["top_result_events"] for state in LAYOUT_STATES}
            if len(observed_rows) != 1 or len(observed_events) != 1:
                raise ValueError(
                    f"Query {query_name!r} returned inconsistent results across layouts: "
                    f"rows={observed_rows}, events={observed_events}"
                )

        result = {
            "status": "success",
            "experiment_id": EXPERIMENT_ID,
            "run_id": str(uuid.uuid4()),
            "recorded_at": utc_now(),
            "source_table": silver_table.replace("`", ""),
            "scope": {
                "event_count": total_events,
                "day_count": len(distinct_days),
                "event_type_count": len(distinct_types),
                "min_date": distinct_days[0],
                "max_date": distinct_days[-1],
                "days": distinct_days,
                "write_tasks": write_tasks,
                "timed_runs": timed_runs,
                **targets,
            },
            "tables": tables,
            "builds": builds,
            "compactions": compactions,
            "states": states,
        }
        print("EXP_022_RESULT=" + json.dumps(result, ensure_ascii=False), flush=True)
        return result
    finally:
        if source_df is not None:
            source_df.unpersist()
        if owns_session:
            spark.stop()


def payload_to_experiment_result(payload):
    """Convert an EXP_022_RESULT JSON dict into validated experiments.ExperimentResult rows."""
    from gh_ecosystem.experiments import ExperimentResult, Measurement

    if payload.get("status") != "success":
        raise ValueError("EXP-022 payload did not report status='success'")
    scope = payload["scope"]
    states = payload["states"]
    builds = payload["builds"]
    compactions = payload["compactions"]

    for state in LAYOUT_STATES:
        if state not in states:
            raise ValueError(f"Missing layout state {state!r} in EXP-022 payload")
        if states[state]["files"]["total_records"] != scope["event_count"]:
            raise ValueError(
                f"EXP-022 record count mismatch for {state}: "
                f"scope={scope['event_count']}, files={states[state]['files']['total_records']}"
            )

    source_scope = (
        f"{payload['source_table']} ({scope['min_date']}..{scope['max_date']}, "
        f"{scope['event_count']} events)"
    )

    measurements = [
        Measurement("exp022.scope.event_count", scope["event_count"], "events"),
        Measurement("exp022.scope.day_count", scope["day_count"], "days"),
        Measurement("exp022.scope.event_type_count", scope["event_type_count"], "types"),
        Measurement("exp022.day.build_seconds", builds["day"]["build_seconds"], "seconds"),
        Measurement("exp022.day_type.build_seconds", builds["day_type"]["build_seconds"], "seconds"),
        Measurement("exp022.day.compaction_seconds", compactions["day"]["compaction_seconds"], "seconds"),
        Measurement("exp022.day.compaction_rewritten_files", compactions["day"]["rewritten_data_files_count"], "files"),
        Measurement("exp022.day.compaction_added_files", compactions["day"]["added_data_files_count"], "files"),
        Measurement("exp022.day_type.compaction_seconds", compactions["day_type"]["compaction_seconds"], "seconds"),
        Measurement(
            "exp022.day_type.compaction_rewritten_files",
            compactions["day_type"]["rewritten_data_files_count"],
            "files",
        ),
        Measurement(
            "exp022.day_type.compaction_added_files",
            compactions["day_type"]["added_data_files_count"],
            "files",
        ),
    ]

    for state in LAYOUT_STATES:
        files = states[state]["files"]
        queries = states[state]["queries"]
        measurements.extend([
            Measurement(f"exp022.{state}.partition_count", files["partition_count"], "partitions"),
            Measurement(f"exp022.{state}.file_count", files["file_count"], "files"),
            Measurement(f"exp022.{state}.total_bytes", files["total_bytes"], "bytes"),
            Measurement(f"exp022.{state}.avg_file_bytes", files["avg_file_bytes"], "bytes"),
            Measurement(f"exp022.{state}.min_file_bytes", files["min_file_bytes"], "bytes"),
            Measurement(f"exp022.{state}.max_file_bytes", files["max_file_bytes"], "bytes"),
            Measurement(f"exp022.{state}.small_file_count", files["small_file_count"], "files"),
            Measurement(f"exp022.{state}.small_file_ratio", files["small_file_ratio"], "ratio"),
            Measurement(f"exp022.{state}.partition_skew_ratio", files["partition_skew_ratio"], "ratio"),
            Measurement(f"exp022.{state}.max_partition_share", files["max_partition_share"], "ratio"),
        ])
        for query_name in QUERY_NAMES:
            q = queries[query_name]
            measurements.extend([
                Measurement(f"exp022.{state}.{query_name}.files_scanned", q["files_scanned"], "files"),
                Measurement(f"exp022.{state}.{query_name}.scan_bytes", q["scan_bytes"], "bytes"),
                Measurement(f"exp022.{state}.{query_name}.latency_seconds", q["latency_seconds"], "seconds"),
            ])

    summary = (
        f"day_raw={states['day_raw']['files']['file_count']}f -> "
        f"day_compacted={states['day_compacted']['files']['file_count']}f; "
        f"day_type_raw={states['day_type_raw']['files']['file_count']}f -> "
        f"day_type_compacted={states['day_type_compacted']['files']['file_count']}f"
    )
    return ExperimentResult(
        source_file=source_scope,
        measurements=tuple(measurements),
        summary=summary,
        run_id=payload.get("run_id"),
        recorded_at=payload.get("recorded_at"),
    )


def evidence_path_for_config(config):
    """Derive the Issue #22 JSON evidence path alongside the configured experiments.csv."""
    from gh_ecosystem.experiments import resolve_experiments_path

    results_dir = resolve_experiments_path(config).parent
    filename = (
        "issue_22_partition_ab.json"
        if config["spark"]["master"].startswith("local")
        else "issue_22_partition_ab_cluster.json"
    )
    return results_dir / filename


def run_partition_experiment(config, config_path):
    """Experiment harness runner registered behind `make exp EXP=EXP-022`."""
    from gh_ecosystem import spark_submit

    if config["spark"]["master"].startswith("local"):
        env, names = spark_submit.local_environment(config)
        payload = spark_submit.docker_submit(config, config_path, None, env, names, job="exp-022")
    else:
        payload = spark_submit.cluster_submit(config, None, job="exp-022")

    payload["config"] = Path(config_path).as_posix()
    experiment_result = payload_to_experiment_result(payload)

    out_path = evidence_path_for_config(config)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(payload, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    return experiment_result


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", required=True, type=Path)
    parser.add_argument("--timed-runs", type=int, default=DEFAULT_TIMED_RUNS)
    args = parser.parse_args(argv)
    run_partition_benchmark(args.config, timed_runs=args.timed_runs)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
