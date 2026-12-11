"""Issue #23 (EXP-023): Multi-scale (10M -> 50M -> 100M+ events) Spark benchmark and execution-plan analysis."""

from __future__ import annotations

import argparse
import json
import math
import statistics
import time
import urllib.request
import uuid
from datetime import date, timedelta
from pathlib import Path

from gh_ecosystem.ingest import load_config, utc_now
from gh_ecosystem.spark_runtime import create_spark, sql_identifier


EXPERIMENT_ID = "EXP-023"
DEFAULT_TARGET_SCALES = (
    ("scale_10m", 10_000_000),
    ("scale_50m", 50_000_000),
    ("scale_100m", 100_000_000),
)
PROPORTIONAL_SLICE_FRACTIONS = (
    ("slice_1", 0.25),
    ("slice_2", 0.60),
    ("slice_3", 1.00),
)


def _qualified_table(catalog_name: str, namespace: str, entity: str) -> str:
    return ".".join(sql_identifier(part) for part in (catalog_name, namespace, entity))


def resolve_source_table(config: dict) -> tuple[str, str]:
    """Return validated (namespace, entity) for EXP-023 source events table.

    Defaults to ``silver.events``; may be overridden via ``scale.source_table``
    (e.g. ``bronze.events``) without modifying code.
    """
    raw = str(config.get("scale", {}).get("source_table", "silver.events")).strip()
    parts = raw.split(".")
    if len(parts) != 2 or not all(parts):
        raise ValueError(f"Invalid scale.source_table {raw!r}; expected '<namespace>.<table>'")
    namespace, entity = parts
    sql_identifier(namespace)
    sql_identifier(entity)
    return namespace, entity


def select_scale_slices(
    day_counts: list[dict],
    *,
    target_scales: tuple[tuple[str, int], ...] = DEFAULT_TARGET_SCALES,
    require_full_scales: bool = False,
) -> tuple[str, list[dict]]:
    """Deterministically select progressive UTC-day prefixes for scale benchmarking.

    Returns ``(scale_mode, slices)`` where:
    - ``scale_mode == "target_scales"`` when ``silver.events`` meets at least the first
      configured target threshold (e.g., 10M / 50M / 100M+ events).
    - ``scale_mode == "proportional_smoke"`` when running on a smaller dataset (< first
      target threshold) and ``require_full_scales`` is False; never mislabels small slices
      as 10M/50M/100M.
    """
    if not day_counts:
        raise ValueError("Cannot select scale slices from empty silver.events daily counts")

    ordered = sorted(
        (
            {
                "event_date": str(row["event_date"]),
                "event_count": int(row["event_count"]),
            }
            for row in day_counts
            if int(row["event_count"]) > 0
        ),
        key=lambda item: item["event_date"],
    )
    if not ordered:
        raise ValueError("No positive daily event counts available in silver.events")

    total_events = sum(row["event_count"] for row in ordered)
    min_date = ordered[0]["event_date"]
    first_target = target_scales[0][1]

    if require_full_scales:
        highest_target = max(target for _, target in target_scales)
        if total_events < highest_target:
            raise ValueError(
                f"EXP-023 full-scale mode requires at least {highest_target} events in silver.events, "
                f"found {total_events} across {len(ordered)} day(s)"
            )

    def _prefix_for_target(target_events: int) -> dict:
        cumulative = 0
        end_date = ordered[0]["event_date"]
        days_used = 0
        for row in ordered:
            cumulative += row["event_count"]
            end_date = row["event_date"]
            days_used += 1
            if cumulative >= target_events:
                break
        return {
            "min_date": min_date,
            "max_date": end_date,
            "day_count": days_used,
            "expected_events": cumulative,
            "target_events": target_events,
        }

    if total_events >= first_target:
        slices = []
        seen_end_dates = set()
        for label, target in target_scales:
            if total_events < target:
                continue
            prefix = _prefix_for_target(target)
            if prefix["max_date"] in seen_end_dates:
                continue
            seen_end_dates.add(prefix["max_date"])
            slices.append({"label": label, **prefix})
        return "target_scales", slices

    # Smaller dev/test dataset: build deterministic non-empty prefixes without mislabeling as 10M+.
    slices = []
    seen_days = set()
    for label, fraction in PROPORTIONAL_SLICE_FRACTIONS:
        target = max(1, int(math.ceil(total_events * fraction)))
        prefix = _prefix_for_target(target)
        if prefix["day_count"] in seen_days:
            continue
        seen_days.add(prefix["day_count"])
        slices.append({"label": label, **prefix})
    return "proportional_smoke", slices


def summarize_task_durations(durations_ms: list[int | float]) -> dict[str, float | int]:
    """Compute p50, p95, max, mean and skew ratio (max / p50) from Spark task durations."""
    if not durations_ms:
        return {
            "task_count": 0,
            "p50_ms": 0.0,
            "p95_ms": 0.0,
            "max_ms": 0.0,
            "mean_ms": 0.0,
            "skew_ratio": 1.0,
        }
    clean = sorted(max(0.0, float(val)) for val in durations_ms)
    n = len(clean)
    p50 = float(statistics.median(clean))
    p95_idx = min(n - 1, max(0, int(math.ceil(0.95 * n)) - 1))
    p95 = float(clean[p95_idx])
    max_val = float(clean[-1])
    mean_val = float(sum(clean) / n)
    skew_ratio = max_val / p50 if p50 > 0.0 else 1.0
    return {
        "task_count": n,
        "p50_ms": p50,
        "p95_ms": p95,
        "max_ms": max_val,
        "mean_ms": mean_val,
        "skew_ratio": skew_ratio,
    }


def analyze_scaling_and_dominant_cost(scale_runs: list[dict]) -> dict:
    """Identify the dominant Spark cost and assess linear vs sublinear scaling across runs."""
    if not scale_runs:
        raise ValueError("scale_runs must not be empty")

    largest = scale_runs[-1]
    baseline = scale_runs[0]

    total_shuffle = int(largest["shuffle_read_bytes"]) + int(largest["shuffle_write_bytes"])
    total_spill = int(largest["memory_bytes_spilled"]) + int(largest["disk_bytes_spilled"])
    scan_bytes = int(largest["scan_bytes"])
    skew_ratio = float(largest["task_skew_ratio"])
    exchange_count = int(largest.get("plan_summary", {}).get("exchange_count", 0))

    if total_spill > 0 and total_spill >= max(total_shuffle, scan_bytes) * 0.25:
        dominant_cost = "spill"
        rationale = (
            f"Executor spill ({total_spill} bytes memory+disk) exceeds 25% of shuffle/scan volume; "
            "shuffle hash aggregation exceeded executor memory."
        )
    elif total_shuffle > 0 and (exchange_count >= 2 or total_shuffle >= scan_bytes * 0.25):
        dominant_cost = "shuffle"
        rationale = (
            f"Two-stage wide shuffle ({exchange_count} Exchange operators, "
            f"{largest['shuffle_write_bytes']} bytes written / {largest['shuffle_read_bytes']} bytes read) "
            "drives network/disk I/O and serialization across (event_date, repo_id, actor_id) -> (event_date, repo_id)."
        )
    elif skew_ratio >= 3.0:
        dominant_cost = "skew"
        rationale = (
            f"Task duration skew (max/p50={skew_ratio:.2f}x) shows straggler tasks on heavy repositories/bots "
            "dominating stage tail latency."
        )
    else:
        dominant_cost = "scan_and_agg"
        rationale = (
            f"Iceberg Parquet scan ({scan_bytes} bytes across {largest['files_scanned']} files) "
            "and in-memory HashAggregate dominate execution time."
        )

    baseline_tp = float(baseline["throughput_events_per_second"])
    largest_tp = float(largest["throughput_events_per_second"])
    scale_factor = float(largest["event_count"]) / max(1.0, float(baseline["event_count"]))
    wall_factor = float(largest["wall_seconds"]) / max(1e-9, float(baseline["wall_seconds"]))
    efficiency_ratio = largest_tp / baseline_tp if baseline_tp > 0 else 1.0

    if len(scale_runs) == 1:
        scaling_behavior = "single_scale"
    elif efficiency_ratio >= 0.85:
        scaling_behavior = "near_linear_or_superlinear_throughput"
    else:
        scaling_behavior = "sublinear_throughput"

    return {
        "dominant_cost": dominant_cost,
        "dominant_cost_rationale": rationale,
        "scaling_behavior": scaling_behavior,
        "baseline_label": baseline["label"],
        "largest_label": largest["label"],
        "event_scale_factor": scale_factor,
        "wall_time_factor": wall_factor,
        "throughput_efficiency_ratio": efficiency_ratio,
    }


def build_scale_query_df(source_df):
    """Representative expensive analytical query: daily repo activity + contributor HHI ranking.

    Requires two wide shuffles:
      1. (event_date, repo_id, actor_id) for per-contributor daily event counts
      2. (event_date, repo_id) for repo activity totals + top contributor share + HHI
    Followed by global top-50 ordering.
    """
    from pyspark.sql import functions as F

    actor_daily = (
        source_df.select(
            F.to_date("created_at").alias("event_date"),
            F.col("repo_id"),
            F.col("actor_id"),
            F.col("event_type"),
        )
        .groupBy("event_date", "repo_id", "actor_id")
        .agg(
            F.count(F.lit(1)).cast("double").alias("actor_events"),
            F.sum(F.when(F.col("event_type") == "PushEvent", F.lit(1)).otherwise(F.lit(0)))
            .cast("bigint")
            .alias("actor_pushes"),
            F.sum(F.when(F.col("event_type") == "PullRequestEvent", F.lit(1)).otherwise(F.lit(0)))
            .cast("bigint")
            .alias("actor_prs"),
        )
    )
    return (
        actor_daily.groupBy("event_date", "repo_id")
        .agg(
            F.sum("actor_events").cast("bigint").alias("event_count"),
            F.count(F.lit(1)).cast("bigint").alias("unique_contributors"),
            F.sum("actor_pushes").cast("bigint").alias("push_count"),
            F.sum("actor_prs").cast("bigint").alias("pull_request_count"),
            (F.max("actor_events") / F.sum("actor_events")).cast("double").alias("top_contributor_share"),
            (
                F.sum(F.col("actor_events") * F.col("actor_events"))
                / (F.sum("actor_events") * F.sum("actor_events"))
            )
            .cast("double")
            .alias("contributor_hhi"),
        )
        .orderBy(F.desc("event_count"), F.asc("event_date"), F.asc("repo_id"))
        .limit(50)
    )


def _fetch_spark_ui_json(spark, suffix: str):
    ui_url = spark.sparkContext.uiWebUrl
    app_id = spark.sparkContext.applicationId
    if not ui_url or not app_id:
        return None
    url = f"{ui_url.rstrip('/')}/api/v1/applications/{app_id}/{suffix.lstrip('/')}"
    try:
        with urllib.request.urlopen(url, timeout=10) as response:
            return json.loads(response.read().decode("utf-8"))
    except Exception:
        return None


def _collect_worker_info(spark) -> dict[str, int]:
    """Count active Spark worker executors and cores (non-driver on cluster, driver in local[*])."""
    executors = _fetch_spark_ui_json(spark, "executors")
    if isinstance(executors, list) and executors:
        active = [ex for ex in executors if ex.get("isActive", True)]
        non_driver = [ex for ex in active if str(ex.get("id")) != "driver"]
        if non_driver:
            return {
                "worker_count": len(non_driver),
                "total_cores": sum(int(ex.get("totalCores", 0)) for ex in non_driver),
                "cluster_executors": len(non_driver),
            }
        return {
            "worker_count": 1,
            "total_cores": sum(int(ex.get("totalCores", 0)) for ex in active) or spark.sparkContext.defaultParallelism,
            "cluster_executors": 0,
        }

    infos = list(spark._jsc.sc().statusTracker().getExecutorInfos())
    non_driver = [info for info in infos if str(info.executorId()) != "driver"]
    if non_driver:
        return {
            "worker_count": len(non_driver),
            "total_cores": sum(int(info.totalCores()) for info in non_driver),
            "cluster_executors": len(non_driver),
        }
    return {
        "worker_count": 1,
        "total_cores": int(spark.sparkContext.defaultParallelism),
        "cluster_executors": 0,
    }


def _current_max_stage_id(spark) -> int:
    stages = _fetch_spark_ui_json(spark, "stages")
    if not isinstance(stages, list) or not stages:
        return -1
    return max(int(stage.get("stageId", -1)) for stage in stages)


def _collect_stage_metrics_since(spark, prev_max_stage_id: int) -> dict:
    """Collect real Spark stage/task shuffle, spill and duration skew metrics from Spark UI REST API."""
    stages = _fetch_spark_ui_json(spark, "stages")
    if not isinstance(stages, list):
        return {"source": "unavailable"}

    relevant = [
        stage for stage in stages
        if int(stage.get("stageId", -1)) > prev_max_stage_id
        and str(stage.get("status", "")).upper() != "SKIPPED"
        and int(stage.get("numCompleteTasks", 0)) > 0
    ]
    if not relevant:
        return {"source": "empty"}

    shuffle_read_bytes = 0
    shuffle_write_bytes = 0
    memory_spilled = 0
    disk_spilled = 0
    input_bytes = 0
    input_records = 0
    executor_run_ms = 0
    task_durations_ms: list[float] = []
    stage_summaries = []

    for stage in sorted(relevant, key=lambda item: (int(item.get("stageId", 0)), int(item.get("attemptId", 0)))):
        stage_id = int(stage.get("stageId", 0))
        attempt_id = int(stage.get("attemptId", 0))
        s_read = int(stage.get("shuffleReadBytes", 0))
        s_write = int(stage.get("shuffleWriteBytes", 0))
        s_mem_spill = int(stage.get("memoryBytesSpilled", 0))
        s_disk_spill = int(stage.get("diskBytesSpilled", 0))
        s_in_bytes = int(stage.get("inputBytes", 0))
        s_in_recs = int(stage.get("inputRecords", 0))
        s_exec_ms = int(stage.get("executorRunTime", 0))

        shuffle_read_bytes += s_read
        shuffle_write_bytes += s_write
        memory_spilled += s_mem_spill
        disk_spilled += s_disk_spill
        input_bytes += s_in_bytes
        input_records += s_in_recs
        executor_run_ms += s_exec_ms

        detail = _fetch_spark_ui_json(spark, f"stages/{stage_id}/{attempt_id}")
        stage_task_ms: list[float] = []
        if isinstance(detail, dict) and isinstance(detail.get("tasks"), dict):
            for task in detail["tasks"].values():
                if not isinstance(task, dict):
                    continue
                dur = task.get("duration")
                if dur is None and isinstance(task.get("taskMetrics"), dict):
                    dur = task["taskMetrics"].get("executorRunTime")
                if isinstance(dur, (int, float)):
                    stage_task_ms.append(float(dur))
                    task_durations_ms.append(float(dur))

        stage_summaries.append({
            "stage_id": stage_id,
            "attempt_id": attempt_id,
            "num_tasks": int(stage.get("numCompleteTasks", 0)),
            "executor_run_time_ms": s_exec_ms,
            "input_bytes": s_in_bytes,
            "shuffle_read_bytes": s_read,
            "shuffle_write_bytes": s_write,
            "memory_bytes_spilled": s_mem_spill,
            "disk_bytes_spilled": s_disk_spill,
            "task_durations": summarize_task_durations(stage_task_ms),
        })

    return {
        "source": "spark_ui_rest",
        "stage_count": len(relevant),
        "shuffle_read_bytes": shuffle_read_bytes,
        "shuffle_write_bytes": shuffle_write_bytes,
        "memory_bytes_spilled": memory_spilled,
        "disk_bytes_spilled": disk_spilled,
        "input_bytes": input_bytes,
        "input_records": input_records,
        "executor_run_time_ms": executor_run_ms,
        "task_durations": summarize_task_durations(task_durations_ms),
        "stages": stage_summaries,
    }


def _extract_execution_plan_metrics(df) -> dict:
    """Unwrap AQE executedPlan to extract physical plan excerpt, operator counts and SQL metrics."""
    jexec = df._jdf.queryExecution()
    executed = jexec.executedPlan()
    root_plan = executed.finalPhysicalPlan() if "AdaptiveSparkPlan" in str(executed.nodeName()) else executed
    plan_text = str(root_plan.toString())

    scan_metrics: dict[str, int] = {}
    shuffle_write_bytes = 0
    shuffle_read_bytes = 0
    spill_bytes = 0
    peak_memory_bytes = 0
    exchange_count = 0
    hash_agg_count = 0
    sort_count = 0
    batch_scan_lines: list[str] = []

    jvm_system = getattr(getattr(df.sparkSession, "_jvm", None), "java", None)
    identity_hash = getattr(getattr(jvm_system, "lang", None), "System", None)

    visited: set[int] = set()
    stack = [root_plan]
    while stack:
        node = stack.pop()
        node_id = int(identity_hash.identityHashCode(node)) if identity_hash is not None else int(node.hashCode())
        if node_id in visited:
            continue
        visited.add(node_id)
        name = str(node.nodeName())

        node_metrics: dict[str, int] = {}
        try:
            jmetrics = node.metrics()
            iterator = jmetrics.iterator()
            while iterator.hasNext():
                pair = iterator.next()
                node_metrics[str(pair._1())] = int(pair._2().value())
        except Exception:
            node_metrics = {}

        if "BatchScan" in name:
            batch_scan_lines.append(str(node.simpleString(220)))
            for k, v in node_metrics.items():
                scan_metrics[k] = scan_metrics.get(k, 0) + v
        elif "Exchange" in name:
            exchange_count += 1
            shuffle_write_bytes += node_metrics.get("shuffleBytesWritten", 0)
        elif "ShuffleRead" in name:
            shuffle_read_bytes += (
                node_metrics.get("remoteBytesRead", 0) + node_metrics.get("localBytesRead", 0)
            )
        elif "HashAggregate" in name:
            hash_agg_count += 1
            spill_bytes += node_metrics.get("spillSize", 0)
            peak_memory_bytes = max(peak_memory_bytes, node_metrics.get("peakMemory", 0))
        elif "Sort" in name:
            sort_count += 1
            spill_bytes += node_metrics.get("spillSize", 0)
            peak_memory_bytes = max(peak_memory_bytes, node_metrics.get("peakMemory", 0))

        if "QueryStage" in name:
            stack.append(node.plan())
        children = node.children()
        for idx in range(children.size()):
            stack.append(children.apply(idx))

    excerpt = (
        "\n".join(batch_scan_lines) + "\n---\n" + plan_text[:2500]
        if batch_scan_lines
        else plan_text[:2800]
    )
    return {
        "files_scanned": int(scan_metrics.get("resultDataFiles", 0)),
        "skipped_files": int(scan_metrics.get("skippedDataFiles", 0)),
        "scan_bytes": int(
            scan_metrics.get("totalDataFileSize", scan_metrics.get("totalDataFileSizeInBytes", 0))
        ),
        "plan_shuffle_write_bytes": int(shuffle_write_bytes),
        "plan_shuffle_read_bytes": int(shuffle_read_bytes),
        "plan_spill_bytes": int(spill_bytes),
        "peak_memory_bytes": int(peak_memory_bytes),
        "exchange_count": int(exchange_count),
        "hash_agg_count": int(hash_agg_count),
        "sort_count": int(sort_count),
        "scan_metrics": scan_metrics,
        "plan_excerpt": excerpt,
    }


def run_scale_benchmark(
    config_path: str | Path,
    *,
    spark=None,
    target_scales: tuple[tuple[str, int], ...] = DEFAULT_TARGET_SCALES,
    require_full_scales: bool | None = None,
) -> dict:
    """Run the same representative analytical query across progressive scales of the configured events table."""
    from pyspark.sql import functions as F

    config = load_config(config_path)
    catalog_name = config["iceberg"]["catalog_name"]
    source_namespace, source_entity = resolve_source_table(config)
    source_table = _qualified_table(catalog_name, source_namespace, source_entity)
    if require_full_scales is None:
        require_full_scales = bool(config.get("scale", {}).get("require_full_scales", False))

    owns_session = spark is None
    spark = create_spark(config, app_name="gh-exp-023") if owns_session else spark

    try:
        day_counts = [
            {"event_date": str(row["event_date"]), "event_count": int(row["event_count"])}
            for row in (
                spark.table(source_table)
                .select(F.to_date("created_at").alias("event_date"))
                .groupBy("event_date")
                .agg(F.count(F.lit(1)).cast("bigint").alias("event_count"))
                .orderBy("event_date")
                .collect()
            )
        ]
        if not day_counts:
            raise ValueError(f"No rows found in {source_table.replace('`', '')}")

        total_source_events = sum(row["event_count"] for row in day_counts)
        scale_mode, slices = select_scale_slices(
            day_counts,
            target_scales=target_scales,
            require_full_scales=require_full_scales,
        )
        worker_info = _collect_worker_info(spark)

        # Lightweight codegen/JVM warmup on a tiny sample so cold JIT does not bias the first scale.
        build_scale_query_df(spark.table(source_table).limit(1000)).collect()

        scale_runs = []
        for sl in slices:
            start_ts = sl["min_date"] + " 00:00:00"
            end_ts = (date.fromisoformat(sl["max_date"]) + timedelta(days=1)).isoformat() + " 00:00:00"

            filtered = spark.table(source_table).where(
                (F.col("created_at") >= F.lit(start_ts).cast("timestamp"))
                & (F.col("created_at") < F.lit(end_ts).cast("timestamp"))
            )
            query_df = build_scale_query_df(filtered)

            prev_stage_id = _current_max_stage_id(spark)
            started = time.perf_counter()
            top_rows = query_df.collect()
            wall_seconds = time.perf_counter() - started

            plan_info = _extract_execution_plan_metrics(query_df)
            stage_info = _collect_stage_metrics_since(spark, prev_stage_id)

            if stage_info.get("source") == "spark_ui_rest":
                shuffle_read = int(stage_info["shuffle_read_bytes"])
                shuffle_write = int(stage_info["shuffle_write_bytes"])
                mem_spill = int(stage_info["memory_bytes_spilled"])
                disk_spill = int(stage_info["disk_bytes_spilled"])
                task_stats = stage_info["task_durations"]
                stage_count = int(stage_info["stage_count"])
                stages_detail = stage_info["stages"]
            else:
                shuffle_read = int(plan_info["plan_shuffle_read_bytes"])
                shuffle_write = int(plan_info["plan_shuffle_write_bytes"])
                mem_spill = 0
                disk_spill = int(plan_info["plan_spill_bytes"])
                task_stats = summarize_task_durations([])
                stage_count = 0
                stages_detail = []

            event_count = int(sl["expected_events"])
            throughput = event_count / wall_seconds if wall_seconds > 0 else 0.0
            top_repo_events = int(top_rows[0]["event_count"]) if top_rows else 0

            scale_runs.append({
                "label": sl["label"],
                "target_events": int(sl["target_events"]),
                "event_count": event_count,
                "day_count": int(sl["day_count"]),
                "min_date": sl["min_date"],
                "max_date": sl["max_date"],
                "worker_count": int(worker_info["worker_count"]),
                "total_cores": int(worker_info["total_cores"]),
                "wall_seconds": float(wall_seconds),
                "throughput_events_per_second": float(throughput),
                "files_scanned": int(plan_info["files_scanned"]),
                "skipped_files": int(plan_info["skipped_files"]),
                "scan_bytes": int(plan_info["scan_bytes"]),
                "shuffle_read_bytes": shuffle_read,
                "shuffle_write_bytes": shuffle_write,
                "memory_bytes_spilled": mem_spill,
                "disk_bytes_spilled": disk_spill,
                "peak_memory_bytes": int(plan_info["peak_memory_bytes"]),
                "stage_count": stage_count,
                "task_count": int(task_stats["task_count"]),
                "task_duration_p50_ms": float(task_stats["p50_ms"]),
                "task_duration_p95_ms": float(task_stats["p95_ms"]),
                "task_duration_max_ms": float(task_stats["max_ms"]),
                "task_skew_ratio": float(task_stats["skew_ratio"]),
                "rows_returned": len(top_rows),
                "top_repo_events": top_repo_events,
                "plan_summary": {
                    "exchange_count": plan_info["exchange_count"],
                    "hash_agg_count": plan_info["hash_agg_count"],
                    "sort_count": plan_info["sort_count"],
                    "scan_metrics": plan_info["scan_metrics"],
                    "plan_excerpt": plan_info["plan_excerpt"],
                },
                "stages": stages_detail,
            })

        analysis = analyze_scaling_and_dominant_cost(scale_runs)
        result = {
            "status": "success",
            "experiment_id": EXPERIMENT_ID,
            "run_id": str(uuid.uuid4()),
            "recorded_at": utc_now(),
            "source_table": source_table.replace("`", ""),
            "scale_mode": scale_mode,
            "cluster": {
                "master": config["spark"]["master"],
                "shuffle_partitions": int(config["spark"]["shuffle_partitions"]),
                "driver_memory": config["spark"]["driver_memory"],
                "executor_memory": config["spark"]["executor_memory"],
                "executor_cores": int(config["spark"]["executor_cores"]),
                "configured_executor_instances": int(config["spark"]["executor_instances"]),
                **worker_info,
            },
            "scope": {
                "total_source_events": total_source_events,
                "total_source_days": len(day_counts),
                "min_date": day_counts[0]["event_date"],
                "max_date": day_counts[-1]["event_date"],
            },
            "query_name": "daily_repo_activity_and_contributor_hhi_top50",
            "scale_runs": scale_runs,
            "analysis": analysis,
        }
        print("EXP_023_RESULT=" + json.dumps(result, ensure_ascii=False), flush=True)
        return result
    finally:
        if owns_session:
            spark.stop()


def payload_to_experiment_result(payload: dict):
    """Convert an EXP_023_RESULT JSON dict into validated ExperimentResult rows."""
    from gh_ecosystem.experiments import ExperimentResult, Measurement

    if payload.get("status") != "success":
        raise ValueError("EXP-023 payload did not report status='success'")
    scale_runs = payload.get("scale_runs")
    if not isinstance(scale_runs, list) or not scale_runs:
        raise ValueError("EXP-023 payload must include a non-empty scale_runs list")

    scope = payload["scope"]
    analysis = payload["analysis"]
    source_scope = (
        f"{payload['source_table']} ({scope['min_date']}..{scope['max_date']}, "
        f"{scope['total_source_events']} events, mode={payload['scale_mode']})"
    )

    measurements = [
        Measurement("exp023.scope.total_source_events", scope["total_source_events"], "events"),
        Measurement("exp023.scope.total_source_days", scope["total_source_days"], "days"),
        Measurement("exp023.scope.scale_count", len(scale_runs), "scales"),
        Measurement("exp023.analysis.event_scale_factor", analysis["event_scale_factor"], "ratio"),
        Measurement("exp023.analysis.wall_time_factor", analysis["wall_time_factor"], "ratio"),
        Measurement("exp023.analysis.throughput_efficiency_ratio", analysis["throughput_efficiency_ratio"], "ratio"),
    ]

    for run in scale_runs:
        label = run["label"]
        measurements.extend([
            Measurement(f"exp023.{label}.event_count", run["event_count"], "events"),
            Measurement(f"exp023.{label}.day_count", run["day_count"], "days"),
            Measurement(f"exp023.{label}.worker_count", run["worker_count"], "workers"),
            Measurement(f"exp023.{label}.total_cores", run["total_cores"], "cores"),
            Measurement(f"exp023.{label}.wall_seconds", run["wall_seconds"], "seconds"),
            Measurement(f"exp023.{label}.throughput_events_per_second", run["throughput_events_per_second"], "events/s"),
            Measurement(f"exp023.{label}.files_scanned", run["files_scanned"], "files"),
            Measurement(f"exp023.{label}.scan_bytes", run["scan_bytes"], "bytes"),
            Measurement(f"exp023.{label}.shuffle_read_bytes", run["shuffle_read_bytes"], "bytes"),
            Measurement(f"exp023.{label}.shuffle_write_bytes", run["shuffle_write_bytes"], "bytes"),
            Measurement(f"exp023.{label}.memory_bytes_spilled", run["memory_bytes_spilled"], "bytes"),
            Measurement(f"exp023.{label}.disk_bytes_spilled", run["disk_bytes_spilled"], "bytes"),
            Measurement(f"exp023.{label}.task_count", run["task_count"], "tasks"),
            Measurement(f"exp023.{label}.task_duration_p50_ms", run["task_duration_p50_ms"], "ms"),
            Measurement(f"exp023.{label}.task_duration_p95_ms", run["task_duration_p95_ms"], "ms"),
            Measurement(f"exp023.{label}.task_duration_max_ms", run["task_duration_max_ms"], "ms"),
            Measurement(f"exp023.{label}.task_skew_ratio", run["task_skew_ratio"], "ratio"),
            Measurement(f"exp023.{label}.rows_returned", run["rows_returned"], "rows"),
        ])

    summary = (
        f"mode={payload['scale_mode']}, scales={len(scale_runs)}, "
        f"dominant_cost={analysis['dominant_cost']}, scaling={analysis['scaling_behavior']}"
    )
    return ExperimentResult(
        source_file=source_scope,
        measurements=tuple(measurements),
        summary=summary,
        run_id=payload.get("run_id"),
        recorded_at=payload.get("recorded_at"),
    )


def evidence_path_for_config(config: dict) -> Path:
    """Derive the Issue #23 JSON evidence path alongside the configured experiments.csv."""
    from gh_ecosystem.experiments import resolve_experiments_path

    results_dir = resolve_experiments_path(config).parent
    filename = (
        "issue_23_scale.json"
        if config["spark"]["master"].startswith("local")
        else "issue_23_scale_cluster.json"
    )
    return results_dir / filename


def run_scale_experiment(config: dict, config_path: Path):
    """Experiment harness runner registered behind `make exp EXP=EXP-023`."""
    from gh_ecosystem import spark_submit

    if config["spark"]["master"].startswith("local"):
        env, names = spark_submit.local_environment(config)
        payload = spark_submit.docker_submit(config, config_path, None, env, names, job="exp-023")
    else:
        payload = spark_submit.cluster_submit(config, None, job="exp-023")

    payload["config"] = Path(config_path).as_posix()
    experiment_result = payload_to_experiment_result(payload)

    out_path = evidence_path_for_config(config)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(payload, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    return experiment_result


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", required=True, type=Path)
    parser.add_argument("--require-full-scales", action="store_true", default=None)
    args = parser.parse_args(argv)
    run_scale_benchmark(args.config, require_full_scales=args.require_full_scales)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
