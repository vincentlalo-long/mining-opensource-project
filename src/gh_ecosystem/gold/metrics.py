"""Owner-B mandatory Gold metrics: active repositories, temporal activity, repository activity and contributor concentration."""

from collections import Counter, defaultdict
from datetime import datetime, timezone

from gh_ecosystem.contracts import utc_timestamp
from gh_ecosystem.silver.driver import _location_clause
from gh_ecosystem.spark_runtime import sql_identifier


MANDATORY_ENTITIES = (
    "active_repositories_daily",
    "temporal_activity",
    "repository_activity_daily",
    "contributor_concentration_daily",
)


def _qualified_table(catalog_name, zone, entity):
    return ".".join(sql_identifier(part) for part in (catalog_name, zone, entity))


def _utc_datetime(value):
    if isinstance(value, datetime):
        return value.astimezone(timezone.utc)
    return datetime.fromisoformat(utc_timestamp(value).replace("Z", "+00:00"))


def _require_positive_int(value, field_name, event_id):
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise ValueError(f"Invalid {field_name} in silver event {event_id}: {value!r}")
    return value


def _parse_event_common(event):
    created_at = event.get("created_at")
    if created_at is None or (isinstance(created_at, str) and not created_at.strip()):
        raise ValueError(f"Missing created_at in silver event: {event.get('event_id')}")
    stamp = _utc_datetime(created_at)
    event_date = stamp.strftime("%Y-%m-%d")
    event_hour = stamp.hour
    event_type = event.get("event_type")
    if not isinstance(event_type, str) or not event_type.strip():
        raise ValueError(f"Missing event_type in silver event: {event.get('event_id')}")
    repo_id = event.get("repo_id")
    actor_id = event.get("actor_id")
    return event_date, event_hour, event_type, repo_id, actor_id


def compute_active_repositories_daily(silver_events):
    """Pure-Python reference for gold.active_repositories_daily (grain: event_date)."""
    repos_by_date = defaultdict(set)
    for event in silver_events:
        event_date, _, _, repo_id, _ = _parse_event_common(event)
        repos_by_date[event_date].add(_require_positive_int(repo_id, "repo_id", event.get("event_id")))
    return [
        {"event_date": event_date, "active_repository_count": len(repos)}
        for event_date, repos in sorted(repos_by_date.items())
    ]


def compute_temporal_activity(silver_events):
    """Pure-Python reference for gold.temporal_activity (grain: event_date, event_hour, event_type)."""
    counts = Counter()
    for event in silver_events:
        event_date, event_hour, event_type, _, _ = _parse_event_common(event)
        counts[(event_date, event_hour, event_type)] += 1
    return [
        {
            "event_date": event_date,
            "event_hour": event_hour,
            "event_type": event_type,
            "event_count": count,
        }
        for (event_date, event_hour, event_type), count in sorted(counts.items())
    ]


def compute_repository_activity_daily(silver_events):
    """Pure-Python reference for gold.repository_activity_daily (grain: event_date, repo_id)."""
    stats = {}
    for event in silver_events:
        event_date, _, event_type, repo_id, actor_id = _parse_event_common(event)
        repo_int = _require_positive_int(repo_id, "repo_id", event.get("event_id"))
        actor_int = _require_positive_int(actor_id, "actor_id", event.get("event_id"))
        key = (event_date, repo_int)
        bucket = stats.get(key)
        if bucket is None:
            bucket = {
                "event_count": 0,
                "actors": set(),
                "push_count": 0,
                "issue_count": 0,
                "pull_request_count": 0,
                "fork_count": 0,
            }
            stats[key] = bucket
        bucket["event_count"] += 1
        bucket["actors"].add(actor_int)
        if event_type == "PushEvent":
            bucket["push_count"] += 1
        elif event_type == "IssuesEvent":
            bucket["issue_count"] += 1
        elif event_type == "PullRequestEvent":
            bucket["pull_request_count"] += 1
        elif event_type == "ForkEvent":
            bucket["fork_count"] += 1

    return [
        {
            "event_date": event_date,
            "repo_id": repo_id,
            "event_count": bucket["event_count"],
            "unique_contributors": len(bucket["actors"]),
            "push_count": bucket["push_count"],
            "issue_count": bucket["issue_count"],
            "pull_request_count": bucket["pull_request_count"],
            "fork_count": bucket["fork_count"],
        }
        for (event_date, repo_id), bucket in sorted(stats.items())
    ]


def compute_contributor_concentration_daily(silver_events):
    """Pure-Python reference for gold.contributor_concentration_daily (grain: event_date, repo_id)."""
    actor_counts = defaultdict(Counter)
    for event in silver_events:
        event_date, _, _, repo_id, actor_id = _parse_event_common(event)
        repo_int = _require_positive_int(repo_id, "repo_id", event.get("event_id"))
        actor_int = _require_positive_int(actor_id, "actor_id", event.get("event_id"))
        actor_counts[(event_date, repo_int)][actor_int] += 1

    results = []
    for (event_date, repo_id), per_actor in sorted(actor_counts.items()):
        total = sum(per_actor.values())
        shares = [count / total for count in per_actor.values()]
        results.append({
            "event_date": event_date,
            "repo_id": repo_id,
            "top_contributor_share": max(shares),
            "contributor_hhi": sum(share * share for share in shares),
        })
    return results


def _ensure_mandatory_tables(spark, config):
    catalog = sql_identifier(config["iceberg"]["catalog_name"])
    namespace = f"{catalog}.{sql_identifier('gold')}"
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {namespace}")

    ddl_specs = {
        "active_repositories_daily": (
            "event_date date NOT NULL, "
            "active_repository_count bigint NOT NULL"
        ),
        "temporal_activity": (
            "event_date date NOT NULL, "
            "event_hour int NOT NULL, "
            "event_type string NOT NULL, "
            "event_count bigint NOT NULL"
        ),
        "repository_activity_daily": (
            "event_date date NOT NULL, "
            "repo_id bigint NOT NULL, "
            "event_count bigint NOT NULL, "
            "unique_contributors bigint NOT NULL, "
            "push_count bigint NOT NULL, "
            "issue_count bigint NOT NULL, "
            "pull_request_count bigint NOT NULL, "
            "fork_count bigint NOT NULL"
        ),
        "contributor_concentration_daily": (
            "event_date date NOT NULL, "
            "repo_id bigint NOT NULL, "
            "top_contributor_share double NOT NULL, "
            "contributor_hhi double NOT NULL"
        ),
    }

    tables = {}
    for entity, columns in ddl_specs.items():
        table = f"{namespace}.{sql_identifier(entity)}"
        spark.sql(
            f"CREATE TABLE IF NOT EXISTS {table} ({columns}) USING iceberg "
            "PARTITIONED BY (event_date)"
            f"{_location_clause(config, 'gold', entity)} "
            "TBLPROPERTIES ('format-version'='2', 'write.format.default'='parquet')"
        )
        tables[entity] = table
    return tables


def _build_active_repositories_df(repository_activity_df):
    from pyspark.sql import functions as F

    return (
        repository_activity_df.groupBy("event_date")
        .agg(F.count(F.lit(1)).cast("bigint").alias("active_repository_count"))
        .orderBy("event_date")
    )


def _build_temporal_activity_df(silver_events):
    from pyspark.sql import functions as F

    return (
        silver_events.select(
            F.to_date("created_at").alias("event_date"),
            F.hour("created_at").cast("int").alias("event_hour"),
            F.col("event_type"),
        )
        .groupBy("event_date", "event_hour", "event_type")
        .agg(F.count(F.lit(1)).cast("bigint").alias("event_count"))
        .orderBy("event_date", "event_hour", "event_type")
    )


def _build_repository_activity_df(silver_events):
    from pyspark.sql import functions as F

    return (
        silver_events.select(
            F.to_date("created_at").alias("event_date"),
            F.col("repo_id"),
            F.col("actor_id"),
            F.col("event_type"),
        )
        .groupBy("event_date", "repo_id")
        .agg(
            F.count(F.lit(1)).cast("bigint").alias("event_count"),
            F.countDistinct("actor_id").cast("bigint").alias("unique_contributors"),
            F.sum(F.when(F.col("event_type") == "PushEvent", F.lit(1)).otherwise(F.lit(0)))
            .cast("bigint")
            .alias("push_count"),
            F.sum(F.when(F.col("event_type") == "IssuesEvent", F.lit(1)).otherwise(F.lit(0)))
            .cast("bigint")
            .alias("issue_count"),
            F.sum(F.when(F.col("event_type") == "PullRequestEvent", F.lit(1)).otherwise(F.lit(0)))
            .cast("bigint")
            .alias("pull_request_count"),
            F.sum(F.when(F.col("event_type") == "ForkEvent", F.lit(1)).otherwise(F.lit(0)))
            .cast("bigint")
            .alias("fork_count"),
        )
        .orderBy("event_date", "repo_id")
    )


def _build_contributor_concentration_df(silver_events):
    from pyspark.sql import functions as F

    actor_daily = (
        silver_events.select(
            F.to_date("created_at").alias("event_date"),
            F.col("repo_id"),
            F.col("actor_id"),
        )
        .groupBy("event_date", "repo_id", "actor_id")
        .agg(F.count(F.lit(1)).cast("double").alias("actor_events"))
    )
    return (
        actor_daily.groupBy("event_date", "repo_id")
        .agg(
            F.sum("actor_events").alias("total_events"),
            F.max("actor_events").alias("max_actor_events"),
            F.sum(F.col("actor_events") * F.col("actor_events")).alias("sum_sq_events"),
        )
        .select(
            "event_date",
            "repo_id",
            (F.col("max_actor_events") / F.col("total_events")).cast("double").alias("top_contributor_share"),
            (F.col("sum_sq_events") / (F.col("total_events") * F.col("total_events")))
            .cast("double")
            .alias("contributor_hhi"),
        )
        .orderBy("event_date", "repo_id")
    )


def unpersist_mandatory_tables(prepared):
    """Release any persisted DataFrames created by prepare_mandatory_tables."""
    if not prepared:
        return
    for frame in prepared.get("frames", {}).values():
        frame.unpersist()


def prepare_mandatory_tables(spark, config, *, expected_events=None):
    """Materialize, validate and reconcile mandatory Gold DataFrames before any Iceberg write."""
    from pyspark import StorageLevel
    from pyspark.sql import functions as F

    catalog_name = config["iceberg"]["catalog_name"]
    silver_events = spark.table(_qualified_table(catalog_name, "silver", "events"))

    repo_activity_df = _build_repository_activity_df(silver_events).persist(StorageLevel.DISK_ONLY)
    frames = {
        "repository_activity_daily": repo_activity_df,
        "active_repositories_daily": _build_active_repositories_df(repo_activity_df).persist(StorageLevel.DISK_ONLY),
        "temporal_activity": _build_temporal_activity_df(silver_events).persist(StorageLevel.DISK_ONLY),
        "contributor_concentration_daily": _build_contributor_concentration_df(silver_events).persist(
            StorageLevel.DISK_ONLY
        ),
    }

    try:
        # Single-pass validation + reconciliation summary per persisted frame (4 actions total).
        repo_stats = (
            frames["repository_activity_daily"]
            .agg(
                F.count(F.lit(1)).cast("bigint").alias("row_count"),
                F.coalesce(F.sum("event_count"), F.lit(0)).cast("bigint").alias("total_events"),
                F.sum(
                    F.when(
                        F.col("event_date").isNull()
                        | F.col("repo_id").isNull()
                        | (F.col("event_count") <= 0)
                        | (F.col("unique_contributors") <= 0),
                        F.lit(1),
                    ).otherwise(F.lit(0))
                )
                .cast("bigint")
                .alias("invalid_rows"),
            )
            .first()
        )
        active_stats = (
            frames["active_repositories_daily"]
            .agg(
                F.count(F.lit(1)).cast("bigint").alias("row_count"),
                F.coalesce(F.sum("active_repository_count"), F.lit(0)).cast("bigint").alias("active_repo_sum"),
                F.sum(
                    F.when(
                        F.col("event_date").isNull() | (F.col("active_repository_count") <= 0),
                        F.lit(1),
                    ).otherwise(F.lit(0))
                )
                .cast("bigint")
                .alias("invalid_rows"),
            )
            .first()
        )
        temporal_stats = (
            frames["temporal_activity"]
            .agg(
                F.count(F.lit(1)).cast("bigint").alias("row_count"),
                F.coalesce(F.sum("event_count"), F.lit(0)).cast("bigint").alias("total_events"),
                F.sum(
                    F.when(
                        F.col("event_date").isNull()
                        | F.col("event_hour").isNull()
                        | (F.col("event_hour") < 0)
                        | (F.col("event_hour") > 23)
                        | F.col("event_type").isNull()
                        | (F.length(F.trim("event_type")) == 0),
                        F.lit(1),
                    ).otherwise(F.lit(0))
                )
                .cast("bigint")
                .alias("invalid_rows"),
            )
            .first()
        )
        conc_stats = (
            frames["contributor_concentration_daily"]
            .agg(
                F.count(F.lit(1)).cast("bigint").alias("row_count"),
                F.sum(
                    F.when(F.col("event_date").isNull() | F.col("repo_id").isNull(), F.lit(1)).otherwise(F.lit(0))
                )
                .cast("bigint")
                .alias("invalid_keys"),
                F.sum(
                    F.when(
                        F.col("top_contributor_share").isNull()
                        | F.col("contributor_hhi").isNull()
                        | F.isnan("top_contributor_share")
                        | F.isnan("contributor_hhi")
                        | (F.col("top_contributor_share") <= 0.0)
                        | (F.col("top_contributor_share") > 1.000001)
                        | (F.col("contributor_hhi") <= 0.0)
                        | (F.col("contributor_hhi") > 1.000001),
                        F.lit(1),
                    ).otherwise(F.lit(0))
                )
                .cast("bigint")
                .alias("invalid_bounds"),
            )
            .first()
        )

        expected_counts = {
            "active_repositories_daily": int(active_stats["row_count"]),
            "temporal_activity": int(temporal_stats["row_count"]),
            "repository_activity_daily": int(repo_stats["row_count"]),
            "contributor_concentration_daily": int(conc_stats["row_count"]),
        }
        for entity in MANDATORY_ENTITIES:
            if not expected_counts[entity]:
                raise ValueError(f"No rows produced for gold.{entity}")

        if int(active_stats["invalid_rows"] or 0):
            raise ValueError("Invalid rows detected in gold.active_repositories_daily")
        if int(temporal_stats["invalid_rows"] or 0):
            raise ValueError("Invalid rows detected in gold.temporal_activity")
        if int(repo_stats["invalid_rows"] or 0):
            raise ValueError("Invalid rows detected in gold.repository_activity_daily")
        if int(conc_stats["invalid_keys"] or 0):
            raise ValueError("Invalid rows detected in gold.contributor_concentration_daily")
        if int(conc_stats["invalid_bounds"] or 0):
            raise ValueError("Out-of-bounds share or HHI detected in gold.contributor_concentration_daily")

        expected_event_totals = {
            "temporal_activity": int(temporal_stats["total_events"]),
            "repository_activity_daily": int(repo_stats["total_events"]),
        }
        for entity, total in expected_event_totals.items():
            if expected_events is not None and total != expected_events:
                raise ValueError(
                    f"Gold reconciliation mismatch for gold.{entity}: "
                    f"silver.events={expected_events}, gold.{entity}={total}"
                )

        active_repo_sum = int(active_stats["active_repo_sum"])
        if active_repo_sum != expected_counts["repository_activity_daily"]:
            raise ValueError(
                "Gold reconciliation mismatch: "
                f"sum(active_repository_count)={active_repo_sum}, "
                f"repository_activity_daily rows={expected_counts['repository_activity_daily']}"
            )
        if expected_counts["contributor_concentration_daily"] != expected_counts["repository_activity_daily"]:
            raise ValueError(
                "Gold reconciliation mismatch: "
                f"contributor_concentration_daily rows={expected_counts['contributor_concentration_daily']}, "
                f"repository_activity_daily rows={expected_counts['repository_activity_daily']}"
            )

        return {
            "frames": frames,
            "expected_counts": expected_counts,
            "expected_event_totals": expected_event_totals,
        }
    except Exception:
        for frame in frames.values():
            frame.unpersist()
        raise


def commit_mandatory_tables(spark, config, prepared):
    """Write validated mandatory Gold DataFrames to Iceberg and collect table evidence."""
    from pyspark.sql import functions as F

    frames = prepared["frames"]
    expected_counts = prepared["expected_counts"]
    expected_event_totals = prepared["expected_event_totals"]
    tables = _ensure_mandatory_tables(spark, config)
    evidence = {}

    for entity in MANDATORY_ENTITIES:
        frame = frames[entity]
        table = tables[entity]
        frame.writeTo(table).overwrite(F.lit(True))
        frame.unpersist()
        spark.catalog.refreshTable(table)
        written = spark.table(table)
        written_count = written.count()
        if written_count != expected_counts[entity]:
            raise ValueError(f"Gold Iceberg count mismatch for gold.{entity} after commit")

        entry = {
            "table": table.replace("`", ""),
            "row_count": written_count,
        }
        if entity in expected_event_totals:
            written_events = int(written.agg(F.coalesce(F.sum("event_count"), F.lit(0))).first()[0])
            if written_events != expected_event_totals[entity]:
                raise ValueError(f"Gold Iceberg event_count mismatch for gold.{entity} after commit")
            entry["event_count"] = written_events

        entry["partitions"] = {
            str(r["event_date"]): r["count"]
            for r in written.groupBy("event_date").count().collect()
        }
        entry["partition_fields"] = spark.table(table + ".partitions").schema["partition"].dataType.fieldNames()
        entry["data_files"] = [
            r["file_path"] for r in spark.table(table + ".files").select("file_path").collect()
        ]
        evidence[entity] = entry
    return evidence
