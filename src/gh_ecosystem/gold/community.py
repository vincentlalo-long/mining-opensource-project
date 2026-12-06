"""Owner-C Gold metrics: community development, explicit issue-to-PR links, and fast growth."""

import re
from collections import defaultdict
from datetime import date, datetime, timedelta, timezone

from gh_ecosystem.bronze import extract_event_date
from gh_ecosystem.silver.driver import _location_clause
from gh_ecosystem.spark_runtime import sql_identifier


COMMUNITY_TABLE_NAMES = (
    "community_development_daily",
    "issue_pr_relationships_daily",
    "repository_growth_daily",
)

# Shared regex constants using explicit ASCII classes so Python re and Spark Java Pattern match identically.
_CSS_HEX_COLOR = r"#(?:[0-9a-f]{8}|[0-9a-f]{6}|[0-9a-f]{4}|[0-9a-f]{3})(?![A-Za-z0-9_])"
_CSS_VALUE_SEP = r"[ \t\r\n,()/]+"
_CSS_NEXT_SEP = r"[ \t,()/][ \t\r\n,()/]*"
_CSS_VALUE_TOKEN = (
    r"(?:"
    r"-?[0-9]+(?:\.[0-9]+)?(?:px|em|rem|%|vh|vw|vmin|vmax|pt|pc|cm|mm|in|ch|ex|deg|rad|grad|turn|fr)?"
    r"|url\([^;{}\r\n) \t#]{1,80}\)"
    r"|var\(--[A-Za-z0-9_-]{1,40}\)"
    r"|solid|dashed|dotted|double|groove|ridge|inset|outset|none|hidden"
    r"|thin|medium|thick|auto|transparent|currentcolor|inherit|initial|unset"
    r"|no-repeat|repeat(?:-[xy])?|fixed|scroll|local|center|top|bottom|left|right"
    r"|to|at|circle|ellipse|closest-side|farthest-side|closest-corner|farthest-corner"
    r"|cover|contain|underline|overline|line-through|wavy"
    r"|(?:repeating-)?(?:linear|radial|conic)-gradient|drop-shadow"
    r"|black|white|red|green|blue|gray|grey|silver|maroon|purple|fuchsia|lime|olive|yellow|navy|teal|aqua|orange"
    r")"
)
CSS_COLOR_PATTERN = (
    r"(?i)(?<![A-Za-z0-9_])"
    r"(?:"
    r"[A-Za-z0-9_-]{0,40}color"
    r"|background(?:-[A-Za-z-]{1,30})?"
    r"|border(?:-(?:top|right|bottom|left|inline|block)(?:-(?:start|end))?)?"
    r"|outline|box-shadow|text-shadow|text-decoration|column-rule|filter|fill|stroke"
    r")"
    r'["\']?[ \t\r\n]*[:=][ \t\r\n]*'
    rf'(?:{_CSS_VALUE_TOKEN}{_CSS_VALUE_SEP}){{0,8}}["\']?{_CSS_HEX_COLOR}["\']?'
    rf'(?:{_CSS_NEXT_SEP}(?:{_CSS_VALUE_TOKEN}{_CSS_VALUE_SEP}){{0,8}}["\']?{_CSS_HEX_COLOR}["\']?){{0,7}}'
)
ISSUE_REF_PATTERN = r"(?<![A-Za-z0-9_./:-])#([1-9][0-9]{0,17})(?![A-Za-z0-9_])"
CLOSING_REF_PATTERN = (
    r"(?i)(?<![A-Za-z0-9_./:-])(?:close[sd]?|fix(?:e[sd])?|resolve[sd]?)"
    r"(?:[ \t\r\n]+|[ \t\r\n]*:[ \t\r\n]*)#([1-9][0-9]{0,17})(?![A-Za-z0-9_])"
)

_CSS_COLOR_RE = re.compile(CSS_COLOR_PATTERN, re.ASCII)
_ISSUE_REF_RE = re.compile(ISSUE_REF_PATTERN, re.ASCII)
_CLOSING_REF_RE = re.compile(CLOSING_REF_PATTERN, re.ASCII)


def _utc_event_date(value, event_id=None):
    if isinstance(value, datetime):
        return value.astimezone(timezone.utc).date().isoformat()
    if isinstance(value, date):
        return value.isoformat()
    if not value:
        raise ValueError(f"Missing created_at in silver event: {event_id}")
    return extract_event_date(value)


def _require_int(record, field):
    value = record.get(field)
    if type(value) is not int or value <= 0:
        raise ValueError(f"Missing or invalid {field} in silver event: {record.get('event_id')}")
    return value


def extract_issue_references(text, *, pr_number):
    """Extract sorted (issue_number, is_closing) pairs from same-repo #N tokens."""
    if not isinstance(text, str) or not text:
        return []
    cleaned = _CSS_COLOR_RE.sub(" ", text)
    closing = {int(match) for match in _CLOSING_REF_RE.findall(cleaned)} - {pr_number}
    general = {int(match) for match in _ISSUE_REF_RE.findall(cleaned)} - {pr_number}
    all_refs = general | closing
    return [(issue_number, issue_number in closing) for issue_number in sorted(all_refs)]


def compute_community_development_daily(silver_events):
    """Compute per-(event_date, repo_id) active, dataset-new, and returning contributor counts."""
    daily_actors = defaultdict(set)
    first_seen = {}
    for event in silver_events:
        event_date = _utc_event_date(event.get("created_at"), event.get("event_id"))
        repo_id = _require_int(event, "repo_id")
        actor_id = _require_int(event, "actor_id")
        daily_actors[(event_date, repo_id)].add(actor_id)
        key = (repo_id, actor_id)
        if key not in first_seen or event_date < first_seen[key]:
            first_seen[key] = event_date

    results = []
    for event_date, repo_id in sorted(daily_actors):
        actors = daily_actors[(event_date, repo_id)]
        active = len(actors)
        new_count = sum(1 for actor_id in actors if first_seen[(repo_id, actor_id)] == event_date)
        returning = active - new_count
        results.append({
            "event_date": event_date,
            "repo_id": repo_id,
            "active_contributors": active,
            "new_contributors": new_count,
            "returning_contributors": returning,
            "new_contributor_share": (new_count / active) if active else None,
        })
    return results


def compute_issue_pr_relationships_daily(pr_events, issue_comment_events, issues_events):
    """Aggregate distinct same-repository (pr_number, issue_number) links per UTC day."""
    observed_issues = set()
    for issue in issues_events:
        if issue.get("pull_request_url") is not None:
            continue
        repo_id = _require_int(issue, "repo_id")
        issue_number = _require_int(issue, "issue_number")
        observed_issues.add((repo_id, issue_number))

    pair_closing = {}

    def record_mentions(event_date, repo_id, pr_number, text):
        for issue_number, is_closing in extract_issue_references(text, pr_number=pr_number):
            key = (event_date, repo_id, pr_number, issue_number)
            pair_closing[key] = pair_closing.get(key, False) or is_closing

    for event in pr_events:
        event_date = _utc_event_date(event.get("created_at"), event.get("event_id"))
        repo_id = _require_int(event, "repo_id")
        pr_number = _require_int(event, "pull_request_number")
        record_mentions(event_date, repo_id, pr_number, event.get("body"))

    for comment in issue_comment_events:
        if not comment.get("pull_request_url"):
            continue
        event_date = _utc_event_date(comment.get("created_at"), comment.get("event_id"))
        repo_id = _require_int(comment, "repo_id")
        pr_number = _require_int(comment, "issue_number")
        record_mentions(event_date, repo_id, pr_number, comment.get("comment_body"))

    grouped = defaultdict(list)
    for (event_date, repo_id, pr_number, issue_number), is_closing in pair_closing.items():
        grouped[(event_date, repo_id)].append((pr_number, issue_number, is_closing))

    results = []
    for event_date, repo_id in sorted(grouped):
        pairs = grouped[(event_date, repo_id)]
        results.append({
            "event_date": event_date,
            "repo_id": repo_id,
            "explicit_link_count": len(pairs),
            "closing_link_count": sum(1 for _, _, is_closing in pairs if is_closing),
            "linked_pr_count": len({pr_number for pr_number, _, _ in pairs}),
            "linked_issue_count": len({issue_number for _, issue_number, _ in pairs}),
            "observed_issue_match_count": sum(
                1 for _, issue_number, _ in pairs if (repo_id, issue_number) in observed_issues
            ),
        })
    return results


def compute_repository_growth_daily(silver_events):
    """Compute calendar-day-over-day repository event growth with deterministic daily rank."""
    daily_counts = defaultdict(int)
    for event in silver_events:
        event_date = _utc_event_date(event.get("created_at"), event.get("event_id"))
        repo_id = _require_int(event, "repo_id")
        daily_counts[(event_date, repo_id)] += 1

    by_date = defaultdict(list)
    for (event_date, repo_id), count in daily_counts.items():
        yesterday = (date.fromisoformat(event_date) - timedelta(days=1)).isoformat()
        previous = daily_counts.get((yesterday, repo_id), 0)
        relative_growth = ((count - previous) / previous) if previous > 0 else None
        by_date[event_date].append({
            "event_date": event_date,
            "repo_id": repo_id,
            "event_count": count,
            "previous_day_event_count": previous,
            "relative_growth": relative_growth,
        })

    results = []
    for event_date in sorted(by_date):
        ranked = sorted(
            by_date[event_date],
            key=lambda row: (
                row["relative_growth"] is None,
                -(row["relative_growth"] if row["relative_growth"] is not None else 0.0),
                -row["event_count"],
                row["repo_id"],
            ),
        )
        for rank, row in enumerate(ranked, start=1):
            row["growth_rank"] = rank
            results.append(row)
    return results


def _qualified_table(catalog_name, zone, entity):
    return f"{sql_identifier(catalog_name)}.{sql_identifier(zone)}.{sql_identifier(entity)}"


def _ensure_community_tables(spark, config):
    catalog = sql_identifier(config["iceberg"]["catalog_name"])
    namespace = f"{catalog}.{sql_identifier('gold')}"
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {namespace}")
    ddls = {
        "community_development_daily": (
            "event_date date NOT NULL, "
            "repo_id bigint NOT NULL, "
            "active_contributors bigint NOT NULL, "
            "new_contributors bigint NOT NULL, "
            "returning_contributors bigint NOT NULL, "
            "new_contributor_share double"
        ),
        "issue_pr_relationships_daily": (
            "event_date date NOT NULL, "
            "repo_id bigint NOT NULL, "
            "explicit_link_count bigint NOT NULL, "
            "closing_link_count bigint NOT NULL, "
            "linked_pr_count bigint NOT NULL, "
            "linked_issue_count bigint NOT NULL, "
            "observed_issue_match_count bigint NOT NULL"
        ),
        "repository_growth_daily": (
            "event_date date NOT NULL, "
            "repo_id bigint NOT NULL, "
            "event_count bigint NOT NULL, "
            "previous_day_event_count bigint NOT NULL, "
            "relative_growth double, "
            "growth_rank bigint NOT NULL"
        ),
    }
    tables = {}
    for entity, columns in ddls.items():
        table = f"{namespace}.{sql_identifier(entity)}"
        spark.sql(
            f"CREATE TABLE IF NOT EXISTS {table} ({columns}) USING iceberg "
            "PARTITIONED BY (event_date)"
            f"{_location_clause(config, 'gold', entity)} "
            "TBLPROPERTIES ('format-version'='2', 'write.format.default'='parquet')"
        )
        tables[entity] = table
    return tables


def _build_community_development_df(silver_events_df):
    from pyspark.sql import functions as F

    actor_days = silver_events_df.select(
        F.to_date("created_at").alias("event_date"),
        F.col("repo_id").cast("bigint").alias("repo_id"),
        F.col("actor_id").cast("bigint").alias("actor_id"),
    ).distinct()
    first_seen = actor_days.groupBy("repo_id", "actor_id").agg(F.min("event_date").alias("first_seen_date"))
    return (
        actor_days.join(first_seen, on=["repo_id", "actor_id"], how="inner")
        .groupBy("event_date", "repo_id")
        .agg(
            F.count(F.lit(1)).cast("bigint").alias("active_contributors"),
            F.coalesce(
                F.sum(F.when(F.col("event_date") == F.col("first_seen_date"), F.lit(1)).otherwise(F.lit(0))),
                F.lit(0),
            ).cast("bigint").alias("new_contributors"),
        )
        .withColumn("returning_contributors", (F.col("active_contributors") - F.col("new_contributors")).cast("bigint"))
        .withColumn(
            "new_contributor_share",
            F.when(
                F.col("active_contributors") > 0,
                F.col("new_contributors").cast("double") / F.col("active_contributors").cast("double"),
            ).otherwise(F.lit(None).cast("double")),
        )
        .select(
            "event_date",
            "repo_id",
            "active_contributors",
            "new_contributors",
            "returning_contributors",
            "new_contributor_share",
        )
        .orderBy("event_date", "repo_id")
    )


def _build_issue_pr_relationships_df(pr_df, comment_df, issues_df):
    from pyspark.sql import functions as F

    pr_texts = pr_df.select(
        F.to_date("created_at").alias("event_date"),
        F.col("repo_id").cast("bigint").alias("repo_id"),
        F.col("pull_request_number").cast("bigint").alias("pr_number"),
        F.coalesce(F.col("body"), F.lit("")).alias("text"),
    )
    comment_texts = comment_df.where(F.col("pull_request_url").isNotNull()).select(
        F.to_date("created_at").alias("event_date"),
        F.col("repo_id").cast("bigint").alias("repo_id"),
        F.col("issue_number").cast("bigint").alias("pr_number"),
        F.coalesce(F.col("comment_body"), F.lit("")).alias("text"),
    )
    mentions = (
        pr_texts.unionByName(comment_texts)
        .where(F.length("text") > 0)
        .withColumn("text", F.regexp_replace(F.col("text"), F.lit(CSS_COLOR_PATTERN), F.lit(" ")))
        .select(
            "event_date",
            "repo_id",
            "pr_number",
            F.regexp_extract_all(F.col("text"), F.lit(ISSUE_REF_PATTERN), F.lit(1)).alias("general_refs"),
            F.regexp_extract_all(F.col("text"), F.lit(CLOSING_REF_PATTERN), F.lit(1)).alias("closing_refs"),
        )
    )
    links = (
        mentions.select(
            "event_date",
            "repo_id",
            "pr_number",
            "closing_refs",
            F.explode(F.array_union(F.col("general_refs"), F.col("closing_refs"))).alias("issue_num_str"),
        )
        .withColumn("issue_number", F.col("issue_num_str").cast("bigint"))
        .where(F.col("issue_number").isNotNull() & (F.col("issue_number") != F.col("pr_number")))
        .withColumn(
            "is_closing",
            F.when(F.array_contains(F.col("closing_refs"), F.col("issue_num_str")), F.lit(1)).otherwise(F.lit(0)),
        )
        .groupBy("event_date", "repo_id", "pr_number", "issue_number")
        .agg(F.max("is_closing").alias("is_closing"))
    )
    observed_issues = (
        issues_df.where(F.col("pull_request_url").isNull())
        .select(
            F.col("repo_id").cast("bigint").alias("repo_id"),
            F.col("issue_number").cast("bigint").alias("issue_number"),
        )
        .distinct()
        .withColumn("_is_observed", F.lit(1))
    )
    return (
        links.join(observed_issues, on=["repo_id", "issue_number"], how="left")
        .groupBy("event_date", "repo_id")
        .agg(
            F.count(F.lit(1)).cast("bigint").alias("explicit_link_count"),
            F.coalesce(F.sum("is_closing"), F.lit(0)).cast("bigint").alias("closing_link_count"),
            F.countDistinct("pr_number").cast("bigint").alias("linked_pr_count"),
            F.countDistinct("issue_number").cast("bigint").alias("linked_issue_count"),
            F.coalesce(F.sum("_is_observed"), F.lit(0)).cast("bigint").alias("observed_issue_match_count"),
        )
        .orderBy("event_date", "repo_id")
    )


def _build_repository_growth_df(silver_events_df):
    from pyspark.sql import Window, functions as F

    daily = (
        silver_events_df.select(
            F.to_date("created_at").alias("event_date"),
            F.col("repo_id").cast("bigint").alias("repo_id"),
        )
        .groupBy("event_date", "repo_id")
        .agg(F.count(F.lit(1)).cast("bigint").alias("event_count"))
    )
    curr = daily.alias("curr")
    prev = daily.select(
        F.date_add(F.col("event_date"), 1).alias("next_event_date"),
        F.col("repo_id"),
        F.col("event_count").alias("prev_count"),
    ).alias("prev")
    joined = (
        curr.join(
            prev,
            (F.col("curr.repo_id") == F.col("prev.repo_id"))
            & (F.col("curr.event_date") == F.col("prev.next_event_date")),
            how="left",
        )
        .select(
            F.col("curr.event_date").alias("event_date"),
            F.col("curr.repo_id").alias("repo_id"),
            F.col("curr.event_count").alias("event_count"),
            F.coalesce(F.col("prev.prev_count"), F.lit(0)).cast("bigint").alias("previous_day_event_count"),
        )
        .withColumn(
            "relative_growth",
            F.when(
                F.col("previous_day_event_count") > 0,
                (F.col("event_count") - F.col("previous_day_event_count")).cast("double")
                / F.col("previous_day_event_count").cast("double"),
            ).otherwise(F.lit(None).cast("double")),
        )
    )
    rank_window = Window.partitionBy("event_date").orderBy(
        F.when(F.col("relative_growth").isNull(), F.lit(1)).otherwise(F.lit(0)).asc(),
        F.col("relative_growth").desc_nulls_last(),
        F.col("event_count").desc(),
        F.col("repo_id").asc(),
    )
    return (
        joined.withColumn("growth_rank", F.row_number().over(rank_window).cast("bigint"))
        .select(
            "event_date",
            "repo_id",
            "event_count",
            "previous_day_event_count",
            "relative_growth",
            "growth_rank",
        )
        .orderBy("event_date", "growth_rank", "repo_id")
    )


def unpersist_community_tables(prepared):
    """Release any persisted DataFrames created by prepare_community_tables."""
    if not prepared:
        return
    for frame in prepared.get("frames", {}).values():
        frame.unpersist()


def prepare_community_tables(spark, config):
    """Materialize and validate Owner-C Gold DataFrames before any Iceberg write."""
    from pyspark import StorageLevel
    from pyspark.sql import functions as F

    catalog_name = config["iceberg"]["catalog_name"]
    silver_events = spark.table(_qualified_table(catalog_name, "silver", "events"))
    pr_events = spark.table(_qualified_table(catalog_name, "silver", "pull_request_events"))
    issue_comments = spark.table(_qualified_table(catalog_name, "silver", "issue_comment_events"))
    issues_events = spark.table(_qualified_table(catalog_name, "silver", "issues_events"))

    frames = {
        "community_development_daily": _build_community_development_df(silver_events).persist(StorageLevel.DISK_ONLY),
        "issue_pr_relationships_daily": _build_issue_pr_relationships_df(pr_events, issue_comments, issues_events).persist(
            StorageLevel.DISK_ONLY
        ),
        "repository_growth_daily": _build_repository_growth_df(silver_events).persist(StorageLevel.DISK_ONLY),
    }

    try:
        expected_counts = {}
        for entity, frame in frames.items():
            expected_counts[entity] = frame.count()
            invalid = frame.where(F.col("event_date").isNull() | F.col("repo_id").isNull()).count()
            if invalid:
                raise ValueError(f"Found {invalid} invalid gold.{entity} row(s) with missing event_date or repo_id")
        for entity in ("community_development_daily", "repository_growth_daily"):
            if not expected_counts[entity]:
                raise ValueError(f"No rows produced for gold.{entity}")
        return {"frames": frames, "expected_counts": expected_counts}
    except Exception:
        for frame in frames.values():
            frame.unpersist()
        raise


def commit_community_tables(spark, config, prepared):
    """Write validated Owner-C Gold DataFrames to Iceberg and collect table evidence."""
    from pyspark.sql import functions as F

    frames = prepared["frames"]
    expected_counts = prepared["expected_counts"]
    tables = _ensure_community_tables(spark, config)
    evidence = {}
    for entity, frame in frames.items():
        table = tables[entity]
        frame.writeTo(table).overwrite(F.lit(True))
        spark.catalog.refreshTable(table)
        written = spark.table(table)
        written_count = written.count()
        if written_count != expected_counts[entity]:
            raise ValueError(f"Gold Iceberg count mismatch for gold.{entity} after commit")
        partitions = {
            str(r["event_date"]): r["count"]
            for r in written.groupBy("event_date").count().collect()
        }
        partition_fields = spark.table(table + ".partitions").schema["partition"].dataType.fieldNames()
        data_files = [r["file_path"] for r in spark.table(table + ".files").select("file_path").collect()]
        evidence[entity] = {
            "table": table.replace("`", ""),
            "row_count": written_count,
            "partitions": partitions,
            "partition_fields": partition_fields,
            "data_files": data_files,
        }
    return evidence


def build_community_tables(spark, config):
    """Build and idempotently replace the three Owner-C Gold tables in Iceberg."""
    prepared = prepare_community_tables(spark, config)
    try:
        return commit_community_tables(spark, config, prepared)
    finally:
        unpersist_community_tables(prepared)
