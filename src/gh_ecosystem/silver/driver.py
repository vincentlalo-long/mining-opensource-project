"""Spark/Iceberg silver driver: global deduplication and typed event extraction."""

import argparse
import hashlib
import json
import re
import uuid
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

from gh_ecosystem.bronze import bronze_schema, resolve_path
from gh_ecosystem.contracts import utc_timestamp
from gh_ecosystem.ingest import EXPERIMENT_COLUMNS, load_config, read_csv, utc_now, write_csv
from gh_ecosystem.silver.events import extract_typed_event
from gh_ecosystem.spark_runtime import create_spark, distribute_package, iceberg_warehouse, sql_identifier


ROOT = Path(__file__).resolve().parents[3]

def _canonical_created_at(value):
    if isinstance(value, datetime):
        return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")
    return utc_timestamp(value)


def canonical_content_hash(record):
    """SHA-256 of canonical JSON of all bronze event columns except ingested_at/source_file."""
    content = {
        "event_id": str(record["event_id"]),
        "event_type": str(record["event_type"]),
        "actor_id": int(record["actor_id"]),
        "repo_id": int(record["repo_id"]),
        "org_id": int(record["org_id"]) if record.get("org_id") is not None else None,
        "created_at": _canonical_created_at(record["created_at"]),
        "payload": record["payload"],
    }
    canonical_json = json.dumps(content, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(canonical_json.encode("utf-8")).hexdigest()


def deduplicate_records(records):
    """Pure-Python reference deduplication by event_id with contract dedup_winner tie-breaking.

    Rule: earliest ingested_at, then lexical source_file, then SHA-256 of canonical content.
    Retains conflict evidence when duplicate event_ids have differing content.
    """
    grouped = defaultdict(list)
    for record in records:
        event_id = str(record["event_id"])
        grouped[event_id].append(record)

    deduped = []
    conflicts = []

    for event_id, candidates in grouped.items():
        if len(candidates) == 1:
            deduped.append(candidates[0])
            continue

        hashes = {canonical_content_hash(c) for c in candidates}
        if len(hashes) > 1:
            conflicts.append({
                "event_id": event_id,
                "occurrences": len(candidates),
                "distinct_hashes": sorted(hashes),
                "source_files": [c.get("source_file") for c in candidates],
            })

        candidates.sort(
            key=lambda r: (
                r.get("ingested_at", ""),
                r.get("source_file", ""),
                canonical_content_hash(r),
            )
        )
        deduped.append(candidates[0])

    return deduped, conflicts


def typed_event_schema(table, common_schema):
    from pyspark.sql.types import BooleanType, LongType, StringType, StructField, StructType
    kinds = {"string": StringType, "bigint": LongType, "boolean": BooleanType}
    # Payload columns are nullable in Iceberg typed tables to accommodate real GH Archive
    # redacted/empty "{}" payloads while preserving 1-to-1 row counts with silver.events.
    return StructType([
        *(common_schema[name] for name in table["common_columns"]),
        *(
            StructField(name, kinds[spec["type"]](), True)
            for name, spec in table["payload_columns"].items()
        ),
    ])


def _location_clause(config, zone, entity):
    """Keep local zone buckets and cloud curated tables in their configured locations."""
    warehouse = iceberg_warehouse(config)
    if not warehouse.startswith("s3://"):
        return ""
    sql_identifier(entity)
    if config.get("deployment", {}).get("mode") == "aws":
        sql_identifier(zone)
        return f" LOCATION '{warehouse}/{zone}/{entity}'"
    bucket = config["storage"]["buckets"][zone]
    if not re.fullmatch(r"[a-z0-9][a-z0-9_-]*", bucket):
        raise ValueError(f"Invalid S3 bucket name: {bucket!r}")
    return f" LOCATION 's3://{bucket}/{entity}'"


def _hash_partition(rows):
    for row in rows:
        record = row.asDict(recursive=False)
        record["_content_hash"] = canonical_content_hash(record)
        yield record


def _payload_json_schema(table):
    """Build a nested Spark StructType matching table['payload_columns'] plus _corrupt_record."""
    from pyspark.sql.types import ArrayType, BooleanType, LongType, StringType, StructField, StructType

    kinds = {"string": StringType, "bigint": LongType, "boolean": BooleanType}
    tree = {}

    def _insert(node, parts, dtype):
        head = parts[0]
        if len(parts) == 1:
            node[head] = dtype
            return
        child = node.setdefault(head, {})
        if not isinstance(child, dict):
            raise ValueError(f"Conflicting JSON path at {head!r}")
        _insert(child, parts[1:], dtype)

    for spec in table["payload_columns"].values():
        dtype = ArrayType(StringType()) if spec.get("transform") == "array_length" else kinds[spec["type"]]()
        _insert(tree, spec["source"].split("."), dtype)

    def _to_struct(node):
        fields = []
        for name, value in sorted(node.items()):
            field_type = _to_struct(value) if isinstance(value, dict) else value
            fields.append(StructField(name, field_type, True))
        return StructType(fields)

    root = _to_struct(tree)
    return StructType([*root.fields, StructField("_corrupt_record", StringType(), True)])


def _typed_native_frame(source_rows, table):
    """Extract typed columns via Spark SQL JVM JSON parser."""
    from pyspark.sql import functions as F

    json_schema = _payload_json_schema(table)
    parsed_df = source_rows.withColumn(
        "_parsed",
        F.from_json(
            F.col("payload"),
            json_schema,
            {"mode": "PERMISSIVE", "columnNameOfCorruptRecord": "_corrupt_record"},
        ),
    )

    select_exprs = [F.col(name) for name in table["common_columns"]]
    for col_name, spec in table["payload_columns"].items():
        expr = F.col("_parsed")
        for part in spec["source"].split("."):
            expr = expr.getField(part)
        if spec.get("transform") == "array_length":
            out_expr = F.when(expr.isNull(), F.lit(None).cast("bigint")).otherwise(F.size(expr).cast("bigint"))
        else:
            out_expr = expr
        select_exprs.append(out_expr.alias(col_name))

    return parsed_df.select(*select_exprs)


def _validate_all_typed_single_pass(deduped, typed_specs, source_counts):
    """Validate all typed event payloads in ONE pass over deduped (zero DISK_ONLY cache)."""
    from pyspark.sql import functions as F

    active_specs = [t for t in typed_specs if source_counts.get(t["event_type"], 0)]
    if not active_specs:
        return

    is_empty_payload = F.trim(F.col("payload")) == F.lit("{}")
    suspect_expr = F.lit(False)
    for table in active_specs:
        json_schema = _payload_json_schema(table)
        parsed = F.from_json(
            F.col("payload"),
            json_schema,
            {"mode": "PERMISSIVE", "columnNameOfCorruptRecord": "_corrupt_record"},
        )
        invalid = parsed.isNull() | parsed.getField("_corrupt_record").isNotNull()
        for spec in table["payload_columns"].values():
            if not spec["nullable"]:
                expr = parsed
                for part in spec["source"].split("."):
                    expr = expr.getField(part)
                invalid = invalid | ((~is_empty_payload) & expr.isNull())
        suspect_expr = F.when(F.col("event_type") == table["event_type"], invalid).otherwise(suspect_expr)

    active_types = [t["event_type"] for t in active_specs]
    spec_by_type = {t["event_type"]: t for t in active_specs}
    bad_rows = (
        deduped.where(F.col("event_type").isin(active_types))
        .where(suspect_expr)
        .select("event_id", "event_type", "actor_id", "repo_id", "org_id", "created_at", "payload")
        .limit(1)
        .collect()
    )
    if bad_rows:
        record = bad_rows[0].asDict(recursive=False)
        extract_typed_event(record, spec_by_type[record["event_type"]])
        raise ValueError(
            f"{record['event_type']} event_id={record['event_id']} payload failed Spark JSON validation"
        )


def _ensure_silver_tables(spark, config, contract):
    catalog = sql_identifier(config["iceberg"]["catalog_name"])
    namespace = f"{catalog}.{sql_identifier('silver')}"
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {namespace}")

    events_table = f"{namespace}.{sql_identifier('events')}"
    bronze_fields = ", ".join(
        f"{sql_identifier(name)} {spec['type']}" + ("" if spec["nullable"] else " NOT NULL")
        for name, spec in contract["bronze"]["columns"].items()
    )
    spark.sql(
        f"CREATE TABLE IF NOT EXISTS {events_table} ({bronze_fields}) USING iceberg "
        "PARTITIONED BY (days(created_at))"
        f"{_location_clause(config, 'silver', 'events')} "
        "TBLPROPERTIES ('format-version'='2', 'write.format.default'='parquet')"
    )

    conflicts_table = f"{namespace}.{sql_identifier('conflicts')}"
    spark.sql(
        f"CREATE TABLE IF NOT EXISTS {conflicts_table} ("
        "event_id string NOT NULL, "
        "occurrences bigint NOT NULL, "
        "distinct_hashes array<string> NOT NULL, "
        "source_files array<string> NOT NULL"
        ") USING iceberg"
        f"{_location_clause(config, 'silver', 'conflicts')} "
        "TBLPROPERTIES ('format-version'='2', 'write.format.default'='parquet')"
    )
    return events_table, conflicts_table


def _ensure_typed_table(spark, config, table, schema):
    catalog = sql_identifier(config["iceberg"]["catalog_name"])
    zone, entity = table["name"].split(".")
    identifier = f"{catalog}.{sql_identifier(zone)}.{sql_identifier(entity)}"
    columns = ", ".join(
        f"{sql_identifier(field.name)} {field.dataType.simpleString()}" + ("" if field.nullable else " NOT NULL")
        for field in schema
    )
    spark.sql(
        f"CREATE TABLE IF NOT EXISTS {identifier} ({columns}) USING iceberg "
        "PARTITIONED BY (days(created_at))"
        f"{_location_clause(config, zone, entity)} "
        "TBLPROPERTIES ('format-version'='2', 'write.format.default'='parquet')"
    )
    # Evolve existing Iceberg typed tables whose payload columns were previously NOT NULL.
    payload_cols = set(table.get("payload_columns", ()))
    for existing_field in spark.table(identifier).schema:
        if existing_field.name in payload_cols and not existing_field.nullable:
            spark.sql(
                f"ALTER TABLE {identifier} ALTER COLUMN {sql_identifier(existing_field.name)} DROP NOT NULL"
            )
    return identifier


def record_silver_evidence(config, config_path, result):
    result["config"] = Path(config_path).as_posix()
    path = resolve_path(config["silver"]["evidence_path"])
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(result, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    csv_path = resolve_path(config["inspection"]["experiments_path"])
    rows = read_csv(csv_path, EXPERIMENT_COLUMNS)
    source = result["source_table"]
    typed_events = result.get("typed_events", {})
    metrics = [
        ("silver.bronze_records_read", result["bronze_records_read"]),
        ("silver.events_count", result["silver_events_written"]),
        ("silver.push_events_count", result["push_events_written"]),
        ("silver.duplicates_removed", result["duplicates_removed"]),
        ("silver.conflicts_detected", result["conflicts_detected"]),
    ]
    metrics.extend(
        (f"{details['table'].split('.', 1)[1]}_count", details["table_count"])
        for event_type, details in typed_events.items()
        if event_type != "PushEvent"
    )
    if "trino_events_count" in result:
        metrics.append(("silver.trino_events_count", result["trino_events_count"]))
    if "trino_push_events_count" in result:
        metrics.append(("silver.trino_push_events_count", result["trino_push_events_count"]))
    if "trino_conflicts_count" in result:
        metrics.append(("silver.trino_conflicts_count", result["trino_conflicts_count"]))
    metrics.extend(
        (f"silver.trino_{details['table'].rsplit('.', 1)[-1]}_count", details["trino_table_count"])
        for event_type, details in typed_events.items()
        if event_type != "PushEvent" and "trino_table_count" in details
    )
    for metric, value in metrics:
        rows.append({
            "experiment_id": "ISSUE-15" if typed_events else "ISSUE-14",
            "run_id": result["run_id"],
            "recorded_at": result["recorded_at"],
            "config": result["config"],
            "source_file": source,
            "metric": metric,
            "value": value,
            "unit": "events",
        })
    write_csv(csv_path, EXPERIMENT_COLUMNS, rows)


def build_silver(config_path, *, spark=None):
    """Build the common, typed and conflict Iceberg tables from bronze.events."""
    from pyspark import StorageLevel
    from pyspark.sql import Window, functions as F
    from pyspark.sql.types import ArrayType, LongType, StringType, StructField, StructType

    config = load_config(config_path)
    contract = load_config(resolve_path(config["inspection"]["contract_path"]))
    catalog_name = config["iceberg"]["catalog_name"]
    bronze_table = ".".join(
        sql_identifier(part) for part in [catalog_name, *contract["bronze"]["name"].split(".")]
    )

    owns_session = spark is None
    spark = create_spark(config, app_name="gh-silver") if owns_session else spark
    dup_ids = None
    dup_hashed = None
    dup_winners = None
    conflicts_df = None
    package_resource = None

    try:
        bronze_df = spark.table(bronze_table)
        bronze_columns = list(contract["bronze"]["columns"].keys())
        bronze_df = bronze_df.select(*bronze_columns)

        total_bronze_records = bronze_df.count()
        if not total_bronze_records:
            raise ValueError(f"No bronze records found in {bronze_table.replace('`', '')}")

        common_schema = bronze_schema(contract)
        conflicts_schema = StructType([
            StructField("event_id", StringType(), False),
            StructField("occurrences", LongType(), False),
            StructField("distinct_hashes", ArrayType(StringType()), False),
            StructField("source_files", ArrayType(StringType()), False),
        ])

        # Two-branch deduplication: scan only event_id first so unique rows (~99.9%+)
        # bypass Python hashing, Window shuffle, and DISK_ONLY caching completely.
        dup_ids = (
            bronze_df.groupBy("event_id")
            .count()
            .where(F.col("count") > 1)
            .select("event_id")
            .persist(StorageLevel.MEMORY_AND_DISK)
        )
        has_duplicates = dup_ids.limit(1).count() > 0

        if has_duplicates:
            package_resource = distribute_package(spark)
            hashed_schema = StructType([
                *common_schema.fields,
                StructField("_content_hash", StringType(), False),
            ])
            dup_bronze = bronze_df.join(dup_ids, on="event_id", how="left_semi")
            dup_hashed = spark.createDataFrame(
                dup_bronze.rdd.mapPartitions(_hash_partition),
                hashed_schema,
            ).persist(StorageLevel.MEMORY_AND_DISK)

            winner_window = Window.partitionBy("event_id").orderBy(
                F.col("ingested_at").asc(),
                F.col("source_file").asc(),
                F.col("_content_hash").asc(),
            )
            dup_winners = (
                dup_hashed.withColumn("_rn", F.row_number().over(winner_window))
                .where(F.col("_rn") == 1)
                .drop("_rn", "_content_hash")
                .persist(StorageLevel.MEMORY_AND_DISK)
            )
            conflicts_df = (
                dup_hashed.groupBy("event_id")
                .agg(
                    F.count(F.lit(1)).alias("occurrences"),
                    F.array_sort(F.collect_set("_content_hash")).alias("distinct_hashes"),
                    F.collect_list("source_file").alias("source_files"),
                )
                .where(F.size("distinct_hashes") > 1)
                .persist(StorageLevel.MEMORY_AND_DISK)
            )
            conflicts_detected = conflicts_df.count()
            dup_winners.count()
            dup_hashed.unpersist()
            dup_hashed = None

            unique_bronze = bronze_df.join(dup_ids, on="event_id", how="left_anti")
            deduped = unique_bronze.unionByName(dup_winners)
        else:
            conflicts_df = spark.createDataFrame([], conflicts_schema)
            conflicts_detected = 0
            deduped = bronze_df

        typed_specs = [table for table in contract["silver"] if "payload_columns" in table]
        source_counts = {row.event_type: row["count"] for row in deduped.groupBy("event_type").count().collect()}
        total_silver_events = sum(source_counts.values())

        # Fail-fast JVM-native payload validation across all typed tables in ONE pass
        # BEFORE publishing any replacement snapshot (zero DISK_ONLY caching).
        _validate_all_typed_single_pass(deduped, typed_specs, source_counts)

        duplicate_count = total_bronze_records - total_silver_events
        events_table, conflicts_table = _ensure_silver_tables(spark, config, contract)
        typed_identifiers = {
            table["event_type"]: _ensure_typed_table(
                spark, config, table, typed_event_schema(table, common_schema)
            )
            for table in typed_specs
        }

        deduped.writeTo(events_table).overwrite(F.lit(True))
        conflicts_df.writeTo(conflicts_table).overwrite(F.lit(True))
        spark.catalog.refreshTable(events_table)
        spark.catalog.refreshTable(conflicts_table)

        written_events = spark.table(events_table)
        written_conflicts = spark.table(conflicts_table)
        written_counts = {row.event_type: row["count"] for row in written_events.groupBy("event_type").count().collect()}
        conflicts_count_after = written_conflicts.count()
        if written_counts != source_counts or conflicts_count_after != conflicts_detected:
            raise ValueError("Silver Iceberg count mismatch after commit")

        tables = {"events": events_table.replace("`", ""), "conflicts": conflicts_table.replace("`", "")}
        typed_evidence = {}
        # Stream each typed table directly from committed silver.events one at a time.
        for table in typed_specs:
            event_type = table["event_type"]
            identifier = typed_identifiers[event_type]
            expected = written_counts.get(event_type, 0)
            if expected:
                source_rows = written_events.where(F.col("event_type") == event_type).select(
                    *table["common_columns"], "payload"
                )
                typed_df = _typed_native_frame(source_rows, table)
            else:
                typed_df = spark.createDataFrame([], typed_event_schema(table, common_schema))
            typed_df.writeTo(identifier).overwrite(F.lit(True))
            spark.catalog.refreshTable(identifier)
            count = spark.table(identifier).count()
            if count != expected:
                raise ValueError(f"{table['name']} count mismatch for {event_type}: Silver={expected}, typed={count}")
            qualified_name = identifier.replace("`", "")
            tables[table["name"].split(".")[1]] = qualified_name
            typed_evidence[event_type] = {"table": qualified_name, "source_count": expected, "table_count": count}

        partitions = {
            str(r["event_date"]): r["count"]
            for r in written_events.groupBy(F.to_date("created_at").alias("event_date")).count().collect()
        }
        push_partitions = {
            str(r["event_date"]): r["count"]
            for r in spark.table(typed_identifiers["PushEvent"]).groupBy(F.to_date("created_at").alias("event_date")).count().collect()
        }
        partition_fields = spark.table(events_table + ".partitions").schema["partition"].dataType.fieldNames()
        data_files = [r["file_path"] for r in spark.table(events_table + ".files").select("file_path").collect()]

        result = {
            "status": "success",
            "run_id": str(uuid.uuid4()),
            "recorded_at": utc_now(),
            "zone": "silver",
            "source_table": bronze_table.replace("`", ""),
            "tables": tables,
            "typed_events": typed_evidence,
            "bronze_records_read": total_bronze_records,
            "silver_events_written": sum(written_counts.values()),
            "duplicates_removed": duplicate_count,
            "conflicts_detected": conflicts_count_after,
            "push_events_written": typed_evidence["PushEvent"]["table_count"],
            "partitions": partitions,
            "push_partitions": push_partitions,
            "partition_fields": partition_fields,
            "data_files": data_files,
        }
        from gh_ecosystem.spark_result import emit_result
        emit_result("SILVER_RESULT=", result)
        return result
    finally:
        for frame in (conflicts_df, dup_winners, dup_hashed, dup_ids):
            if frame is not None:
                frame.unpersist()
        if owns_session:
            spark.stop()
        if package_resource is not None:
            package_resource.cleanup()


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", required=True, type=Path)
    args = parser.parse_args(argv)
    build_silver(args.config)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
