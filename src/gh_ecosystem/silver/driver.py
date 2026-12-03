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
from gh_ecosystem.spark_runtime import create_spark, distribute_package, sql_identifier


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
    return StructType([
        *(common_schema[name] for name in table["common_columns"]),
        *(
            StructField(name, kinds[spec["type"]](), spec["nullable"])
            for name, spec in table["payload_columns"].items()
        ),
    ])


def _location_clause(config, zone, entity):
    """Return an Iceberg LOCATION clause pointing to the zone bucket when using S3 warehouse."""
    warehouse = config["iceberg"]["warehouse"]
    if not warehouse.startswith("s3://"):
        return ""
    bucket = config["storage"]["buckets"][zone]
    if not re.fullmatch(r"[a-z0-9][a-z0-9_-]*", bucket):
        raise ValueError(f"Invalid S3 bucket name: {bucket!r}")
    if not re.fullmatch(r"[a-z][a-z0-9_]*", entity):
        raise ValueError(f"Invalid table entity name: {entity!r}")
    return f" LOCATION 's3://{bucket}/{entity}'"


def _hash_partition(rows):
    for row in rows:
        record = row.asDict(recursive=False)
        record["_content_hash"] = canonical_content_hash(record)
        yield record


def _extract_typed_partition(rows, table):
    for row in rows:
        yield extract_typed_event(row.asDict(recursive=False), table)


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
    from pyspark.sql.types import StringType, StructField, StructType

    config = load_config(config_path)
    contract = load_config(resolve_path(config["inspection"]["contract_path"]))
    catalog_name = config["iceberg"]["catalog_name"]
    bronze_table = ".".join(
        sql_identifier(part) for part in [catalog_name, *contract["bronze"]["name"].split(".")]
    )

    owns_session = spark is None
    spark = create_spark(config, app_name="gh-silver") if owns_session else spark
    hashed = None
    deduped = None
    typed = {}
    conflicts_df = None
    package_resource = None

    try:
        package_resource = distribute_package(spark)
        bronze_df = spark.table(bronze_table)
        bronze_columns = list(contract["bronze"]["columns"].keys())
        bronze_df = bronze_df.select(*bronze_columns)

        common_schema = bronze_schema(contract)
        hashed_schema = StructType([
            *common_schema.fields,
            StructField("_content_hash", StringType(), False),
        ])
        hashed = spark.createDataFrame(
            bronze_df.rdd.mapPartitions(_hash_partition),
            hashed_schema,
        ).persist(StorageLevel.DISK_ONLY)

        total_bronze_records = hashed.count()
        if not total_bronze_records:
            raise ValueError(f"No bronze records found in {bronze_table.replace('`', '')}")

        # Global deduplication per contract dedup_winner
        winner_window = Window.partitionBy("event_id").orderBy(
            F.col("ingested_at").asc(),
            F.col("source_file").asc(),
            F.col("_content_hash").asc(),
        )
        deduped = (
            hashed.withColumn("_rn", F.row_number().over(winner_window))
            .where(F.col("_rn") == 1)
            .drop("_rn", "_content_hash")
            .persist(StorageLevel.DISK_ONLY)
        )

        conflicts_df = (
            hashed.groupBy("event_id")
            .agg(
                F.count(F.lit(1)).alias("occurrences"),
                F.array_sort(F.collect_set("_content_hash")).alias("distinct_hashes"),
                F.collect_list("source_file").alias("source_files"),
            )
            .where(F.size("distinct_hashes") > 1)
            .persist(StorageLevel.DISK_ONLY)
        )

        # Materialize deduped and conflicts, then release hashed immediately to bound local disk usage
        source_counts = {row.event_type: row["count"] for row in deduped.groupBy("event_type").count().collect()}
        total_silver_events = sum(source_counts.values())
        conflicts_detected = conflicts_df.count()
        hashed.unpersist()
        hashed = None

        # Validate every typed payload before publishing any replacement snapshot.
        for table in contract["silver"]:
            if "payload_columns" not in table:
                continue
            event_type = table["event_type"]
            schema = typed_event_schema(table, common_schema)
            expected = source_counts.get(event_type, 0)
            if expected:
                source_rows = deduped.where(F.col("event_type") == event_type).select(*table["common_columns"], "payload")
                rows = source_rows.rdd.mapPartitions(lambda records, spec=table: _extract_typed_partition(records, spec))
                frame = spark.createDataFrame(rows, schema).persist(StorageLevel.DISK_ONLY)
            else:
                frame = spark.createDataFrame([], schema)
            typed[event_type] = (table, frame)
            if expected and frame.count() != expected:
                raise ValueError(f"{table['name']} extraction count mismatch for {event_type}")

        duplicate_count = total_bronze_records - total_silver_events
        events_table, conflicts_table = _ensure_silver_tables(spark, config, contract)
        typed_identifiers = {
            event_type: _ensure_typed_table(spark, config, table, frame.schema)
            for event_type, (table, frame) in typed.items()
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
        for event_type, (table, frame) in typed.items():
            identifier = typed_identifiers[event_type]
            frame.writeTo(identifier).overwrite(F.lit(True))
            spark.catalog.refreshTable(identifier)
            count = spark.table(identifier).count()
            expected = written_counts.get(event_type, 0)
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
        print("SILVER_RESULT=" + json.dumps(result, ensure_ascii=False), flush=True)
        return result
    finally:
        for _, frame in typed.values():
            frame.unpersist()
        for frame in (conflicts_df, deduped, hashed):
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
