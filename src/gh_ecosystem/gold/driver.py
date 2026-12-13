"""Spark/Iceberg gold driver: computes and materializes Gold metric tables."""

import argparse
import json
import uuid
from pathlib import Path

from gh_ecosystem.bronze import resolve_path
from gh_ecosystem.gold.community import (
    commit_community_tables,
    prepare_community_tables,
    unpersist_community_tables,
)
from gh_ecosystem.gold.metrics import (
    commit_mandatory_tables,
    prepare_mandatory_tables,
    unpersist_mandatory_tables,
)
from gh_ecosystem.ingest import EXPERIMENT_COLUMNS, load_config, read_csv, utc_now, write_csv
from gh_ecosystem.silver.driver import _location_clause
from gh_ecosystem.spark_runtime import create_spark, sql_identifier


ROOT = Path(__file__).resolve().parents[3]


def _ensure_gold_table(spark, config):
    catalog = sql_identifier(config["iceberg"]["catalog_name"])
    namespace = f"{catalog}.{sql_identifier('gold')}"
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {namespace}")

    table = f"{namespace}.{sql_identifier('event_volume_daily')}"
    spark.sql(
        f"CREATE TABLE IF NOT EXISTS {table} ("
        "event_date date NOT NULL, "
        "event_type string NOT NULL, "
        "event_count bigint NOT NULL"
        ") USING iceberg "
        "PARTITIONED BY (event_date)"
        f"{_location_clause(config, 'gold', 'event_volume_daily')} "
        "TBLPROPERTIES ('format-version'='2', 'write.format.default'='parquet')"
    )
    return table


def record_gold_evidence(config, config_path, result):
    result["config"] = Path(config_path).as_posix()
    path = resolve_path(config["gold"]["evidence_path"])
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(result, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    csv_path = resolve_path(config["inspection"]["experiments_path"])
    rows = read_csv(csv_path, EXPERIMENT_COLUMNS)
    source = result["source_table"]
    community_tables = result.get("community_tables", {})
    mandatory_tables = result.get("mandatory_tables", {})
    if mandatory_tables:
        experiment_id = "ISSUE-16"
    elif community_tables:
        experiment_id = "ISSUE-17"
    else:
        experiment_id = "ISSUE-14"
    metrics = [
        ("gold.metric_row_count", result["total_metric_rows"], "rows"),
        ("gold.event_count", result["total_event_count"], "events"),
    ]
    if "trino_row_count" in result:
        metrics.append(("gold.trino_row_count", result["trino_row_count"], "rows"))
    if "trino_event_count" in result:
        metrics.append(("gold.trino_event_count", result["trino_event_count"], "events"))
    for entity, details in community_tables.items():
        metrics.append((f"gold.{entity}_row_count", details["row_count"], "rows"))
        if "trino_row_count" in details:
            metrics.append((f"gold.trino_{entity}_row_count", details["trino_row_count"], "rows"))
    for entity, details in mandatory_tables.items():
        metrics.append((f"gold.{entity}_row_count", details["row_count"], "rows"))
        if "trino_row_count" in details:
            metrics.append((f"gold.trino_{entity}_row_count", details["trino_row_count"], "rows"))
        if "event_count" in details:
            metrics.append((f"gold.{entity}_event_count", details["event_count"], "events"))
        if "trino_event_count" in details:
            metrics.append((f"gold.trino_{entity}_event_count", details["trino_event_count"], "events"))
    for metric, value, unit in metrics:
        rows.append({
            "experiment_id": experiment_id,
            "run_id": result["run_id"],
            "recorded_at": result["recorded_at"],
            "config": result["config"],
            "source_file": source,
            "metric": metric,
            "value": value,
            "unit": unit,
        })
    write_csv(csv_path, EXPERIMENT_COLUMNS, rows)


def build_gold(config_path, *, spark=None):
    """Build gold.event_volume_daily in Iceberg from silver.events with idempotent replacement."""
    from pyspark import StorageLevel
    from pyspark.sql import functions as F

    config = load_config(config_path)
    catalog_name = config["iceberg"]["catalog_name"]
    silver_table = ".".join(sql_identifier(part) for part in (catalog_name, "silver", "events"))

    owns_session = spark is None
    spark = create_spark(config, app_name="gh-gold") if owns_session else spark
    aggregated = None
    prepared_community = None
    prepared_mandatory = None

    try:
        silver_df = spark.table(silver_table)
        aggregated = (
            silver_df.select(
                F.to_date("created_at").alias("event_date"),
                F.col("event_type"),
            )
            .groupBy("event_date", "event_type")
            .agg(F.count(F.lit(1)).cast("bigint").alias("event_count"))
            .orderBy("event_date", "event_type")
            .persist(StorageLevel.DISK_ONLY)
        )

        # Materialize and validate all Gold frames before overwriting any Iceberg table.
        expected_rows = aggregated.count()
        if not expected_rows:
            raise ValueError(f"No silver events found in {silver_table.replace('`', '')}")

        invalid_groups = aggregated.where(
            F.col("event_date").isNull()
            | F.col("event_type").isNull()
            | (F.length(F.trim("event_type")) == 0)
        ).count()
        if invalid_groups:
            raise ValueError(f"Found {invalid_groups} invalid gold group(s) with missing created_at or event_type")

        expected_events = int(aggregated.agg(F.coalesce(F.sum("event_count"), F.lit(0))).first()[0])
        prepared_community = prepare_community_tables(spark, config)
        prepared_mandatory = prepare_mandatory_tables(spark, config, expected_events=expected_events)

        gold_table = _ensure_gold_table(spark, config)
        aggregated.writeTo(gold_table).overwrite(F.lit(True))

        spark.catalog.refreshTable(gold_table)
        written = spark.table(gold_table)
        written_rows = written.count()
        written_events = int(written.agg(F.coalesce(F.sum("event_count"), F.lit(0))).first()[0])
        if written_rows != expected_rows or written_events != expected_events:
            raise ValueError("Gold Iceberg count mismatch after commit")

        partitions = {
            str(r["event_date"]): r["count"]
            for r in written.groupBy("event_date").count().collect()
        }
        partition_fields = spark.table(gold_table + ".partitions").schema["partition"].dataType.fieldNames()
        data_files = [r["file_path"] for r in spark.table(gold_table + ".files").select("file_path").collect()]

        community_tables = commit_community_tables(spark, config, prepared_community)
        mandatory_tables = commit_mandatory_tables(spark, config, prepared_mandatory)
        tables = {"event_volume_daily": gold_table.replace("`", "")}
        tables.update({entity: details["table"] for entity, details in community_tables.items()})
        tables.update({entity: details["table"] for entity, details in mandatory_tables.items()})

        result = {
            "status": "success",
            "run_id": str(uuid.uuid4()),
            "recorded_at": utc_now(),
            "zone": "gold",
            "metric": "event_volume_daily",
            "source_table": silver_table.replace("`", ""),
            "table": gold_table.replace("`", ""),
            "tables": tables,
            "community_tables": community_tables,
            "mandatory_tables": mandatory_tables,
            "total_metric_rows": written_rows,
            "total_event_count": written_events,
            "partitions": partitions,
            "partition_fields": partition_fields,
            "data_files": data_files,
        }
        from gh_ecosystem.spark_result import emit_result
        emit_result("GOLD_RESULT=", result)
        return result
    finally:
        unpersist_mandatory_tables(prepared_mandatory)
        unpersist_community_tables(prepared_community)
        if aggregated is not None:
            aggregated.unpersist()
        if owns_session:
            spark.stop()


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", required=True, type=Path)
    args = parser.parse_args(argv)
    build_gold(args.config)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
