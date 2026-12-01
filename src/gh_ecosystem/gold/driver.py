"""Spark/Iceberg gold driver: computes and materializes daily event volume."""

import argparse
import json
import uuid
from pathlib import Path

from gh_ecosystem.bronze import resolve_path
from gh_ecosystem.ingest import EXPERIMENT_COLUMNS, load_config, read_csv, utc_now, write_csv
from gh_ecosystem.spark_runtime import create_spark, distribute_package, sql_identifier


ROOT = Path(__file__).resolve().parents[3]


def _ensure_gold_table(spark, catalog_name):
    catalog = sql_identifier(catalog_name)
    namespace = f"{catalog}.{sql_identifier('gold')}"
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {namespace}")

    table = f"{namespace}.{sql_identifier('event_volume_daily')}"
    spark.sql(
        f"CREATE TABLE IF NOT EXISTS {table} ("
        "event_date date NOT NULL, "
        "event_type string NOT NULL, "
        "event_count bigint NOT NULL"
        ") USING iceberg "
        "PARTITIONED BY (event_date) "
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
    metrics = [
        ("gold.metric_row_count", result["total_metric_rows"], "rows"),
        ("gold.event_count", result["total_event_count"], "events"),
    ]
    if "trino_row_count" in result:
        metrics.append(("gold.trino_row_count", result["trino_row_count"], "rows"))
    if "trino_event_count" in result:
        metrics.append(("gold.trino_event_count", result["trino_event_count"], "events"))
    for metric, value, unit in metrics:
        rows.append({
            "experiment_id": "ISSUE-14",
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
    package_resource = None

    try:
        package_resource = distribute_package(spark)
        silver_df = spark.table(silver_table)
        silver_count = silver_df.count()
        if not silver_count:
            raise ValueError(f"No silver events found in {silver_table.replace('`', '')}")

        invalid_count = silver_df.where(
            F.col("created_at").isNull()
            | F.col("event_type").isNull()
            | (F.length(F.trim("event_type")) == 0)
        ).count()
        if invalid_count:
            raise ValueError(f"Found {invalid_count} silver events with missing created_at or event_type")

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

        # Materialize before overwriting the Iceberg snapshot
        expected_rows = aggregated.count()
        expected_events = int(aggregated.agg(F.coalesce(F.sum("event_count"), F.lit(0))).first()[0])
        if expected_events != silver_count:
            raise ValueError(f"Silver/Gold event count mismatch: silver={silver_count}, gold={expected_events}")

        gold_table = _ensure_gold_table(spark, catalog_name)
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

        result = {
            "status": "success",
            "run_id": str(uuid.uuid4()),
            "recorded_at": utc_now(),
            "zone": "gold",
            "metric": "event_volume_daily",
            "source_table": silver_table.replace("`", ""),
            "table": gold_table.replace("`", ""),
            "total_metric_rows": written_rows,
            "total_event_count": written_events,
            "partitions": partitions,
            "partition_fields": partition_fields,
            "data_files": data_files,
        }
        print("GOLD_RESULT=" + json.dumps(result, ensure_ascii=False), flush=True)
        return result
    finally:
        if aggregated is not None:
            aggregated.unpersist()
        if owns_session:
            spark.stop()
        if package_resource is not None:
            package_resource.cleanup()


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", required=True, type=Path)
    args = parser.parse_args(argv)
    build_gold(args.config)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
