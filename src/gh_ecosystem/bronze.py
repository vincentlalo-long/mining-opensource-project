"""Read raw GH Archive archives with Spark and replace Iceberg day partitions."""

import argparse
import json
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import unquote, urlparse

from gh_ecosystem.contracts import bronze_projection, utc_timestamp
from gh_ecosystem.ingest import EXPERIMENT_COLUMNS, load_config, parse_hour, read_csv, read_manifest, utc_now, write_csv
from gh_ecosystem.spark_runtime import create_spark, distribute_package, sql_identifier


ROOT = Path(__file__).resolve().parents[2]


def resolve_path(value):
    path = Path(value)
    return path if path.is_absolute() else ROOT / path


def extract_event_date(created_at_str):
    return utc_timestamp(created_at_str)[:10]


def project_line(line, source_file, ingested_at, contract):
    """Validate on the executor without Spark JSON's implicit type coercion."""
    try:
        record = bronze_projection(json.loads(line), source_file, ingested_at, contract)
        for name, spec in contract["bronze"]["columns"].items():
            if spec["type"] == "timestamp":
                record[name] = datetime.fromisoformat(record[name].replace("Z", "+00:00"))
        return record
    except (ValueError, TypeError, KeyError, OverflowError) as error:
        raise ValueError(f"Contract violation in {source_file}: {error}") from error


def select_sources(config, hour=None):
    manifest = read_manifest(resolve_path(config["inspection"]["manifest_path"]))
    if hour is not None:
        parse_hour(hour)
        if hour not in manifest or manifest[hour]["status"] != "ok":
            raise ValueError(f"Raw hour {hour} is not verified; run make ingest HOUR={hour}")
        hours = [hour]
    else:
        hours = sorted((h for h, row in manifest.items() if row["status"] == "ok"), key=parse_hour)
    if not hours:
        raise ValueError("No verified raw archives; run make ingest first")
    raw = config["storage"]["spark_raw_dir"]
    if "://" not in raw:
        raw = resolve_path(raw).as_posix()
    sources = []
    for selected in hours:
        row = manifest[selected]
        stamp = row.get("ingested_at") or row.get("downloaded_at")
        if not stamp:
            raise ValueError(f"Manifest has no ingestion timestamp for {selected}; run make ingest")
        source_file = row.get("source_url") or config["source"]["base_url"].rstrip("/") + f"/{selected}.json.gz"
        sources.append({"hour": selected, "path": raw.rstrip("/") + f"/{selected}.json.gz",
                        "source_file": source_file,
                        "ingested_at": utc_timestamp(stamp)})
    return sources


def project_partition(rows, sources, contract):
    by_name = {s["hour"] + ".json.gz": s for s in sources}
    for row in rows:
        if not row.value.strip():
            continue
        name = unquote(urlparse(row.raw_file).path).rsplit("/", 1)[-1]
        source = by_name[name]
        yield project_line(row.value, source["source_file"], source["ingested_at"], contract)


def bronze_schema(contract):
    from pyspark.sql.types import LongType, StringType, StructField, StructType, TimestampType
    kinds = {"string": StringType, "long": LongType, "timestamp": TimestampType}
    return StructType([StructField(name, kinds[spec["type"]](), spec["nullable"])
                       for name, spec in contract["bronze"]["columns"].items()])


def day_predicate(dates):
    from pyspark.sql import functions as F
    predicate = F.lit(False)
    for value in sorted(dates):
        start = datetime.fromisoformat(value).replace(tzinfo=timezone.utc)
        predicate = predicate | ((F.col("created_at") >= F.lit(start)) &
                                 (F.col("created_at") < F.lit(start + timedelta(days=1))))
    return predicate


def replace_sources(spark, incoming, source_files, table, contract, config):
    """Rebuild affected days, retaining rows belonging to other source archives.

    Explicit overwrite predicates also delete days that have become empty.
    Materialize before writing so validation failure cannot replace a snapshot.
    """
    from pyspark import StorageLevel
    from pyspark.sql import functions as F
    catalog = sql_identifier(config["iceberg"]["catalog_name"])
    schema_name, table_name = contract["bronze"]["name"].split(".")
    namespace = catalog + "." + sql_identifier(schema_name)
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {namespace}")
    fields = ", ".join(f"{sql_identifier(name)} {spec['type']}" +
                       ("" if spec["nullable"] else " NOT NULL")
                       for name, spec in contract["bronze"]["columns"].items())
    spark.sql(f"CREATE TABLE IF NOT EXISTS {table} ({fields}) USING iceberg "
              "PARTITIONED BY (days(created_at)) "
              "TBLPROPERTIES ('format-version'='2', 'write.format.default'='parquet')")
    existing = spark.table(table)
    old_sources = existing.where(F.col("source_file").isin(source_files))
    dates = {r[0].isoformat() for r in incoming.select(F.to_date("created_at")).distinct().collect()}
    dates.update(r[0].isoformat() for r in old_sources.select(F.to_date("created_at")).distinct().collect())
    if not dates:
        return
    affected = day_predicate(dates)
    retained = existing.where(affected & ~F.col("source_file").isin(source_files))
    replacement = retained.unionByName(incoming).persist(StorageLevel.DISK_ONLY)
    try:
        replacement.count()
        replacement.writeTo(table).overwrite(affected)
    finally:
        replacement.unpersist()


def record_evidence(config, config_path, result):
    result["config"] = Path(config_path).as_posix()
    path = resolve_path(config["bronze"]["evidence_path"])
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(result, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    csv_path = resolve_path(config["inspection"]["experiments_path"])
    rows = read_csv(csv_path, EXPERIMENT_COLUMNS)
    for metric, value in (("bronze.raw_event_count", result["total_events"]),
                          ("bronze.table_event_count", result["table_count"]),
                          ("bronze.trino_event_count", result["trino_count"])):
        rows.append({"experiment_id": "ISSUE-13", "run_id": result["run_id"],
                     "recorded_at": result["recorded_at"], "config": result["config"],
                     "source_file": ";".join(result["source_files"]), "metric": metric,
                     "value": value, "unit": "events"})
    write_csv(csv_path, EXPERIMENT_COLUMNS, rows)


def build_bronze(config_path, hour=None, *, spark=None):
    from pyspark import StorageLevel
    from pyspark.sql import functions as F
    config = load_config(config_path)
    contract = load_config(resolve_path(config["inspection"]["contract_path"]))
    sources = select_sources(config, hour)
    owns_session = spark is None
    spark = create_spark(config) if owns_session else spark
    incoming = None
    package_resource = None
    try:
        package_resource = distribute_package(spark)
        text = spark.read.text([s["path"] for s in sources]).withColumn("raw_file", F.input_file_name())
        records = text.rdd.mapPartitions(lambda rows: project_partition(rows, sources, contract))
        incoming = spark.createDataFrame(records, bronze_schema(contract)).persist(StorageLevel.DISK_ONLY)
        raw_count = text.where(F.length(F.trim("value")) > 0).count()
        if incoming.count() != raw_count:
            raise ValueError("Raw/Spark projection count mismatch")
        table = ".".join(sql_identifier(part) for part in
                         [config["iceberg"]["catalog_name"], *contract["bronze"]["name"].split(".")])
        source_files = [s["source_file"] for s in sources]
        replace_sources(spark, incoming, source_files, table, contract, config)
        spark.catalog.refreshTable(table)
        written = spark.table(table)
        if written.where(F.col("source_file").isin(source_files)).count() != raw_count:
            raise ValueError("Raw/Iceberg source count mismatch after commit")
        partitions = {str(r["event_date"]): r["count"] for r in
                      written.groupBy(F.to_date("created_at").alias("event_date")).count().collect()}
        partition_fields = spark.table(table + ".partitions").schema["partition"].dataType.fieldNames()
        result = {"status": "success", "run_id": str(uuid.uuid4()), "recorded_at": utc_now(),
                  "table": table.replace("`", ""), "hours_processed": [s["hour"] for s in sources],
                  "source_files": source_files, "total_events": raw_count, "table_count": written.count(),
                  "partitions": partitions, "partition_fields": partition_fields,
                  "data_files": [r["file_path"] for r in spark.table(table + ".files").select("file_path").collect()]}
        from gh_ecosystem.spark_result import emit_result
        emit_result("BRONZE_RESULT=", result)
        return result
    finally:
        if incoming is not None:
            incoming.unpersist()
        if owns_session:
            spark.stop()
        if package_resource is not None:
            package_resource.cleanup()


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", required=True, type=Path)
    parser.add_argument("--hour", help="Only replace this verified raw archive")
    args = parser.parse_args(argv)
    build_bronze(args.config, args.hour)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
