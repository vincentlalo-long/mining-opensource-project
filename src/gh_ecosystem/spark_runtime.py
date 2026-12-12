"""Spark configuration for the shared Iceberg JDBC catalog and MinIO."""

import os
import re
import tempfile
import uuid
import zipfile
from pathlib import Path


def sql_identifier(value):
    if not re.fullmatch(r"[a-z][a-z0-9_]*", value):
        raise ValueError(f"Invalid SQL identifier: {value!r}")
    return f"`{value}`"


def spark_settings(config, environ=None):
    environ = os.environ if environ is None else environ
    storage, catalog = config["storage"], config["iceberg"]
    sql_identifier(catalog["catalog_name"])

    def credential(settings, field):
        key = settings[field]
        value = environ.get(key)
        if not value:
            raise ValueError(f"Missing credential environment variable: {key}")
        return value

    access = credential(storage, "s3_access_key_env")
    secret = credential(storage, "s3_secret_key_env")
    user = credential(catalog, "jdbc_user_env")
    password = credential(catalog, "jdbc_password_env")
    prefix = "spark.sql.catalog." + catalog["catalog_name"]
    settings = {
        "spark.sql.session.timeZone": config["spark"]["session_timezone"],
        "spark.sql.shuffle.partitions": str(config["spark"]["shuffle_partitions"]),
        "spark.sql.inMemoryColumnarStorage.batchSize": str(config["spark"]["cache_batch_rows"]),
        "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        "spark.redaction.regex": "(?i)secret|password|token|access[.]?key|access-key|credential",
        prefix: "org.apache.iceberg.spark.SparkCatalog",
        prefix + ".type": catalog["catalog_type"],
        prefix + ".uri": catalog["jdbc_uri"],
        prefix + ".jdbc.user": user,
        prefix + ".jdbc.password": password,
        # Trino's existing JDBC tables use the original (V0) catalog schema.
        prefix + ".jdbc.schema-version": "V0",
        prefix + ".warehouse": catalog["warehouse"],
        prefix + ".io-impl": "org.apache.iceberg.aws.s3.S3FileIO",
        prefix + ".s3.endpoint": storage["s3_endpoint"],
        prefix + ".client.region": storage["s3_region"],
        prefix + ".s3.path-style-access": str(storage["s3_path_style_access"]).lower(),
        prefix + ".s3.access-key-id": access,
        prefix + ".s3.secret-access-key": secret,
        "spark.hadoop.fs.s3a.endpoint": storage["s3_endpoint"],
        "spark.hadoop.fs.s3a.endpoint.region": storage["s3_region"],
        "spark.hadoop.fs.s3a.path.style.access": str(storage["s3_path_style_access"]).lower(),
        "spark.hadoop.fs.s3a.connection.ssl.enabled": str(storage["s3_endpoint"].startswith("https:")).lower(),
        "spark.hadoop.fs.s3a.aws.credentials.provider": "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
        "spark.hadoop.fs.s3a.access.key": access,
        "spark.hadoop.fs.s3a.secret.key": secret,
    }
    if config["spark"]["session_timezone"] != "UTC":
        raise ValueError("Spark requires spark.session_timezone=UTC")
    if config["spark"]["master"].startswith("spark://"):
        if config.get("deployment", {}).get("mode") == "aws":
            settings["spark.dynamicAllocation.enabled"] = "false"
        settings["spark.cores.max"] = str(config["spark"]["executor_cores"] * config["spark"]["executor_instances"])
    return settings


def create_spark(config, app_name="gh-bronze"):
    from pyspark.sql import SparkSession
    builder = SparkSession.builder.appName(app_name).master(config["spark"]["master"])
    for name, value in spark_settings(config).items():
        builder = builder.config(name, value)
    return builder.getOrCreate()


def distribute_package(spark):
    """Ship the same Python package to standalone Spark workers."""
    package = Path(__file__).resolve().parent
    if package.parent.is_file() and package.parent.suffix == ".zip":
        spark.sparkContext.addPyFile(str(package.parent))
        return None
    resource = tempfile.TemporaryDirectory(prefix="gh-spark-")
    path = Path(resource.name) / f"gh_ecosystem_{uuid.uuid4().hex}.zip"
    with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED) as archive:
        for source in package.rglob("*.py"):
            archive.write(source, "gh_ecosystem/" + source.relative_to(package).as_posix())
    spark.sparkContext.addPyFile(str(path))
    return resource
