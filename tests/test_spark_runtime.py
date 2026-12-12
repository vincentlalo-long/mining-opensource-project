"""Runtime config is shared, explicit, and does not expose credentials in CLI arguments."""

import copy
import os
import sys
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from gh_ecosystem.ingest import load_config
from gh_ecosystem import spark_runtime


LOCAL = load_config(Path(__file__).resolve().parents[1] / "config/contract-local.example.yml")
ENV = {"AWS_ACCESS_KEY_ID": "test-key", "AWS_SECRET_ACCESS_KEY": "test-secret",
       "ICEBERG_JDBC_USER": "test-user", "ICEBERG_JDBC_PASSWORD": "test-password"}


class SparkRuntimeTests(unittest.TestCase):
    def test_create_spark_accepts_app_name_and_keeps_bronze_default(self):
        for app_name in (None, "gh-silver", "gh-gold"):
            with self.subTest(app_name=app_name):
                builder = MagicMock()
                builder.appName.return_value = builder
                builder.master.return_value = builder
                builder.config.return_value = builder
                modules = {"pyspark": SimpleNamespace(),
                           "pyspark.sql": SimpleNamespace(SparkSession=SimpleNamespace(builder=builder))}
                with patch.dict(sys.modules, modules), patch.dict(os.environ, ENV):
                    kwargs = {} if app_name is None else {"app_name": app_name}
                    self.assertEqual(spark_runtime.create_spark(LOCAL, **kwargs), builder.getOrCreate.return_value)
                builder.appName.assert_called_once_with(app_name or "gh-bronze")

    def test_catalog_and_raw_reader_share_configured_credentials_and_endpoints(self):
        config = copy.deepcopy(LOCAL)
        config["storage"]["s3_endpoint"] = "http://custom-minio:9000"
        config["iceberg"]["catalog_name"] = "custom_catalog"
        settings = spark_runtime.spark_settings(config, ENV)
        prefix = "spark.sql.catalog.custom_catalog"
        self.assertEqual(settings[prefix], "org.apache.iceberg.spark.SparkCatalog")
        self.assertEqual(settings[prefix + ".type"], "jdbc")
        self.assertEqual(settings[prefix + ".jdbc.schema-version"], "V0")
        self.assertEqual(settings[prefix + ".jdbc.password"], "test-password")
        self.assertEqual(settings[prefix + ".s3.endpoint"], "http://custom-minio:9000")
        self.assertEqual(settings["spark.hadoop.fs.s3a.endpoint"], "http://custom-minio:9000")
        self.assertEqual(settings["spark.sql.session.timeZone"], "UTC")
        self.assertIn("secret", settings["spark.redaction.regex"])

    def test_missing_credential_reports_only_the_environment_variable_name(self):
        with self.assertRaisesRegex(ValueError, "ICEBERG_JDBC_PASSWORD"):
            spark_runtime.spark_settings(LOCAL, {k: v for k, v in ENV.items() if k != "ICEBERG_JDBC_PASSWORD"})

    def test_aws_uses_session_credentials_from_separate_sdk_environment_providers(self):
        config = copy.deepcopy(LOCAL)
        config["deployment"] = {"mode": "aws", "warehouse_scope": "demo"}
        config["iceberg"]["warehouse"] = "s3://fixture-curated/warehouse/demo/generation-1"
        config["storage"].update(s3_path_style_access=False, s3_region="ap-southeast-1")
        config["storage"].pop("s3_endpoint")

        with self.assertRaisesRegex(ValueError, "AWS_SESSION_TOKEN"):
            spark_runtime.spark_settings(config, ENV)
        settings = spark_runtime.spark_settings(config, {**ENV, "AWS_SESSION_TOKEN": "fake-session"})
        prefix = "spark.sql.catalog." + config["iceberg"]["catalog_name"]
        self.assertEqual(settings["spark.hadoop.fs.s3a.aws.credentials.provider"],
                         "com.amazonaws.auth.EnvironmentVariableCredentialsProvider")
        self.assertEqual(settings[prefix + ".client.credentials-provider"],
                         "software.amazon.awssdk.auth.credentials.EnvironmentVariableCredentialsProvider")
        self.assertEqual(settings[prefix + ".warehouse"], config["iceberg"]["warehouse"])
        self.assertEqual(settings[prefix + ".jdbc.schema-version"], "V0")
        for value in ("test-key", "test-secret", "fake-session"):
            self.assertNotIn(value, settings.values())

    def test_variable_payload_cache_batches_and_standalone_cores_follow_config(self):
        config = copy.deepcopy(LOCAL)
        config["spark"].update(cache_batch_rows=128, master="spark://master:7077", executor_cores=2, executor_instances=3)
        settings = spark_runtime.spark_settings(config, ENV)
        self.assertEqual(settings["spark.sql.inMemoryColumnarStorage.batchSize"], "128")
        self.assertEqual(settings["spark.cores.max"], "6")

    def test_identifiers_are_validated_before_being_used_in_sql(self):
        with self.assertRaises(ValueError):
            spark_runtime.sql_identifier("bronze; DROP TABLE events")
        self.assertEqual(spark_runtime.sql_identifier("gh_ecosystem"), "`gh_ecosystem`")

    def test_distributed_package_stays_available_until_the_job_finishes(self):
        paths = []
        spark = SimpleNamespace(sparkContext=SimpleNamespace(addPyFile=paths.append))
        resources = [spark_runtime.distribute_package(spark) for _ in range(2)]
        try:
            self.assertTrue(all(Path(path).is_file() for path in paths))
            self.assertNotEqual(Path(paths[0]).name, Path(paths[1]).name)
        finally:
            for resource in resources:
                if resource is not None:
                    resource.cleanup()
