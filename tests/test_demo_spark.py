"""Tiny real JDBC Iceberg reset check; no S3 or cloud authentication is exercised."""

import hashlib
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from gh_ecosystem import demo
from gh_ecosystem.ingest import load_config


@unittest.skipUnless(os.environ.get('DEMO_SPARK_TEST') == '1', 'use make test-demo-spark')
class DemoSparkTests(unittest.TestCase):
    def test_jdbc_reset_retains_main_raw_and_demo_files_and_rebuilds(self):
        from pyspark.sql import SparkSession
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            warehouse = (root / 'demo').as_uri()
            settings = load_config(Path(__file__).resolve().parents[1] / 'config/aws-demo.example.yml')
            settings['storage']['spark_raw_dir'] = 's3a://fixture/raw'
            settings['iceberg']['warehouse'] = warehouse
            builder = (SparkSession.builder.master('local[2]').appName('demo-jdbc-reset-fixture')
                       .config('spark.sql.session.timeZone', 'UTC')
                       .config('spark.sql.shuffle.partitions', '2')
                       .config('spark.ui.enabled', 'false'))
            jdbc_base = os.environ['DEMO_TEST_JDBC_BASE']
            for catalog, folder in (('gh_ecosystem', 'demo'), ('protected_main', 'main')):
                prefix = 'spark.sql.catalog.' + catalog
                builder = (builder.config(prefix, 'org.apache.iceberg.spark.SparkCatalog')
                           .config(prefix + '.type', 'jdbc')
                           .config(prefix + '.uri', jdbc_base + f'gh_{folder}_catalog')
                           .config(prefix + '.jdbc.user', 'fixture')
                           .config(prefix + '.jdbc.password', 'fixture')
                           .config(prefix + '.jdbc.schema-version', 'V0')
                           .config(prefix + '.warehouse', (root / folder).as_uri()))
            spark = builder.getOrCreate()
            spark.sparkContext.setLogLevel('ERROR')

            def inventory(folder):
                return {str(p.relative_to(folder)): hashlib.sha256(p.read_bytes()).hexdigest()
                        for p in folder.rglob('*') if p.is_file()}

            try:
                for catalog in ('gh_ecosystem', 'protected_main'):
                    spark.sql(f'CREATE NAMESPACE {catalog}.bronze')
                    spark.sql(f'CREATE TABLE {catalog}.bronze.events (id BIGINT) USING iceberg')
                    spark.sql(f'INSERT INTO {catalog}.bronze.events VALUES (1), (2)')
                (root / 'raw').mkdir()
                (root / 'raw' / 'immutable.json.gz').write_bytes(b'fixture sentinel')
                before_main = inventory(root / 'main')
                before_raw = inventory(root / 'raw')
                before_demo = inventory(root / 'demo')
                # Only transport is substituted: actual JDBC catalog and DROP semantics run in Spark.
                with patch.object(demo, 'iceberg_warehouse', return_value=warehouse):
                    self.assertFalse(demo.reset_tables(spark, settings)['applied'])
                    self.assertEqual(spark.table('gh_ecosystem.bronze.events').count(), 2)
                    self.assertTrue(demo.reset_tables(spark, settings, apply=True)['applied'])
                    self.assertEqual(demo.reset_tables(spark, settings, apply=True)['tables'], [])
                self.assertEqual(inventory(root / 'main'), before_main)
                self.assertEqual(inventory(root / 'raw'), before_raw)
                self.assertEqual(inventory(root / 'demo'), before_demo)
                self.assertEqual(spark.table('protected_main.bronze.events').count(), 2)
                spark.sql('CREATE TABLE gh_ecosystem.bronze.events (id BIGINT) USING iceberg')
                spark.sql('INSERT INTO gh_ecosystem.bronze.events VALUES (1), (2)')
                self.assertEqual([r.id for r in spark.table('gh_ecosystem.bronze.events').orderBy('id').collect()], [1, 2])
            finally:
                spark.stop()
