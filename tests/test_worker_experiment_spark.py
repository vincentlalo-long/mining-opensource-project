"""Real pinned Iceberg/query fixture; worker REST topology is explicitly mocked."""

import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from gh_ecosystem import worker_experiment as workers


@unittest.skipUnless(os.environ.get('WORKER_SPARK_TEST') == '1', 'use make test-workers-spark')
class WorkerSparkTests(unittest.TestCase):
    def test_pinned_snapshot_excludes_later_rows_and_repeats_digest(self):
        from pyspark.sql import SparkSession
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            spark = (SparkSession.builder.master('local[2]').appName('worker-query-fixture')
                     .config('spark.sql.session.timeZone', 'UTC')
                     .config('spark.sql.shuffle.partitions', '2')
                     .config('spark.ui.enabled', 'false')
                     .config('spark.sql.catalog.gh_ecosystem', 'org.apache.iceberg.spark.SparkCatalog')
                     .config('spark.sql.catalog.gh_ecosystem.type', 'hadoop')
                     .config('spark.sql.catalog.gh_ecosystem.warehouse', (root / 'warehouse').as_uri())
                     .getOrCreate())
            spark.sparkContext.setLogLevel('ERROR')
            try:
                spark.sql('CREATE NAMESPACE gh_ecosystem.silver')
                spark.sql('CREATE TABLE gh_ecosystem.silver.events '
                          '(created_at TIMESTAMP, repo_id BIGINT, actor_id BIGINT, event_type STRING) USING iceberg')
                spark.sql("INSERT INTO gh_ecosystem.silver.events VALUES "
                          "(TIMESTAMP '2024-01-01 00:00:00',1,2,'PushEvent'),"
                          "(TIMESTAMP '2024-01-01 01:00:00',1,3,'PullRequestEvent'),"
                          "(TIMESTAMP '2024-01-01 02:00:00',2,2,'PushEvent')")
                snapshot = spark.sql('SELECT snapshot_id FROM gh_ecosystem.silver.events.snapshots').first().snapshot_id
                spark.sql("INSERT INTO gh_ecosystem.silver.events VALUES "
                          "(TIMESTAMP '2024-01-02 00:00:00',9,9,'PushEvent')")
                config = {
                    'deployment': {'mode': 'local'}, 'iceberg': {'catalog_name': 'gh_ecosystem'},
                    'spark': {'master': 'spark://fixture:7077', 'executor_instances': 2},
                    'worker_experiment': {'snapshot_id': snapshot, 'source_table': 'silver.events',
                                          'expected_workers': 2, 'query_id': workers.QUERY_ID,
                                          'fixture_mode': True, 'evidence_dir': str(root / 'evidence')},
                }
                topology = [
                    {'id': '1', 'isActive': True, 'hostPort': 'mock-a:1', 'totalCores': 1},
                    {'id': '2', 'isActive': True, 'hostPort': 'mock-b:1', 'totalCores': 1},
                ]
                # No claim about actual standalone workers: this fixture verifies Spark's
                # time travel, metadata API, query collection and result comparison only.
                with patch.object(workers, '_fetch_spark_ui_json', return_value=topology):
                    first = workers.run_worker_benchmark(config, spark=spark)
                    config['worker_experiment']['expected_result_digest'] = first['result_digest']
                    repeated = workers.run_worker_benchmark(config, spark=spark)
                self.assertEqual(first['input_rows'], 3)
                self.assertGreater(first['input_bytes'], 0)
                self.assertEqual(first['rows_returned'], 2)
                self.assertEqual(first['result_digest'], repeated['result_digest'])
                self.assertEqual(repeated['correctness'], 'matches_expected_digest')
                self.assertEqual(spark.table('gh_ecosystem.silver.events').count(), 4)
            finally:
                spark.stop()
