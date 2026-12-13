"""Network-free checks for the single-run, pinned-snapshot worker benchmark."""

import copy
import json
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

from gh_ecosystem import experiments, spark_submit
from gh_ecosystem import worker_experiment as workers
from gh_ecosystem.ingest import EXPERIMENT_COLUMNS, read_csv


def config(directory='results/worker_runs'):
    return {
        'deployment': {'mode': 'local'},
        'iceberg': {'catalog_name': 'gh_ecosystem'},
        'spark': {'master': 'spark://spark-master:7077', 'executor_instances': 2,
                  'executor_cores': 1, 'executor_memory': '512m', 'shuffle_partitions': 4},
        'inspection': {'experiments_path': str(Path(directory) / 'experiments.csv')},
        'worker_experiment': {
            'source_table': 'silver.events', 'snapshot_id': 123, 'expected_workers': 2,
            'query_id': 'daily_repo_activity_and_contributor_hhi_top50_v1',
            'fixture_mode': True, 'evidence_dir': directory,
        },
    }


def inventory():
    return [
        {'id': 'driver', 'isActive': True, 'hostPort': 'driver:1', 'totalCores': 0},
        {'id': '1', 'isActive': True, 'hostPort': '10.0.0.1:3', 'totalCores': 1, 'totalTasks': 2},
        {'id': '2', 'isActive': True, 'hostPort': '10.0.0.2:4', 'totalCores': 1, 'totalTasks': 3},
    ]


def row(**fields):
    return SimpleNamespace(**fields)


class WorkerExperimentTests(unittest.TestCase):
    def test_config_requires_pinned_identity_and_explicit_fixture_mode(self):
        workers.validate_worker_config(config())
        for section, key, value in (
            ('worker_experiment', 'snapshot_id', None),
            ('worker_experiment', 'snapshot_id', True),
            ('worker_experiment', 'snapshot_id', -1),
            ('worker_experiment', 'source_table', 'silver.events; drop table x'),
            ('worker_experiment', 'expected_workers', 4),
            ('worker_experiment', 'query_id', 'other-query'),
            ('worker_experiment', 'expected_result_digest', 'bad-digest'),
            ('worker_experiment', 'fixture_mode', False),
        ):
            candidate = copy.deepcopy(config())
            candidate[section][key] = value
            with self.subTest(key=key, value=value), self.assertRaises(ValueError):
                workers.validate_worker_config(candidate)

    def test_worker_count_uses_unique_active_hosts_and_actual_cores(self):
        result = workers.executor_inventory(inventory(), expected_workers=2)
        self.assertEqual(result['worker_count'], 2)
        self.assertEqual(result['total_cores'], 2)
        for invalid in (None, [], inventory()[0:2],
                        inventory() + [dict(inventory()[1], id='3')],
                        [inventory()[0], inventory()[1], dict(inventory()[2], hostPort='10.0.0.1:8')]):
            with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                workers.executor_inventory(invalid, expected_workers=2)

    def test_digest_is_order_independent_and_float_stable_but_detects_wrong_results(self):
        left = [{'repo_id': 2, 'contributor_hhi': 0.1 + 0.2}, {'repo_id': 1, 'event_count': 7}]
        right = [{'event_count': 7, 'repo_id': 1}, {'contributor_hhi': 0.3, 'repo_id': 2}]
        self.assertEqual(workers.result_digest(left), workers.result_digest(right))
        self.assertNotEqual(workers.result_digest(left), workers.result_digest(right + [right[0]]))
        with self.assertRaises(ValueError):
            workers.result_digest([{'hhi': float('nan')}])

    def test_benchmark_reads_exact_snapshot_and_records_measured_metadata(self):
        cfg = config()
        spark = Mock()
        spark.sparkContext.applicationId = 'app-fixture'
        source = Mock()
        source.count.return_value = 7
        files = Mock()
        files.select.return_value.collect.return_value = [row(file_size_in_bytes=123), row(file_size_in_bytes=45)]
        spark.read.format.return_value.option.return_value.load.side_effect = [source, files]
        spark.sql.return_value.collect.return_value = [row(snapshot_id=123)]
        query = Mock()
        query.collect.return_value = [{'repo_id': 1, 'event_count': 7}]
        after = copy.deepcopy(inventory())
        after[1]['totalTasks'] += 1
        after[2]['totalTasks'] += 2
        fingerprint = workers.query_sha256()
        with patch.object(workers, 'build_scale_query_df', return_value=query), \
                patch.object(workers, 'query_sha256', return_value=fingerprint), \
                patch.object(workers, '_fetch_spark_ui_json', side_effect=[inventory(), after]), \
                patch.object(workers.time, 'perf_counter', side_effect=[10.0, 12.5]), \
                patch('builtins.print') as output:
            result = workers.run_worker_benchmark(cfg, spark=spark)
        self.assertEqual(result['status'], 'success')
        self.assertEqual(result['snapshot_id'], 123)
        self.assertEqual(result['input_rows'], 7)
        self.assertEqual(result['input_bytes'], 168)
        self.assertEqual(result['elapsed_seconds'], 2.5)
        self.assertEqual(result['workers']['worker_count'], 2)
        self.assertEqual(result['participating_workers'], 2)
        self.assertTrue(result['query_sha256'])
        output.assert_any_call('WORKER_QUERY_STARTED=app-fixture', flush=True)
        output.assert_any_call('WORKER_QUERY_FINISHED=app-fixture', flush=True)
        self.assertEqual(spark.read.format.return_value.option.call_args_list[0].args, ('snapshot-id', '123'))
        self.assertEqual(spark.read.format.return_value.option.return_value.load.call_args_list[0].args,
                         ('gh_ecosystem.silver.events',))
        spark.stop.assert_not_called()

    def test_benchmark_rejects_wrong_result_and_empty_snapshot_input(self):
        cfg = config()
        cfg['worker_experiment']['expected_result_digest'] = 'a' * 64
        spark = Mock()
        source = Mock()
        source.count.return_value = 7
        files = Mock()
        files.select.return_value.collect.return_value = [row(file_size_in_bytes=123)]
        spark.read.format.return_value.option.return_value.load.side_effect = [source, files]
        spark.sql.return_value.collect.return_value = [row(snapshot_id=123)]
        query = Mock()
        query.collect.return_value = [{'repo_id': 1, 'event_count': 7}]
        with patch.object(workers, 'build_scale_query_df', return_value=query), \
                patch.object(workers, '_fetch_spark_ui_json', return_value=inventory()):
            with self.assertRaisesRegex(ValueError, 'digest'):
                workers.run_worker_benchmark(cfg, spark=spark)
        source.count.return_value = 0
        spark.read.format.return_value.option.return_value.load.side_effect = [source, files]
        with self.assertRaisesRegex(ValueError, 'no rows'):
            workers.run_worker_benchmark(cfg, spark=spark)

    def test_missing_snapshot_fails_before_read_and_bad_digest_fails_after_query(self):
        spark = Mock()
        spark.sql.return_value.collect.return_value = []
        with self.assertRaisesRegex(ValueError, 'snapshot'):
            workers.run_worker_benchmark(config(), spark=spark)
        spark.read.format.assert_not_called()
        spark.stop.assert_not_called()

    def test_artifact_is_exclusive_and_csv_rows_link_it(self):
        with tempfile.TemporaryDirectory() as directory:
            cfg = config(directory)
            payload = {
                'status': 'success', 'run_id': 'c7be4d1b-8550-4db5-adea-e419d1a6f721',
                'recorded_at': '2026-12-12T00:00:00Z', 'query_id': workers.QUERY_ID,
                'query_sha256': workers.query_sha256(), 'source_table': 'gh_ecosystem.silver.events',
                'snapshot_id': 123, 'input_rows': 7, 'input_bytes': 168,
                'elapsed_seconds': 2.5, 'result_digest': 'a' * 64, 'rows_returned': 1,
                'workers': workers.executor_inventory(inventory(), expected_workers=2),
                'participating_workers': 2, 'correctness': 'observed_digest', 'fixture_mode': True,
            }
            config_path = Path(directory) / 'config.json'
            config_path.write_text(json.dumps(cfg), encoding='utf-8')
            with patch.object(spark_submit, 'cluster_submit', return_value=payload):
                outcome = experiments.run_experiment('EXP-025', config_path)
            artifact = Path(directory) / (payload['run_id'] + '.json')
            self.assertEqual(json.loads(artifact.read_text())['snapshot_id'], 123)
            csv_rows = read_csv(cfg['inspection']['experiments_path'], EXPERIMENT_COLUMNS)
            self.assertEqual(len(csv_rows), outcome['rows_written'])
            self.assertTrue(all(r['source_file'] == artifact.as_posix() for r in csv_rows))
            with self.assertRaises(FileExistsError):
                workers.publish_evidence(cfg, payload)
            self.assertEqual(len(read_csv(cfg['inspection']['experiments_path'], EXPERIMENT_COLUMNS)), len(csv_rows))

    def test_runner_rejects_payload_identity_drift_before_evidence(self):
        with tempfile.TemporaryDirectory() as directory:
            cfg = config(directory)
            with patch.object(spark_submit, 'cluster_submit', return_value={
                'status': 'success', 'snapshot_id': 124, 'query_id': workers.QUERY_ID,
                'query_sha256': workers.query_sha256(), 'source_table': 'gh_ecosystem.silver.events',
            }):
                with self.assertRaisesRegex(ValueError, 'identity'):
                    workers.run_worker_experiment(cfg, Path('fixture.yml'))
            self.assertEqual(list(Path(directory).iterdir()), [])


class ExecutorRecoveryTests(unittest.TestCase):
    def test_waits_for_replacement_after_query(self):
        clock = [0.0]
        def sleep(seconds):
            clock[0] += seconds
        with patch.object(workers, '_fetch_spark_ui_json',
                          side_effect=[inventory()[:2], inventory()]) as fetch:
            result = workers.wait_for_executor_inventory(
                object(), expected_workers=2, timeout_seconds=5,
                monotonic=lambda: clock[0], sleep=sleep)
        self.assertEqual(result['worker_count'], 2)
        self.assertEqual(fetch.call_count, 2)
        self.assertEqual(clock[0], 1)

    def test_missing_replacement_fails_at_deadline(self):
        clock = [0.0]
        with patch.object(workers, '_fetch_spark_ui_json', return_value=inventory()[:2]):
            with self.assertRaises(workers.ExecutorPlacementError):
                workers.wait_for_executor_inventory(
                    object(), expected_workers=2, timeout_seconds=2,
                    monotonic=lambda: clock[0],
                    sleep=lambda seconds: clock.__setitem__(0, clock[0]+seconds))
        self.assertEqual(clock[0], 2)

    def test_regular_benchmark_keeps_strict_placement(self):
        with patch.object(workers, '_fetch_spark_ui_json', return_value=inventory()[:2]):
            with self.assertRaises(workers.ExecutorPlacementError):
                workers.wait_for_executor_inventory(object(), expected_workers=2)

    def test_invalid_inventory_is_not_retried(self):
        with patch.object(workers, '_fetch_spark_ui_json', return_value=None) as fetch:
            with self.assertRaisesRegex(ValueError, 'unavailable'):
                workers.wait_for_executor_inventory(
                    object(), expected_workers=2, timeout_seconds=10)
        self.assertEqual(fetch.call_count, 1)
