import copy
import unittest
from unittest.mock import Mock, patch

from gh_ecosystem import demo


def config():
    return {
        'deployment': {'mode': 'aws', 'warehouse_scope': 'demo', 'cluster_name': 'gh-aws',
                       'kube_context': 'k3d-gh-aws', 'namespace': 'gh-demo',
                       'trino_namespace': 'gh', 'trino_service': 'trino',
                       'trino_catalog': 'iceberg_demo'},
        'storage': {'backend': 'aws_s3', 'raw_input': 'pre_staged',
                    'spark_raw_dir': 's3a://fixture/raw', 's3_region': 'us-east-1'},
        'inspection': {'timeout_seconds': 10},
        'iceberg': {'catalog_type': 'jdbc', 'catalog_name': 'gh_ecosystem', 'warehouse': 's3://fixture/demo/warehouse',
                    'jdbc_uri': 'jdbc:postgresql://postgres:5432/gh_demo_catalog'},
    }


class DemoTests(unittest.TestCase):
    def test_scope_rejects_main_and_overlapping_locations(self):
        demo.validate_demo_config(config())
        for section, key, value in (
            ('deployment', 'warehouse_scope', 'main'), ('deployment', 'namespace', 'gh'),
            ('deployment', 'trino_catalog', 'iceberg'),
            ('iceberg', 'warehouse', 's3://fixture/main/warehouse'),
            ('iceberg', 'jdbc_uri', 'jdbc:postgresql://postgres:5432/gh_main_catalog'),
            ('iceberg', 'catalog_type', 'hadoop'),
            ('storage', 'raw_input', 'download'),
            ('storage', 'spark_raw_dir', 's3a://fixture/demo/warehouse'),
            ('storage', 'spark_raw_dir', 's3a://fixture/demo'),
            ('storage', 'spark_raw_dir', 's3a://fixture/demo/warehouse/raw'),
        ):
            candidate = copy.deepcopy(config())
            candidate[section][key] = value
            with self.subTest(key=key), self.assertRaises(ValueError):
                demo.validate_demo_config(candidate)

    def test_reset_preflights_every_table_before_dropping_any(self):
        spark = Mock()
        from types import SimpleNamespace
        spark.catalog.listTables.side_effect = lambda ns: [SimpleNamespace(name='events', isTemporary=False)]
        spark.sql.return_value.collect.side_effect = [
            [SimpleNamespace(col_name='Location', data_type='s3://fixture/demo/warehouse/bronze/events')],
            [SimpleNamespace(col_name='Location', data_type='s3://fixture/main/warehouse/silver/events')],
        ]
        with self.assertRaisesRegex(ValueError, 'outside'):
            demo.reset_tables(spark, config(), apply=True)
        self.assertFalse(any('DROP' in call.args[0] for call in spark.sql.call_args_list))

    def test_reset_dry_run_then_repeatable_non_purge_apply(self):
        from types import SimpleNamespace
        spark = Mock()
        spark.catalog.listTables.side_effect = lambda ns: (
            [SimpleNamespace(name='events', isTemporary=False)] if ns.endswith('.bronze') else [])
        spark.sql.return_value.collect.return_value = [
            SimpleNamespace(col_name='Location', data_type='s3://fixture/demo/warehouse/bronze/events')]
        result = demo.reset_tables(spark, config())
        self.assertEqual(result['tables'], ['gh_ecosystem.bronze.events'])
        self.assertFalse(result['applied'])
        spark.sql.reset_mock()
        result = demo.reset_tables(spark, config(), apply=True)
        self.assertTrue(result['applied'])
        self.assertIn('DROP TABLE IF EXISTS `gh_ecosystem`.`bronze`.`events`',
                      [call.args[0] for call in spark.sql.call_args_list])
        self.assertFalse(any('PURGE' in call.args[0] for call in spark.sql.call_args_list))

    def test_wrong_context_stops_before_submit(self):
        with patch.object(demo, 'load_config', return_value=config()), \
                patch('gh_ecosystem.deployment.DeploymentTarget.require_active_context',
                      side_effect=ValueError('context')), \
                patch.object(demo.spark_submit, '_run_cluster_job') as submit, \
                patch.object(demo.spark_submit, 'kube') as kube:
            with self.assertRaisesRegex(ValueError, 'context'):
                demo.reset_demo('fixture.yml')
        submit.assert_not_called()
        kube.assert_not_called()

    def test_partial_reset_can_resume_without_touching_main_or_raw(self):
        from types import SimpleNamespace
        remaining = {'bronze': ['events'], 'silver': ['events'], 'gold': []}
        inventories = {'main': ['main-metadata', 'main-data'], 'raw': ['archive.gz'],
                       'demo': ['bronze-data', 'silver-data']}
        before = copy.deepcopy(inventories)
        spark = Mock()
        spark.catalog.listTables.side_effect = lambda ns: [
            SimpleNamespace(name=name, isTemporary=False) for name in remaining[ns.split('.')[-1]]]
        fail = [True]

        def sql(query):
            namespace = query.split('`')[3]
            if query.startswith('DESCRIBE'):
                return SimpleNamespace(collect=lambda: [SimpleNamespace(
                    col_name='Location', data_type=f's3://fixture/demo/warehouse/{namespace}/events')])
            if fail[0] and namespace == 'silver':
                fail[0] = False
                raise RuntimeError('interrupted')
            remaining[namespace] = []

        spark.sql.side_effect = sql
        with self.assertRaisesRegex(RuntimeError, 'interrupted'):
            demo.reset_tables(spark, config(), apply=True)
        self.assertEqual(demo.reset_tables(spark, config(), apply=True)['tables'],
                         ['gh_ecosystem.silver.events'])
        self.assertEqual(demo.reset_tables(spark, config(), apply=True)['tables'], [])
        self.assertEqual(inventories, before)

    def test_unsafe_table_identifier_prevents_drop(self):
        from types import SimpleNamespace
        spark = Mock()
        spark.catalog.listTables.return_value = [SimpleNamespace(name='events; DROP DATABASE main',
                                                                 isTemporary=False)]
        with self.assertRaisesRegex(ValueError, 'identifier'):
            demo.reset_tables(spark, config(), apply=True)
        spark.sql.assert_not_called()

    def test_active_master_application_blocks_reset(self):
        import json
        from contextlib import nullcontext
        from types import SimpleNamespace
        with patch.object(demo, 'load_config', return_value=config()), \
                patch('gh_ecosystem.deployment.DeploymentTarget.require_active_context'), \
                patch.object(demo, 'profile_admission_lock', return_value=nullcontext()), \
                patch.object(demo.spark_submit, 'kube', side_effect=[
                    SimpleNamespace(stdout=json.dumps({'items': []})),
                    SimpleNamespace(stdout=json.dumps({'activeapps': [{'id': 'active'}]}))]), \
                patch.object(demo.spark_submit, '_run_cluster_job') as submit:
            with self.assertRaisesRegex(ValueError, 'active'):
                demo.reset_demo('fixture.yml', apply=True)
        submit.assert_not_called()
