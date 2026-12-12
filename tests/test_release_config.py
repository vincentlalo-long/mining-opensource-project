"""Offline contracts for complete runtime examples; placeholders remain fail-closed."""

import unittest
from pathlib import Path
from unittest.mock import patch

from gh_ecosystem import aws_platform, demo, platform, worker_experiment
from gh_ecosystem.deployment import resolve_profile, resolve_target
from gh_ecosystem.ingest import load_config
from gh_ecosystem.spark_runtime import iceberg_warehouse


ROOT = Path(__file__).resolve().parents[1]


class ReleaseConfigTests(unittest.TestCase):
    def test_complete_runtime_examples_keep_cloud_and_local_contracts_separate(self):
        profiles = load_config(ROOT / 'config/aws-profiles.example.yml')
        profile = resolve_profile(profiles)
        for filename in ('aws-pipeline.example.yml', 'aws-demo.example.yml', 'aws-experiment.example.yml'):
            with self.subTest(filename=filename):
                config = load_config(ROOT / 'config' / filename)
                for section in ('source', 'inspection', 'capacity', 'bronze', 'silver', 'gold'):
                    self.assertIn(section, config)
                self.assertIsNone(config['storage']['s3_endpoint'])
                self.assertEqual(config['storage']['backend'], 'aws_s3')
                for name, value in profile.spark_settings().items():
                    self.assertEqual(config['spark'][name], value)
                self.assertEqual(resolve_target(config).mode, 'aws')
        local = load_config(ROOT / 'config/dev.yml')
        self.assertEqual(resolve_target(local).mode, 'local')
        self.assertEqual(local['storage']['s3_endpoint'], 'http://localhost:9000')

    def test_unresolved_examples_cannot_pass_runtime_admission(self):
        for filename in ('aws-pipeline.example.yml', 'aws-demo.example.yml', 'aws-experiment.example.yml'):
            config = load_config(ROOT / 'config' / filename)
            with self.subTest(filename=filename), self.assertRaises(ValueError):
                iceberg_warehouse(config)
        with self.assertRaises(ValueError):
            worker_experiment.validate_worker_config(load_config(ROOT / 'config/aws-experiment.example.yml'))
        with self.assertRaises(ValueError):
            demo.validate_demo_config(load_config(ROOT / 'config/aws-demo.example.yml'))

    def test_infrastructure_validation_and_render_need_no_commands(self):
        config = load_config(ROOT / 'config/aws-pipeline.example.yml')
        with patch.object(platform, 'run') as command, patch.object(aws_platform, '_invoke') as aws:
            plan = platform.infrastructure_plan(config)
            aws_platform.validate_template()
        command.assert_not_called()
        aws.assert_not_called()
        self.assertEqual(plan['kube_context'], 'k3d-gh-aws')
        self.assertEqual(plan['namespace'], 'gh')
        self.assertIsNone(plan['image_pins'])
