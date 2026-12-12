import copy
import json
import unittest
from gh_ecosystem import aws_host


def fixture():
    return {'deployment': {'mode': 'aws', 'mounts': {'state': '/mnt/gh-state', 'scratch': '/mnt/gh-scratch'}},
            'infra': {'account_id': '123456789012', 'bucket_name': 'fixture-bucket'},
            'storage': {'spark_raw_dir': 's3a://fixture-bucket/raw'},
            'bootstrap': {
                'source_revision': '2a8044b4473aaeb685969cfca5040b2aabce0e7d',
                'filesystem_uuids': {'state': '11111111-1111-1111-1111-111111111111', 'scratch': '22222222-2222-2222-2222-222222222222'},
                'host_tools': {'docker_version': '28.2.2-0ubuntu1~24.04.1',
                               'aws_cli': {'url': 'https://awscli.amazonaws.com/awscli-exe-linux-x86_64-2.32.0.zip', 'sha256': 'c'*64},
                               'k3d': {'url': 'https://github.com/k3d-io/k3d/releases/download/v5.9.0/k3d-linux-amd64', 'sha256': 'a'*64},
                               'kubectl': {'url': 'https://dl.k8s.io/release/v1.35.0/bin/linux/amd64/kubectl', 'sha256': 'b'*64}},
                'operator_role_arn': 'arn:aws:iam::123456789012:role/fixture-host',
                'trino_base_role_arn': 'arn:aws:iam::123456789012:role/fixture-trino-base',
                'reader_role_arns': {'main': 'arn:aws:iam::123456789012:role/fixture-main-reader', 'demo': 'arn:aws:iam::123456789012:role/fixture-demo-reader'},
                'warehouses': {'main': 's3://fixture-bucket/main/warehouse', 'demo': 's3://fixture-bucket/demo/warehouse'}}}


class HostTests(unittest.TestCase):
    def test_render_mounts_require_verified_uuid_and_never_formats(self):
        script = aws_host.host_script(fixture())
        self.assertNotIn('mkfs', script)
        self.assertIn('findmnt', script)
        self.assertIn('11111111-1111-1111-1111-111111111111', script)
        self.assertIn('sha256sum --check', script)
        self.assertIn('aws-deployment', script)

    def test_rejects_missing_pins_overlapping_mounts_and_shell_injection(self):
        for mutate in (
            lambda c: c['bootstrap']['host_tools']['k3d'].update(sha256=None),
            lambda c: c['bootstrap']['host_tools'].update(docker_version='x; bad'),
            lambda c: c['deployment']['mounts'].update(scratch='/mnt/gh-state/child'),
            lambda c: c['bootstrap']['filesystem_uuids'].update(scratch=c['bootstrap']['filesystem_uuids']['state']),
        ):
            c=fixture(); mutate(c)
            with self.assertRaises(ValueError): aws_host.host_script(c)

    def test_writer_and_reader_policies_are_scoped_and_raw_is_immutable(self):
        docs = aws_host.iam_policies(fixture())
        serialized=json.dumps(docs)
        for name in ('main_reader', 'demo_reader', 'main_writer', 'demo_writer', 'ingest'):
            self.assertNotIn('s3:*', json.dumps(docs[name]['policy']))
        self.assertNotIn('"Resource": "*"', serialized)
        self.assertNotIn('s3:PutObject', json.dumps(docs['main_reader']['policy']))
        self.assertNotIn('demo/warehouse', json.dumps(docs['main_writer']['policy']))
        self.assertNotIn('s3:DeleteObject', json.dumps(docs['ingest']['policy']))
        self.assertIn('s3:if-none-match', json.dumps(docs['bucket_policy']))
        self.assertIn('sts:AssumeRole', json.dumps(docs['trino_base_policy']))
        self.assertEqual(docs['main_reader']['trust']['Statement'][0]['Principal']['AWS'],
                         fixture()['bootstrap']['trino_base_role_arn'])

    def test_rejects_wrong_bucket_overlap_and_wildcard_trust(self):
        for mutate in (
            lambda c: c['bootstrap']['warehouses'].update(demo='s3://fixture-bucket/main/warehouse'),
            lambda c: c['bootstrap']['warehouses'].update(main='s3://other-bucket/main/warehouse'),
            lambda c: c['bootstrap'].update(operator_role_arn='*'),
        ):
            c=fixture(); mutate(c)
            with self.assertRaises(ValueError): aws_host.iam_policies(c)
