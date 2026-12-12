import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock
from gh_ecosystem import aws_hardening as hard

class HardeningTests(unittest.TestCase):
    def test_optional_budget_and_approved_region(self):
        from test_aws_platform import AwsPlatformTests
        from gh_ecosystem import aws_platform
        c=AwsPlatformTests().settings()
        c['infra']['budget_email']=None
        self.assertIsNone(aws_platform.settings_from(c)['budget_email'])
        c['infra']['region']='ap-southeast-1'
        with self.assertRaises(ValueError):aws_platform.settings_from(c)

    def test_expired_session_never_executes_a_batch(self):
        with tempfile.TemporaryDirectory() as d:
            c={'deployment':{'mode':'aws'},'backfill':{'batch_hours':1,'checkpoint_path':str(Path(d)/'state.json')}}
            execute=Mock()
            with self.assertRaises(ValueError):hard.batches(c,'cfg','2024-01-01-0','2024-01-01-0',execute,Mock(side_effect=ValueError('expired')))
            execute.assert_not_called()
    def test_local_digest_does_not_pull_and_all_nodes_are_verified(self):
        image='fixture/image@sha256:'+'a'*64
        calls=[]
        def run(cmd,**kw):
            calls.append(cmd)
            if cmd[:3]==['docker','image','inspect']:return json.dumps([{'RepoDigests':[image]}])
            if cmd[:3]==['k3d','node','list']:return '[{"name":"k3d-gh-aws-agent-0","role":"agent"},{"name":"lb","role":"loadbalancer"}]'
            return json.dumps({'status':{'repoDigests':[image]}})
        hard.import_image(image,'gh-aws',run)
        self.assertFalse(any(c[:2]==['docker','pull'] for c in calls))
        self.assertTrue(any('k3d-gh-aws-agent-0' in c and 'crictl' in c for c in calls))
    def test_wrong_local_digest_is_rejected(self):
        with self.assertRaises(ValueError):
            hard.import_image('x@sha256:'+'a'*64,'gh-aws',lambda *a,**k:'[{"RepoDigests":[]}]')
    def test_batches_checkpoint_only_success_and_resume(self):
        with tempfile.TemporaryDirectory() as d:
            cfg={'deployment':{'mode':'aws'},'backfill':{'batch_hours':1,'checkpoint_path':str(Path(d)/'state.json')}}
            run=Mock(side_effect=[None,RuntimeError('expired')]); ttl=Mock()
            with self.assertRaises(RuntimeError):hard.batches(cfg,'cfg','2024-01-01-0','2024-01-01-1',run,ttl)
            self.assertEqual(json.loads(Path(cfg['backfill']['checkpoint_path']).read_text())['completed'],['2024-01-01-0'])
            run=Mock();hard.batches(cfg,'cfg','2024-01-01-0','2024-01-01-1',run,ttl)
            self.assertEqual(run.call_count,1)
            self.assertEqual(ttl.call_count,3)
