import copy
import json
import unittest
from unittest.mock import patch
from pathlib import Path
from gh_ecosystem import deployment_security as sec

def config():
    return {'infra':{'account_id':'123456789012','region':'ap-southeast-2','instance_id':'i-'+'a'*17,'bucket_name':'fixture-bucket'},
            'bootstrap':{'operator_role_arn':'arn:aws:iam::123456789012:role/owner'}}

class SecurityTests(unittest.TestCase):
    def test_policy_scopes_command_and_explicitly_limits_polling_action(self):
        a=sec.artifacts(config());p=a['deployment-policy.json']['Statement']
        self.assertEqual(p[0]['Action'],'ssm:SendCommand')
        self.assertTrue(all('*' not in r for r in p[0]['Resource']))
        self.assertEqual(p[1]['Action'],'ssm:GetCommandInvocation');self.assertEqual(p[1]['Resource'],'*')
        self.assertEqual(len(p[2]['Resource']),4)
        self.assertFalse(any('reader' in r for r in p[2]['Resource']))
        doc=a['ssm-document.json'];self.assertNotIn('parameters',doc)
        self.assertEqual(doc['mainSteps'][0]['inputs']['runCommand'],['exec /usr/local/sbin/gh-reviewed-bootstrap'])
        text=json.dumps(a['host-delivery-policy.json'])
        self.assertNotIn('s3:PutObject',text);self.assertNotIn('s3:DeleteObject',text)
        self.assertIn('deployment/credentials/workloads.cms',text)
        for n in ('main-reader','demo-reader'):
            self.assertTrue(a[n+'-trust.json']['Statement'][0]['Principal']['AWS'].endswith(':role/gh-ecosystem-trino-base'))
    def test_invalid_target_rejected_offline(self):
        for key,value in [('region','ap-southeast-1'),('instance_id','*'),('account_id','*')]:
            c=copy.deepcopy(config());c['infra'][key]=value
            with self.assertRaises(ValueError):sec.artifacts(c)
    def test_runner_denies_workstation_before_secret_or_network_access(self):
        with patch('gh_ecosystem.aws_bootstrap.require_ec2',side_effect=ValueError('EC2 required')),patch.object(sec,'checked') as command:
            with self.assertRaisesRegex(ValueError,'EC2 required'):sec.execute()
        command.assert_not_called()
    def test_secret_path_cannot_be_symlink(self):
        with patch.object(Path,'is_symlink',return_value=True):
            with self.assertRaises(ValueError):sec.private('/fixture/secret')
