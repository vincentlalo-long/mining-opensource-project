import copy
import json
import unittest
import os
import shutil
import subprocess
import sys
import tempfile
import base64
from unittest.mock import patch
from pathlib import Path
from gh_ecosystem import deployment_security as sec

def config():
    return {'infra':{'account_id':'123456789012','region':'ap-southeast-2','instance_id':'i-'+'a'*17,'bucket_name':'fixture-bucket'},
            'bootstrap':{'operator_role_arn':'arn:aws:iam::123456789012:role/owner'}}

class SecurityTests(unittest.TestCase):
    @unittest.skipUnless(os.name=='nt' and shutil.which('powershell.exe'), 'requires Windows PowerShell')
    def test_cli_resolution_without_path_uses_standard_user_install_without_execution(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory);exe=root/'Programs/Amazon/AWSCLIV2/aws.exe'
            exe.parent.mkdir(parents=True);exe.write_bytes(b'not executable: lookup fixture only')
            script=Path(__file__).resolve().parents[1]/'src/gh_ecosystem/setup_deployment_identity.ps1'
            q=lambda v:"'"+str(v).replace("'","''")+"'"
            command="$ast=[System.Management.Automation.Language.Parser]::ParseFile("+q(script)+",[ref]$null,[ref]$null); $fn=$ast.Find({param($n) $n -is [System.Management.Automation.Language.FunctionDefinitionAst] -and $n.Name -eq 'Get-GhAwsExecutable'},$true); . ([scriptblock]::Create($fn.Extent.Text)); function Get-Command { return $null }; $env:LOCALAPPDATA="+q(root)+"; $env:ProgramFiles=''; $resolved=Get-GhAwsExecutable; if($resolved -ne "+q(exe)+"){throw 'Wrong executable'}; Write-Output 'LOOKUP_ONLY_PASS'"
            result=subprocess.run([shutil.which('powershell.exe'),'-NoProfile','-EncodedCommand',base64.b64encode(command.encode('utf-16-le')).decode()],capture_output=True,text=True,timeout=15)
            self.assertEqual(result.returncode,0,result.stderr)
            self.assertIn('LOOKUP_ONLY_PASS',result.stdout)

    @unittest.skipUnless(os.name=='nt' and shutil.which('powershell.exe'), 'requires actual Windows PowerShell')
    def test_owner_setup_executes_native_cli_without_function_recursion(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory);runtime=root/'runtime.json';runtime.write_text(json.dumps(config()))
            plan=root/'plan';plan.mkdir()
            for name,value in sec.artifacts(config()).items():(plan/name).write_text(json.dumps(value))
            fake=root/'fake.py';log=root/'calls.jsonl'
            fake.write_text('''import json,os,sys
a=sys.argv[1:]
with open(os.environ['FAKE_AWS_LOG'],'a') as f:f.write(json.dumps(a)+'\\n')
def value(flag):return a[a.index(flag)+1]
result={}
if a[:2]==['sts','get-caller-identity']:
 result={'Account':'123456789012','Arn':'arn:aws:sts::123456789012:assumed-role/owner/fixture'}
elif a[:2]==['ec2','describe-instances']:
 result={'Reservations':[{'Instances':[{'State':{'Name':'running'},'IamInstanceProfile':{'Arn':'arn:aws:iam::123456789012:instance-profile/fixture'}}]}]}
elif a[:2]==['iam','get-instance-profile']:
 result={'InstanceProfile':{'Roles':[{'RoleName':'fixture-host'}]}}
elif a[:2]==['iam','list-attached-role-policies']:
 result={'AttachedPolicies':[{'PolicyArn':'arn:aws:iam::aws:policy/AmazonSSMManagedInstanceCore'}]}
elif a[:2]==['iam','get-role-policy']:
 result={'PolicyDocument':{'Version':'2012-10-17','Statement':[]}}
elif a[:2]==['iam','get-role']:
 name=value('--role-name')
 principal='arn:aws:iam::123456789012:role/'+('gh-ecosystem-trino-base' if name.endswith('-reader') else 'owner')
 result={'Role':{'AssumeRolePolicyDocument':{'Version':'2012-10-17','Statement':[{'Effect':'Allow','Action':'sts:AssumeRole','Principal':{'AWS':principal}}]}}}
print(json.dumps(result))
''')
            (root/'aws.cmd').write_text('@"'+sys.executable+'" "'+str(fake)+'" %*\n',encoding='ascii')
            env=dict(os.environ);env['PATH']=str(root)+os.pathsep+env.get('PATH','');env['FAKE_AWS_LOG']=str(log)
            script=Path(__file__).resolve().parents[1]/'src/gh_ecosystem/setup_deployment_identity.ps1'
            completed=subprocess.run([shutil.which('powershell.exe'),'-NoProfile','-File',str(script),
                '-Phase','Setup','-Runtime',str(runtime),'-Plan',str(plan),'-Approve','CREATE_RESTRICTED_IDENTITY'],
                env=env,capture_output=True,text=True,timeout=45)
            self.assertEqual(completed.returncode,0,completed.stderr[-2500:])
            calls=[json.loads(line) for line in log.read_text().splitlines()]
            self.assertEqual(sum(c[:2]==['sts','get-caller-identity'] for c in calls),1)
            self.assertEqual(sum(c[:2]==['iam','update-assume-role-policy'] for c in calls),6)
            self.assertEqual(sum(c[:2]==['ssm','create-document'] for c in calls),1)
            self.assertTrue(all(c[c.index('--profile')+1]=='gh-owner' for c in calls))
            self.assertIn('Setup complete',completed.stdout)
            # Exercise a pre-existing same-named PowerShell function as well.
            quoted=lambda s:"'"+str(s).replace("'","''")+"'"
            command="function global:aws { throw 'CLI function collision reached' }; & "+quoted(script)+" -Phase Setup -Runtime "+quoted(runtime)+" -Plan "+quoted(plan)+" -Approve CREATE_RESTRICTED_IDENTITY"
            encoded=base64.b64encode(command.encode('utf-16-le')).decode('ascii')
            collision=subprocess.run([shutil.which('powershell.exe'),'-NoProfile','-EncodedCommand',encoded],
                env=env,capture_output=True,text=True,timeout=45)
            self.assertEqual(collision.returncode,0,collision.stderr[-2500:])
            calls=[json.loads(line) for line in log.read_text().splitlines()]
            self.assertEqual(sum(c[:2]==['sts','get-caller-identity'] for c in calls),2)
            self.assertEqual(sum(c[:2]==['ssm','create-document'] for c in calls),2)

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
