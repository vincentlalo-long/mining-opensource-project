"""Project-specific offline SSM/IAM artifacts and fixed privileged smoke runner."""
from __future__ import annotations
import argparse
import json
import os
import re
import subprocess
import tempfile
from pathlib import Path

ROOT=Path('/etc/gh')

def artifacts(c):
    account=c['infra']['account_id'];region=c['infra']['region'];instance=c['infra']['instance_id']
    bucket=c['infra']['bucket_name'];owner=c['bootstrap']['operator_role_arn']
    if not re.fullmatch(r'\d{12}',account or '') or region!='ap-southeast-2' or not re.fullmatch(r'i-[0-9a-f]{17}',instance or ''):
        raise ValueError('Exact account, Sydney and existing instance required')
    if not re.fullmatch(r'[a-z0-9][a-z0-9-]{1,61}[a-z0-9]',bucket or ''):raise ValueError('Bucket required')
    if not re.fullmatch(r'arn:aws:iam::'+account+r':role/[\w+=,.@/-]+',owner or ''):raise ValueError('Owner role ARN required')
    role=lambda name:f'arn:aws:iam::{account}:role/gh-ecosystem-{name}'
    instance_arn=f'arn:aws:ec2:{region}:{account}:instance/{instance}'
    doc=f'arn:aws:ssm:{region}:{account}:document/gh-reviewed-bootstrap'
    policy=lambda statements:{'Version':'2012-10-17','Statement':statements}
    trust=lambda principals:policy([{'Effect':'Allow','Principal':{'AWS':principals},'Action':'sts:AssumeRole'}])
    result={'deployment-trust.json':trust(owner),'deployment-policy.json':policy([
        {'Effect':'Allow','Action':'ssm:SendCommand','Resource':[instance_arn,doc],'Condition':{'StringEquals':{'aws:RequestedRegion':region}}},
        {'Effect':'Allow','Action':'ssm:GetCommandInvocation','Resource':'*','Condition':{'StringEquals':{'aws:RequestedRegion':region}}},
        {'Effect':'Allow','Action':'sts:AssumeRole','Resource':[role(n) for n in ('ingest','main-writer','demo-writer','trino-base')],'Condition':{'StringEquals':{'aws:RequestedRegion':region}}}]),
        'host-delivery-policy.json':policy([{'Effect':'Allow','Action':'s3:GetObject','Resource':f'arn:aws:s3:::{bucket}/deployment/credentials/workloads.cms'}]),
        'ssm-document.json':{'schemaVersion':'2.2','description':'Fixed reviewed bootstrap and one-hour smoke; no user command or credential parameters',
          'mainSteps':[{'action':'aws:runShellScript','name':'DeploymentSmoke','inputs':{'timeoutSeconds':'3600','runCommand':['exec /usr/local/sbin/gh-reviewed-bootstrap']}}]}}
    for n in ('ingest','main-writer','demo-writer','trino-base'):result[n+'-trust.json']=trust([owner,role('codex-deploy')])
    for n in ('main-reader','demo-reader'):result[n+'-trust.json']=trust(role('trino-base'))
    return result

def private(path):
    p=Path(path)
    if p.is_symlink() or not p.is_file() or p.stat().st_uid!=0 or p.stat().st_mode & 0o077:
        raise ValueError('Root-owned mode0600 regular file required')
    return p

def checked(command, **kwargs):
    # External tools never get credentials as command arguments; all output stays out of SSM logs.
    return subprocess.run(command,check=True,stdout=subprocess.PIPE,stderr=subprocess.PIPE,timeout=300,**kwargs).stdout

def atomic_private(path, content):
    fd,name=tempfile.mkstemp(dir=ROOT,prefix='.workload-')
    try:
        with os.fdopen(fd,'wb') as f:f.write(content);f.flush();os.fsync(f.fileno())
        os.replace(name,path)
    finally:
        if os.path.exists(name):os.unlink(name)

def install_runner(config_path, source):
    from gh_ecosystem.aws_bootstrap import require_ec2
    from gh_ecosystem.aws_hardening import trusted_checkout
    from gh_ecosystem.ingest import load_config
    require_ec2()
    if os.geteuid()!=0:raise ValueError('Root required')
    trusted_checkout(source)
    c=load_config(private(config_path));artifacts(c)
    if checked(['git','-C',str(source),'rev-parse','HEAD']).decode().strip()!=c['bootstrap']['source_revision']:
        raise ValueError('Reviewed revision mismatch')
    if checked(['git','-C',str(source),'status','--porcelain','--untracked-files=no']).strip():raise ValueError('Dirty checkout')
    ROOT.mkdir(mode=0o700,exist_ok=True)
    if ROOT.is_symlink() or ROOT.stat().st_uid!=0 or ROOT.stat().st_mode & 0o077:raise ValueError('Private root directory required')
    key=ROOT/'delivery.key';cert=ROOT/'delivery.crt'
    if key.is_symlink() or cert.is_symlink():raise ValueError('Delivery identity cannot be a symlink')
    if key.exists()!=cert.exists():raise ValueError('Incomplete delivery identity; owner recovery required')
    if not key.exists():
        checked(['openssl','req','-x509','-newkey','rsa:3072','-nodes','-keyout',str(key),'-out',str(cert),'-days','90','-subj','/CN=gh-workload-delivery'])
        key.chmod(0o600);cert.chmod(0o644)
    private(key)
    pin={'source':str(Path(source).resolve()),'revision':c['bootstrap']['source_revision'],'config':str(Path(config_path).resolve())}
    atomic_private(ROOT/'runner.json',json.dumps(pin).encode())
    launcher=Path('/usr/local/sbin/gh-reviewed-bootstrap')
    if launcher.is_symlink():raise ValueError('Runner must not be symlink')
    # The quoted source path is pinned by root, never supplied through SSM.
    import shlex
    launcher.write_text('#!/bin/sh\nexec /usr/bin/python3 '+shlex.quote(str(Path(source)/'src/gh_ecosystem/deployment_security.py'))+' execute\n')
    launcher.chmod(0o700)

def execute():
    from gh_ecosystem.aws_hardening import trusted_checkout
    from gh_ecosystem.ingest import load_config
    from gh_ecosystem.aws_bootstrap import validate_secrets,require_ec2
    from gh_ecosystem.aws_credentials import ingest_environment, rotating_profile
    require_ec2()
    import time,signal
    deadline=time.monotonic()+3300
    if os.geteuid()!=0:raise ValueError('Root required')
    pin=json.loads(private(ROOT/'runner.json').read_text());source=Path(pin['source']);trusted_checkout(source)
    if checked(['git','-C',str(source),'rev-parse','HEAD']).decode().strip()!=pin['revision']:raise ValueError('Pinned source mismatch')
    if checked(['git','-C',str(source),'branch','--show-current']).decode().strip()!='aws-deployment':raise ValueError('Wrong branch')
    if checked(['git','-C',str(source),'status','--porcelain','--untracked-files=no']).strip():raise ValueError('Dirty source')
    config=load_config(private(pin['config']));artifacts(config)
    if config['bootstrap']['source_revision']!=pin['revision']:raise ValueError('Runtime revision mismatch')
    bootstrap_args = ['aws-bootstrap', 'APPLY=1']
    if rotating_profile(config):
        env = ingest_environment(config)
    else:
        hostenv={k:v for k,v in os.environ.items() if not k.startswith('AWS_')}
        hostenv.update(AWS_CONFIG_FILE=os.devnull,AWS_SHARED_CREDENTIALS_FILE=os.devnull,AWS_EC2_METADATA_DISABLED='false')
        with tempfile.TemporaryDirectory(dir=ROOT,prefix='.delivery-') as d:
            cipher=Path(d)/'bundle.cms'
            checked(['aws','s3api','get-object','--bucket',config['infra']['bucket_name'],'--key','deployment/credentials/workloads.cms','--region','ap-southeast-2',str(cipher)],env=hostenv)
            if cipher.stat().st_size>4*1024*1024:raise ValueError('Encrypted bundle too large')
            plaintext=checked(['openssl','cms','-decrypt','-binary','-inform','DER','-in',str(cipher),'-recip',str(ROOT/'delivery.crt'),'-inkey',str(private(ROOT/'delivery.key'))])
            bundle=json.loads(plaintext.decode('utf-8-sig'));validate_secrets(bundle['secrets'])
            session=bundle['ingest'];env=dict(os.environ)
            env.update({k:session[k] for k in ('AWS_ACCESS_KEY_ID','AWS_SECRET_ACCESS_KEY','AWS_SESSION_TOKEN')})
            env['GH_INGEST_EXPIRES_AT']=session['Expiration'];env=ingest_environment(config,env)
            atomic_private(ROOT/'secrets.yml',(json.dumps(bundle['secrets'])+'\n').encode())
        bootstrap_args.append('SECRET_FILE='+str(ROOT/'secrets.yml'))
    env['HOME'] = str(Path.home())
    if config['deployment'].get('kubeconfig'):
        env['KUBECONFIG'] = str(private(config['deployment']['kubeconfig']))
    for phase,args in [('bootstrap',bootstrap_args),
                       ('one_hour',['all','FROM=2024-01-01-0','TO=2024-01-01-0']),('serving',['serve','SMOKE_HOUR=2024-01-01-0'])]:
        # No credentials in argv, stdout or stderr. The permitted result vocabulary is fixed.
        process=None
        try:
            remaining=int(deadline-time.monotonic())
            if remaining<=0:raise TimeoutError()
            process=subprocess.Popen(['make',*args,'CONFIG='+pin['config']],cwd=source,env=env,
                stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL,start_new_session=True)
            if process.wait(timeout=remaining):raise RuntimeError()
        except BaseException:
            print(json.dumps({'phase':phase,'status':'failed','details':'owner must inspect redacted host status'}))
            raise RuntimeError('Reviewed deployment phase failed') from None
        finally:
            if process is not None and process.poll() is None:
                os.killpg(process.pid,signal.SIGTERM)
                try:process.wait(timeout=10)
                except subprocess.TimeoutExpired:os.killpg(process.pid,signal.SIGKILL);process.wait()
        print(json.dumps({'phase':phase,'status':'success'}),flush=True)

def main():
    p=argparse.ArgumentParser();p.add_argument('command',choices=['render','install','execute']);p.add_argument('--config');p.add_argument('--output');a=p.parse_args()
    if a.command=='execute':
        try:execute()
        except BaseException:print('{"status":"failed","details":"owner inspection required"}');raise SystemExit(1)
    elif a.command=='install':install_runner(a.config,Path(__file__).resolve().parents[2])
    else:
        from gh_ecosystem.ingest import load_config
        output=Path(a.output);output.mkdir(parents=True,exist_ok=False)
        for name,obj in artifacts(load_config(a.config)).items():(output/name).write_text(json.dumps(obj,indent=2)+'\n')

if __name__=='__main__':
    import sys
    sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
    main()
