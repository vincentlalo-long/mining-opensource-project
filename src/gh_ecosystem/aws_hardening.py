"""Small deployment guards and resumable hourly backfill entrypoint."""
import argparse
import hashlib
import json
import os
from pathlib import Path


def import_image(image, cluster, run):
    # A digest reference must resolve exactly; IDs and mutable tags never qualify.
    import re
    def canonical(ref):
        if not isinstance(ref,str) or not re.fullmatch(r'[^\s@]+@sha256:[0-9a-f]{64}',ref):
            raise ValueError('Immutable repository digest required')
        repository,digest=ref.split('@')
        first=repository.split('/')[0]
        if '/' not in repository:repository='docker.io/library/'+repository
        elif '.' not in first and ':' not in first and first!='localhost':repository='docker.io/'+repository
        return repository+'@'+digest
    expected=canonical(image)
    try:
        local=json.loads(run(['docker','image','inspect',image]))
    except RuntimeError:
        run(['docker','pull',image])
        local=json.loads(run(['docker','image','inspect',image]))
    if not local or expected not in [canonical(r) for r in local[0].get('RepoDigests',[])]:
        raise ValueError('Exact image repository digest is not locally available')
    run(['k3d','image','import',image,'-c',cluster])
    nodes=json.loads(run(['k3d','node','list','-o','json']))
    eligible=[n for n in nodes if n.get('role') in ('server','agent') and
              (n['name'].startswith('k3d-'+cluster+'-') or n.get('cluster')==cluster)]
    if not eligible:raise ValueError('No Kubernetes nodes available for image verification')
    for node in eligible:
        result=json.loads(run(['docker','exec',node['name'],'k3s','crictl','inspecti',image]))
        if expected not in [canonical(r) for r in result.get('status',{}).get('repoDigests',[])]:
            raise ValueError('Imported image digest cannot be resolved on a node')


def trusted_checkout(root):
    root=Path(root).resolve()
    # Root executes repository Python/Make content: reject writable source, not just Git metadata.
    for p in [root,*root.rglob('*')]:
        if '.local' in p.relative_to(root).parts or p.is_symlink():
            if p.is_symlink():raise ValueError('Trusted checkout must not contain symlinks')
            continue
        stat=p.stat()
        if stat.st_uid!=0 or stat.st_mode & 0o022:
            raise ValueError('Checkout must be root-owned and not group/world writable')


def batches(config, config_path, start, end, execute, check_ttl):
    from gh_ecosystem.pipeline import range_hours
    from gh_ecosystem.ingest import _manifest_writer
    settings=config['backfill']; size=settings['batch_hours']
    if config.get('deployment',{}).get('mode')!='aws' or type(size) is not int or not 1<=size<=24:
        raise ValueError('AWS bounded backfill requires batch_hours between 1 and 24')
    path=Path(settings['checkpoint_path']);path.parent.mkdir(parents=True,exist_ok=True)
    import copy
    stable=copy.deepcopy(config)
    stable['backfill'].pop('ingest_expires_at',None)
    identity=hashlib.sha256(json.dumps([stable,start,end],sort_keys=True).encode()).hexdigest()
    with _manifest_writer(path):
        state=json.loads(path.read_text()) if path.exists() else {'identity':identity,'completed':[]}
        if state['identity']!=identity:raise ValueError('Checkpoint configuration/range changed')
        hours=range_hours(start,end)
        for offset in range(0,len(hours),size):
            batch=hours[offset:offset+size]
            if all(h in state['completed'] for h in batch):continue
            check_ttl(config)
            execute(['make','all','CONFIG='+str(config_path),'FROM='+batch[0],'TO='+batch[-1]])
            state['completed']=sorted(set(state['completed']+batch))
            temporary=path.with_suffix('.tmp')
            temporary.write_text(json.dumps(state,indent=2)+'\n');os.replace(temporary,path)


def main():
    from gh_ecosystem.ingest import load_config
    from gh_ecosystem.spark_submit import require_aws_catalog_credentials
    from gh_ecosystem.deployment import resolve_target
    p=argparse.ArgumentParser();p.add_argument('--config',required=True);p.add_argument('--from',dest='start',required=True);p.add_argument('--to',dest='end',required=True)
    a=p.parse_args();config=load_config(a.config)
    def ttl(c):
        target=resolve_target(c);target.require_active_context();require_aws_catalog_credentials(c,target)
        from gh_ecosystem import spark_submit, platform
        jobs=json.loads(spark_submit.kube('get','jobs','-A','-o','json',target=target,capture=True).stdout)['items']
        platform.check_profile_switch(target,jobs,[])
        # Ingestion uses a separate operator-issued session. Never discover or renew credentials here.
        from datetime import datetime,timezone,timedelta
        if not all(os.environ.get(k) for k in ('AWS_ACCESS_KEY_ID','AWS_SECRET_ACCESS_KEY','AWS_SESSION_TOKEN')):
            raise ValueError('Explicit scoped temporary ingest environment required; host-role fallback forbidden')
        os.environ['AWS_EC2_METADATA_DISABLED']='true'
        trino=spark_submit.kube('get','secret','gh-trino-credentials','-o',
            'go-template={{index .metadata.annotations "gh-ecosystem/expires-at"}}',target=target,capture=True).stdout.strip()
        margin=timedelta(seconds=c['spark']['job_timeout_seconds']+c['deployment'].get('credential_margin_seconds',300))
        trino_expiry=datetime.fromisoformat(trino.replace('Z','+00:00'))
        if trino_expiry.tzinfo is None or trino_expiry<=datetime.now(timezone.utc)+margin:
            raise ValueError('Refresh Trino base session and roll out Trino before resuming')
        expiry=c['backfill']['ingest_expires_at']
        expiry=datetime.fromisoformat(expiry.replace('Z','+00:00'))
        if expiry.tzinfo is None or expiry<=datetime.now(timezone.utc)+margin:
            raise ValueError('Refresh ingest session and its expiry before resuming')
    def execute(command):
        import subprocess,signal
        if os.name!='posix':raise ValueError('Live AWS backfill requires the Linux deployment host')
        timeout=config['spark']['job_timeout_seconds']*4+config['inspection']['timeout_seconds']*config['backfill']['batch_hours']*config.get('ingestion',{}).get('max_attempts',3)
        process=subprocess.Popen(command,start_new_session=True)
        try:
            if process.wait(timeout=timeout):raise RuntimeError('Batch failed; checkpoint retained, reconcile active Jobs before resume')
        except subprocess.TimeoutExpired:
            os.killpg(process.pid,signal.SIGTERM)
            try:process.wait(timeout=10)
            except subprocess.TimeoutExpired:os.killpg(process.pid,signal.SIGKILL);process.wait()
            raise RuntimeError('Owned batch timed out; reconcile active cluster Jobs before resume') from None
    batches(config,a.config,a.start,a.end,execute,ttl)

if __name__=='__main__':main()
