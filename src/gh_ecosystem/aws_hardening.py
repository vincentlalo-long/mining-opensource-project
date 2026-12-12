"""Small deployment guards and resumable hourly backfill entrypoint."""
import copy
import hashlib
import json
import os
import uuid
from itertools import groupby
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


def save_checkpoint(path, state):
    temporary = path.with_suffix(path.suffix + ".tmp")
    try:
        temporary.write_text(json.dumps(state, indent=2) + "\n", encoding="utf-8")
        os.replace(temporary, path)
    finally:
        temporary.unlink(missing_ok=True)


def backfill_range(config, config_path, hours, *, check_ttl):
    from gh_ecosystem import pipeline
    from gh_ecosystem.ingest import _manifest_writer, read_manifest
    from gh_ecosystem.raw_store import validated_rows

    settings = config["backfill"]
    size = settings["batch_hours"]
    if config.get("deployment", {}).get("mode") != "aws" or type(size) is not int or not 1 <= size <= 24:
        raise ValueError("AWS bounded backfill requires batch_hours between 1 and 24")
    path = Path(settings["checkpoint_path"])
    stable = copy.deepcopy(config)
    stable["backfill"].pop("ingest_expires_at", None)
    identity = hashlib.sha256(json.dumps([stable, hours[0], hours[-1]], sort_keys=True).encode()).hexdigest()
    batches = []
    for _, day in groupby(hours, key=lambda hour: hour[:10]):
        day = list(day)
        batches.extend(day[offset:offset + size] for offset in range(0, len(day), size))

    with _manifest_writer(path):
        state = {
            "version": 2, "identity": identity, "run_id": str(uuid.uuid4()),
            "bronze": [], "curated": {}, "complete": False,
        }
        if path.exists():
            stored = json.loads(path.read_text(encoding="utf-8"))
            if stored.get("version") == 2:
                if stored["identity"] != identity:
                    raise ValueError("Backfill checkpoint configuration or range changed")
                state = stored
            elif "completed" in stored and "version" not in stored:
                print("Revalidating the legacy checkpoint by replaying raw verification and Bronze.", flush=True)
            else:
                raise ValueError("Unknown backfill checkpoint format")
        if state["complete"]:
            print(f"Backfill already verified under run {state['run_id']}", flush=True)
            return

        for batch in batches[len(state["bronze"]):]:
            check_ttl(config)
            rows = pipeline.prepare_raw(config, batch)
            bronze = pipeline.build_bronze_range(config, config_path, rows)
            state["bronze"].append({key: bronze[key] for key in ("table", "total_events", "trino_count")})
            save_checkpoint(path, state)

        manifest = read_manifest(config["inspection"]["manifest_path"])
        rows = validated_rows(config, [manifest[hour] for hour in hours])
        bronze = dict(state["bronze"][-1], total_events=sum(batch["total_events"] for batch in state["bronze"]))
        for job in ("silver", "gold"):
            if job not in state["curated"]:
                check_ttl(config)
                state["curated"][job] = pipeline.run_stage(config, config_path, job, rows)
                save_checkpoint(path, state)
        results = dict(state["curated"], bronze=bronze)
        pipeline.record_run(config, config_path, rows, results, run_id=state["run_id"])
        state["complete"] = True
        save_checkpoint(path, state)


def main():
    from functools import partial
    from gh_ecosystem import pipeline
    from gh_ecosystem.spark_submit import require_aws_catalog_credentials
    from gh_ecosystem.deployment import resolve_target

    def ttl(c):
        if os.name != "posix":
            raise ValueError("Live AWS backfill requires the Linux deployment host")
        target=resolve_target(c);target.require_active_context();require_aws_catalog_credentials(c,target)
        from gh_ecosystem import spark_submit, platform
        jobs=json.loads(spark_submit.kube('get','jobs','-A','-o','json',target=target,capture=True).stdout)['items']
        platform.check_profile_switch(target,jobs,[])
        from gh_ecosystem.aws_credentials import ingest_environment, require_profile_ready, rotating_profile
        if rotating_profile(c):
            ingest_environment(c)
            require_profile_ready(target, "trino", c["deployment"].get("credential_margin_seconds", 300))
            return
        # Ingestion uses a separate operator-issued session. Never discover or renew credentials here.
        from datetime import datetime,timezone,timedelta
        if not all(os.environ.get(k) for k in ('AWS_ACCESS_KEY_ID','AWS_SECRET_ACCESS_KEY','AWS_SESSION_TOKEN')):
            raise ValueError('Explicit scoped temporary ingest environment required; host-role fallback forbidden')
        trino=spark_submit.kube('get','secret','gh-trino-credentials','-o',
            'go-template={{index .metadata.annotations "gh-ecosystem/expires-at"}}',target=target,capture=True).stdout.strip()
        margin=timedelta(seconds=c['spark']['job_timeout_seconds']+c['deployment'].get('credential_margin_seconds',300))
        trino_expiry=datetime.fromisoformat(trino.replace('Z','+00:00'))
        if trino_expiry.tzinfo is None or trino_expiry<=datetime.now(timezone.utc)+margin:
            raise ValueError('Refresh Trino base session and roll out Trino before resuming')
        expiry=os.environ.get('GH_INGEST_EXPIRES_AT') or c['backfill']['ingest_expires_at']
        expiry=datetime.fromisoformat(expiry.replace('Z','+00:00'))
        if expiry.tzinfo is None or expiry<=datetime.now(timezone.utc)+margin:
            raise ValueError('Refresh ingest session and its expiry before resuming')
    pipeline.main(backfill=partial(backfill_range, check_ttl=ttl))

if __name__=='__main__':main()
