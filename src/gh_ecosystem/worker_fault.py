"""Scoped worker-only fault injection around the pinned EXP-025 aggregation.

Spark and the Kubernetes Deployment perform recovery. This module verifies
identity, injects one worker-pod deletion, and records observed evidence.
"""

from __future__ import annotations

import copy
import json
import math
import re
import subprocess
import time
import uuid

from gh_ecosystem import experiments, spark_submit, worker_experiment
from gh_ecosystem.demo import validate_demo_config
from gh_ecosystem.deployment import profile_admission_lock, resolve_target
from gh_ecosystem.experiments import ExperimentResult, Measurement, resolve_experiments_path
from gh_ecosystem.ingest import utc_now


_NAME = re.compile(r'[a-z0-9](?:[a-z0-9.-]*[a-z0-9])?')
_APP = re.compile(r'^WORKER_QUERY_STARTED=([A-Za-z0-9_-]+)$', re.MULTILINE)
_LOSS = re.compile(r'(?:Lost executor|ExecutorLost|Removing executor|executor .* lost)', re.I)


def validate_fault_scope(config):
    validate_demo_config(config)
    settings = worker_experiment.validate_worker_config(config)
    if settings['expected_workers'] != 2:
        raise ValueError('Worker fault demonstration requires exactly two workers')
    if config['spark']['master'] != 'spark://spark-master.gh-demo.svc.cluster.local:7077':
        raise ValueError('Worker fault demonstration requires the scoped demo Spark master')
    timeout = config['spark'].get('job_timeout_seconds')
    if type(timeout) is not int or timeout <= 0:
        raise ValueError('Worker fault demonstration requires a positive integer job timeout')


def active_application(logs):
    applications = _APP.findall(logs)
    if len(applications) != 1:
        return None
    app_id = applications[0]
    if f'WORKER_QUERY_FINISHED={app_id}' in logs:
        return None
    return app_id


def _controller(metadata, kind):
    refs = [ref for ref in metadata.get('ownerReferences', []) if ref.get('controller') is True]
    if len(refs) != 1 or refs[0].get('kind') != kind or not refs[0].get('uid'):
        raise ValueError(f'Worker must have one verified {kind} controller')
    return refs[0]


def _worker_identity(target, pod, replicaset, deployment):
    metadata, status = pod.get('metadata', {}), pod.get('status', {})
    labels = metadata.get('labels', {})
    if (metadata.get('namespace') != target.namespace or not metadata.get('uid')
            or not isinstance(metadata.get('name'), str) or not _NAME.fullmatch(metadata['name'])
            or metadata.get('deletionTimestamp') or labels.get('app') != 'spark-worker'
            or labels.get('gh-ecosystem-profile') != 'managed' or status.get('phase') != 'Running'
            or not status.get('podIP') or not any(c.get('type') == 'Ready' and c.get('status') == 'True'
                                                 for c in status.get('conditions', []))):
        raise ValueError('Victim must be a Ready managed worker in the demo namespace')
    owner = _controller(metadata, 'ReplicaSet')
    rs = replicaset.get('metadata', {})
    if (rs.get('name') != owner.get('name') or rs.get('uid') != owner['uid']
            or rs.get('namespace') != target.namespace):
        raise ValueError('Worker ReplicaSet identity differs from its controller')
    dep_owner = _controller(rs, 'Deployment')
    dep = deployment.get('metadata', {})
    if (dep_owner.get('name') != 'spark-worker' or dep.get('name') != 'spark-worker'
            or dep.get('uid') != dep_owner['uid'] or dep.get('namespace') != target.namespace
            or dep.get('labels', {}).get('gh-ecosystem-profile') != 'managed'
            or dep.get('labels', {}).get('app') != 'spark-worker'):
        raise ValueError('Worker Deployment identity is not the managed demo worker')
    return {'pod_name': metadata['name'], 'pod_uid': metadata['uid'], 'pod_ip': status['podIP'],
            'replicaset_uid': rs['uid'], 'deployment_uid': dep['uid']}


def select_victim(target, tasks, pods, replicaset, deployment):
    """Select a currently RUNNING task and prove its executor host is an owned worker."""
    for task in tasks:
        if (task.get('status') != 'RUNNING' or not task.get('executor_id')
                or task.get('executor_id') == 'driver' or not task.get('host')):
            continue
        for pod in pods:
            if pod.get('status', {}).get('podIP') != task['host']:
                continue
            identity = _worker_identity(target, pod, replicaset, deployment)
            return dict(identity, **{key: task[key] for key in (
                'stage_id', 'stage_attempt', 'task_id', 'task_index', 'attempt', 'executor_id')})
    raise ValueError('No active task maps to a verified demo worker')


def revalidate_victim(target, victim, observation):
    app = active_application(observation['logs'])
    status = observation['status']
    if (not app or app != observation['application_id']
            or app != victim.get('application_id', app) or status.get('succeeded') or status.get('failed')):
        raise ValueError('Query is no longer active; application finished before worker deletion')
    current = select_victim(target, observation['tasks'], observation['pods'],
                            observation['replicaset'], observation['deployment'])
    fields = ('pod_name', 'pod_uid', 'replicaset_uid', 'deployment_uid', 'executor_id',
              'stage_id', 'stage_attempt', 'task_id', 'task_index', 'attempt')
    if any(current[key] != victim[key] for key in fields):
        raise ValueError('Selected worker/task identity changed; stale injection refused')
    return current


def registered_replacement(target, pods, initial_uids, master, replicaset, deployment):
    """Require two ready owned workers and Spark registrations, including a new UID."""
    identities = []
    hosts = {worker.get('host') for worker in master.get('workers', []) if worker.get('state') == 'ALIVE'}
    for pod in pods:
        try:
            identity = _worker_identity(target, pod, replicaset, deployment)
        except ValueError:
            continue
        if identity['pod_ip'] in hosts:
            identities.append(identity)
    if len(identities) != 2 or len({item['pod_ip'] for item in identities}) != 2 or len(hosts) != 2:
        return None
    return next((item for item in identities if item['pod_uid'] not in initial_uids), None)


def _kube(target, *arguments, input_text=None):
    command = target.kubectl('--request-timeout=10s', *arguments)
    result = subprocess.run(command, cwd=spark_submit.ROOT, input=input_text, text=True,
                            capture_output=True, timeout=20, check=False)
    if result.returncode:
        # Never include arbitrary Kubernetes logs or Secret-bearing errors.
        raise RuntimeError(f'Scoped fault kubectl request failed ({result.returncode})')
    return result


def _json(target, *arguments):
    return json.loads(_kube(target, *arguments, '-o', 'json').stdout)


def delete_with_uid(target, resource, name, uid):
    if resource not in ('pods', 'jobs') or not _NAME.fullmatch(name) or not uid:
        raise ValueError('Deletion requires the exact owned pod/job name and UID')
    prefix = '/api/v1' if resource == 'pods' else '/apis/batch/v1'
    uri = f'{prefix}/namespaces/{target.namespace}/{resource}/{name}'
    options = {'apiVersion': 'v1', 'kind': 'DeleteOptions', 'preconditions': {'uid': uid},
               'propagationPolicy': 'Background'}
    _kube(target, 'delete', '--raw', uri, '-f', '-', input_text=json.dumps(options))


def _owners(target, worker):
    ref = _controller(worker['metadata'], 'ReplicaSet')
    if not _NAME.fullmatch(ref.get('name', '')):
        raise ValueError('Invalid ReplicaSet name')
    rs = _json(target, 'get', 'replicaset', ref['name'])
    deployment = _json(target, 'get', 'deployment', 'spark-worker')
    return rs, deployment


def _master(target):
    script = ("import urllib.request; print(urllib.request.urlopen("
              "'http://127.0.0.1:8080/json/', timeout=3).read().decode())")
    return json.loads(_kube(target, 'exec', 'deploy/spark-master', '--', 'python3', '-c', script).stdout)


# Run inside the owned driver. The bounded task list is sufficient for the demo;
# failure to observe an active task refuses injection rather than guessing.
_TASK_SCRIPT = '''import json, sys, urllib.request
app = sys.argv[1]
base = 'http://127.0.0.1:4040/api/v1/applications/' + app
def get(path):
    return json.load(urllib.request.urlopen(base + path, timeout=3))
executors = {str(e['id']): e for e in get('/executors') if e.get('isActive')}
tasks = []
for stage in get('/stages?status=active')[:4]:
    sid, attempt = stage['stageId'], stage['attemptId']
    for task in get('/stages/%s/%s/taskList?length=1000' % (sid, attempt)):
        executor = str(task.get('executorId', ''))
        entry = executors.get(executor)
        if entry and task.get('status') == 'RUNNING':
            host = entry['hostPort'].rsplit(':', 1)[0]
            tasks.append(dict(stage_id=sid, stage_attempt=attempt, task_id=task['taskId'],
                              task_index=task['index'], attempt=task.get('attempt', 0), executor_id=executor,
                              host=host, status=task['status']))
print(json.dumps(tasks))
'''


def _job_state(target, name):
    job = _json(target, 'get', 'job', name)
    try:
        logs = _kube(target, 'logs', 'job/' + name).stdout
    except RuntimeError:
        if job.get('status', {}).get('succeeded') or job.get('status', {}).get('failed'):
            raise
        logs = ''
    return job, logs


def _observe(target, name, job_uid):
    job, logs = _job_state(target, name)
    if job.get('metadata', {}).get('uid') != job_uid:
        raise ValueError('Owned driver Job UID changed')
    app = active_application(logs)
    status = job.get('status', {})
    if not app or status.get('failed') or status.get('succeeded'):
        return None
    drivers = _json(target, 'get', 'pods', '-l', 'job-name=' + name)['items']
    driver = next((p for p in drivers if p.get('status', {}).get('phase') == 'Running'), None)
    if driver is None:
        return None
    meta = driver['metadata']
    owner = _controller(meta, 'Job')
    if (meta.get('namespace') != target.namespace or owner.get('uid') != job_uid
            or owner.get('name') != name or meta.get('labels', {}).get('app') != 'gh-spark-driver'
            or not _NAME.fullmatch(meta.get('name', ''))):
        raise ValueError('Driver pod does not belong to the owned experiment Job')
    tasks = json.loads(_kube(target, 'exec', meta['name'], '--', 'python3', '-c', _TASK_SCRIPT, app).stdout)
    pods = _json(target, 'get', 'pods', '-l', 'app=spark-worker')['items']
    worker = next((p for p in pods if any(t.get('host') == p.get('status', {}).get('podIP') for t in tasks)), None)
    if worker is None:
        return None
    replica, deployment = _owners(target, worker)
    return {'application_id': app, 'status': status, 'logs': logs, 'tasks': tasks, 'pods': pods,
            'replicaset': replica, 'deployment': deployment}


def _submit(target, config, name):
    from gh_ecosystem.platform import check_profile_switch
    # The shared admission lock is held by run_fault_experiment. Pending drivers
    # may not have registered at Master yet, so Master JSON alone is insufficient.
    jobs = _json(target, 'get', 'jobs', '-A')['items']
    check_profile_switch(target, jobs, [])
    master = _master(target)
    if master.get('activeapps') != []:
        raise ValueError('Worker fault submission requires no active Spark applications')
    version = spark_submit.require_aws_catalog_credentials(config, target)
    deployment = _json(target, 'get', 'deployment', 'spark-worker')
    spark_submit.validate_worker_deployment(config, deployment, secret_version=version)
    inputs = spark_submit.cluster_configmap(config, name, None, 'pending', job='exp-025', target=target)
    manifest = spark_submit.cluster_job(config, name, None, job='exp-025', target=target)
    _kube(target, 'create', '-f', '-', input_text=json.dumps(manifest))
    owned = _json(target, 'get', 'job', name)
    uid = owned['metadata']['uid']
    inputs['metadata']['ownerReferences'][0]['uid'] = uid
    try:
        _kube(target, 'create', '-f', '-', input_text=json.dumps(inputs))
    except Exception:
        delete_with_uid(target, 'jobs', name, uid)
        raise
    return uid


def loss_line(logs, victim):
    executor = re.compile(r'\bexecutor(?:\s+id)?[\s:=]+' + re.escape(victim['executor_id']) + r'\b', re.I)
    return next((line.strip() for line in logs.splitlines() if _LOSS.search(line) and executor.search(line)), None)


def retry_line(logs, victim):
    # Spark's TaskSetManager identifies partition.attempt and stage.stageAttempt.
    pattern = re.compile(r'\bStarting task\s+' + str(victim['task_index'])
                         + r'\.([0-9]+)\s+in stage\s+' + str(victim['stage_id'])
                         + r'\.([0-9]+)\b', re.I)
    for line in logs.splitlines():
        match = pattern.search(line)
        if match and (int(match[1]) > victim['attempt'] or int(match[2]) > victim['stage_attempt']):
            return line.strip()
    return None


def run_arm(config, target, *, inject, proof, poll_interval=2.0, monotonic=time.monotonic, sleep=time.sleep):
    """Run exactly one owned driver, with at most one guarded worker deletion."""
    name = 'worker-fault-' + uuid.uuid4().hex[:12]
    proof['driver_job'] = name
    submission_config = copy.deepcopy(config)
    if inject:
        submission_config['worker_experiment']['recovery_timeout_seconds'] = (
            config['spark']['job_timeout_seconds'])
    uid = _submit(target, submission_config, name)
    proof['driver_uid'] = uid
    started = monotonic()
    deadline = started + config['spark']['job_timeout_seconds']
    injected_at = None
    prior_logs = 0
    initial_uids = set()
    try:
        while monotonic() < deadline:
            job, logs = _job_state(target, name)
            if job.get('metadata', {}).get('uid') != uid:
                raise ValueError('Owned driver Job UID changed')
            status = job.get('status', {})
            if status.get('failed'):
                proof['driver_status'] = status
                proof['driver_log_tail'] = logs[-16000:]
                raise RuntimeError(f'Owned worker benchmark driver {name} failed\n{logs[-4000:]}')
            if injected_at is not None:
                recent = logs[prior_logs:]
                proof['loss_line'] = proof.get('loss_line') or loss_line(recent, proof['victim'])
                proof['retry_line'] = proof.get('retry_line') or retry_line(recent, proof['victim'])
                if proof.get('loss_line') and proof.get('loss_seconds') is None:
                    proof['loss_seconds'] = monotonic() - injected_at
                if proof.get('retry_line') and proof.get('retry_seconds') is None:
                    proof['retry_seconds'] = monotonic() - injected_at
                if not proof.get('replacement'):
                    pods = _json(target, 'get', 'pods', '-l', 'app=spark-worker')['items']
                    fresh = next((p for p in pods if p.get('metadata', {}).get('uid') not in initial_uids
                                  and p.get('metadata', {}).get('labels', {}).get('app') == 'spark-worker'), None)
                    if fresh is not None:
                        replica, deployment = _owners(target, fresh)
                        replacement = registered_replacement(target, pods, initial_uids, _master(target), replica, deployment)
                        if replacement and replacement['deployment_uid'] == proof['victim']['deployment_uid']:
                            proof['replacement'] = replacement
                            proof['replacement_registered_seconds'] = monotonic() - injected_at
            if status.get('succeeded'):
                if inject and injected_at is None:
                    raise ValueError('Query finished before a worker fault could be injected')
                if not inject or proof.get('replacement'):
                    result = spark_submit.parse_result(logs, marker='EXP_025_RESULT=')
                    result['driver_job'] = name
                    if inject:
                        proof['recovery_seconds'] = monotonic() - injected_at
                    return result
            elif inject and injected_at is None:
                observed = _observe(target, name, uid)
                if observed is not None:
                    victim = select_victim(target, observed['tasks'], observed['pods'],
                                           observed['replicaset'], observed['deployment'])
                    victim['application_id'] = observed['application_id']
                    # Re-query task, driver state, labels, controller ancestry and pod UID.
                    confirmed = _observe(target, name, uid)
                    if confirmed is None:
                        raise ValueError('Query is no longer active before deletion')
                    revalidate_victim(target, victim, confirmed)
                    proof['application_id'] = confirmed['application_id']
                    proof['victim'] = victim
                    initial_uids = {p['metadata']['uid'] for p in confirmed['pods']}
                    prior_logs = len(confirmed['logs'])
                    # Last state read closes the REST-observation/job-completion race.
                    latest, latest_logs = _job_state(target, name)
                    if (latest.get('metadata', {}).get('uid') != uid
                            or latest.get('status', {}).get('succeeded')
                            or latest.get('status', {}).get('failed')
                            or active_application(latest_logs) != confirmed['application_id']):
                        raise ValueError('Application finished before worker deletion')
                    delete_with_uid(target, 'pods', victim['pod_name'], victim['pod_uid'])
                    injected_at = monotonic()
                    proof['injected_at'] = utc_now()
            sleep(poll_interval)
        raise TimeoutError('Scoped worker experiment exceeded its configured deadline')
    finally:
        # Deletes only this UUID-named owned Job; native Deployment restores workers.
        delete_with_uid(target, 'jobs', name, uid)


def verify_pair(config, baseline, recovered, proof):
    worker_experiment.validate_payload(config, baseline)
    worker_experiment.validate_payload(config, recovered)
    for key in ('query_id', 'query_sha256', 'source_table', 'snapshot_id', 'input_rows',
                'input_bytes', 'rows_returned', 'result_digest', 'cache_condition', 'timer'):
        if baseline.get(key) != recovered.get(key):
            raise ValueError(f'Baseline/fault workload or result differs: {key}')
    if not proof.get('loss_line') or not proof.get('retry_line') or not proof.get('replacement'):
        raise ValueError('Worker recovery needs observed executor loss, task retry and replacement registration')
    if proof['replacement'].get('pod_uid') == proof.get('victim', {}).get('pod_uid'):
        raise ValueError('Replacement worker must have a different UID')


def _publish(config, evidence):
    directory = spark_submit.host_path(config['worker_experiment']['evidence_dir'])
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / (evidence['run_id'] + '.json')
    with path.open('x', encoding='utf-8') as stream:
        json.dump(evidence, stream, sort_keys=True, indent=2, allow_nan=False)
        stream.write('\n')
    return path


def run_fault_experiment(config, config_path, *, poll_interval=2.0):
    """Paired cloud command; tests replace every runtime operation with fixtures."""
    validate_fault_scope(config)
    target = resolve_target(config)
    target.require_active_context()
    csv_path = resolve_experiments_path(config)
    if csv_path.exists():
        experiments._check_experiment_header(csv_path)
    if not isinstance(poll_interval, (int, float)) or isinstance(poll_interval, bool) or not math.isfinite(poll_interval) or poll_interval <= 0:
        raise ValueError('Fault poll interval must be finite and positive')
    evidence = {'experiment_id': 'EXP-024', 'run_id': str(uuid.uuid4()), 'recorded_at': utc_now(),
                'status': 'invalid', 'baseline': None, 'fault': None, 'worker_events': {},
                'limitation': 'Logical worker-level recovery on one EC2; physical machine failure is not tested.'}
    try:
        with profile_admission_lock(config):
            baseline = run_arm(config, target, inject=False, proof={}, poll_interval=poll_interval)
            worker_experiment.validate_payload(config, baseline)
            evidence['baseline'] = baseline
            recovered = run_arm(config, target, inject=True, proof=evidence['worker_events'], poll_interval=poll_interval)
            evidence['fault'] = recovered
            verify_pair(config, baseline, recovered, evidence['worker_events'])
        evidence['status'] = 'success'
    except Exception as error:
        evidence['error_type'] = type(error).__name__
        _publish(config, evidence)
        raise
    path = _publish(config, evidence)
    measurements = [Measurement('fault.baseline_query_seconds', baseline['elapsed_seconds'], 'seconds'),
                    Measurement('fault.injected_query_seconds', recovered['elapsed_seconds'], 'seconds'),
                    Measurement('fault.input_rows', baseline['input_rows'], 'events'),
                    Measurement('fault.input_bytes', baseline['input_bytes'], 'bytes'),
                    Measurement('fault.worker_count', 2, 'workers'),
                    Measurement('fault.correctness_checked', 1, 'boolean')]
    for field in ('loss_seconds', 'retry_seconds', 'replacement_registered_seconds', 'recovery_seconds'):
        value = evidence['worker_events'].get(field)
        if value is not None:
            measurements.append(Measurement('fault.' + field, value, 'seconds'))
    result = ExperimentResult(source_file=path.as_posix(), measurements=tuple(measurements),
                              run_id=evidence['run_id'], recorded_at=evidence['recorded_at'],
                              summary='Pinned aggregation recovered after active worker loss; digest matches baseline')
    outcome = experiments.record_measurements('EXP-024', config, config_path, result,
                                              run_id=evidence['run_id'], recorded_at=evidence['recorded_at'])
    outcome.update(evidence_path=path.as_posix(), idempotent=True,
                   recovery_seconds=evidence['worker_events']['recovery_seconds'])
    return outcome
