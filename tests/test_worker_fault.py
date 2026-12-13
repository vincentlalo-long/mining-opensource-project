"""Offline safety and evidence checks for the scoped AWS worker fault path."""

import copy
import json
import tempfile
import unittest
from contextlib import nullcontext
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from gh_ecosystem import worker_fault as fault
from gh_ecosystem import worker_experiment as workers
from gh_ecosystem.deployment import resolve_target
from gh_ecosystem.ingest import EXPERIMENT_COLUMNS, read_csv


def config(directory='results/worker_fault'):
    return {
        'deployment': {'mode': 'aws', 'warehouse_scope': 'demo', 'cluster_name': 'gh-aws',
                       'kube_context': 'k3d-gh-aws', 'namespace': 'gh-demo',
                       'trino_namespace': 'gh', 'trino_service': 'trino', 'trino_catalog': 'iceberg_demo'},
        'storage': {'backend': 'aws_s3', 'raw_input': 'pre_staged',
                    'spark_raw_dir': 's3a://fixture/raw', 's3_region': 'us-east-1'},
        'iceberg': {'catalog_type': 'jdbc', 'catalog_name': 'gh_ecosystem',
                    'warehouse': 's3://fixture/demo/warehouse',
                    'jdbc_uri': 'jdbc:postgresql://postgres:5432/gh_demo_catalog'},
        'inspection': {'timeout_seconds': 10, 'experiments_path': str(Path(directory) / 'experiments.csv')},
        'spark': {'master': 'spark://spark-master.gh-demo.svc.cluster.local:7077',
                  'executor_instances': 2, 'job_timeout_seconds': 90},
        'worker_experiment': {'snapshot_id': 123, 'expected_workers': 2,
                              'source_table': 'silver.events', 'query_id': workers.QUERY_ID,
                              'fixture_mode': False, 'evidence_dir': directory},
    }


def pod(name='worker-a', uid='worker-uid-a', ip='10.0.0.1'):
    return {'metadata': {'name': name, 'uid': uid, 'namespace': 'gh-demo',
                         'labels': {'app': 'spark-worker', 'gh-ecosystem-profile': 'managed'},
                         'ownerReferences': [{'kind': 'ReplicaSet', 'name': 'workers-rs',
                                              'uid': 'rs-uid', 'controller': True}]},
            'status': {'phase': 'Running', 'podIP': ip,
                       'conditions': [{'type': 'Ready', 'status': 'True'}]}}


def owners():
    return (
        {'metadata': {'name': 'workers-rs', 'uid': 'rs-uid', 'namespace': 'gh-demo',
                      'ownerReferences': [{'kind': 'Deployment', 'name': 'spark-worker',
                                           'uid': 'deployment-uid', 'controller': True}]}},
        {'metadata': {'name': 'spark-worker', 'uid': 'deployment-uid', 'namespace': 'gh-demo',
                      'labels': {'app': 'spark-worker', 'gh-ecosystem-profile': 'managed'}}},
    )


def task():
    return {'stage_id': 3, 'stage_attempt': 0, 'task_id': 11, 'attempt': 0,
            'task_index': 0, 'executor_id': '1', 'host': '10.0.0.1', 'status': 'RUNNING'}


def payload():
    return {
        'status': 'success', 'run_id': 'c7be4d1b-8550-4db5-adea-e419d1a6f721',
        'recorded_at': '2026-12-12T00:00:00Z', 'query_id': workers.QUERY_ID,
        'query_sha256': workers.query_sha256(), 'source_table': 'gh_ecosystem.silver.events',
        'snapshot_id': 123, 'input_rows': 100, 'input_bytes': 1024, 'rows_returned': 1,
        'elapsed_seconds': 10.5, 'result_digest': 'a' * 64, 'correctness': 'observed_digest',
        'fixture_mode': False,
        'workers': workers.executor_inventory([
            {'id': '1', 'isActive': True, 'hostPort': '10.0.0.1:1', 'totalCores': 1},
            {'id': '2', 'isActive': True, 'hostPort': '10.0.0.2:1', 'totalCores': 1},
        ], expected_workers=2),
    }


class ScopeAndIdentityTests(unittest.TestCase):
    def test_task_io_failure_is_not_executor_loss_evidence(self):
        victim = {'executor_id': '1'}
        ordinary_failure = ('Lost task 0.0 in stage 3.0 (TID 9) '
                            '(10.42.0.1 executor 1): java.io.IOException reading data')
        self.assertIsNone(fault.loss_line(ordinary_failure, victim))
        explicit_failure = ('Lost task 0.0 in stage 3.0 (TID 9) '
                            '(10.42.0.1 executor 1): ExecutorLostFailure (executor 1 exited)')
        self.assertEqual(fault.loss_line(explicit_failure, victim), explicit_failure)

    def test_loss_and_retry_proof_are_bound_to_selected_executor_and_stage(self):
        victim = dict(task(), pod_uid='worker-uid-a')
        logs = ('Lost executor 7\nStarting task 0.1 in stage 99.0 (TID 13)\n'
                'Lost executor 1 on 10.0.0.1\nStarting task 0.1 in stage 3.0 (TID 14)\n')
        self.assertEqual(fault.loss_line(logs, victim), 'Lost executor 1 on 10.0.0.1')
        self.assertEqual(fault.retry_line(logs, victim), 'Starting task 0.1 in stage 3.0 (TID 14)')
        self.assertIsNone(fault.loss_line('Lost executor 7', victim))
        self.assertIsNone(fault.retry_line('Starting task 0.1 in stage 99.0 (TID 13)', victim))

    def test_pending_job_with_unavailable_logs_waits_instead_of_aborting(self):
        target = resolve_target(config())
        with patch.object(fault, '_json', return_value={'metadata': {'uid': 'job-uid'}, 'status': {'active': 1}}), \
                patch.object(fault, '_kube', side_effect=RuntimeError('container is waiting to start')):
            job, logs = fault._job_state(target, 'owned-driver')
        self.assertEqual(logs, '')
        self.assertEqual(job['metadata']['uid'], 'job-uid')

    def test_rejects_main_wrong_worker_count_and_wrong_master(self):
        fault.validate_fault_scope(config())
        for section, key, value in (
            ('deployment', 'warehouse_scope', 'main'), ('deployment', 'namespace', 'gh'),
            ('spark', 'executor_instances', 1), ('worker_experiment', 'expected_workers', 4),
            ('spark', 'master', 'spark://spark-master.gh.svc.cluster.local:7077'),
        ):
            candidate = copy.deepcopy(config())
            candidate[section][key] = value
            with self.subTest(key=key), self.assertRaises(ValueError):
                fault.validate_fault_scope(candidate)

    def test_query_window_rejects_executor_allocation_and_finished_application(self):
        self.assertIsNone(fault.active_application('Granted executor 1'))
        self.assertEqual(fault.active_application('WORKER_QUERY_STARTED=app-1\n'), 'app-1')
        self.assertIsNone(fault.active_application('WORKER_QUERY_STARTED=app-1\nWORKER_QUERY_FINISHED=app-1\n'))

    def test_victim_requires_running_task_matching_pod_ip_and_owned_worker(self):
        target = resolve_target(config())
        replica, deployment = owners()
        selected = fault.select_victim(target, [task()], [pod()], replica, deployment)
        self.assertEqual(selected['pod_uid'], 'worker-uid-a')
        self.assertEqual(selected['executor_id'], '1')
        for tasks in ([], [dict(task(), status='SUCCESS')], [dict(task(), host='10.0.0.8')]):
            with self.assertRaises(ValueError):
                fault.select_victim(target, tasks, [pod()], replica, deployment)

    def test_victim_rejects_wrong_namespace_label_owner_uid_and_terminating_pod(self):
        target = resolve_target(config())
        replica, deployment = owners()
        candidates = []
        for key, value in (('namespace', 'gh'), ('labels', {'app': 'spark-master'}),
                           ('uid', ''), ('ownerReferences', []), ('deletionTimestamp', 'now')):
            candidate = pod()
            candidate['metadata'][key] = value
            candidates.append(candidate)
        for candidate in candidates:
            with self.subTest(candidate=candidate), self.assertRaises(ValueError):
                fault.select_victim(target, [task()], [candidate], replica, deployment)
        bad = copy.deepcopy(replica)
        bad['metadata']['ownerReferences'][0]['uid'] = 'other-deployment'
        with self.assertRaises(ValueError):
            fault.select_victim(target, [task()], [pod()], bad, deployment)

    def test_uid_precondition_is_sent_in_real_kubectl_command(self):
        target = resolve_target(config())
        with patch.object(fault.subprocess, 'run', return_value=SimpleNamespace(returncode=0, stdout='')) as run:
            fault.delete_with_uid(target, 'pods', 'worker-a', 'worker-uid-a')
        command = run.call_args.args[0]
        self.assertEqual(command[:5], ['kubectl', '--context', 'k3d-gh-aws', '-n', 'gh-demo'])
        self.assertIn('/api/v1/namespaces/gh-demo/pods/worker-a', command)
        self.assertIn('--raw', command)
        body = json.loads(run.call_args.kwargs['input'])
        self.assertEqual(body['preconditions'], {'uid': 'worker-uid-a'})
        self.assertEqual(run.call_args.kwargs['timeout'], 20)

    def test_revalidation_rejects_stale_uid_and_finished_query_before_delete(self):
        target = resolve_target(config())
        replica, deployment = owners()
        selected = fault.select_victim(target, [task()], [pod()], replica, deployment)
        observation = {'application_id': 'app-1', 'tasks': [task()], 'pods': [pod()],
                       'replicaset': replica, 'deployment': deployment, 'status': {'active': 1},
                       'logs': 'WORKER_QUERY_STARTED=app-1\n'}
        fault.revalidate_victim(target, selected, observation)
        observation['pods'][0]['metadata']['uid'] = 'replacement-uid'
        with self.assertRaisesRegex(ValueError, 'changed|stale'):
            fault.revalidate_victim(target, selected, observation)
        observation['pods'] = [pod()]
        observation['logs'] += 'WORKER_QUERY_FINISHED=app-1\n'
        with self.assertRaisesRegex(ValueError, 'active|finished'):
            fault.revalidate_victim(target, selected, observation)

    def test_revalidation_rejects_an_application_identity_change(self):
        target = resolve_target(config())
        replica, deployment = owners()
        selected = fault.select_victim(target, [task()], [pod()], replica, deployment)
        selected['application_id'] = 'app-1'
        observation = {'application_id': 'app-2', 'tasks': [task()], 'pods': [pod()],
                       'replicaset': replica, 'deployment': deployment, 'status': {'active': 1},
                       'logs': 'WORKER_QUERY_STARTED=app-2\n'}
        with self.assertRaisesRegex(ValueError, 'application'):
            fault.revalidate_victim(target, selected, observation)

    def test_replacement_requires_owned_new_uid_ready_and_registered_master_host(self):
        target = resolve_target(config())
        replica, deployment = owners()
        fresh = pod('worker-c', 'worker-uid-c', '10.0.0.3')
        master = {'workers': [{'state': 'ALIVE', 'host': '10.0.0.2'},
                              {'state': 'ALIVE', 'host': '10.0.0.3'}]}
        self.assertEqual(fault.registered_replacement(target, [fresh, pod('worker-b', 'worker-uid-b', '10.0.0.2')],
                                                     {'worker-uid-a', 'worker-uid-b'}, master, replica, deployment)['pod_uid'],
                         'worker-uid-c')
        self.assertIsNone(fault.registered_replacement(target, [fresh], {'worker-uid-a'}, {'workers': []}, replica, deployment))
        fresh['metadata']['labels']['app'] = 'unrelated'
        self.assertIsNone(fault.registered_replacement(target, [fresh], {'worker-uid-a'}, master, replica, deployment))

    def test_pair_requires_matching_digest_snapshot_counts_and_real_loss_retry(self):
        baseline, recovered = payload(), payload()
        proof = {'loss_line': 'Lost executor 1', 'retry_line': 'Starting task 0.1',
                 'replacement': {'pod_uid': 'worker-uid-c'}, 'victim': {'pod_uid': 'worker-uid-a'}}
        fault.verify_pair(config(), baseline, recovered, proof)
        for key, value in (('result_digest', 'b' * 64), ('snapshot_id', 124), ('input_rows', 101), ('input_bytes', 1025)):
            changed = copy.deepcopy(recovered)
            changed[key] = value
            with self.subTest(key=key), self.assertRaises(ValueError):
                fault.verify_pair(config(), baseline, changed, proof)
        for key in ('loss_line', 'retry_line', 'replacement'):
            changed = dict(proof, **{key: None})
            with self.subTest(key=key), self.assertRaises(ValueError):
                fault.verify_pair(config(), baseline, recovered, changed)


class RuntimeAndPublicationTests(unittest.TestCase):
    def test_successful_arm_injects_one_uid_bound_worker_and_observes_native_recovery(self):
        cfg, target = config(), resolve_target(config())
        replica, deployment = owners()
        initial = [pod(), pod('worker-b', 'worker-uid-b', '10.0.0.2')]
        observed = {'application_id': 'app-1', 'tasks': [task()], 'pods': initial,
                    'replicaset': replica, 'deployment': deployment, 'status': {'active': 1},
                    'logs': 'WORKER_QUERY_STARTED=app-1\n'}
        replaced = [pod('worker-c', 'worker-uid-c', '10.0.0.3'), initial[1]]
        logs = observed['logs'] + 'Lost executor 1 on 10.0.0.1\nStarting task 0.1 in stage 3.0 (TID 14)\n'
        complete = logs + 'WORKER_QUERY_FINISHED=app-1\nEXP_025_RESULT=' + json.dumps(payload()) + '\n'
        job = {'metadata': {'uid': 'job-uid'}, 'status': {'active': 1}}
        finished = {'metadata': {'uid': 'job-uid'}, 'status': {'succeeded': 1}}
        clock = [0.0]
        proof = {}
        with patch.object(fault, '_submit', return_value='job-uid'), \
                patch.object(fault, '_job_state', side_effect=[(job, observed['logs']), (job, observed['logs']),
                                                              (job, logs), (finished, complete)]), \
                patch.object(fault, '_observe', return_value=observed), \
                patch.object(fault, '_json', return_value={'items': replaced}), \
                patch.object(fault, '_owners', return_value=(replica, deployment)), \
                patch.object(fault, '_master', return_value={'workers': [{'state': 'ALIVE', 'host': '10.0.0.2'},
                                                                       {'state': 'ALIVE', 'host': '10.0.0.3'}]}), \
                patch.object(fault, 'delete_with_uid') as delete:
            result = fault.run_arm(cfg, target, inject=True, proof=proof,
                                   monotonic=lambda: clock[0], sleep=lambda seconds: clock.__setitem__(0, clock[0] + seconds))
        self.assertEqual(result['result_digest'], 'a' * 64)
        self.assertEqual(delete.call_args_list[0].args, (target, 'pods', 'worker-a', 'worker-uid-a'))
        self.assertEqual(delete.call_args_list[1].args[1], 'jobs')
        self.assertEqual(delete.call_args_list[1].args[3], 'job-uid')
        self.assertEqual(proof['replacement']['pod_uid'], 'worker-uid-c')
        self.assertEqual(proof['loss_seconds'], 2.0)
        self.assertEqual(proof['retry_seconds'], 2.0)
        self.assertEqual(proof['replacement_registered_seconds'], 2.0)
        fault.verify_pair(cfg, payload(), result, proof)

    def test_completion_after_task_observation_is_rechecked_before_delete(self):
        cfg, target = config(), resolve_target(config())
        replica, deployment = owners()
        observed = {'application_id': 'app-1', 'tasks': [task()], 'pods': [pod()],
                    'replicaset': replica, 'deployment': deployment, 'status': {'active': 1},
                    'logs': 'WORKER_QUERY_STARTED=app-1\n'}
        active = {'metadata': {'uid': 'job-uid'}, 'status': {'active': 1}}
        finished = {'metadata': {'uid': 'job-uid'}, 'status': {'succeeded': 1}}
        with patch.object(fault, '_submit', return_value='job-uid'), \
                patch.object(fault, '_job_state', side_effect=[(active, observed['logs']),
                                                              (finished, observed['logs'] + 'WORKER_QUERY_FINISHED=app-1')]), \
                patch.object(fault, '_observe', return_value=observed), \
                patch.object(fault, 'delete_with_uid') as delete:
            with self.assertRaisesRegex(ValueError, 'finished'):
                fault.run_arm(cfg, target, inject=True, proof={})
        self.assertEqual(delete.call_count, 1)
        self.assertEqual(delete.call_args.args[1], 'jobs')

    def test_custom_submit_checks_secret_revision_before_creating_any_job(self):
        cfg, target = config(), resolve_target(config())
        deployment = {'kind': 'Deployment'}
        with patch.object(fault, '_master', return_value={'activeapps': []}), \
                patch.object(fault, '_json', side_effect=[{'items': []}, deployment]), \
                patch.object(fault.spark_submit, 'require_aws_catalog_credentials', return_value='secret-revision') as secret, \
                patch.object(fault.spark_submit, 'validate_worker_deployment', side_effect=ValueError('stale workers')) as validate, \
                patch.object(fault, '_kube') as kube:
            with self.assertRaisesRegex(ValueError, 'stale'):
                fault._submit(target, cfg, 'worker-fault-owned')
        secret.assert_called_once_with(cfg, target)
        validate.assert_called_once_with(cfg, deployment, secret_version='secret-revision')
        kube.assert_not_called()

    def test_submit_rejects_pending_driver_before_any_create_or_delete(self):
        cfg, target = config(), resolve_target(config())
        pending = {'metadata': {'name': 'gold-pending', 'namespace': 'gh-demo',
                                'labels': {'app': 'gh-spark-driver'}}, 'status': {}}
        with patch.object(fault, '_json', return_value={'items': [pending]}), \
                patch.object(fault, '_master', return_value={'activeapps': []}), \
                patch.object(fault.spark_submit, 'require_aws_catalog_credentials', return_value='secret-revision'), \
                patch.object(fault.spark_submit, 'validate_worker_deployment'), \
                patch.object(fault, '_kube') as kube:
            with self.assertRaisesRegex(Exception, 'pending'):
                fault._submit(target, cfg, 'worker-fault-owned')
        kube.assert_not_called()

    def test_explicit_aws_fault_dispatches_to_scoped_path(self):
        from gh_ecosystem import fault as entrypoint
        cfg = config()
        with patch.object(entrypoint, 'load_config', return_value=cfg), \
                patch.object(fault, 'run_fault_experiment', return_value={'status': 'success'}) as run:
            self.assertEqual(entrypoint.run_fault_experiment('fixture.json'), {'status': 'success'})
        run.assert_called_once_with(cfg, 'fixture.json', poll_interval=2.0)

    def test_arm_rechecks_before_delete_and_cleans_only_owned_job_on_stale_selection(self):
        cfg, target = config(), resolve_target(config())
        replica, deployment = owners()
        observed = {'application_id': 'app-1', 'tasks': [task()], 'pods': [pod()],
                    'replicaset': replica, 'deployment': deployment, 'status': {'active': 1},
                    'logs': 'WORKER_QUERY_STARTED=app-1\n'}
        stale = copy.deepcopy(observed)
        stale['pods'][0]['metadata']['uid'] = 'stale-uid'
        with patch.object(fault, '_submit', return_value='job-uid'), \
                patch.object(fault, '_job_state', return_value=({'metadata': {'uid': 'job-uid'}, 'status': {'active': 1}}, observed['logs'])), \
                patch.object(fault, '_observe', side_effect=[observed, stale]), \
                patch.object(fault, 'delete_with_uid') as delete:
            with self.assertRaisesRegex(ValueError, 'changed|stale'):
                fault.run_arm(cfg, target, inject=True, proof={}, sleep=lambda _: None)
        self.assertEqual(delete.call_count, 1)
        self.assertEqual(delete.call_args.args[1], 'jobs')
        self.assertEqual(delete.call_args.args[3], 'job-uid')

    def test_arm_finishing_before_injection_never_deletes_worker(self):
        cfg, target = config(), resolve_target(config())
        with patch.object(fault, '_submit', return_value='job-uid'), \
                patch.object(fault, '_job_state', return_value=({'metadata': {'uid': 'job-uid'}, 'status': {'succeeded': 1}}, '')), \
                patch.object(fault, 'delete_with_uid') as delete:
            with self.assertRaisesRegex(ValueError, 'finished'):
                fault.run_arm(cfg, target, inject=True, proof={})
        self.assertEqual(delete.call_count, 1)
        self.assertEqual(delete.call_args.args[1], 'jobs')

    def test_submit_runs_admission_and_refuses_existing_application_before_creating_job(self):
        cfg, target = config(), resolve_target(config())
        with patch.object(fault, '_master', return_value={'activeapps': [{'id': 'unrelated'}], 'workers': []}), \
                patch.object(fault.spark_submit, 'require_aws_catalog_credentials', return_value='version-1'), \
                patch.object(fault.spark_submit, 'validate_worker_deployment'), \
                patch.object(fault, '_json', return_value={'items': []}), \
                patch.object(fault, '_kube') as kube:
            with self.assertRaisesRegex(ValueError, 'active'):
                fault._submit(target, cfg, 'worker-fault-owned')
        kube.assert_not_called()

    def test_paired_harness_records_real_query_times_and_uuid_artifact(self):
        with tempfile.TemporaryDirectory() as directory:
            cfg = config(directory)
            arms = []

            def run(config, target, *, inject, proof, poll_interval):
                arms.append(inject)
                result = payload()
                if inject:
                    result['elapsed_seconds'] = 13.5
                    proof.update(victim={'pod_uid': 'worker-uid-a'}, replacement={'pod_uid': 'worker-uid-c'},
                                 loss_line='Lost executor 1', retry_line='Starting task 0.1 in stage 3.0',
                                 loss_seconds=0.5, retry_seconds=1.0, replacement_registered_seconds=2.0,
                                 recovery_seconds=5.0)
                return result

            with patch.object(fault, 'profile_admission_lock', return_value=nullcontext()), \
                    patch('gh_ecosystem.deployment.DeploymentTarget.require_active_context'), \
                    patch.object(fault, 'run_arm', side_effect=run):
                outcome = fault.run_fault_experiment(cfg, Path(directory) / 'config.json')
            self.assertEqual(arms, [False, True])
            artifact = json.loads(Path(outcome['evidence_path']).read_text())
            self.assertEqual(artifact['status'], 'success')
            rows = read_csv(Path(cfg['inspection']['experiments_path']), EXPERIMENT_COLUMNS)
            values = {r['metric']: float(r['value']) for r in rows}
            self.assertEqual(values['fault.baseline_query_seconds'], 10.5)
            self.assertEqual(values['fault.injected_query_seconds'], 13.5)
            self.assertEqual({r['run_id'] for r in rows}, {artifact['run_id']})

    def test_failed_arm_preserves_invalid_evidence_and_writes_no_success_csv(self):
        with tempfile.TemporaryDirectory() as directory:
            cfg = config(directory)
            with patch.object(fault, 'profile_admission_lock', return_value=nullcontext()), \
                    patch('gh_ecosystem.deployment.DeploymentTarget.require_active_context'), \
                    patch.object(fault, 'run_arm', side_effect=[payload(), ValueError('no retry')]):
                with self.assertRaises(ValueError):
                    fault.run_fault_experiment(cfg, Path(directory) / 'config.json')
            paths = list(Path(directory).glob('*.json'))
            self.assertEqual(len(paths), 1)
            saved = json.loads(paths[0].read_text())
            self.assertEqual(saved['status'], 'invalid')
            self.assertEqual(saved['error_type'], 'ValueError')
            self.assertIsNotNone(saved['baseline'])
            self.assertFalse(Path(cfg['inspection']['experiments_path']).exists())


if __name__ == '__main__':
    unittest.main()


class FailedDriverEvidenceTests(unittest.TestCase):
    def test_failed_driver_preserves_logs_and_config_is_not_mutated(self):
        cfg = config()
        original = copy.deepcopy(cfg)
        proof = {}
        with patch.object(fault, '_submit', return_value='owned-uid') as submit, \
                patch.object(fault, '_job_state', return_value=(
                    {'metadata': {'uid': 'owned-uid'}, 'status': {'failed': 1}},
                    'Traceback: original driver failure')), \
                patch.object(fault, 'delete_with_uid') as delete:
            with self.assertRaisesRegex(RuntimeError, 'original driver failure'):
                fault.run_arm(cfg, resolve_target(cfg), inject=True, proof=proof)
        self.assertIn('original driver failure', proof['driver_log_tail'])
        self.assertEqual(proof['driver_status']['failed'], 1)
        self.assertEqual(cfg, original)
        self.assertEqual(submit.call_args.args[1]['worker_experiment']
                         ['recovery_timeout_seconds'], cfg['spark']['job_timeout_seconds'])
        self.assertEqual(delete.call_args.args[1:3], ('jobs', proof['driver_job']))
