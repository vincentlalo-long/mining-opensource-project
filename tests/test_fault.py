"""Network-free and cluster-free unit tests for fault injection (EXP-024, Issue #24)."""

import copy
import io
import json
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from gh_ecosystem import fault as fault_module
from gh_ecosystem import spark_submit
from gh_ecosystem.experiments import ExperimentResult, resolve_experiments_path
from gh_ecosystem.fault import (
    EXPERIMENT_ID,
    WORKER_LABEL,
    build_fault_experiment_result,
    check_idempotency,
    detect_active_execution,
    detect_fault_in_logs,
    evidence_path_for_config,
    extract_gold_counts,
    list_ready_worker_pods,
    main,
    parse_ready_worker_pods,
    run_fault_experiment,
    run_faulted_gold_job,
    validate_fault_config,
)
from gh_ecosystem.ingest import EXPERIMENT_COLUMNS, load_config, read_csv


ROOT = Path(__file__).resolve().parents[1]
LOCAL = load_config(ROOT / "config/contract-local.example.yml")
CLUSTER = load_config(ROOT / "config/contract-cluster.example.yml")


def _sample_trino_verified_gold_result():
    return {
        "status": "success",
        "run_id": "gold-run-1",
        "recorded_at": "2026-12-08T10:00:00Z",
        "source_table": "gh_ecosystem.silver.events",
        "table": "`gh_ecosystem`.`gold`.`event_volume_daily`",
        "total_metric_rows": 15,
        "total_event_count": 100,
        "trino_row_count": 15,
        "trino_event_count": 100,
        "community_tables": {
            "community_development_daily": {
                "table": "gh_ecosystem.gold.community_development_daily",
                "row_count": 4,
                "trino_row_count": 4,
            },
            "issue_pr_relationships_daily": {
                "table": "gh_ecosystem.gold.issue_pr_relationships_daily",
                "row_count": 0,
                "trino_row_count": 0,
            },
            "repository_growth_daily": {
                "table": "gh_ecosystem.gold.repository_growth_daily",
                "row_count": 4,
                "trino_row_count": 4,
            },
        },
        "mandatory_tables": {
            "active_repositories_daily": {
                "table": "gh_ecosystem.gold.active_repositories_daily",
                "row_count": 2,
                "trino_row_count": 2,
            },
            "temporal_activity": {
                "table": "gh_ecosystem.gold.temporal_activity",
                "row_count": 20,
                "event_count": 100,
                "trino_row_count": 20,
                "trino_event_count": 100,
            },
            "repository_activity_daily": {
                "table": "gh_ecosystem.gold.repository_activity_daily",
                "row_count": 4,
                "event_count": 100,
                "trino_row_count": 4,
                "trino_event_count": 100,
            },
            "contributor_concentration_daily": {
                "table": "gh_ecosystem.gold.contributor_concentration_daily",
                "row_count": 4,
                "trino_row_count": 4,
            },
        },
    }


class FaultUnitTests(unittest.TestCase):
    def test_validate_fault_config_rejects_local_master_and_accepts_cluster(self):
        self.assertEqual(EXPERIMENT_ID, "EXP-024")
        self.assertEqual(WORKER_LABEL, "app=spark-worker")

        with self.assertRaisesRegex(ValueError, r"spark://.*contract-cluster\.example\.yml"):
            validate_fault_config(copy.deepcopy(LOCAL))

        bad_timeout = copy.deepcopy(CLUSTER)
        bad_timeout["spark"]["job_timeout_seconds"] = 0
        with self.assertRaises(ValueError):
            validate_fault_config(bad_timeout)

        with self.assertRaises(ValueError):
            validate_fault_config(["not", "a", "dict"])

        self.assertIsNone(validate_fault_config(copy.deepcopy(CLUSTER)))

    def test_parse_ready_worker_pods_filters_running_ready_non_terminating(self):
        pods_payload = {
            "items": [
                {
                    "metadata": {"name": "spark-worker-ready-b"},
                    "status": {
                        "phase": "Running",
                        "conditions": [{"type": "Ready", "status": "True"}],
                    },
                },
                {
                    "metadata": {"name": "spark-worker-pending"},
                    "status": {
                        "phase": "Pending",
                        "conditions": [{"type": "Ready", "status": "True"}],
                    },
                },
                {
                    "metadata": {"name": "spark-worker-not-ready"},
                    "status": {
                        "phase": "Running",
                        "conditions": [{"type": "Ready", "status": "False"}],
                    },
                },
                {
                    "metadata": {
                        "name": "spark-worker-terminating",
                        "deletionTimestamp": "2026-12-08T10:00:00Z",
                    },
                    "status": {
                        "phase": "Running",
                        "conditions": [{"type": "Ready", "status": "True"}],
                    },
                },
            ]
        }
        self.assertEqual(parse_ready_worker_pods(pods_payload), ["spark-worker-ready-b"])

    def test_detect_active_execution_matches_executor_or_task_activity(self):
        startup_noise = "\n".join([
            "26/12/08 10:00:01 INFO SparkSubmit: Submitting application",
            "26/12/08 10:00:02 INFO SparkContext: SparkContext initialized",
            "26/12/08 10:00:03 INFO BlockManagerMasterEndpoint: Registering block manager 10.42.1.10:37397 with 280.8 MiB RAM, BlockManagerId(driver, 10.42.1.10, 37397, None)",
        ])
        self.assertIsNone(detect_active_execution(startup_noise))

        for snippet in (
            "26/12/08 10:00:05 INFO StandaloneSchedulerBackend: Granted executor ID 0 on hostPort 10.42.0.9:35001",
            "26/12/08 10:00:06 INFO TaskSetManager: Starting task 0.0 in stage 1.0 (TID 4)",
            "26/12/08 10:00:07 INFO Executor: Running task 0.0 in stage 1.0 (TID 4)",
        ):
            with self.subTest(snippet=snippet):
                logs = startup_noise + "\n  " + snippet + "  \n"
                self.assertEqual(detect_active_execution(logs), snippet)

    def test_detect_fault_in_logs_matches_executor_loss_patterns(self):
        normal_logs = "\n".join([
            "26/12/08 10:00:05 INFO TaskSetManager: Starting task 0.0 in stage 1.0",
            "26/12/08 10:00:08 INFO TaskSetManager: Finished task 0.0 in stage 1.0",
        ])
        self.assertIsNone(detect_fault_in_logs(normal_logs))

        for snippet in (
            "26/12/08 10:00:09 WARN TaskSetManager: ExecutorLost (executor 0 exited caused by one of the running tasks)",
            "26/12/08 10:00:09 ERROR TaskSchedulerImpl: Lost executor 0 on 10.42.0.9: Remote RPC client disassociated",
            "26/12/08 10:00:09 INFO StandaloneAppClient$ClientEndpoint: Removing executor 0",
            "26/12/08 10:00:09 WARN TransportChannelHandler: Disassociated from 10.42.0.9:35001",
            "26/12/08 10:00:09 WARN TaskSetManager: Lost task 1.0 in stage 1.0 (TID 5, 10.42.0.9)",
        ):
            with self.subTest(snippet=snippet):
                logs = normal_logs + "\n  " + snippet + "  \n"
                self.assertEqual(detect_fault_in_logs(logs), snippet)

    def test_extract_gold_counts_and_check_idempotency(self):
        result = _sample_trino_verified_gold_result()
        counts = extract_gold_counts(result)
        self.assertEqual(
            counts,
            {
                "gh_ecosystem.gold.event_volume_daily": {"row_count": 15, "event_count": 100},
                "gh_ecosystem.gold.community_development_daily": {"row_count": 4},
                "gh_ecosystem.gold.issue_pr_relationships_daily": {"row_count": 0},
                "gh_ecosystem.gold.repository_growth_daily": {"row_count": 4},
                "gh_ecosystem.gold.active_repositories_daily": {"row_count": 2},
                "gh_ecosystem.gold.temporal_activity": {"row_count": 20, "event_count": 100},
                "gh_ecosystem.gold.repository_activity_daily": {"row_count": 4, "event_count": 100},
                "gh_ecosystem.gold.contributor_concentration_daily": {"row_count": 4},
            },
        )

        check_idempotency(counts, copy.deepcopy(counts))

        modified_row = copy.deepcopy(counts)
        modified_row["gh_ecosystem.gold.active_repositories_daily"]["row_count"] = 3
        with self.assertRaisesRegex(ValueError, "idempotency mismatch"):
            check_idempotency(counts, modified_row)

        modified_event = copy.deepcopy(counts)
        modified_event["gh_ecosystem.gold.temporal_activity"]["event_count"] = 99
        with self.assertRaisesRegex(ValueError, "idempotency mismatch"):
            check_idempotency(counts, modified_event)

        dropped_table = copy.deepcopy(counts)
        del dropped_table["gh_ecosystem.gold.repository_growth_daily"]
        with self.assertRaisesRegex(ValueError, "idempotency mismatch"):
            check_idempotency(counts, dropped_table)

        missing_top = copy.deepcopy(result)
        del missing_top["trino_row_count"]
        with self.assertRaises(ValueError):
            extract_gold_counts(missing_top)

        missing_event = copy.deepcopy(result)
        del missing_event["mandatory_tables"]["temporal_activity"]["trino_event_count"]
        with self.assertRaises(ValueError):
            extract_gold_counts(missing_event)

    def test_build_fault_experiment_result_emits_expected_metrics_and_preserves_run_id(self):
        counts = extract_gold_counts(_sample_trino_verified_gold_result())
        evidence = {
            "status": "success",
            "idempotent": True,
            "run_id": "fault-run-123",
            "recorded_at": "2026-12-08T10:15:00Z",
            "source_table": "gh_ecosystem.silver.events",
            "detection_seconds": 2.1,
            "worker_ready_seconds": 8.4,
            "recovery_seconds": 14.7,
            "total_wall_seconds": 22.5,
            "rerun_wall_seconds": 11.2,
            "after_fault_counts": counts,
        }
        exp_result = build_fault_experiment_result(evidence)
        self.assertIsInstance(exp_result, ExperimentResult)
        self.assertEqual(exp_result.source_file, "gh_ecosystem.silver.events")
        self.assertEqual(exp_result.run_id, "fault-run-123")
        self.assertEqual(exp_result.recorded_at, "2026-12-08T10:15:00Z")

        metrics = {m.metric: (m.value, m.unit) for m in exp_result.measurements}
        self.assertEqual(
            metrics,
            {
                "fault.detection_seconds": (2.1, "seconds"),
                "fault.worker_ready_seconds": (8.4, "seconds"),
                "fault.recovery_seconds": (14.7, "seconds"),
                "fault.total_wall_seconds": (22.5, "seconds"),
                "fault.rerun_wall_seconds": (11.2, "seconds"),
                "fault.gold_table_count": (8, "tables"),
                "fault.gold_event_count": (100, "events"),
                "fault.gold_metric_row_count": (15, "rows"),
                "fault.idempotent": (1, "boolean"),
            },
        )

        not_idempotent = copy.deepcopy(evidence)
        not_idempotent["idempotent"] = False
        with self.assertRaises(ValueError):
            build_fault_experiment_result(not_idempotent)

        failed_status = copy.deepcopy(evidence)
        failed_status["status"] = "failed"
        with self.assertRaises(ValueError):
            build_fault_experiment_result(failed_status)

    def test_evidence_path_for_config_uses_experiments_parent_dir(self):
        cfg = copy.deepcopy(CLUSTER)
        cfg["inspection"]["experiments_path"] = str(Path(tempfile.gettempdir()) / "custom-results/experiments.csv")
        self.assertEqual(
            evidence_path_for_config(cfg),
            resolve_experiments_path(cfg).parent / "issue_24_fault.json",
        )
        self.assertEqual(evidence_path_for_config(cfg), Path(tempfile.gettempdir()) / "custom-results/issue_24_fault.json")


def _pod_payload(*specs):
    items = []
    for name, phase, ready in specs:
        items.append(
            {
                "metadata": {"name": name},
                "status": {
                    "phase": phase,
                    "conditions": [{"type": "Ready", "status": "True" if ready else "False"}],
                },
            }
        )
    return {"items": items}


class _DeterministicClock:
    def __init__(self, start: float = 100.0):
        self.now = start
        self.sleeps: list[float] = []

    def monotonic(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += seconds


class FaultInjectionTests(unittest.TestCase):
    def test_list_ready_worker_pods_queries_kubectl_and_handles_empty_stdout(self):
        with patch.object(
            spark_submit,
            "kube",
            return_value=SimpleNamespace(
                returncode=0,
                stdout=json.dumps(_pod_payload(("spark-worker-1", "Running", True), ("spark-worker-2", "Pending", True))),
            ),
        ) as kube_mock:
            self.assertEqual(list_ready_worker_pods(), ["spark-worker-1"])
            kube_mock.assert_called_once_with("get", "pods", "-l", WORKER_LABEL, "-o", "json", capture=True)

        with patch.object(spark_submit, "kube", return_value=SimpleNamespace(returncode=0)):
            self.assertEqual(list_ready_worker_pods(), [])

    def test_run_faulted_gold_job_injects_kill_measures_recovery_and_returns_result(self):
        cfg = copy.deepcopy(CLUSTER)
        clock = _DeterministicClock(100.0)
        gold_payload = _sample_trino_verified_gold_result()
        gold_payload.pop("trino_row_count", None)
        gold_payload.pop("trino_event_count", None)

        created_job_names = []
        deleted_pods = []
        created_configmaps = []
        poll_state = {"get_job_calls": 0}

        def fake_cluster_job(config, name, hour=None, *, job="bronze"):
            self.assertEqual(job, "gold")
            self.assertIsNone(hour)
            return {"kind": "Job", "metadata": {"name": name}}

        def fake_cluster_configmap(config, name, hour, owner_uid, *, job="bronze"):
            self.assertEqual(job, "gold")
            self.assertIsNone(hour)
            self.assertEqual(owner_uid, "pending")
            return {
                "kind": "ConfigMap",
                "metadata": {
                    "name": f"{name}-input",
                    "ownerReferences": [{"apiVersion": "batch/v1", "kind": "Job", "name": name, "uid": owner_uid}],
                },
            }

        def fake_kube(*args, **kwargs):
            if args[:4] == ("get", "pods", "-l", WORKER_LABEL):
                # Initial check before job creation, then Poll 1 (old still listed), Poll 2 (new not ready), Poll 3 (new ready)
                if not created_job_names or poll_state["get_job_calls"] <= 1:
                    payload = _pod_payload(("spark-worker-old", "Running", True))
                elif poll_state["get_job_calls"] == 2:
                    payload = _pod_payload(("spark-worker-new", "Running", False))
                else:
                    payload = _pod_payload(("spark-worker-new", "Running", True))
                return SimpleNamespace(returncode=0, stdout=json.dumps(payload))

            if args[:3] == ("create", "-f", "-"):
                manifest = json.loads(kwargs["input_text"])
                if manifest["kind"] == "Job":
                    created_job_names.append(manifest["metadata"]["name"])
                elif manifest["kind"] == "ConfigMap":
                    created_configmaps.append(manifest)
                return SimpleNamespace(returncode=0, stdout="")

            if len(args) >= 3 and args[0] == "get" and args[1] == "job":
                job_name = args[2]
                if not created_configmaps:
                    return SimpleNamespace(returncode=0, stdout=json.dumps({"metadata": {"name": job_name, "uid": "uid-123"}}))
                poll_state["get_job_calls"] += 1
                if poll_state["get_job_calls"] < 4:
                    return SimpleNamespace(returncode=0, stdout=json.dumps({"status": {"active": 1}}))
                return SimpleNamespace(returncode=0, stdout=json.dumps({"status": {"succeeded": 1}}))

            if len(args) >= 2 and args[0] == "logs":
                idx = poll_state["get_job_calls"]
                if idx == 1:
                    logs = "26/12/08 10:00:05 INFO StandaloneSchedulerBackend: Granted executor ID 0 on hostPort 10.42.0.9:35001\n"
                elif idx == 2:
                    logs = (
                        "26/12/08 10:00:05 INFO StandaloneSchedulerBackend: Granted executor ID 0 on hostPort 10.42.0.9:35001\n"
                        "26/12/08 10:00:07 WARN TaskSetManager: Lost task 0.0 in stage 1.0: ExecutorLost\n"
                    )
                elif idx == 3:
                    logs = (
                        "26/12/08 10:00:05 INFO StandaloneSchedulerBackend: Granted executor ID 0 on hostPort 10.42.0.9:35001\n"
                        "26/12/08 10:00:07 WARN TaskSetManager: Lost task 0.0 in stage 1.0: ExecutorLost\n"
                        "26/12/08 10:00:09 INFO StandaloneSchedulerBackend: Granted executor ID 1\n"
                    )
                else:
                    logs = (
                        "26/12/08 10:00:05 INFO StandaloneSchedulerBackend: Granted executor ID 0 on hostPort 10.42.0.9:35001\n"
                        "26/12/08 10:00:07 WARN TaskSetManager: Lost task 0.0 in stage 1.0: ExecutorLost\n"
                        "26/12/08 10:00:09 INFO StandaloneSchedulerBackend: Granted executor ID 1\n"
                        "GOLD_RESULT=" + json.dumps(gold_payload) + "\n"
                    )
                return SimpleNamespace(returncode=0, stdout=logs)

            if args[:2] == ("delete", "pod"):
                deleted_pods.append(args)
                return SimpleNamespace(returncode=0, stdout="")

            raise AssertionError(f"Unexpected kube call: {args} {kwargs}")

        with patch.object(spark_submit, "cluster_job", side_effect=fake_cluster_job), \
             patch.object(spark_submit, "cluster_configmap", side_effect=fake_cluster_configmap), \
             patch.object(spark_submit, "kube", side_effect=fake_kube):
            result = run_faulted_gold_job(cfg, poll_interval=2.0, monotonic=clock.monotonic, sleep=clock.sleep)

        self.assertEqual(len(created_job_names), 1)
        job_name = created_job_names[0]
        self.assertTrue(job_name.startswith("fault-gold-"))
        self.assertEqual(created_configmaps[0]["metadata"]["ownerReferences"][0]["uid"], "uid-123")
        self.assertEqual(deleted_pods, [("delete", "pod", "spark-worker-old", "--wait=false")])
        self.assertEqual(result["driver_job"], job_name)
        self.assertEqual(result["gold_result"]["driver_job"], job_name)
        self.assertEqual(result["gold_result"]["status"], "success")
        self.assertEqual(result["killed_worker_pod"], "spark-worker-old")
        self.assertEqual(result["replacement_worker_pod"], "spark-worker-new")
        self.assertIn("Granted executor ID 0", result["active_execution_line"])
        self.assertIn("ExecutorLost", result["fault_detected_line"])
        self.assertGreater(result["detection_seconds"], 0)
        self.assertGreater(result["worker_ready_seconds"], 0)
        self.assertGreaterEqual(result["recovery_seconds"], result["worker_ready_seconds"])
        self.assertGreaterEqual(result["total_wall_seconds"], result["recovery_seconds"])
        self.assertIn("GOLD_RESULT=", result["driver_log_excerpt"])

    def test_run_faulted_gold_job_fails_fast_when_no_ready_worker_pod(self):
        cfg = copy.deepcopy(CLUSTER)
        clock = _DeterministicClock(100.0)
        kube_calls = []

        def fake_kube(*args, **kwargs):
            kube_calls.append(args)
            if args[:4] == ("get", "pods", "-l", WORKER_LABEL):
                return SimpleNamespace(returncode=0, stdout=json.dumps(_pod_payload(("spark-worker-0", "Pending", False))))
            raise AssertionError(f"Unexpected kube call: {args}")

        with patch.object(spark_submit, "cluster_job", side_effect=AssertionError("should not build job")), \
             patch.object(spark_submit, "cluster_configmap", side_effect=AssertionError("should not build configmap")), \
             patch.object(spark_submit, "kube", side_effect=fake_kube):
            with self.assertRaisesRegex(RuntimeError, "spark-worker"):
                run_faulted_gold_job(cfg, poll_interval=2.0, monotonic=clock.monotonic, sleep=clock.sleep)

        self.assertEqual(len(kube_calls), 1)

    def test_run_faulted_gold_job_fails_if_job_completes_before_injection(self):
        cfg = copy.deepcopy(CLUSTER)
        clock = _DeterministicClock(100.0)
        configmap_created = {"done": False}
        delete_calls = []

        def fake_kube(*args, **kwargs):
            if args[:4] == ("get", "pods", "-l", WORKER_LABEL):
                return SimpleNamespace(returncode=0, stdout=json.dumps(_pod_payload(("spark-worker-old", "Running", True))))
            if args[:3] == ("create", "-f", "-"):
                manifest = json.loads(kwargs["input_text"])
                if manifest["kind"] == "ConfigMap":
                    configmap_created["done"] = True
                return SimpleNamespace(returncode=0, stdout="")
            if len(args) >= 3 and args[0] == "get" and args[1] == "job":
                if not configmap_created["done"]:
                    return SimpleNamespace(returncode=0, stdout=json.dumps({"metadata": {"uid": "uid-1"}}))
                return SimpleNamespace(returncode=0, stdout=json.dumps({"status": {"succeeded": 1}}))
            if len(args) >= 2 and args[0] == "logs":
                return SimpleNamespace(returncode=0, stdout="26/12/08 10:00:01 INFO SparkContext: SparkContext initialized\n")
            if args[:2] == ("delete", "pod"):
                delete_calls.append(args)
                return SimpleNamespace(returncode=0, stdout="")
            raise AssertionError(f"Unexpected kube call: {args}")

        with patch.object(spark_submit, "cluster_job", return_value={"kind": "Job", "metadata": {"name": "j"}}), \
             patch.object(
                 spark_submit,
                 "cluster_configmap",
                 return_value={"kind": "ConfigMap", "metadata": {"ownerReferences": [{"uid": "pending"}]}},
             ), \
             patch.object(spark_submit, "kube", side_effect=fake_kube):
            with self.assertRaisesRegex(RuntimeError, "before worker fault could be injected"):
                run_faulted_gold_job(cfg, poll_interval=2.0, monotonic=clock.monotonic, sleep=clock.sleep)

        self.assertEqual(delete_calls, [])

    def test_run_faulted_gold_job_fails_with_log_excerpt_when_driver_job_fails(self):
        cfg = copy.deepcopy(CLUSTER)
        clock = _DeterministicClock(100.0)
        state = {"configmap": False, "polls": 0}
        job_names = []

        def fake_kube(*args, **kwargs):
            if args[:4] == ("get", "pods", "-l", WORKER_LABEL):
                return SimpleNamespace(returncode=0, stdout=json.dumps(_pod_payload(("spark-worker-old", "Running", True))))
            if args[:3] == ("create", "-f", "-"):
                manifest = json.loads(kwargs["input_text"])
                if manifest["kind"] == "Job":
                    job_names.append(manifest["metadata"]["name"])
                else:
                    state["configmap"] = True
                return SimpleNamespace(returncode=0, stdout="")
            if len(args) >= 3 and args[0] == "get" and args[1] == "job":
                if not state["configmap"]:
                    return SimpleNamespace(returncode=0, stdout=json.dumps({"metadata": {"uid": "uid-1"}}))
                state["polls"] += 1
                if state["polls"] == 1:
                    return SimpleNamespace(returncode=0, stdout=json.dumps({"status": {"active": 1}}))
                return SimpleNamespace(returncode=0, stdout=json.dumps({"status": {"failed": 1}}))
            if len(args) >= 2 and args[0] == "logs":
                if state["polls"] == 1:
                    return SimpleNamespace(returncode=0, stdout="INFO Granted executor ID 0\n")
                return SimpleNamespace(returncode=0, stdout="INFO Granted executor ID 0\nERROR Fatal driver crash tail-marker\n")
            if args[:2] == ("delete", "pod"):
                return SimpleNamespace(returncode=0, stdout="")
            raise AssertionError(f"Unexpected kube call: {args}")

        with patch.object(spark_submit, "cluster_job", side_effect=lambda c, n, h=None, *, job="bronze": {"kind": "Job", "metadata": {"name": n}}), \
             patch.object(
                 spark_submit,
                 "cluster_configmap",
                 return_value={"kind": "ConfigMap", "metadata": {"ownerReferences": [{"uid": "pending"}]}},
             ), \
             patch.object(spark_submit, "kube", side_effect=fake_kube):
            with self.assertRaises(RuntimeError) as ctx:
                run_faulted_gold_job(cfg, poll_interval=2.0, monotonic=clock.monotonic, sleep=clock.sleep)

        message = str(ctx.exception)
        self.assertIn(job_names[0], message)
        self.assertIn("Fatal driver crash tail-marker", message)

    def test_run_faulted_gold_job_times_out_when_deadline_exceeded(self):
        cfg = copy.deepcopy(CLUSTER)
        cfg["spark"]["job_timeout_seconds"] = 5
        clock = _DeterministicClock(100.0)
        state = {"configmap": False}
        job_names = []

        def fake_kube(*args, **kwargs):
            if args[:4] == ("get", "pods", "-l", WORKER_LABEL):
                return SimpleNamespace(returncode=0, stdout=json.dumps(_pod_payload(("spark-worker-old", "Running", True))))
            if args[:3] == ("create", "-f", "-"):
                manifest = json.loads(kwargs["input_text"])
                if manifest["kind"] == "Job":
                    job_names.append(manifest["metadata"]["name"])
                else:
                    state["configmap"] = True
                return SimpleNamespace(returncode=0, stdout="")
            if len(args) >= 3 and args[0] == "get" and args[1] == "job":
                if not state["configmap"]:
                    return SimpleNamespace(returncode=0, stdout=json.dumps({"metadata": {"uid": "uid-1"}}))
                return SimpleNamespace(returncode=0, stdout=json.dumps({"status": {"active": 1}}))
            if len(args) >= 2 and args[0] == "logs":
                return SimpleNamespace(returncode=1, stdout="")
            raise AssertionError(f"Unexpected kube call: {args}")

        with patch.object(spark_submit, "cluster_job", side_effect=lambda c, n, h=None, *, job="bronze": {"kind": "Job", "metadata": {"name": n}}), \
             patch.object(
                 spark_submit,
                 "cluster_configmap",
                 return_value={"kind": "ConfigMap", "metadata": {"ownerReferences": [{"uid": "pending"}]}},
             ), \
             patch.object(spark_submit, "kube", side_effect=fake_kube):
            with self.assertRaises(TimeoutError) as ctx:
                run_faulted_gold_job(cfg, poll_interval=2.0, monotonic=clock.monotonic, sleep=clock.sleep)

        self.assertIn(job_names[0], str(ctx.exception))
        self.assertEqual(clock.sleeps, [2.0, 2.0, 2.0])

    def test_run_faulted_gold_job_cleans_up_job_on_configmap_error_and_handles_missing_fault_log_line(self):
        cfg = copy.deepcopy(CLUSTER)
        clock = _DeterministicClock(50.0)
        deleted_jobs = []

        def failing_kube(*args, **kwargs):
            if args[:4] == ("get", "pods", "-l", WORKER_LABEL):
                return SimpleNamespace(returncode=0, stdout=json.dumps(_pod_payload(("spark-worker-old", "Running", True))))
            if args[:3] == ("create", "-f", "-"):
                manifest = json.loads(kwargs["input_text"])
                if manifest["kind"] == "ConfigMap":
                    raise RuntimeError("configmap create failed")
                return SimpleNamespace(returncode=0, stdout="")
            if len(args) >= 3 and args[0] == "get" and args[1] == "job":
                return SimpleNamespace(returncode=0, stdout=json.dumps({"metadata": {"uid": "uid-1"}}))
            if args[:2] == ("delete", "job"):
                deleted_jobs.append(args)
                return SimpleNamespace(returncode=0, stdout="")
            raise AssertionError(f"Unexpected kube call: {args}")

        with patch.object(spark_submit, "cluster_job", side_effect=lambda c, n, h=None, *, job="bronze": {"kind": "Job", "metadata": {"name": n}}), \
             patch.object(
                 spark_submit,
                 "cluster_configmap",
                 return_value={"kind": "ConfigMap", "metadata": {"ownerReferences": [{"uid": "pending"}]}},
             ), \
             patch.object(spark_submit, "kube", side_effect=failing_kube):
            with self.assertRaisesRegex(RuntimeError, "configmap create failed"):
                run_faulted_gold_job(cfg, poll_interval=2.0, monotonic=clock.monotonic, sleep=clock.sleep)

        self.assertEqual(len(deleted_jobs), 1)
        self.assertTrue(deleted_jobs[0][2].startswith("fault-gold-"))
        self.assertEqual(deleted_jobs[0][3], "--ignore-not-found=true")

        # Also verify fallback when job succeeds after kill without an explicit fault log line
        state = {"configmap": False, "polls": 0}
        gold_payload = _sample_trino_verified_gold_result()

        def fallback_kube(*args, **kwargs):
            if args[:4] == ("get", "pods", "-l", WORKER_LABEL):
                if state["polls"] < 2:
                    return SimpleNamespace(returncode=0, stdout=json.dumps(_pod_payload(("spark-worker-old", "Running", True))))
                return SimpleNamespace(returncode=0, stdout=json.dumps(_pod_payload(("spark-worker-new", "Running", True))))
            if args[:3] == ("create", "-f", "-"):
                manifest = json.loads(kwargs["input_text"])
                if manifest["kind"] == "ConfigMap":
                    state["configmap"] = True
                return SimpleNamespace(returncode=0, stdout="")
            if len(args) >= 3 and args[0] == "get" and args[1] == "job":
                if not state["configmap"]:
                    return SimpleNamespace(returncode=0, stdout=json.dumps({"metadata": {"uid": "uid-2"}}))
                state["polls"] += 1
                if state["polls"] == 1:
                    return SimpleNamespace(returncode=0, stdout=json.dumps({"status": {"active": 1}}))
                return SimpleNamespace(returncode=0, stdout=json.dumps({"status": {"succeeded": 1}}))
            if len(args) >= 2 and args[0] == "logs":
                if state["polls"] == 1:
                    return SimpleNamespace(returncode=0, stdout="INFO Starting task 0.0\n")
                logs = "INFO Starting task 0.0\nGOLD_RESULT=" + json.dumps(gold_payload) + "\n"
                return SimpleNamespace(returncode=0, stdout=logs)
            if args[:2] == ("delete", "pod"):
                return SimpleNamespace(returncode=0, stdout="")
            raise AssertionError(f"Unexpected kube call: {args}")

        clock2 = _DeterministicClock(200.0)
        with patch.object(spark_submit, "cluster_job", side_effect=lambda c, n, h=None, *, job="bronze": {"kind": "Job", "metadata": {"name": n}}), \
             patch.object(
                 spark_submit,
                 "cluster_configmap",
                 return_value={"kind": "ConfigMap", "metadata": {"ownerReferences": [{"uid": "pending"}]}},
             ), \
             patch.object(spark_submit, "kube", side_effect=fallback_kube):
            result = run_faulted_gold_job(cfg, poll_interval=2.0, monotonic=clock2.monotonic, sleep=clock2.sleep)

        self.assertIsNone(result["fault_detected_line"])
        self.assertEqual(result["replacement_worker_pod"], "spark-worker-new")
        self.assertEqual(result["detection_seconds"], result["worker_ready_seconds"])
        self.assertGreaterEqual(result["recovery_seconds"], 0.0)

    def test_run_faulted_gold_job_does_not_kill_worker_if_already_completed_or_failed_on_first_poll(self):
        cfg = copy.deepcopy(CLUSTER)
        gold_payload = _sample_trino_verified_gold_result()

        for terminal_status, expected_exc_pattern in (
            ({"succeeded": 1}, "before worker fault could be injected"),
            ({"failed": 1}, r"Faulted Gold driver Job fault-gold-.*failed"),
        ):
            with self.subTest(terminal_status=terminal_status):
                clock = _DeterministicClock(100.0)
                configmap_created = {"done": False}
                delete_calls = []

                def fake_kube(*args, **kwargs):
                    if args[:4] == ("get", "pods", "-l", WORKER_LABEL):
                        return SimpleNamespace(returncode=0, stdout=json.dumps(_pod_payload(("spark-worker-old", "Running", True))))
                    if args[:3] == ("create", "-f", "-"):
                        manifest = json.loads(kwargs["input_text"])
                        if manifest["kind"] == "ConfigMap":
                            configmap_created["done"] = True
                        return SimpleNamespace(returncode=0, stdout="")
                    if len(args) >= 3 and args[0] == "get" and args[1] == "job":
                        if not configmap_created["done"]:
                            return SimpleNamespace(returncode=0, stdout=json.dumps({"metadata": {"uid": "uid-1"}}))
                        return SimpleNamespace(returncode=0, stdout=json.dumps({"status": terminal_status}))
                    if len(args) >= 2 and args[0] == "logs":
                        logs = (
                            "26/12/08 10:00:05 INFO StandaloneSchedulerBackend: Granted executor ID 0\n"
                            "GOLD_RESULT=" + json.dumps(gold_payload) + "\n"
                        )
                        return SimpleNamespace(returncode=0, stdout=logs)
                    if args[:2] == ("delete", "pod"):
                        delete_calls.append(args)
                        return SimpleNamespace(returncode=0, stdout="")
                    raise AssertionError(f"Unexpected kube call: {args}")

                with patch.object(spark_submit, "cluster_job", side_effect=lambda c, n, h=None, *, job="bronze": {"kind": "Job", "metadata": {"name": n}}), \
                     patch.object(
                         spark_submit,
                         "cluster_configmap",
                         return_value={"kind": "ConfigMap", "metadata": {"ownerReferences": [{"uid": "pending"}]}},
                     ), \
                     patch.object(spark_submit, "kube", side_effect=fake_kube):
                    with self.assertRaisesRegex(RuntimeError, expected_exc_pattern):
                        run_faulted_gold_job(cfg, poll_interval=2.0, monotonic=clock.monotonic, sleep=clock.sleep)

                self.assertEqual(delete_calls, [])

    def test_run_faulted_gold_job_waits_for_replacement_worker_after_job_succeeds(self):
        cfg = copy.deepcopy(CLUSTER)
        clock = _DeterministicClock(100.0)
        gold_payload = _sample_trino_verified_gold_result()
        state = {"configmap": False, "polls": 0, "post_success_pod_checks": 0}

        def fake_kube(*args, **kwargs):
            if args[:4] == ("get", "pods", "-l", WORKER_LABEL):
                if not state["configmap"] or state["polls"] <= 1:
                    return SimpleNamespace(returncode=0, stdout=json.dumps(_pod_payload(("spark-worker-old", "Running", True))))
                state["post_success_pod_checks"] += 1
                if state["post_success_pod_checks"] < 2:
                    return SimpleNamespace(returncode=0, stdout=json.dumps(_pod_payload(("spark-worker-new", "Running", False))))
                return SimpleNamespace(returncode=0, stdout=json.dumps(_pod_payload(("spark-worker-new", "Running", True))))
            if args[:3] == ("create", "-f", "-"):
                manifest = json.loads(kwargs["input_text"])
                if manifest["kind"] == "ConfigMap":
                    state["configmap"] = True
                return SimpleNamespace(returncode=0, stdout="")
            if len(args) >= 3 and args[0] == "get" and args[1] == "job":
                if not state["configmap"]:
                    return SimpleNamespace(returncode=0, stdout=json.dumps({"metadata": {"uid": "uid-1"}}))
                state["polls"] += 1
                if state["polls"] == 1:
                    return SimpleNamespace(returncode=0, stdout=json.dumps({"status": {"active": 1}}))
                return SimpleNamespace(returncode=0, stdout=json.dumps({"status": {"succeeded": 1}}))
            if len(args) >= 2 and args[0] == "logs":
                if state["polls"] == 1:
                    return SimpleNamespace(returncode=0, stdout="INFO Granted executor ID 0\n")
                logs = (
                    "INFO Granted executor ID 0\n"
                    "WARN TaskSetManager: ExecutorLost\n"
                    "GOLD_RESULT=" + json.dumps(gold_payload) + "\n"
                )
                return SimpleNamespace(returncode=0, stdout=logs)
            if args[:2] == ("delete", "pod"):
                return SimpleNamespace(returncode=0, stdout="")
            raise AssertionError(f"Unexpected kube call: {args}")

        with patch.object(spark_submit, "cluster_job", side_effect=lambda c, n, h=None, *, job="bronze": {"kind": "Job", "metadata": {"name": n}}), \
             patch.object(
                 spark_submit,
                 "cluster_configmap",
                 return_value={"kind": "ConfigMap", "metadata": {"ownerReferences": [{"uid": "pending"}]}},
             ), \
             patch.object(spark_submit, "kube", side_effect=fake_kube):
            result = run_faulted_gold_job(cfg, poll_interval=2.0, monotonic=clock.monotonic, sleep=clock.sleep)

        self.assertEqual(result["replacement_worker_pod"], "spark-worker-new")
        self.assertEqual(result["recovery_seconds"], 2.0)
        self.assertEqual(result["worker_ready_seconds"], 4.0)
        self.assertEqual(clock.sleeps, [2.0, 2.0])
        self.assertEqual(state["post_success_pod_checks"], 2)

    def test_run_faulted_gold_job_times_out_waiting_for_replacement_worker_after_success(self):
        cfg = copy.deepcopy(CLUSTER)
        cfg["spark"]["job_timeout_seconds"] = 5
        clock = _DeterministicClock(100.0)
        gold_payload = _sample_trino_verified_gold_result()
        state = {"configmap": False, "polls": 0}
        job_names = []

        def fake_kube(*args, **kwargs):
            if args[:4] == ("get", "pods", "-l", WORKER_LABEL):
                if not state["configmap"] or state["polls"] <= 1:
                    return SimpleNamespace(returncode=0, stdout=json.dumps(_pod_payload(("spark-worker-old", "Running", True))))
                return SimpleNamespace(returncode=0, stdout=json.dumps(_pod_payload(("spark-worker-new", "Pending", False))))
            if args[:3] == ("create", "-f", "-"):
                manifest = json.loads(kwargs["input_text"])
                if manifest["kind"] == "Job":
                    job_names.append(manifest["metadata"]["name"])
                else:
                    state["configmap"] = True
                return SimpleNamespace(returncode=0, stdout="")
            if len(args) >= 3 and args[0] == "get" and args[1] == "job":
                if not state["configmap"]:
                    return SimpleNamespace(returncode=0, stdout=json.dumps({"metadata": {"uid": "uid-1"}}))
                state["polls"] += 1
                if state["polls"] == 1:
                    return SimpleNamespace(returncode=0, stdout=json.dumps({"status": {"active": 1}}))
                return SimpleNamespace(returncode=0, stdout=json.dumps({"status": {"succeeded": 1}}))
            if len(args) >= 2 and args[0] == "logs":
                if state["polls"] == 1:
                    return SimpleNamespace(returncode=0, stdout="INFO Granted executor ID 0\n")
                logs = "INFO Granted executor ID 0\nGOLD_RESULT=" + json.dumps(gold_payload) + "\n"
                return SimpleNamespace(returncode=0, stdout=logs)
            if args[:2] == ("delete", "pod"):
                return SimpleNamespace(returncode=0, stdout="")
            raise AssertionError(f"Unexpected kube call: {args}")

        with patch.object(spark_submit, "cluster_job", side_effect=lambda c, n, h=None, *, job="bronze": {"kind": "Job", "metadata": {"name": n}}), \
             patch.object(
                 spark_submit,
                 "cluster_configmap",
                 return_value={"kind": "ConfigMap", "metadata": {"ownerReferences": [{"uid": "pending"}]}},
             ), \
             patch.object(spark_submit, "kube", side_effect=fake_kube):
            with self.assertRaises(TimeoutError) as ctx:
                run_faulted_gold_job(cfg, poll_interval=2.0, monotonic=clock.monotonic, sleep=clock.sleep)

        self.assertIn(job_names[0], str(ctx.exception))
        self.assertIn("replacement worker pod", str(ctx.exception))
        self.assertEqual(clock.sleeps, [2.0, 2.0, 2.0])

    def test_run_faulted_gold_job_tracks_initial_workers_on_multi_worker_cluster(self):
        cfg = copy.deepcopy(CLUSTER)
        clock = _DeterministicClock(100.0)
        gold_payload = _sample_trino_verified_gold_result()
        state = {"configmap": False, "polls": 0}

        def fake_kube(*args, **kwargs):
            if args[:4] == ("get", "pods", "-l", WORKER_LABEL):
                if not state["configmap"]:
                    # Two workers running before fault injection.
                    payload = _pod_payload(
                        ("spark-worker-a", "Running", True),
                        ("spark-worker-b", "Running", True),
                    )
                elif state["polls"] == 2:
                    # Sibling spark-worker-b is still Ready, replacement spark-worker-c is not Ready yet.
                    payload = _pod_payload(
                        ("spark-worker-b", "Running", True),
                        ("spark-worker-c", "Running", False),
                    )
                else:
                    payload = _pod_payload(
                        ("spark-worker-b", "Running", True),
                        ("spark-worker-c", "Running", True),
                    )
                return SimpleNamespace(returncode=0, stdout=json.dumps(payload))
            if args[:3] == ("create", "-f", "-"):
                manifest = json.loads(kwargs["input_text"])
                if manifest["kind"] == "ConfigMap":
                    state["configmap"] = True
                return SimpleNamespace(returncode=0, stdout="")
            if len(args) >= 3 and args[0] == "get" and args[1] == "job":
                if not state["configmap"]:
                    return SimpleNamespace(returncode=0, stdout=json.dumps({"metadata": {"uid": "uid-1"}}))
                state["polls"] += 1
                if state["polls"] < 4:
                    return SimpleNamespace(returncode=0, stdout=json.dumps({"status": {"active": 1}}))
                return SimpleNamespace(returncode=0, stdout=json.dumps({"status": {"succeeded": 1}}))
            if len(args) >= 2 and args[0] == "logs":
                if state["polls"] == 1:
                    logs = "INFO Granted executor ID 0\n"
                elif state["polls"] < 4:
                    logs = "INFO Granted executor ID 0\nWARN TaskSetManager: ExecutorLost\n"
                else:
                    logs = (
                        "INFO Granted executor ID 0\n"
                        "WARN TaskSetManager: ExecutorLost\n"
                        "GOLD_RESULT=" + json.dumps(gold_payload) + "\n"
                    )
                return SimpleNamespace(returncode=0, stdout=logs)
            if args[:2] == ("delete", "pod"):
                return SimpleNamespace(returncode=0, stdout="")
            raise AssertionError(f"Unexpected kube call: {args}")

        with patch.object(spark_submit, "cluster_job", side_effect=lambda c, n, h=None, *, job="bronze": {"kind": "Job", "metadata": {"name": n}}), \
             patch.object(
                 spark_submit,
                 "cluster_configmap",
                 return_value={"kind": "ConfigMap", "metadata": {"ownerReferences": [{"uid": "pending"}]}},
             ), \
             patch.object(spark_submit, "kube", side_effect=fake_kube):
            result = run_faulted_gold_job(cfg, poll_interval=2.0, monotonic=clock.monotonic, sleep=clock.sleep)

        self.assertEqual(result["killed_worker_pod"], "spark-worker-a")
        self.assertEqual(result["replacement_worker_pod"], "spark-worker-c")
        self.assertEqual(result["worker_ready_seconds"], 4.0)

    def test_run_faulted_gold_job_ignores_pre_injection_fault_log_lines(self):
        cfg = copy.deepcopy(CLUSTER)
        clock = _DeterministicClock(100.0)
        gold_payload = _sample_trino_verified_gold_result()
        state = {"configmap": False, "polls": 0}

        pre_inject_logs = (
            "WARN TransportChannelHandler: Disassociated from stale peer 10.42.0.5:9999\n"
            "INFO StandaloneSchedulerBackend: Granted executor ID 0\n"
        )
        post_inject_fault_line = "WARN TaskSetManager: ExecutorLost (executor 0 exited)"

        def fake_kube(*args, **kwargs):
            if args[:4] == ("get", "pods", "-l", WORKER_LABEL):
                if not state["configmap"]:
                    return SimpleNamespace(returncode=0, stdout=json.dumps(_pod_payload(("spark-worker-old", "Running", True))))
                return SimpleNamespace(returncode=0, stdout=json.dumps(_pod_payload(("spark-worker-new", "Running", True))))
            if args[:3] == ("create", "-f", "-"):
                manifest = json.loads(kwargs["input_text"])
                if manifest["kind"] == "ConfigMap":
                    state["configmap"] = True
                return SimpleNamespace(returncode=0, stdout="")
            if len(args) >= 3 and args[0] == "get" and args[1] == "job":
                if not state["configmap"]:
                    return SimpleNamespace(returncode=0, stdout=json.dumps({"metadata": {"uid": "uid-1"}}))
                state["polls"] += 1
                if state["polls"] < 3:
                    return SimpleNamespace(returncode=0, stdout=json.dumps({"status": {"active": 1}}))
                return SimpleNamespace(returncode=0, stdout=json.dumps({"status": {"succeeded": 1}}))
            if len(args) >= 2 and args[0] == "logs":
                if state["polls"] == 1:
                    logs = pre_inject_logs
                elif state["polls"] == 2:
                    logs = pre_inject_logs + post_inject_fault_line + "\n"
                else:
                    logs = pre_inject_logs + post_inject_fault_line + "\nGOLD_RESULT=" + json.dumps(gold_payload) + "\n"
                return SimpleNamespace(returncode=0, stdout=logs)
            if args[:2] == ("delete", "pod"):
                return SimpleNamespace(returncode=0, stdout="")
            raise AssertionError(f"Unexpected kube call: {args}")

        with patch.object(spark_submit, "cluster_job", side_effect=lambda c, n, h=None, *, job="bronze": {"kind": "Job", "metadata": {"name": n}}), \
             patch.object(
                 spark_submit,
                 "cluster_configmap",
                 return_value={"kind": "ConfigMap", "metadata": {"ownerReferences": [{"uid": "pending"}]}},
             ), \
             patch.object(spark_submit, "kube", side_effect=fake_kube):
            result = run_faulted_gold_job(cfg, poll_interval=2.0, monotonic=clock.monotonic, sleep=clock.sleep)

        self.assertEqual(result["fault_detected_line"], post_inject_fault_line)
        self.assertEqual(result["detection_seconds"], 2.0)


def _strip_trino_counts(payload):
    stripped = copy.deepcopy(payload)
    stripped.pop("trino_row_count", None)
    stripped.pop("trino_event_count", None)
    for section in ("community_tables", "mandatory_tables"):
        for details in stripped.get(section, {}).values():
            details.pop("trino_row_count", None)
            details.pop("trino_event_count", None)
    return stripped


def _populate_trino_counts(result, *, row_delta=0):
    result["trino_row_count"] = result["total_metric_rows"] + row_delta
    result["trino_event_count"] = result["total_event_count"]
    for details in result.get("community_tables", {}).values():
        details["trino_row_count"] = details["row_count"]
    for details in result.get("mandatory_tables", {}).values():
        details["trino_row_count"] = details["row_count"]
        if "event_count" in details:
            details["trino_event_count"] = details["event_count"]
    return f"{result['trino_row_count']} gold rows / {result['trino_event_count']} events"


def _write_temp_cluster_config(directory, *, master=None):
    cfg = copy.deepcopy(CLUSTER)
    results_dir = Path(directory) / "results"
    cfg["inspection"]["experiments_path"] = str(results_dir / "experiments.csv")
    if master is not None:
        cfg["spark"]["master"] = master
    cfg_path = Path(directory) / "cluster.yml"
    cfg_path.write_text(json.dumps(cfg), encoding="utf-8")
    return cfg, cfg_path


class FaultEndToEndTests(unittest.TestCase):
    def test_run_fault_experiment_verifies_trino_idempotency_and_records_matching_run_id(self):
        with tempfile.TemporaryDirectory() as directory:
            cfg, cfg_path = _write_temp_cluster_config(directory)
            csv_path = Path(cfg["inspection"]["experiments_path"])
            evidence_path = evidence_path_for_config(cfg)

            faulted_counter = {"n": 0}
            rerun_counter = {"n": 0}
            verify_calls = []

            def fake_run_faulted(config, *, poll_interval=2.0):
                faulted_counter["n"] += 1
                idx = faulted_counter["n"]
                gold_result = _strip_trino_counts(_sample_trino_verified_gold_result())
                gold_result["driver_job"] = f"fault-gold-{idx}"
                return {
                    "driver_job": f"fault-gold-{idx}",
                    "gold_result": gold_result,
                    "killed_worker_pod": f"spark-worker-old-{idx}",
                    "replacement_worker_pod": f"spark-worker-new-{idx}",
                    "active_execution_line": "INFO Granted executor ID 0",
                    "fault_detected_line": "WARN ExecutorLost",
                    "detection_seconds": 1.5,
                    "worker_ready_seconds": 5.0,
                    "recovery_seconds": 9.25,
                    "total_wall_seconds": 14.0,
                    "driver_log_excerpt": "GOLD_RESULT=...",
                }

            def fake_cluster_submit(config, hour=None, *, job="bronze"):
                self.assertIsNone(hour)
                self.assertEqual(job, "gold")
                rerun_counter["n"] += 1
                gold_result = _strip_trino_counts(_sample_trino_verified_gold_result())
                gold_result["driver_job"] = f"gold-rerun-{rerun_counter['n']}"
                return gold_result

            def fake_verify_trino(config, result, job="bronze"):
                self.assertEqual(job, "gold")
                verify_calls.append(result["driver_job"])
                return _populate_trino_counts(result)

            with patch.object(fault_module, "run_faulted_gold_job", side_effect=fake_run_faulted), \
                 patch.object(spark_submit, "cluster_submit", side_effect=fake_cluster_submit), \
                 patch.object(spark_submit, "verify_trino", side_effect=fake_verify_trino):
                first_outcome = run_fault_experiment(cfg_path)
                second_outcome = run_fault_experiment(cfg_path)

            self.assertNotEqual(first_outcome["run_id"], second_outcome["run_id"])
            self.assertEqual(
                verify_calls,
                ["fault-gold-1", "gold-rerun-1", "fault-gold-2", "gold-rerun-2"],
            )

            self.assertTrue(evidence_path.exists())
            saved_evidence = json.loads(evidence_path.read_text(encoding="utf-8"))
            self.assertEqual(saved_evidence["status"], "success")
            self.assertIs(saved_evidence["idempotent"], True)
            self.assertEqual(saved_evidence["driver_job"], "fault-gold-2")
            self.assertEqual(saved_evidence["rerun_driver_job"], "gold-rerun-2")
            self.assertEqual(saved_evidence["killed_worker_pod"], "spark-worker-old-2")
            self.assertEqual(saved_evidence["replacement_worker_pod"], "spark-worker-new-2")

            rows = read_csv(csv_path, EXPERIMENT_COLUMNS)
            self.assertEqual(len(rows), 18)
            self.assertEqual({row["experiment_id"] for row in rows}, {"EXP-024"})

            second_run_rows = rows[9:]
            self.assertEqual(len(second_run_rows), 9)
            self.assertEqual({row["run_id"] for row in second_run_rows}, {saved_evidence["run_id"]})
            self.assertEqual({row["recorded_at"] for row in second_run_rows}, {saved_evidence["recorded_at"]})

    def test_run_fault_experiment_fails_before_submitting_on_bad_csv_header(self):
        with tempfile.TemporaryDirectory() as directory:
            cfg, cfg_path = _write_temp_cluster_config(directory)
            csv_path = Path(cfg["inspection"]["experiments_path"])
            csv_path.parent.mkdir(parents=True, exist_ok=True)
            csv_path.write_bytes(b"bad,header\n")

            with patch.object(
                fault_module,
                "run_faulted_gold_job",
                side_effect=AssertionError("should not submit faulted job"),
            ) as faulted_mock, \
                 patch.object(
                     spark_submit,
                     "cluster_submit",
                     side_effect=AssertionError("should not submit rerun job"),
                 ):
                with self.assertRaises(ValueError):
                    run_fault_experiment(cfg_path)

            faulted_mock.assert_not_called()
            self.assertEqual(csv_path.read_bytes(), b"bad,header\n")
            self.assertFalse(evidence_path_for_config(cfg).exists())

    def test_run_fault_experiment_does_not_write_csv_on_idempotency_mismatch(self):
        with tempfile.TemporaryDirectory() as directory:
            cfg, cfg_path = _write_temp_cluster_config(directory)
            csv_path = Path(cfg["inspection"]["experiments_path"])
            csv_path.parent.mkdir(parents=True, exist_ok=True)
            initial_bytes = (",".join(EXPERIMENT_COLUMNS) + "\n").encode("utf-8")
            csv_path.write_bytes(initial_bytes)

            def fake_run_faulted(config, *, poll_interval=2.0):
                gold_result = _strip_trino_counts(_sample_trino_verified_gold_result())
                gold_result["driver_job"] = "fault-gold-1"
                return {
                    "driver_job": "fault-gold-1",
                    "gold_result": gold_result,
                    "killed_worker_pod": "spark-worker-old",
                    "replacement_worker_pod": "spark-worker-new",
                    "active_execution_line": "INFO Granted executor ID 0",
                    "fault_detected_line": "WARN ExecutorLost",
                    "detection_seconds": 1.0,
                    "worker_ready_seconds": 2.0,
                    "recovery_seconds": 3.0,
                    "total_wall_seconds": 4.0,
                    "driver_log_excerpt": "GOLD_RESULT=...",
                }

            def fake_cluster_submit(config, hour=None, *, job="bronze"):
                gold_result = _strip_trino_counts(_sample_trino_verified_gold_result())
                gold_result["driver_job"] = "gold-rerun-1"
                return gold_result

            verify_calls = {"n": 0}

            def fake_verify_trino(config, result, job="bronze"):
                verify_calls["n"] += 1
                row_delta = 1 if verify_calls["n"] == 2 else 0
                return _populate_trino_counts(result, row_delta=row_delta)

            with patch.object(fault_module, "run_faulted_gold_job", side_effect=fake_run_faulted), \
                 patch.object(spark_submit, "cluster_submit", side_effect=fake_cluster_submit), \
                 patch.object(spark_submit, "verify_trino", side_effect=fake_verify_trino):
                with self.assertRaisesRegex(ValueError, "idempotency mismatch"):
                    run_fault_experiment(cfg_path)

            self.assertEqual(csv_path.read_bytes(), initial_bytes)
            self.assertFalse(evidence_path_for_config(cfg).exists())

    def test_run_fault_experiment_does_not_write_json_if_csv_recording_fails(self):
        with tempfile.TemporaryDirectory() as directory:
            cfg, cfg_path = _write_temp_cluster_config(directory)

            def fake_run_faulted(config, *, poll_interval=2.0):
                gold_result = _strip_trino_counts(_sample_trino_verified_gold_result())
                gold_result["driver_job"] = "fault-gold-1"
                return {
                    "driver_job": "fault-gold-1",
                    "gold_result": gold_result,
                    "killed_worker_pod": "spark-worker-old",
                    "replacement_worker_pod": "spark-worker-new",
                    "active_execution_line": "INFO Granted executor ID 0",
                    "fault_detected_line": "WARN ExecutorLost",
                    "detection_seconds": 1.0,
                    "worker_ready_seconds": 2.0,
                    "recovery_seconds": 3.0,
                    "total_wall_seconds": 4.0,
                    "driver_log_excerpt": "GOLD_RESULT=...",
                }

            def fake_cluster_submit(config, hour=None, *, job="bronze"):
                gold_result = _strip_trino_counts(_sample_trino_verified_gold_result())
                gold_result["driver_job"] = "gold-rerun-1"
                return gold_result

            with patch.object(fault_module, "run_faulted_gold_job", side_effect=fake_run_faulted), \
                 patch.object(spark_submit, "cluster_submit", side_effect=fake_cluster_submit), \
                 patch.object(spark_submit, "verify_trino", side_effect=lambda c, r, job="bronze": _populate_trino_counts(r)), \
                 patch.object(fault_module.experiments, "record_measurements", side_effect=OSError("disk full")):
                with self.assertRaisesRegex(OSError, "disk full"):
                    run_fault_experiment(cfg_path)

            self.assertFalse(evidence_path_for_config(cfg).exists())

    def test_main_cli_returns_zero_on_success_and_nonzero_on_error(self):
        with tempfile.TemporaryDirectory() as directory:
            _, local_cfg_path = _write_temp_cluster_config(directory, master="local[*]")
            stdout_err = io.StringIO()
            stderr_err = io.StringIO()
            with redirect_stdout(stdout_err), redirect_stderr(stderr_err):
                err_code = main(["--config", str(local_cfg_path)])

            self.assertEqual(err_code, 1)
            self.assertEqual(stdout_err.getvalue(), "")
            self.assertIn("make fault:", stderr_err.getvalue())
            self.assertIn("spark://", stderr_err.getvalue())

            cluster_cfg, cluster_cfg_path = _write_temp_cluster_config(directory)
            fake_outcome = {
                "experiment_id": "EXP-024",
                "run_id": "cli-run-999",
                "recorded_at": "2026-12-08T10:30:00Z",
                "config": cluster_cfg_path.as_posix(),
                "experiments_path": cluster_cfg["inspection"]["experiments_path"],
                "evidence_path": str(evidence_path_for_config(cluster_cfg)),
                "rows_written": 9,
                "recovery_seconds": 12.34,
                "summary": "worker recovery=12.34s",
            }
            stdout_ok = io.StringIO()
            stderr_ok = io.StringIO()
            with patch.object(fault_module, "run_fault_experiment", return_value=fake_outcome) as run_mock:
                with redirect_stdout(stdout_ok), redirect_stderr(stderr_ok):
                    ok_code = main(["--config", str(cluster_cfg_path)])

            self.assertEqual(ok_code, 0)
            self.assertEqual(stderr_ok.getvalue(), "")
            run_mock.assert_called_once_with(cluster_cfg_path)
            summary = stdout_ok.getvalue()
            self.assertIn("cli-run-999", summary)
            self.assertIn("12.34", summary)
            self.assertIn(cluster_cfg["inspection"]["experiments_path"], summary)


if __name__ == "__main__":
    unittest.main()
