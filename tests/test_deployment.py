import io
import json
import unittest
from contextlib import nullcontext, redirect_stdout
from types import SimpleNamespace
from unittest.mock import patch

from gh_ecosystem import dashboard_access, deployment, fault, pipeline, platform, serving, spark_submit


def config(**overrides):
    return {"deployment": {
        "mode": "aws", "cluster_name": "gh-aws", "kube_context": "k3d-gh-aws",
        "namespace": "gh-demo", "trino_namespace": "gh", "trino_service": "trino",
        "trino_catalog": "iceberg_demo", **overrides,
    }}


class DeploymentTests(unittest.TestCase):
    def test_local_defaults_and_existing_commands_unchanged(self):
        self.assertEqual(deployment.resolve_target({}).kubectl("get", "pods"),
                         ["kubectl", "-n", "gh", "get", "pods"])

    def test_missing_or_mismatched_context_is_rejected_before_mutation(self):
        with self.assertRaisesRegex(ValueError, "kube_context"):
            deployment.resolve_target(config(kube_context=""))
        with patch.object(deployment.subprocess, "run",
                          return_value=SimpleNamespace(returncode=0, stdout="other\n")), \
                patch.object(spark_submit, "kube") as mutate:
            with self.assertRaisesRegex(ValueError, "context"):
                spark_submit.cluster_submit(config())
        mutate.assert_not_called()

    def test_demo_context_routes_spark_and_trino_separately(self):
        target = deployment.resolve_target(config())
        self.assertEqual(target.kubectl("get", "pods"),
                         ["kubectl", "--context", "k3d-gh-aws", "-n", "gh-demo", "get", "pods"])
        self.assertEqual(spark_submit._trino_table_name(config(), "main.gold.events"),
                         '"iceberg_demo"."gold"."events"')
        with patch.object(serving, "run", return_value="1") as run:
            serving.trino("SELECT 1", target=target)
        self.assertEqual(run.call_args.args[0][:8],
                         ["kubectl", "--context", "k3d-gh-aws", "-n", "gh", "exec", "-i", "deploy/superset"])

    def test_aws_infrastructure_plan_preserves_local_storage_templates(self):
        settings = config(mounts={"state": "/mnt/state", "scratch": "/mnt/scratch"})
        plan = platform.infrastructure_plan(settings)
        self.assertEqual(plan["k3d"]["metadata"]["name"], "gh-aws")
        self.assertEqual([m["volume"] for m in plan["k3d"]["volumes"]],
                         ["/mnt/state:/srv/gh/state", "/mnt/scratch:/srv/gh/scratch"])
        self.assertEqual(plan["storage_class"]["reclaimPolicy"], "Retain")
        self.assertIsNone(plan["image_pins"])
        image_pins = {name: name + "@sha256:" + "a" * 64 for name in ("spark", "superset", "k3s")}
        settings["deployment"]["image_pins"] = image_pins
        self.assertEqual(platform.infrastructure_plan(settings)["k3d"]["image"], image_pins["k3s"])
        image_pins["k3s"] = "k3s:latest"
        with self.assertRaisesRegex(ValueError, "image digests"):
            platform.infrastructure_plan(settings)
        with self.assertRaisesRegex(ValueError, "overlapping"):
            platform.infrastructure_plan(config(mounts={"state": "/mnt/state", "scratch": "/mnt/state/scratch"}))

    def test_render_does_not_require_an_existing_kubernetes_context(self):
        settings = config(mounts={"state": "/mnt/state", "scratch": "/mnt/scratch"})
        with patch.object(platform, "load_config", side_effect=[settings, {}, {}]), \
                patch.object(deployment.subprocess, "run") as command, redirect_stdout(io.StringIO()):
            self.assertEqual(platform.up("fixture.yml", "2024-01-01-0", render=True), 0)
        command.assert_not_called()

    def test_aws_cannot_select_the_local_cluster(self):
        with self.assertRaisesRegex(ValueError, "reserved local"):
            deployment.resolve_target(config(cluster_name="gh", kube_context="k3d-gh"))

    def test_local_platform_pins_kubernetes_context(self):
        with patch.object(platform, "run") as command:
            platform.kubectl("apply", "-f", "fixture.yaml")
        self.assertEqual(command.call_args.args[0],
                         ["kubectl", "--context", "k3d-gh", "-n", "gh", "apply", "-f", "fixture.yaml"])

    def test_platform_aws_up_rejects_wrong_context_before_local_bootstrap(self):
        with patch.object(platform, "load_config", return_value=config()), \
                patch.object(platform, "run") as mutate, \
                patch.object(deployment.subprocess, "run",
                             return_value=SimpleNamespace(returncode=0, stdout="other")):
            with self.assertRaisesRegex(ValueError, "context"):
                platform.up("fixture.yml", "2024-01-01-0")
        mutate.assert_not_called()

    def test_aws_trino_never_uses_the_local_http_fallback(self):
        with patch.object(deployment.subprocess, "run",
                          return_value=SimpleNamespace(returncode=0, stdout="k3d-gh-aws")), \
                patch.object(spark_submit.shutil, "which", return_value=None), \
                patch.object(spark_submit.urllib.request, "urlopen") as request:
            with self.assertRaisesRegex(ValueError, "Trino deployment"):
                spark_submit.trino_query(config(), "SELECT 1")
        request.assert_not_called()

    def test_fault_refuses_aws_main_before_listing_or_deleting_pods(self):
        main = config(warehouse_scope="main", namespace="gh", trino_catalog="iceberg")
        with patch.object(fault, "load_config", return_value=main), \
                patch.object(spark_submit, "kube") as command, \
                patch("gh_ecosystem.worker_fault._kube") as scoped_command:
            with self.assertRaisesRegex(ValueError, "Demo requires AWS demo scope"):
                fault.run_fault_experiment("fixture.yml")
        command.assert_not_called()
        scoped_command.assert_not_called()

    def test_trino_service_and_deployment_can_have_distinct_names(self):
        settings = config(trino_service="sql", trino_deployment="coordinator")
        with patch.object(deployment.subprocess, "run",
                          return_value=SimpleNamespace(returncode=0, stdout="k3d-gh-aws")), \
                patch.object(spark_submit.shutil, "which", return_value="kubectl"), \
                patch.object(spark_submit, "kube", return_value=SimpleNamespace(returncode=0, stdout="1")) as command:
            self.assertEqual(spark_submit.trino_query(settings, "SELECT 1"), [["1"]])
        self.assertEqual(command.call_args_list[0].args, ("get", "deploy/coordinator"))
        self.assertTrue(command.call_args_list[0].kwargs["serving"])

    def test_pipeline_rejects_wrong_context_before_resource_command(self):
        settings = config()
        settings["spark"] = {"job_timeout_seconds": 15}
        with patch.object(deployment.subprocess, "run",
                          return_value=SimpleNamespace(returncode=0, stdout="other\n")) as run:
            with self.assertRaisesRegex(ValueError, "context"):
                pipeline.kubectl(settings, "exec", "deploy/minio")
        self.assertEqual(run.call_count, 1)
        self.assertEqual(run.call_args.args[0], ["kubectl", "config", "current-context"])


class WorkerProfileTests(unittest.TestCase):
    def profile(self, name="P", count=None):
        settings = platform.load_config(platform.ROOT / "config/aws-profiles.example.yml")
        return deployment.resolve_profile(settings, name, count)

    def test_profiles_fit_16_cpu_64_gib(self):
        self.assertEqual(self.profile().workers, 2)
        self.assertEqual(self.profile().remaining(16, 64), (2, 6))
        self.assertEqual([self.profile("A", n).cores for n in (1, 2, 4)], [2, 2, 2])
        self.assertEqual([self.profile("B", n).cores * n for n in (1, 2, 4)], [8, 8, 8])
        self.assertEqual([self.profile("B", n).heap_gib * n for n in (1, 2, 4)], [32, 32, 32])

    def test_pipeline_profile_rejects_four_workers(self):
        with self.assertRaisesRegex(ValueError, "worker count"):
            self.profile("P", 4)

    def test_worker_admission_rejects_undersized_host(self):
        with self.assertRaisesRegex(ValueError, "host budget"):
            self.profile().remaining(8, 32)

    def test_profile_refuses_pending_driver_and_peer_worker_pool(self):
        target = deployment.resolve_target(config())
        for jobs, pods in (
            ([{"metadata": {"labels": {"app": "gh-spark-driver"}}, "status": {}}], []),
            ([], [{"metadata": {"namespace": "gh-other"}, "status": {"phase": "Pending"}}]),
        ):
            with self.subTest(jobs=jobs), self.assertRaisesRegex(platform.CheckError, "active|pool"):
                platform.check_profile_switch(target, jobs, pods)

    def test_profile_render_with_small_advertised_heap_rejects_driver(self):
        settings = platform.load_config(platform.ROOT / "config/aws.example.yml")
        _, profile, worker = platform.worker_profile_plan(settings)
        spark = {"spark": {**settings["spark"], **profile.spark_settings()}}
        worker["metadata"]["generation"] = 1
        worker["status"] = {"replicas": 2, "observedGeneration": 1, "updatedReplicas": 2, "readyReplicas": 2}
        spark_submit.validate_worker_deployment(spark, worker)
        worker["spec"]["template"]["spec"]["containers"][0]["args"][-1] = "768m"
        with self.assertRaisesRegex(ValueError, "advertised heap"):
            spark_submit.validate_worker_deployment(spark, worker)

    def test_rendered_worker_uses_the_selected_scope_secret(self):
        settings = platform.load_config(platform.ROOT / "config/aws.example.yml")
        for scope, namespace in (("main", "gh"), ("demo", "gh-demo")):
            with self.subTest(scope=scope):
                settings["deployment"].update(warehouse_scope=scope, namespace=namespace)
                _, _, worker = platform.worker_profile_plan(settings)
                entries = {var["name"]: var for var in worker["spec"]["template"]["spec"]["containers"][0]["env"]}
                self.assertEqual(entries["AWS_SESSION_TOKEN"]["valueFrom"]["secretKeyRef"],
                                 {"name": f"gh-{scope}-s3-writer", "key": "AWS_SESSION_TOKEN"})
                self.assertEqual(entries["AWS_EC2_METADATA_DISABLED"]["value"], "true")

    def test_worker_admission_rejects_other_warehouse_credentials(self):
        settings = platform.load_config(platform.ROOT / "config/aws.example.yml")
        _, profile, worker = platform.worker_profile_plan(settings)
        settings["spark"].update(profile.spark_settings())
        worker["metadata"]["generation"] = 1
        worker["status"] = {"replicas": 2, "observedGeneration": 1, "updatedReplicas": 2, "readyReplicas": 2}
        spark_submit.validate_worker_deployment(settings, worker)
        environment = worker["spec"]["template"]["spec"]["containers"][0]["env"]
        token = next(var for var in environment if var["name"] == "AWS_SESSION_TOKEN")
        token["valueFrom"]["secretKeyRef"]["name"] = "gh-demo-s3-writer"
        with self.assertRaisesRegex(ValueError, "credentials do not match"):
            spark_submit.validate_worker_deployment(settings, worker)

    def test_worker_admission_rejects_credentials_rotated_since_rollout(self):
        settings = platform.load_config(platform.ROOT / "config/aws.example.yml")
        _, profile, worker = platform.worker_profile_plan(settings)
        settings["spark"].update(profile.spark_settings())
        worker["metadata"]["generation"] = 1
        worker["status"] = {"replicas": 2, "observedGeneration": 1, "updatedReplicas": 2, "readyReplicas": 2}
        annotations = worker["spec"]["template"]["metadata"]["annotations"]
        annotations["gh-ecosystem/s3-secret-version"] = "123"
        spark_submit.validate_worker_deployment(settings, worker, secret_version="123")
        with self.assertRaisesRegex(ValueError, "roll out"):
            spark_submit.validate_worker_deployment(settings, worker, secret_version="124")
        target = deployment.resolve_target(settings)
        with patch.object(spark_submit, "require_aws_catalog_credentials", return_value="124"), \
                patch.object(spark_submit, "kube", return_value=SimpleNamespace(stdout=json.dumps(worker))) as kube:
            with self.assertRaisesRegex(ValueError, "roll out"):
                spark_submit._run_cluster_job(settings, target, None, "bronze")
        kube.assert_called_once_with("get", "deployment/spark-worker", "-o", "json", target=target, capture=True)

    def test_local_apply_is_rejected_before_contacting_cluster(self):
        from contextlib import ExitStack
        settings = platform.load_config(platform.ROOT / "config/aws.example.yml")
        settings["deployment"]["image_pins"] = {
            name: name + "@sha256:" + "a" * 64 for name in ("spark", "superset", "k3s")
        }
        settings["deployment"]["ami_id"] = "ami-" + "a" * 17
        with ExitStack() as stack:
            stack.enter_context(patch.object(platform, "worker_profile_plan",
                                             return_value=(deployment.resolve_target(config()), self.profile(), {})))
            stack.enter_context(patch.object(platform, "load_config", return_value=settings))
            stack.enter_context(patch.object(platform, "infrastructure_plan", return_value=settings["deployment"]))
            stack.enter_context(patch.object(platform.sys, "platform", "win32"))
            command = stack.enter_context(patch.object(platform, "run"))
            with self.assertRaisesRegex(platform.CheckError, "only be applied"):
                platform.switch_profile("fixture.yml", apply=True)
        command.assert_not_called()

    def test_tcp_ready_without_spark_master_registration_fails_validation(self):
        profile = self.profile()
        workers = [{"state": "ALIVE", "cores": 4, "memory": 16384}]
        self.assertFalse(platform.registered_worker_profile(workers, profile))
        self.assertTrue(platform.registered_worker_profile(workers * 2, profile))

    def test_switch_does_not_apply_while_old_workers_are_terminating(self):
        settings = platform.load_config(platform.ROOT / "config/aws.example.yml")
        target, profile, worker = platform.worker_profile_plan(settings)
        responses = [
            {"items": []},
            {"items": [{"metadata": {"namespace": target.namespace, "deletionTimestamp": "now"},
                        "status": {"phase": "Running"}}]},
            {"items": []},
            {"activeapps": [], "workers": []},
            {"items": [{"metadata": {"labels": {"gh-ecosystem-profile": "managed"}},
                        "spec": {"replicas": 0}}]},
        ]
        with patch.object(platform, "load_config", return_value=settings), \
                patch.object(platform, "worker_profile_plan", return_value=(target, profile, worker)), \
                patch.object(platform, "infrastructure_plan", return_value={"image_pins": True, "ami_id": True}), \
                patch.object(platform, "_aws_host_capacity", return_value=(16, 64)), \
                patch.object(deployment.DeploymentTarget, "require_active_context"), \
                patch.object(platform, "profile_admission_lock", return_value=nullcontext()), \
                patch.object(platform, "run", side_effect=[SimpleNamespace(stdout=json.dumps(body))
                                                           for body in responses]) as command:
            with self.assertRaisesRegex(platform.CheckError, "Drain all old"):
                platform.switch_profile("fixture.yml", apply=True)
        self.assertTrue(all("apply" not in entry.args[0] for entry in command.call_args_list))


class DashboardBootRecoveryTests(unittest.TestCase):
    def test_recover_host_waits_past_connection_refused_and_restarts_tls_mismatch_node(self):
        target = deployment.resolve_target(config(namespace="gh", trino_catalog="iceberg"))
        responses = [
            SimpleNamespace(returncode=0, stdout="k3d-gh-aws-server-0 k3d-gh-aws-agent-0", stderr=""),
            SimpleNamespace(returncode=1, stdout="", stderr="dial tcp 172.18.0.3:10250: connect: connection refused"),
            SimpleNamespace(returncode=1, stdout="", stderr="x509: certificate is valid for 172.18.0.5, not 172.18.0.3"),
            SimpleNamespace(returncode=0, stdout="", stderr=""),  # docker restart k3d-gh-aws-server-0
            SimpleNamespace(returncode=0, stdout="ok", stderr=""),  # agent-0 healthy
            SimpleNamespace(returncode=0, stdout="k3d-gh-aws-server-0 k3d-gh-aws-agent-0", stderr=""),
            SimpleNamespace(returncode=0, stdout="", stderr=""),  # rollout postgres
            SimpleNamespace(returncode=0, stdout="", stderr=""),  # rollout superset
            SimpleNamespace(returncode=0, stdout="ok", stderr=""),  # re-verify server-0
        ]
        with patch("gh_ecosystem.aws_bootstrap.require_ec2"), \
                patch.object(dashboard_access.os, "geteuid", return_value=0, create=True), \
                patch.object(dashboard_access.shutil, "which", side_effect=["kubectl", "docker"]), \
                patch.object(dashboard_access.time, "sleep"), \
                patch.object(deployment.DeploymentTarget, "require_active_context"), \
                patch.object(dashboard_access.subprocess, "run", side_effect=responses) as run, \
                patch.object(dashboard_access, "start_host_forward") as start_fwd, \
                patch.object(dashboard_access, "_wait_for_superset_http") as wait_http, \
                redirect_stdout(io.StringIO()):
            restarted = dashboard_access.recover_host(target)
        self.assertEqual(restarted, ["k3d-gh-aws-server-0"])
        self.assertEqual(run.call_args_list[3].args[0], ["docker", "restart", "k3d-gh-aws-server-0"])
        start_fwd.assert_called_once_with(target)
        wait_http.assert_called_once_with(dashboard_access.SUPERSET_PORT, timeout_seconds=60)

    def test_render_boot_recovery_unit_uses_make_entrypoint_and_docker_ordering(self):
        unit = dashboard_access.render_boot_recovery_unit(
            "/etc/gh/runtime-long-run.yml",
            repo_dir="/opt/gh-ecosystem",
            kubeconfig="/root/gh-kubeconfig.yaml",
        )
        self.assertIn("After=docker.service network-online.target", unit)
        self.assertIn("Environment=KUBECONFIG=/root/gh-kubeconfig.yaml", unit)
        self.assertIn("WorkingDirectory=/opt/gh-ecosystem", unit)
        self.assertIn("ExecStart=/usr/bin/make dashboard-recover CONFIG=/etc/gh/runtime-long-run.yml", unit)
