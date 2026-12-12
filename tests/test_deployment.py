import io
import unittest
from contextlib import redirect_stdout
from types import SimpleNamespace
from unittest.mock import patch

from gh_ecosystem import deployment, fault, pipeline, platform, serving, spark_submit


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

    def test_fault_refuses_aws_before_listing_or_deleting_pods(self):
        with patch.object(fault, "load_config", return_value=config()), \
                patch.object(spark_submit, "kube") as command:
            with self.assertRaisesRegex(ValueError, "context-scoped"):
                fault.run_fault_experiment("fixture.yml")
        command.assert_not_called()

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
