import base64
import json
import unittest
from datetime import datetime, timedelta, timezone
from subprocess import CompletedProcess
from unittest.mock import patch

from gh_ecosystem import aws_refresh
from gh_ecosystem.aws_credentials import profile_environment, require_profile_ready
from gh_ecosystem.deployment import resolve_target
from gh_ecosystem.spark_runtime import spark_settings
from test_aws_bootstrap import config as bootstrap_config


def config():
    settings = bootstrap_config()
    settings["infra"].update(account_id="123456789012", instance_id="i-0123456789abcdef0",
                             bucket_name="fixture-bucket")
    settings["bootstrap"].update(operator_role_arn="arn:aws:iam::123456789012:role/owner",
                                  refresh_host_role_arn="arn:aws:iam::123456789012:role/pipeline-host")
    settings["deployment"].update(credential_mode="rotating-profile", kubeconfig="/root/gh-kubeconfig.yaml")
    return settings


class AwsRefreshTests(unittest.TestCase):
    def test_policy_limits_the_host_to_the_four_existing_workload_roles(self):
        policy = aws_refresh.iam_documents(config())
        statement, = policy["host_policy"]["Statement"]
        self.assertEqual(statement["Action"], "sts:AssumeRole")
        self.assertEqual(
            set(statement["Resource"]),
            {f"arn:aws:iam::123456789012:role/gh-ecosystem-{name}"
             for name in ("ingest", "main-writer", "demo-writer", "trino-base")},
        )
        for document in policy["workload_trust"].values():
            principals = document["Statement"][0]["Principal"]["AWS"]
            self.assertIn("arn:aws:iam::123456789012:role/pipeline-host", principals)
            self.assertIn("arn:aws:iam::123456789012:role/owner", principals)

    def test_session_is_projected_with_an_expiring_process_in_the_demo_namespace(self):
        expiration = (datetime.now(timezone.utc) + timedelta(hours=1)).isoformat()
        session = aws_refresh.session_document({"Credentials": {
            "AccessKeyId": "fake-id", "SecretAccessKey": "fake-secret", "SessionToken": "fake-token",
            "Expiration": expiration,
        }})
        secret = aws_refresh.credential_secret("demo", session)
        self.assertEqual(secret["metadata"]["namespace"], "gh-demo")
        self.assertEqual(json.loads(base64.b64decode(secret["data"]["session.json"])), session)
        self.assertIn(b"/bin/cat /run/gh-aws/session.json", base64.b64decode(secret["data"]["config"]))
        self.assertEqual(secret["metadata"]["annotations"]["gh-ecosystem/expires-at"], expiration)

    def test_unreviewed_host_identity_cannot_assume_roles_or_publish_secrets(self):
        with patch.object(aws_refresh, "require_host"), patch.object(
                aws_refresh, "checked", return_value='{"Arn":"arn:aws:sts::123456789012:assumed-role/other/test"}',
        ) as execute:
            with self.assertRaisesRegex(ValueError, "pinned EC2"):
                aws_refresh.refresh(config())
        execute.assert_called_once()

    def test_rotating_provider_uses_profile_in_both_spark_s3_clients(self):
        settings = config()
        environment = profile_environment()
        environment.update({settings["iceberg"][key]: "fixture" for key in ("jdbc_user_env", "jdbc_password_env")})
        options = spark_settings(settings, environment)
        self.assertEqual(options["spark.hadoop.fs.s3a.aws.credentials.provider"],
                         "com.amazonaws.auth.profile.ProfileCredentialsProvider")
        self.assertEqual(options["spark.sql.catalog.gh_ecosystem.client.credentials-provider"],
                         "software.amazon.awssdk.auth.credentials.ProfileCredentialsProvider")
        environment["AWS_SESSION_TOKEN"] = "fixture"
        with self.assertRaisesRegex(ValueError, "shadow"):
            spark_settings(settings, environment)

    def test_profile_readiness_refuses_expired_sessions_without_reading_secret_values(self):
        target = resolve_target(config())
        with patch("subprocess.run", return_value=CompletedProcess([], 0, "2000-01-01T00:00:00Z\nready", "")):
            with self.assertRaisesRegex(ValueError, "insufficient lifetime"):
                require_profile_ready(target, "main")
