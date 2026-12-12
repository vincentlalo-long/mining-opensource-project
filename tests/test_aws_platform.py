import io
import json
import os
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest.mock import patch

from gh_ecosystem import aws_platform
from gh_ecosystem.ingest import load_config


ROOT = Path(__file__).resolve().parents[1]
ACCOUNT = "123456789012"
INSTANCE = "i-0123456789abcdef0"
ARN = f"arn:aws:iam::{ACCOUNT}:user/operator"

FAKE_CLI = r'''
import json
import os
import sys

args = sys.argv[1:]
log = os.environ.get("FAKE_AWS_LOG")
if log:
    with open(log, "a", encoding="utf-8") as handle:
        handle.write(json.dumps(args) + "\n")


def value(name, default=None):
    return os.environ.get(name, default)


def fail(message, code=255):
    print(message, file=sys.stderr)
    raise SystemExit(code)


def emit(payload):
    print(json.dumps(payload))
    raise SystemExit(0)


command = " ".join(args[:2])
if command == "sts get-caller-identity":
    emit({"Account": value("FAKE_AWS_ACCOUNT", "123456789012"),
          "Arn": value("FAKE_AWS_ARN", "arn:aws:iam::123456789012:user/operator"),
          "UserId": "AIDAFIXTURE"})
if command == "configure get":
    region = value("FAKE_AWS_REGION", "ap-southeast-1")
    if region == "unset":
        raise SystemExit(1)
    print(region)
    raise SystemExit(0)
if command == "cloudformation describe-stacks":
    if value("FAKE_AWS_STACK", "1") != "1":
        fail("An error occurred (ValidationError) when calling the DescribeStacks operation: "
             "Stack with id gh-ecosystem does not exist")
    emit({"Stacks": [{"StackName": value("FAKE_AWS_STACK_NAME", "gh-ecosystem"),
                      "StackStatus": value("FAKE_AWS_STACK_STATUS", "CREATE_COMPLETE"),
                      "Tags": json.loads(value("FAKE_AWS_STACK_TAGS",
                                              '[{"Key": "gh-ecosystem-role", "Value": "pipeline"}]')),
                      "Outputs": [{"OutputKey": "InstanceId",
                                   "OutputValue": value("FAKE_AWS_INSTANCE", "i-0123456789abcdef0")}]}]})
if command == "cloudformation create-change-set":
    emit({"Id": "cs-fixture", "StackId": "stack-fixture"})
if command == "cloudformation validate-template":
    emit({"Description": "fixture", "Parameters": []})
if command == "cloudformation describe-change-set":
    emit({"ChangeSetName": value("FAKE_AWS_CHANGE_SET", "gh-ecosystem-review"),
          "StackId": "stack-fixture",
          "Status": value("FAKE_AWS_CHANGE_STATUS", "CREATE_COMPLETE"),
          "Changes": json.loads(value("FAKE_AWS_CHANGES", "[]"))})
if command == "cloudformation execute-change-set":
    emit({"ExecutionStatus": "EXECUTE_IN_PROGRESS"})
if command == "ec2 describe-instances":
    emit({"Reservations": [{"Instances": json.loads(value("FAKE_AWS_INSTANCES", "[]"))}]})
if command in ("ec2 start-instances", "ec2 stop-instances"):
    emit({})
if command == "cloudformation describe-stack-resources":
    emit({"StackResources": json.loads(value("FAKE_AWS_RESOURCES", "[]"))})
if command == "cloudformation delete-stack":
    emit({})
fail("unexpected fake AWS command: " + " ".join(args))
'''


def instance(state="stopped", instance_id=INSTANCE, role="pipeline", stack="gh-ecosystem"):
    return {
        "InstanceId": instance_id,
        "State": {"Name": state},
        "Tags": [
            {"Key": "gh-ecosystem-role", "Value": role},
            {"Key": "aws:cloudformation:stack-name", "Value": stack},
        ],
    }


class AwsPlatformTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        root = Path(self.directory.name)
        self.log = root / "aws-calls.jsonl"
        script = root / "aws.py"
        script.write_text(FAKE_CLI, encoding="utf-8")
        self.environment = patch.dict(os.environ, {
            "GH_AWS_CLI": str(script),
            "GH_AWS_ALLOW_FAKE_CLI": "1",
            "FAKE_AWS_LOG": str(self.log),
            "FAKE_AWS_ACCOUNT": ACCOUNT,
            "FAKE_AWS_ARN": ARN,
            "FAKE_AWS_INSTANCE": INSTANCE,
        })
        self.environment.start()
        self.addCleanup(self.environment.stop)

    def settings(self, **overrides):
        config = load_config(ROOT / "config/aws.example.yml")
        config["infra"] = {
            "account_id": ACCOUNT,
            "region": "ap-southeast-1",
            "stack_name": "gh-ecosystem",
            "instance_type": "m7i.4xlarge",
            "operator_arn": ARN,
            "instance_id": None,
            "bucket_name": None,
            "budget_email": "ops@example.com",
            "admin_cidr": None,
            "budget_usd": 100,
            "warning_usd": 75,
        }
        config["infra"].update(overrides)
        config["deployment"]["ami_id"] = "ami-" + "a" * 17
        return config

    def calls(self):
        if not self.log.exists():
            return []
        return [json.loads(line) for line in self.log.read_text(encoding="utf-8").splitlines()]

    def commands(self):
        return [" ".join(call[:2]) for call in self.calls()]

    def test_template_declares_exactly_one_instance(self):
        text = aws_platform.validate_template()
        self.assertEqual(text.count("Type: AWS::EC2::Instance"), 1)
        for forbidden in ("AWS::EMR::", "AWS::EKS::", "AWS::EC2::NatGateway",
                          "AWS::ElasticLoadBalancing", "AWS::RDS::"):
            self.assertNotIn(forbidden, text)
        for size in ("VolumeSize: 40", "Size: 20", "Size: 240"):
            self.assertIn(size, text)
        self.assertIn("Default: 100", text)
        self.assertIn("Default: 75", text)
        self.assertIn("VpcEndpointType: Gateway", text)
        self.assertIn("AmazonSSMManagedInstanceCore", text)
        self.assertIn("TagKeyValue", text)
        self.assertIn("chmod 0750", text)
        self.assertIn("HasKeyName", text)
        self.assertEqual(set(aws_platform._retained_resource_ids()),
                         {"PipelineBucket", "StateVolume"})
        parameters = text.split("Resources:", 1)[0]
        self.assertNotRegex(parameters, r"Default:\s*[!{]")

    def test_example_config_is_unpinned_until_an_operator_sets_the_account(self):
        with self.assertRaisesRegex(ValueError, "account_id"):
            aws_platform.settings_from(load_config(ROOT / "config/aws.example.yml"))

    def test_settings_reject_region_size_and_budget_changes(self):
        for overrides, message in (
            ({"region": "us-east-1"}, "region"),
            ({"instance_type": "m5.large"}, "instance_type"),
            ({"budget_usd": 250}, "budget"),
            ({"account_id": "1234"}, "account_id"),
            ({"operator_arn": "operator"}, "operator_arn"),
            ({"budget_email": None}, "budget_email"),
            ({"budget_email": "not-an-address"}, "budget_email"),
        ):
            with self.subTest(overrides=overrides), self.assertRaisesRegex(ValueError, message):
                aws_platform.settings_from(self.settings(**overrides))
        local = self.settings()
        local["deployment"]["mode"] = "local"
        with self.assertRaisesRegex(ValueError, "mode=aws"):
            aws_platform.settings_from(local)

    def test_default_bucket_name_is_scoped_to_the_account_and_region(self):
        settings = aws_platform.settings_from(self.settings())
        self.assertEqual(settings["bucket_name"], f"gh-ecosystem-{ACCOUNT}-ap-southeast-1")
        with self.assertRaisesRegex(ValueError, "bucket_name"):
            aws_platform.settings_from(self.settings(bucket_name="Not A Bucket"))

    def test_preflight_rejects_a_different_account_or_identity(self):
        os.environ["FAKE_AWS_ACCOUNT"] = "999999999999"
        with self.assertRaisesRegex(aws_platform.AwsPlatformError, "pinned account"):
            aws_platform.preflight(aws_platform.settings_from(self.settings()))
        self.assertEqual(self.commands(), ["sts get-caller-identity"])

        os.environ["FAKE_AWS_ACCOUNT"] = ACCOUNT
        os.environ["FAKE_AWS_ARN"] = f"arn:aws:iam::{ACCOUNT}:user/someone-else"
        with self.assertRaisesRegex(aws_platform.AwsPlatformError, "pinned operator ARN"):
            aws_platform.preflight(aws_platform.settings_from(self.settings()))

    def test_preflight_rejects_a_mismatched_cli_region(self):
        os.environ["FAKE_AWS_REGION"] = "us-east-1"
        with self.assertRaisesRegex(aws_platform.AwsPlatformError, "region"):
            aws_platform.preflight(aws_platform.settings_from(self.settings()))

    def test_mutations_reject_a_mismatched_cli_region_before_reading_resources(self):
        os.environ["FAKE_AWS_REGION"] = "us-east-1"
        with self.assertRaisesRegex(aws_platform.AwsPlatformError, "region"):
            aws_platform.stop(self.settings())
        self.assertNotIn("ec2 describe-instances", self.commands())

    def test_plan_and_cleanup_refuse_an_unowned_stack(self):
        os.environ["FAKE_AWS_STACK_TAGS"] = json.dumps([
            {"Key": "gh-ecosystem-role", "Value": "unrelated"},
        ])
        with self.assertRaisesRegex(aws_platform.AwsPlatformError, "ownership tag"):
            aws_platform.plan(self.settings())
        with self.assertRaisesRegex(aws_platform.AwsPlatformError, "ownership tag"):
            aws_platform.cleanup(self.settings())
        self.assertNotIn("cloudformation create-change-set", self.commands())
        self.assertNotIn("cloudformation delete-stack", self.commands())

    def test_plan_creates_a_review_change_set_without_executing_it(self):
        self.assertEqual(aws_platform.plan(self.settings()), 0)
        commands = self.commands()
        self.assertIn("cloudformation validate-template", commands)
        self.assertIn("cloudformation create-change-set", commands)
        self.assertIn("cloudformation describe-change-set", commands)
        self.assertNotIn("cloudformation execute-change-set", commands)
        self.assertNotIn("cloudformation delete-stack", commands)

    def test_plan_uses_create_for_a_new_stack_and_update_for_an_existing_stack(self):
        aws_platform.plan(self.settings())
        update = next(call for call in self.calls()
                      if " ".join(call[:2]) == "cloudformation create-change-set")
        self.assertEqual(update[update.index("--change-set-type") + 1], "UPDATE")

        os.environ["FAKE_AWS_STACK"] = "0"
        self.log.unlink()
        aws_platform.plan(self.settings())
        creation = next(call for call in self.calls()
                        if " ".join(call[:2]) == "cloudformation create-change-set")
        self.assertEqual(creation[creation.index("--change-set-type") + 1], "CREATE")

    def test_plan_rejects_an_extra_or_removed_instance_in_the_change_set(self):
        for resource in (
            {"LogicalResourceId": "ExtraInstance", "Action": "Add", "ResourceType": "AWS::EC2::Instance"},
            {"LogicalResourceId": "PipelineInstance", "Action": "Remove", "ResourceType": "AWS::EC2::Instance"},
            {"LogicalResourceId": "ExtraCluster", "Action": "Add", "ResourceType": "AWS::EMR::Cluster"},
        ):
            with self.subTest(resource=resource):
                if self.log.exists():
                    self.log.unlink()
                os.environ["FAKE_AWS_CHANGES"] = json.dumps([{"ResourceChange": resource}])
                with self.assertRaises(aws_platform.AwsPlatformError):
                    aws_platform.plan(self.settings())
                self.assertNotIn("cloudformation execute-change-set", self.commands())

    def test_apply_refuses_an_unowned_existing_stack(self):
        os.environ["FAKE_AWS_STACK_TAGS"] = json.dumps([
            {"Key": "gh-ecosystem-role", "Value": "unrelated"},
        ])
        with self.assertRaisesRegex(aws_platform.AwsPlatformError, "ownership tag"):
            aws_platform.apply(self.settings(), "gh-ecosystem-review")
        self.assertNotIn("cloudformation execute-change-set", self.commands())

    def test_apply_requires_a_completed_reviewed_change_set(self):
        with self.assertRaisesRegex(aws_platform.AwsPlatformError, "explicit reviewed change-set"):
            aws_platform.apply(self.settings(), None)
        self.assertNotIn("cloudformation execute-change-set", self.commands())

        os.environ["FAKE_AWS_CHANGE_STATUS"] = "CREATE_IN_PROGRESS"
        with self.assertRaisesRegex(aws_platform.AwsPlatformError, "CREATE_COMPLETE"):
            aws_platform.apply(self.settings(), "gh-ecosystem-review")
        self.assertNotIn("cloudformation execute-change-set", self.commands())

        os.environ["FAKE_AWS_CHANGE_STATUS"] = "CREATE_COMPLETE"
        os.environ["FAKE_AWS_CHANGES"] = json.dumps([
            {"ResourceChange": {"LogicalResourceId": "PipelineInstance", "Action": "Modify",
                                "ResourceType": "AWS::EC2::Instance"}},
        ])
        self.assertEqual(aws_platform.apply(self.settings(), "gh-ecosystem-review"), 0)
        self.assertIn("cloudformation execute-change-set", self.commands())

    def test_start_refuses_a_stack_that_is_still_changing(self):
        os.environ["FAKE_AWS_STACK_STATUS"] = "UPDATE_IN_PROGRESS"
        os.environ["FAKE_AWS_INSTANCES"] = json.dumps([instance("stopped")])
        with self.assertRaisesRegex(aws_platform.AwsPlatformError, "UPDATE_IN_PROGRESS"):
            aws_platform.start(self.settings())
        self.assertNotIn("ec2 start-instances", self.commands())

    def test_start_reuses_a_running_instance_and_starts_a_stopped_one(self):
        os.environ["FAKE_AWS_INSTANCES"] = json.dumps([instance("running")])
        self.assertEqual(aws_platform.start(self.settings()), 0)
        self.assertNotIn("ec2 start-instances", self.commands())

        os.environ["FAKE_AWS_INSTANCES"] = json.dumps([instance("pending")])
        self.assertEqual(aws_platform.start(self.settings()), 0)
        self.assertNotIn("ec2 start-instances", self.commands())

        os.environ["FAKE_AWS_INSTANCES"] = json.dumps([instance("stopped")])
        self.assertEqual(aws_platform.start(self.settings()), 0)
        start_call = next(call for call in self.calls() if " ".join(call[:2]) == "ec2 start-instances")
        self.assertEqual(start_call[start_call.index("--instance-ids") + 1], INSTANCE)

    def test_start_rejects_a_terminated_wrong_tagged_or_foreign_instance(self):
        for payload, message in (
            ([instance("terminated")], "terminated"),
            ([instance("stopped", role="unrelated")], "tagged"),
            ([instance("stopped", stack="gh-other")], "different CloudFormation stack"),
            ([instance("stopped", "i-ffffffffffffffff")], "exactly one"),
        ):
            with self.subTest(payload=payload):
                if self.log.exists():
                    self.log.unlink()
                os.environ["FAKE_AWS_INSTANCES"] = json.dumps(payload)
                with self.assertRaisesRegex(aws_platform.AwsPlatformError, message):
                    aws_platform.start(self.settings())
                self.assertNotIn("ec2 start-instances", self.commands())

    def test_discover_instance_rejects_multiple_results(self):
        settings = aws_platform.settings_from(self.settings())
        stack = {"Outputs": [{"OutputKey": "InstanceId", "OutputValue": INSTANCE}]}
        payload = {"Reservations": [{"Instances": [
            instance("stopped"), instance("stopped", "i-ffffffffffffffff"),
        ]}]}
        with patch.object(aws_platform, "_json", return_value=payload):
            with self.assertRaisesRegex(aws_platform.AwsPlatformError, "exactly one"):
                aws_platform._discover_instance(settings, stack)

    def test_start_rejects_a_pinned_id_mismatch(self):
        os.environ["FAKE_AWS_INSTANCES"] = json.dumps([instance("stopped")])
        with self.assertRaisesRegex(aws_platform.AwsPlatformError, "pinned instance ID"):
            aws_platform.start(self.settings(instance_id="i-ffffffffffffffff"))

    def test_review_rejects_a_budget_over_the_cap(self):
        settings = aws_platform.settings_from(self.settings())
        settings["budget_usd"] = 250
        with self.assertRaisesRegex(aws_platform.AwsPlatformError, "budget"):
            aws_platform._review_changes({"Changes": []}, settings)

    def test_fake_cli_requires_an_explicit_test_opt_in(self):
        os.environ.pop("GH_AWS_ALLOW_FAKE_CLI")
        with self.assertRaisesRegex(aws_platform.AwsPlatformError, "GH_AWS_ALLOW_FAKE_CLI"):
            aws_platform.preflight(aws_platform.settings_from(self.settings()))

    def test_stop_retains_state_and_never_terminates_or_deletes(self):
        os.environ["FAKE_AWS_INSTANCES"] = json.dumps([instance("running")])
        self.assertEqual(aws_platform.stop(self.settings()), 0)
        stop_call = next(call for call in self.calls() if " ".join(call[:2]) == "ec2 stop-instances")
        self.assertEqual(stop_call[stop_call.index("--instance-ids") + 1], INSTANCE)
        for destructive in ("terminate-instances", "delete-stack", "delete-volume", "delete-bucket"):
            self.assertFalse([call for call in self.calls() if destructive in call], destructive)

        os.environ["FAKE_AWS_INSTANCES"] = json.dumps([instance("stopping")])
        self.log.unlink()
        self.assertEqual(aws_platform.stop(self.settings()), 0)
        self.assertNotIn("ec2 stop-instances", self.commands())

    def test_cleanup_dry_run_never_deletes_and_apply_requires_the_exact_stack(self):
        os.environ["FAKE_AWS_INSTANCES"] = json.dumps([instance("running")])
        os.environ["FAKE_AWS_RESOURCES"] = json.dumps([
            {"LogicalResourceId": "PipelineInstance", "ResourceType": "AWS::EC2::Instance",
             "PhysicalResourceId": INSTANCE},
            {"LogicalResourceId": "PipelineBucket", "ResourceType": "AWS::S3::Bucket",
             "PhysicalResourceId": "bucket"},
            {"LogicalResourceId": "StateVolume", "ResourceType": "AWS::EC2::Volume",
             "PhysicalResourceId": "vol-state"},
            {"LogicalResourceId": "ScratchVolume", "ResourceType": "AWS::EC2::Volume",
             "PhysicalResourceId": "vol-scratch"},
        ])
        self.assertEqual(aws_platform.cleanup(self.settings()), 0)
        self.assertNotIn("cloudformation delete-stack", self.commands())

        buffer = io.StringIO()
        with redirect_stdout(buffer):
            aws_platform.cleanup(self.settings())
        report = json.loads(buffer.getvalue())
        self.assertIn("PipelineBucket", report["retained"])
        self.assertIn("StateVolume", report["retained"])
        self.assertNotIn("ScratchVolume", report["retained"])
        self.assertFalse(report["deletes"])

        with self.assertRaisesRegex(aws_platform.AwsPlatformError, "confirm-stack"):
            aws_platform.cleanup(self.settings(), apply=True)
        with self.assertRaisesRegex(aws_platform.AwsPlatformError, "confirm-stack"):
            aws_platform.cleanup(self.settings(), apply=True, confirm_stack="gh-other")
        self.assertNotIn("cloudformation delete-stack", self.commands())

        self.assertEqual(aws_platform.cleanup(self.settings(), apply=True, confirm_stack="gh-ecosystem"), 0)
        self.assertIn("cloudformation delete-stack", self.commands())

    def test_cleanup_refuses_a_stack_with_another_instance_or_pinned_mismatch(self):
        os.environ["FAKE_AWS_INSTANCES"] = json.dumps([instance("running")])
        os.environ["FAKE_AWS_RESOURCES"] = json.dumps([
            {"LogicalResourceId": "PipelineInstance", "ResourceType": "AWS::EC2::Instance",
             "PhysicalResourceId": INSTANCE},
            {"LogicalResourceId": "SecondInstance", "ResourceType": "AWS::EC2::Instance",
             "PhysicalResourceId": "i-ffffffffffffffff"},
        ])
        with self.assertRaisesRegex(aws_platform.AwsPlatformError, "exactly one"):
            aws_platform.cleanup(self.settings(), apply=True, confirm_stack="gh-ecosystem")
        self.assertNotIn("cloudformation delete-stack", self.commands())

        os.environ["FAKE_AWS_RESOURCES"] = json.dumps([
            {"LogicalResourceId": "PipelineInstance", "ResourceType": "AWS::EC2::Instance",
             "PhysicalResourceId": INSTANCE},
        ])
        with self.assertRaisesRegex(aws_platform.AwsPlatformError, "pinned scope"):
            aws_platform.cleanup(self.settings(instance_id="i-ffffffffffffffff"),
                                 apply=True, confirm_stack="gh-ecosystem")

    def test_cli_returns_failure_for_a_bad_identity(self):
        config = self.settings()
        path = Path(self.directory.name) / "config.json"
        path.write_text(json.dumps(config), encoding="utf-8")
        os.environ["FAKE_AWS_ACCOUNT"] = "999999999999"
        self.assertEqual(aws_platform.main(["--config", str(path), "start"]), 1)


if __name__ == "__main__":
    unittest.main()
