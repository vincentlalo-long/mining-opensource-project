"""Plan and operate the single-EC2 AWS host through pinned AWS CLI calls."""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
from pathlib import Path

from gh_ecosystem.ingest import load_config


ROOT = Path(__file__).resolve().parents[2]
TEMPLATE_PATH = ROOT / "infra/aws/template.yml"
PINNED_REGION = "ap-southeast-2"
PINNED_INSTANCE_TYPE = "m7i.4xlarge"
INSTANCE_LOGICAL_ID = "PipelineInstance"
INSTANCE_ROLE_TAG = ("gh-ecosystem-role", "pipeline")
STACK_TAG = ("gh-ecosystem-role", "pipeline")
STABLE_STACK_STATUSES = {
    "CREATE_COMPLETE",
    "UPDATE_COMPLETE",
    "UPDATE_ROLLBACK_COMPLETE",
    "IMPORT_COMPLETE",
}
BUDGET_USD = 100
WARNING_USD = 75
FORBIDDEN_RESOURCES = (
    "AWS::EMR::",
    "AWS::EKS::",
    "AWS::EC2::NatGateway",
    "AWS::ElasticLoadBalancing",
    "AWS::EC2::LaunchTemplate",
    "AWS::RDS::",
    "AWS::AutoScaling::",
)
REQUIRED_TEMPLATE_PARTS = (
    "AWS::S3::Bucket",
    "AWS::EC2::InternetGateway",
    "AWS::EC2::VPCEndpoint",
    "AWS::EC2::Volume",
    "AWS::Budgets::Budget",
    "AWS::EC2::Instance",
    "DeletionPolicy: Retain",
    "VpcEndpointType: Gateway",
)


class AwsPlatformError(RuntimeError):
    """Raised when AWS tooling would step outside the pinned deployment scope."""


def _cli():
    value = os.environ.get("GH_AWS_CLI")
    if value:
        if os.environ.get("GH_AWS_ALLOW_FAKE_CLI") != "1":
            raise AwsPlatformError("GH_AWS_CLI is only honored with GH_AWS_ALLOW_FAKE_CLI=1")
        path = Path(value)
        if not path.is_file():
            raise AwsPlatformError("GH_AWS_CLI must point to an executable or a Python script")
        if path.suffix.lower() == ".py":
            return [sys.executable, str(path)]
        return [str(path)]
    return ["aws"]


def _invoke(settings, arguments, *, check=True, include_region=True):
    command = [*_cli(), *arguments]
    if include_region:
        command.extend(("--region", settings["region"]))
    command.extend(("--output", "json"))
    try:
        result = subprocess.run(command, capture_output=True, text=True, timeout=120, check=False)
    except (OSError, subprocess.TimeoutExpired) as error:
        raise AwsPlatformError(f"The AWS CLI could not run: {error}") from error
    if check and result.returncode != 0:
        lines = (result.stderr or result.stdout or "").strip().splitlines()
        raise AwsPlatformError(lines[-1] if lines else f"The AWS CLI exited {result.returncode}")
    return result


def _json(settings, arguments):
    result = _invoke(settings, arguments)
    try:
        payload = json.loads(result.stdout or "{}")
    except json.JSONDecodeError as error:
        raise AwsPlatformError("The AWS CLI returned invalid JSON") from error
    if not isinstance(payload, dict):
        raise AwsPlatformError("The AWS CLI returned a non-object response")
    return payload


def _retained_resource_ids(path=TEMPLATE_PATH):
    """Read logical IDs whose template blocks keep their data on stack deletion."""
    text = Path(path).read_text(encoding="utf-8")
    retained = []
    for block in re.split(r"\n  (?=[A-Za-z0-9]+:)", text):
        match = re.match(r"\s*([A-Za-z0-9]+):", block)
        if match and re.search(r"^    DeletionPolicy: Retain$", block, re.M):
            retained.append(match.group(1))
    return retained


def validate_template(path=TEMPLATE_PATH):
    """Reject a template that could grow beyond the single admitted host."""
    text = Path(path).read_text(encoding="utf-8")
    for marker in REQUIRED_TEMPLATE_PARTS:
        if marker not in text:
            raise ValueError(f"The AWS template is missing {marker}")
    if text.count("Type: AWS::EC2::Instance") != 1:
        raise ValueError("The AWS template must declare exactly one EC2 instance")
    for resource in FORBIDDEN_RESOURCES:
        if resource in text:
            raise ValueError(f"The AWS template must not declare {resource}")
    for size in ("VolumeSize: 40", "Size: 20", "Size: 240"):
        if size not in text:
            raise ValueError(f"The AWS template is missing {size}")
    parameters = text.split("Resources:", 1)[0]
    if re.search(r"Default:\s*[!{]", parameters):
        raise ValueError("CloudFormation parameter defaults must be literal values")
    retained = _retained_resource_ids(path)
    if "PipelineBucket" not in retained or "StateVolume" not in retained:
        raise ValueError("The AWS template must retain the data bucket and state volume")
    if "ScratchVolume" in retained:
        raise ValueError("The scratch volume must not be retained with the stack")
    return text


def _optional_string(infra, name):
    value = infra.get(name)
    if value is not None and not isinstance(value, str):
        raise ValueError(f"infra.{name} must be a string or null")
    return value


def settings_from(config):
    """Normalize the AWS host settings and refuse values outside the pinned scope."""
    settings = load_config(config) if isinstance(config, (str, Path)) else config
    if not isinstance(settings, dict):
        raise ValueError("The AWS platform settings must be an object")
    infra = settings.get("infra")
    if not isinstance(infra, dict):
        raise ValueError("Missing infra settings")
    account = infra.get("account_id")
    if not isinstance(account, str) or not re.fullmatch(r"[0-9]{12}", account):
        raise ValueError("infra.account_id must be an explicit 12-digit account ID")
    if infra.get("region") != PINNED_REGION:
        raise ValueError(f"infra.region must be {PINNED_REGION}")
    stack = infra.get("stack_name")
    if not isinstance(stack, str) or not re.fullmatch(r"[a-z][a-z0-9-]{1,60}", stack):
        raise ValueError("infra.stack_name must be a lowercase CloudFormation stack name")
    if infra.get("instance_type") != PINNED_INSTANCE_TYPE:
        raise ValueError(f"infra.instance_type must be {PINNED_INSTANCE_TYPE}")
    budget = infra.get("budget_usd", BUDGET_USD)
    warning = infra.get("warning_usd", WARNING_USD)
    if budget != BUDGET_USD or warning != WARNING_USD:
        raise ValueError("infra.budget_usd and infra.warning_usd must stay at 100 and 75")
    operator_arn = _optional_string(infra, "operator_arn")
    if operator_arn is not None and not operator_arn.startswith("arn:aws:"):
        raise ValueError("infra.operator_arn must be an IAM ARN or null")
    instance_id = _optional_string(infra, "instance_id")
    if instance_id is not None and not re.fullmatch(r"i-[0-9a-f]{8,17}", instance_id):
        raise ValueError("infra.instance_id must be an EC2 instance ID or null")
    bucket = _optional_string(infra, "bucket_name")
    if bucket is None:
        bucket = f"{stack}-{account}-{infra['region']}"
    if not re.fullmatch(r"[a-z0-9][a-z0-9-]{1,61}[a-z0-9]", bucket):
        raise ValueError("infra.bucket_name must be a lowercase S3 bucket name or null")
    email = _optional_string(infra, "budget_email")
    if email is not None and not re.fullmatch(r"[^@\s]+@[^@\s]+\.[^@\s]+", email):
        raise ValueError("infra.budget_email must be an explicit address for the budget warning")
    admin_cidr = _optional_string(infra, "admin_cidr")
    if admin_cidr is not None and not re.fullmatch(r"([0-9]{1,3}\.){3}[0-9]{1,3}/[0-9]{1,2}", admin_cidr):
        raise ValueError("infra.admin_cidr must be an IPv4 CIDR or null")
    deployment = settings.get("deployment", {})
    if not isinstance(deployment, dict):
        raise ValueError("deployment must be an object")
    if deployment.get("mode") != "aws":
        raise ValueError("AWS lifecycle requires deployment.mode=aws")
    ami = deployment.get("ami_id")
    if ami is not None and (not isinstance(ami, str) or not re.fullmatch(r"ami-[0-9a-f]{17}", ami)):
        raise ValueError("deployment.ami_id must be an explicit AMI ID or null")
    return {
        "account_id": account,
        "region": infra["region"],
        "stack_name": stack,
        "instance_type": infra["instance_type"],
        "operator_arn": operator_arn,
        "instance_id": instance_id,
        "bucket_name": bucket,
        "budget_email": email,
        "admin_cidr": admin_cidr,
        "budget_usd": budget,
        "warning_usd": warning,
        "ami_id": ami,
    }


def _identity(settings):
    identity = _json(settings, ["sts", "get-caller-identity"])
    account = str(identity.get("Account", ""))
    arn = str(identity.get("Arn", ""))
    if account != settings["account_id"]:
        raise AwsPlatformError(
            f"Refusing AWS account {account or 'unknown'}; the pinned account is {settings['account_id']}"
        )
    if f":{settings['account_id']}:" not in arn:
        raise AwsPlatformError("The caller ARN does not belong to the pinned account")
    if settings["operator_arn"] and arn != settings["operator_arn"]:
        raise AwsPlatformError("Refusing an AWS identity other than the pinned operator ARN")
    return identity


def _check_scope(settings):
    """Require the pinned account, identity and ambient CLI region before any AWS call."""
    identity = _identity(settings)
    result = _invoke(settings, ["configure", "get", "region"], check=False, include_region=False)
    configured = (result.stdout or "").strip()
    if not configured:
        configured = (os.environ.get("AWS_REGION") or os.environ.get("AWS_DEFAULT_REGION") or "").strip()
    if configured and configured != settings["region"]:
        raise AwsPlatformError(
            f"The AWS CLI region {configured} does not match the pinned region {settings['region']}"
        )
    return identity


def preflight(settings):
    """Validate the template, identity and CLI region without mutating anything."""
    validate_template()
    identity = _check_scope(settings)
    _json(settings, [
        "cloudformation", "validate-template",
        "--template-body", f"file://{TEMPLATE_PATH.as_posix()}",
    ])
    summary = {
        "account_id": settings["account_id"],
        "arn": identity.get("Arn"),
        "region": settings["region"],
        "stack_name": settings["stack_name"],
        "instance_type": settings["instance_type"],
        "template": str(TEMPLATE_PATH),
    }
    print(json.dumps(summary, indent=2))
    return 0


def _describe_stack(settings):
    result = _invoke(
        settings,
        ["cloudformation", "describe-stacks", "--stack-name", settings["stack_name"]],
        check=False,
    )
    if result.returncode != 0:
        message = (result.stderr or result.stdout or "").strip()
        if "does not exist" in message:
            return None
        raise AwsPlatformError(message.splitlines()[-1] if message else "Cannot describe the AWS stack")
    payload = json.loads(result.stdout or "{}")
    stacks = payload.get("Stacks") or []
    if len(stacks) != 1:
        raise AwsPlatformError("Expected exactly one CloudFormation stack with the pinned name")
    return stacks[0]


def _stack_instance_id(stack):
    for output in stack.get("Outputs") or []:
        if output.get("OutputKey") == "InstanceId":
            value = output.get("OutputValue")
            if isinstance(value, str) and re.fullmatch(r"i-[0-9a-f]{8,17}", value):
                return value
    raise AwsPlatformError("The stack does not expose a valid InstanceId output")


def _require_owned_stack(stack):
    tags = {tag.get("Key"): tag.get("Value") for tag in stack.get("Tags") or []}
    if tags.get(STACK_TAG[0]) != STACK_TAG[1]:
        raise AwsPlatformError("Refusing a CloudFormation stack without the pipeline ownership tag")


def _parameters(settings):
    pairs = [
        ("InstanceType", settings["instance_type"]),
        ("AmiId", settings["ami_id"] or ""),
        ("BudgetUsd", str(settings["budget_usd"])),
        ("WarningUsd", str(settings["warning_usd"])),
        ("BudgetEmail", settings["budget_email"] or ""),
    ]
    for name in ("bucket_name", "admin_cidr"):
        if settings[name]:
            pairs.append(({
                "bucket_name": "BucketName",
                "budget_email": "BudgetEmail",
                "admin_cidr": "AdminCidr",
            }[name], settings[name]))
    return pairs


def _review_changes(change_set, settings):
    changes = change_set.get("Changes") or []
    if not isinstance(changes, list):
        raise AwsPlatformError("The reviewed change set has an invalid shape")
    for change in changes:
        resource = change.get("ResourceChange") or {}
        kind = resource.get("ResourceType") or ""
        logical = resource.get("LogicalResourceId")
        action = resource.get("Action")
        if any(kind.startswith(prefix) for prefix in FORBIDDEN_RESOURCES):
            raise AwsPlatformError(f"The change set would create {kind}, which is outside the approved architecture")
        if kind == "AWS::EC2::Instance" and (logical != INSTANCE_LOGICAL_ID or action == "Remove"):
            raise AwsPlatformError("The change set adds or removes an EC2 instance outside the single pipeline host")
    if settings["budget_usd"] > BUDGET_USD:
        raise AwsPlatformError("The change set exceeds the monthly budget cap")
    return changes


def plan(config):
    """Create a review change set. It never executes the change set."""
    settings = settings_from(config)
    preflight(settings)
    if not settings["ami_id"]:
        raise AwsPlatformError("Set deployment.ami_id before planning the AWS stack")
    stack = _describe_stack(settings)
    if stack is not None:
        _require_owned_stack(stack)
    name = f"{settings['stack_name']}-review"
    arguments = [
        "cloudformation", "create-change-set",
        "--stack-name", settings["stack_name"],
        "--change-set-name", name,
        "--template-body", f"file://{TEMPLATE_PATH.as_posix()}",
        "--capabilities", "CAPABILITY_NAMED_IAM",
        "--tags", f"Key={STACK_TAG[0]},Value={STACK_TAG[1]}",
        "--change-set-type", "UPDATE" if stack else "CREATE",
        "--parameters",
    ]
    for key, value in _parameters(settings):
        arguments.append(f"ParameterKey={key},ParameterValue={value}")
    _json(settings, arguments)
    change_set = _json(settings, [
        "cloudformation", "describe-change-set",
        "--stack-name", settings["stack_name"],
        "--change-set-name", name,
    ])
    changes = _review_changes(change_set, settings)
    print(json.dumps({
        "stack_name": settings["stack_name"],
        "change_set": name,
        "status": change_set.get("Status"),
        "parameters": dict(_parameters(settings)),
        "changes": [
            {
                "logical_id": (change.get("ResourceChange") or {}).get("LogicalResourceId"),
                "action": (change.get("ResourceChange") or {}).get("Action"),
                "resource_type": (change.get("ResourceChange") or {}).get("ResourceType"),
                "replacement": (change.get("ResourceChange") or {}).get("Replacement"),
            }
            for change in changes
        ],
    }, indent=2))
    return 0


def apply(config, change_set_name):
    """Execute only a completed, explicitly named review change set."""
    settings = settings_from(config)
    _check_scope(settings)
    if not change_set_name:
        raise AwsPlatformError("Apply requires an explicit reviewed change-set name")
    stack = _describe_stack(settings)
    if stack is not None:
        _require_owned_stack(stack)
    name = change_set_name
    change_set = _json(settings, [
        "cloudformation", "describe-change-set",
        "--stack-name", settings["stack_name"],
        "--change-set-name", name,
    ])
    if change_set.get("Status") != "CREATE_COMPLETE":
        raise AwsPlatformError("Apply requires a reviewed change set in CREATE_COMPLETE state")
    _review_changes(change_set, settings)
    _json(settings, [
        "cloudformation", "execute-change-set",
        "--stack-name", settings["stack_name"],
        "--change-set-name", name,
    ])
    print(f"Executing reviewed change set {name}")
    return 0


def _discover_instance(settings, stack):
    instance_id = _stack_instance_id(stack)
    if settings["instance_id"] and instance_id != settings["instance_id"]:
        raise AwsPlatformError("The stack instance does not match the pinned instance ID")
    payload = _json(settings, ["ec2", "describe-instances", "--instance-ids", instance_id])
    instances = [
        instance
        for reservation in payload.get("Reservations") or []
        for instance in reservation.get("Instances") or []
    ]
    if len(instances) != 1 or instances[0].get("InstanceId") != instance_id:
        raise AwsPlatformError("Expected exactly one pipeline instance")
    instance = instances[0]
    tags = {tag.get("Key"): tag.get("Value") for tag in instance.get("Tags") or []}
    if tags.get(INSTANCE_ROLE_TAG[0]) != INSTANCE_ROLE_TAG[1]:
        raise AwsPlatformError("The instance is not tagged as the pipeline host")
    stack_tag = tags.get("aws:cloudformation:stack-name")
    if stack_tag not in (None, settings["stack_name"]):
        raise AwsPlatformError("The instance belongs to a different CloudFormation stack")
    state = (instance.get("State") or {}).get("Name")
    if state == "terminated":
        raise AwsPlatformError("The pinned pipeline instance is already terminated")
    return instance_id, state


def _require_stack(settings):
    stack = _describe_stack(settings)
    if stack is None:
        raise AwsPlatformError("The pinned AWS stack does not exist")
    _require_owned_stack(stack)
    status = stack.get("StackStatus")
    if status not in STABLE_STACK_STATUSES:
        raise AwsPlatformError(f"Refusing to operate on a stack in state {status}")
    return stack


def start(config):
    settings = settings_from(config)
    _check_scope(settings)
    instance_id, state = _discover_instance(settings, _require_stack(settings))
    if state in {"running", "pending"}:
        print(f"Reusing the {state} pipeline instance {instance_id}")
        return 0
    if state == "stopping":
        raise AwsPlatformError("The pipeline instance is still stopping; retry the start after it stops")
    if state != "stopped":
        raise AwsPlatformError(f"Cannot start a pipeline instance in state {state}")
    _json(settings, ["ec2", "start-instances", "--instance-ids", instance_id])
    print(f"Started {instance_id}; state and volumes are retained")
    return 0


def stop(config):
    settings = settings_from(config)
    _check_scope(settings)
    instance_id, state = _discover_instance(settings, _require_stack(settings))
    if state in {"stopped", "stopping"}:
        print(f"The pipeline instance {instance_id} is already {state}")
        return 0
    if state != "running":
        raise AwsPlatformError(f"Cannot stop a pipeline instance in state {state}")
    _json(settings, ["ec2", "stop-instances", "--instance-ids", instance_id])
    print(f"Stopped {instance_id}; the state volume and bucket are retained")
    return 0


def cleanup(config, *, apply=False, confirm_stack=None):
    """List a scoped cleanup, or delete only the pinned stack after explicit confirmation."""
    settings = settings_from(config)
    _check_scope(settings)
    validate_template()
    stack = _describe_stack(settings)
    if stack is None:
        print(f"No stack named {settings['stack_name']}")
        return 0
    _require_owned_stack(stack)
    if stack.get("StackStatus") == "DELETE_IN_PROGRESS":
        raise AwsPlatformError("The stack is already being deleted")
    instance_id = _stack_instance_id(stack)
    if settings["instance_id"] and instance_id != settings["instance_id"]:
        raise AwsPlatformError("Refusing cleanup for an instance outside the pinned scope")
    resources = _json(settings, [
        "cloudformation", "describe-stack-resources", "--stack-name", settings["stack_name"],
    ]).get("StackResources") or []
    instances = [item for item in resources if item.get("ResourceType") == "AWS::EC2::Instance"]
    if len(instances) != 1 or instances[0].get("LogicalResourceId") != INSTANCE_LOGICAL_ID:
        raise AwsPlatformError("Refusing cleanup: the stack does not own exactly one pipeline instance")
    retained = [
        item.get("LogicalResourceId")
        for item in resources
        if item.get("LogicalResourceId") in _retained_resource_ids()
    ]
    summary = {
        "stack_name": settings["stack_name"],
        "account_id": settings["account_id"],
        "instance_id": instance_id,
        "retained": retained,
    }
    if not apply:
        print(json.dumps({**summary, "mode": "dry-run", "deletes": False}, indent=2))
        return 0
    if confirm_stack != settings["stack_name"]:
        raise AwsPlatformError("Cleanup requires --confirm-stack with the exact stack name")
    _json(settings, ["cloudformation", "delete-stack", "--stack-name", settings["stack_name"]])
    print(json.dumps({**summary, "mode": "apply", "deletes": True}, indent=2))
    return 0


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", default=ROOT / "config/aws.example.yml", type=Path)
    subparsers = parser.add_subparsers(dest="command", required=True)
    subparsers.add_parser("preflight", help="check template, identity, region and pinned scope")
    subparsers.add_parser("plan", help="create and review a CloudFormation change set")
    apply_parser = subparsers.add_parser("apply", help="execute a completed reviewed change set")
    apply_parser.add_argument("--change-set", required=True)
    subparsers.add_parser("start", help="start the pinned instance without replacing it")
    subparsers.add_parser("stop", help="stop the pinned instance and retain state")
    cleanup_parser = subparsers.add_parser("cleanup", help="dry-run or apply a scoped stack cleanup")
    cleanup_parser.add_argument("--apply", action="store_true")
    cleanup_parser.add_argument("--confirm-stack")
    args = parser.parse_args(argv)
    try:
        if args.command == "preflight":
            return preflight(settings_from(args.config))
        if args.command == "plan":
            return plan(args.config)
        if args.command == "apply":
            return apply(args.config, args.change_set)
        if args.command == "start":
            return start(args.config)
        if args.command == "stop":
            return stop(args.config)
        if args.command == "cleanup":
            return cleanup(args.config, apply=args.apply, confirm_stack=args.confirm_stack)
    except (AwsPlatformError, ValueError, OSError, subprocess.TimeoutExpired) as error:
        print(f"FAIL: {error}")
        return 1
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
