"""Publish short-lived AWS sessions to the EC2 ingest process and scoped pods."""

import argparse
import base64
import json
import os
import re
import subprocess
import tempfile
from datetime import datetime, timedelta, timezone
from pathlib import Path

from gh_ecosystem.aws_credentials import (
    HOST_PROFILE, PROFILE_DIR, SESSION_FILE, expiry_time, process_profile, profile_secret, rotating_profile,
)
from gh_ecosystem.ingest import _manifest_writer, load_config


WORKLOADS = {
    "ingest": "ingest",
    "main": "main-writer",
    "demo": "demo-writer",
    "trino": "trino-base",
}
NAMESPACES = {"main": "gh", "demo": "gh-demo", "trino": "gh"}


def settings(config):
    from gh_ecosystem.aws_bootstrap import validate

    target, _ = validate(config)
    if not rotating_profile(config):
        raise ValueError("AWS refresh requires deployment.credential_mode=rotating-profile")
    account = config["infra"]["account_id"]
    instance_id = config["infra"]["instance_id"]
    region = config["infra"]["region"]
    role = config["bootstrap"].get("refresh_host_role_arn", "")
    if not isinstance(role, str) or not re.fullmatch(rf"arn:aws:iam::{account}:role/[\w+=,.@/-]+", role):
        raise ValueError("Pin the existing EC2 IAM role ARN for refresh")
    kubeconfig = config["deployment"].get("kubeconfig")
    if not isinstance(kubeconfig, str) or not re.fullmatch(r"/[a-zA-Z0-9_./-]+", kubeconfig):
        raise ValueError("Pin an absolute EC2 kubeconfig for refresh")
    roles = {scope: f"arn:aws:iam::{account}:role/gh-ecosystem-{name}" for scope, name in WORKLOADS.items()}
    return target, account, region, instance_id, role, kubeconfig, roles


def iam_documents(config):
    from gh_ecosystem.deployment_security import artifacts

    _, _, region, _, host_role, _, roles = settings(config)
    existing = artifacts(config)
    trusts = {scope: existing[WORKLOADS[scope] + "-trust.json"] for scope in roles}
    for trust in trusts.values():
        trust["Statement"][0]["Principal"]["AWS"].append(host_role)
    return {
        "host_policy": {"Version": "2012-10-17", "Statement": [{
            "Effect": "Allow", "Action": "sts:AssumeRole", "Resource": list(roles.values()),
            "Condition": {"StringEquals": {"aws:RequestedRegion": region}},
        }]},
        "workload_trust": trusts,
    }


def checked(command, *, env, data=None):
    result = subprocess.run(command, env=env, input=data, capture_output=True, text=True, timeout=30)
    if result.returncode:
        raise RuntimeError(f"Credential refresh failed in {command[0]} ({result.returncode})")
    return result.stdout


def session_document(response):
    credentials = response["Credentials"]
    expiration = expiry_time(credentials["Expiration"])
    if expiration <= datetime.now(timezone.utc) + timedelta(minutes=10):
        raise ValueError("Renewed workload session expires prematurely")
    keys = ("AccessKeyId", "SecretAccessKey", "SessionToken")
    if not all(isinstance(credentials.get(key), str) and credentials[key] for key in keys):
        raise ValueError("Renewed workload session is incomplete")
    return {"Version": 1, **{key: credentials[key] for key in keys}, "Expiration": expiration.isoformat()}


def credential_secret(scope, session):
    return {
        "apiVersion": "v1",
        "kind": "Secret",
        "metadata": {
            "name": profile_secret(scope),
            "namespace": NAMESPACES[scope],
            "annotations": {"gh-ecosystem/expires-at": session["Expiration"]},
        },
        "data": {
            key: base64.b64encode(value.encode()).decode("ascii")
            for key, value in {
                "config": process_profile(f"{PROFILE_DIR}/{SESSION_FILE}"),
                SESSION_FILE: json.dumps(session),
            }.items()
        },
    }


def write_private(path, contents):
    temporary = None
    try:
        with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=path.parent, delete=False) as stream:
            temporary = Path(stream.name)
            stream.write(contents)
        temporary.replace(path)
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)


def require_host():
    from gh_ecosystem.aws_bootstrap import require_ec2

    require_ec2()
    if os.geteuid() != 0:
        raise ValueError("Credential refresh is restricted to root on the deployment host")


def refresh(config):
    require_host()
    target, account, region, instance, host_role, kubeconfig, roles = settings(config)
    env = {name: value for name, value in os.environ.items() if not name.startswith("AWS_")}
    env.update(AWS_CONFIG_FILE=os.devnull, AWS_SHARED_CREDENTIALS_FILE=os.devnull,
               AWS_EC2_METADATA_DISABLED="false", AWS_PAGER="", KUBECONFIG=kubeconfig)
    aws = ["aws", "--region", region, "--output", "json", "--no-cli-pager", "sts"]
    identity = json.loads(checked([*aws, "get-caller-identity"], env=env))
    name = host_role.rsplit("/", 1)[1]
    if identity.get("Arn") != f"arn:aws:sts::{account}:assumed-role/{name}/{instance}":
        raise ValueError("Refresh requires the pinned EC2 instance profile identity")
    session_dir = HOST_PROFILE.parent
    session_dir.mkdir(mode=0o700, exist_ok=True)
    if session_dir.is_symlink() or session_dir.stat().st_uid != 0 or session_dir.stat().st_mode & 0o077:
        raise ValueError("Refresh requires a private root-owned session directory")
    with _manifest_writer(session_dir / "refresh"):
        sessions = {
            scope: session_document(json.loads(checked(
                [*aws, "assume-role", "--role-arn", arn, "--role-session-name", "gh-ec2-refresh",
                 "--duration-seconds", "3600"], env=env,
            )))
            for scope, arn in roles.items()
        }
        for scope in NAMESPACES:
            # Send short-lived credentials via stdin. Using server-side apply keeps
            # the session out of kubectl's last-applied-configuration annotation.
            checked(target.kubectl("--request-timeout=15s", "apply", "--server-side",
                                   "--field-manager=gh-aws-refresh", "-f", "-", namespaced=False),
                    env=env, data=json.dumps(credential_secret(scope, sessions[scope])))
        ingest = session_dir / "ingest.json"
        write_private(ingest, json.dumps(sessions["ingest"]))
        write_private(HOST_PROFILE, process_profile(ingest))


def install(config, config_path):
    from gh_ecosystem.aws_hardening import trusted_checkout
    from gh_ecosystem.deployment_security import private
    from gh_ecosystem.platform import ROOT

    require_host()
    settings(config)
    trusted_checkout(ROOT)
    private(config_path)
    source, runtime = str(ROOT), str(config_path.resolve())
    if any(not re.fullmatch(r"/[a-zA-Z0-9_./-]+", path) for path in (source, runtime)):
        raise ValueError("Unsupported systemd checkout or runtime configuration path")
    service = ("[Unit]\nDescription=Publish scoped GH Archive AWS sessions\n"
               "[Service]\nType=oneshot\nUMask=0077\n"
               f"WorkingDirectory={source}\nExecStart=/usr/bin/make aws-refresh CONFIG={runtime}\n")
    timer = ("[Unit]\nDescription=Renew scoped GH Archive AWS sessions\n"
             "[Timer]\nOnBootSec=15s\nOnUnitActiveSec=10min\n"
             "[Install]\nWantedBy=timers.target\n")
    for suffix, content in (("service", service), ("timer", timer)):
        write_private(Path("/etc/systemd/system") / f"gh-aws-refresh.{suffix}", content)
    checked(["systemctl", "daemon-reload"], env=os.environ)
    checked(["systemctl", "start", "gh-aws-refresh.service"], env=os.environ)
    checked(["systemctl", "enable", "--now", "gh-aws-refresh.timer"], env=os.environ)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", required=True, type=Path)
    parser.add_argument("action", choices=("policy", "refresh", "install"))
    args = parser.parse_args()
    try:
        config = load_config(args.config)
        if args.action == "policy":
            print(json.dumps(iam_documents(config), indent=2))
        elif args.action == "refresh":
            refresh(config)
            print("Scoped AWS sessions renewed")
        else:
            install(config, args.config)
            print("Scoped AWS session timer installed and verified")
    except (KeyError, OSError, ValueError, RuntimeError, subprocess.TimeoutExpired):
        parser.exit(1, "AWS refresh failed. Verify the pinned host role, kubeconfig, and scoped policy.\n")


if __name__ == "__main__":
    main()
