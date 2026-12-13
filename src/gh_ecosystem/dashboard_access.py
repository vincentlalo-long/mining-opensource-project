"""Open the Superset dashboard locally or through AWS Session Manager."""

import argparse
import os
import re
import shutil
import subprocess
from dataclasses import replace

from gh_ecosystem.deployment import resolve_target
from gh_ecosystem.ingest import load_config


SUPERSET_PORT = 8088
FORWARD_UNIT = "gh-superset-port-forward.service"


def port_number(value):
    port = int(value)
    if not 1 <= port <= 65535:
        raise argparse.ArgumentTypeError("Port must be between 1 and 65535")
    return port


def forward_command(target, port):
    return target.kubectl(
        "port-forward", "svc/superset", f"{port}:{SUPERSET_PORT}", "--address=127.0.0.1",
    )


def start_host_forward(target):
    from gh_ecosystem.aws_bootstrap import require_ec2

    require_ec2()
    if target.mode != "aws" or os.geteuid() != 0:
        raise ValueError("The background forwarder requires root and the AWS runtime config on EC2")
    target.require_active_context()
    unit_status = subprocess.run(
        ["systemctl", "is-active", "--quiet", FORWARD_UNIT], timeout=10, check=False,
    )
    if unit_status.returncode == 0:
        print(f"{FORWARD_UNIT} is already active")
        return
    kubectl = shutil.which("kubectl")
    if kubectl is None:
        raise ValueError("kubectl is required")
    command = forward_command(target, SUPERSET_PORT)
    kubeconfig = os.environ.get("KUBECONFIG") or "/root/.kube/config"
    subprocess.run(
        ["systemd-run", f"--unit={FORWARD_UNIT}", "--property=Restart=always",
         "--property=RestartSec=3s", f"--setenv=KUBECONFIG={kubeconfig}",
         kubectl, *command[1:]],
        check=True, timeout=15,
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("local", "ssm", "host"))
    parser.add_argument("--config", default="config/dev.yml")
    parser.add_argument("--port", type=port_number, default=SUPERSET_PORT)
    parser.add_argument("--instance-id", default="")
    parser.add_argument("--region", default="")
    parser.add_argument("--profile", default="")
    args = parser.parse_args()

    try:
        if args.mode == "ssm":
            if not re.fullmatch(r"i-[0-9a-f]{8,17}", args.instance_id) or not args.region:
                raise ValueError("Set INSTANCE_ID and AWS_REGION for the AWS dashboard tunnel")
            command = [
                "aws", "ssm", "start-session", "--target", args.instance_id, "--region", args.region,
                "--document-name", "AWS-StartPortForwardingSession",
                "--parameters", f"portNumber={SUPERSET_PORT},localPortNumber={args.port}",
            ]
            if args.profile:
                command.extend(("--profile", args.profile))
            return subprocess.call(command)

        target = resolve_target(load_config(args.config))
        if args.mode == "host":
            start_host_forward(target)
            return 0
        if target.mode != "local":
            raise ValueError("Use DASHBOARD_MODE=ssm to reach the AWS dashboard from a laptop")
        target = replace(target, kube_context=f"k3d-{target.cluster_name}")
        return subprocess.call(forward_command(target, args.port))
    except KeyboardInterrupt:
        return 130
    except (OSError, subprocess.SubprocessError, ValueError) as error:
        parser.exit(1, f"Dashboard access failed: {error}\n")


if __name__ == "__main__":
    raise SystemExit(main())
