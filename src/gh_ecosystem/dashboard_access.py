"""Open the Superset dashboard locally or through AWS Session Manager."""

import argparse
import os
import re
import shlex
import shutil
import subprocess
import time
import urllib.request
from dataclasses import replace
from pathlib import Path

from gh_ecosystem.deployment import resolve_target
from gh_ecosystem.ingest import load_config


SUPERSET_PORT = 8088
FORWARD_UNIT = "gh-superset-port-forward.service"
BOOT_RECOVER_UNIT = "gh-aws-boot-recover.service"
BOOT_RECOVER_UNIT_PATH = Path("/etc/systemd/system") / BOOT_RECOVER_UNIT
_TLS_MISMATCH_MARKERS = (
    "x509: certificate is valid for",
    "tls: failed to verify certificate",
)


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


def _is_tls_cert_mismatch(text):
    return any(marker in (text or "") for marker in _TLS_MISMATCH_MARKERS)


def _kubectl_base(target, kubectl):
    command = [kubectl]
    if target.kube_context:
        command.extend(("--context", target.kube_context))
    return command


def _wait_for_nodes(target, kubectl, timeout_seconds):
    deadline = time.monotonic() + timeout_seconds
    command = [*_kubectl_base(target, kubectl), "get", "nodes", "-o", "jsonpath={.items[*].metadata.name}"]
    last_error = ""
    while True:
        result = subprocess.run(command, text=True, capture_output=True, timeout=15, check=False)
        nodes = [name for name in (result.stdout or "").split() if name]
        if result.returncode == 0 and nodes:
            return nodes
        last_error = (result.stderr or result.stdout or "").strip()
        if time.monotonic() >= deadline:
            raise RuntimeError(f"Timed out waiting for Kubernetes nodes: {last_error}")
        time.sleep(3)


def _probe_node_healthz(base, node, timeout_seconds=60):
    """Wait until kubelet :10250 is reachable, returning 'ok' or 'tls_mismatch'."""
    deadline = time.monotonic() + timeout_seconds
    last_detail = ""
    while True:
        probe = subprocess.run(
            [*base, "get", "--raw", f"/api/v1/nodes/{node}/proxy/healthz"],
            text=True, capture_output=True, timeout=15, check=False,
        )
        detail = ((probe.stderr or "") + (probe.stdout or "")).strip()
        if probe.returncode == 0:
            return "ok", detail
        if _is_tls_cert_mismatch(detail):
            return "tls_mismatch", detail
        last_detail = detail
        if time.monotonic() >= deadline:
            raise RuntimeError(f"Timed out probing kubelet healthz on {node}: {last_detail}")
        time.sleep(3)


def _wait_for_superset_http(port=SUPERSET_PORT, timeout_seconds=60):
    deadline = time.monotonic() + timeout_seconds
    url = f"http://127.0.0.1:{port}/health"
    last_error = ""
    while True:
        try:
            with urllib.request.urlopen(url, timeout=5) as resp:
                if resp.status == 200:
                    return
                last_error = f"HTTP {resp.status}"
        except OSError as exc:
            last_error = str(exc)
        if time.monotonic() >= deadline:
            raise RuntimeError(f"Superset forward on 127.0.0.1:{port} did not become healthy: {last_error}")
        time.sleep(3)


def recover_host(target, *, timeout_seconds=120):
    """Refresh any k3d node with a stale kubelet TLS cert after EC2 reboot, then start port-forward."""
    from gh_ecosystem.aws_bootstrap import require_ec2

    require_ec2()
    if target.mode != "aws" or os.geteuid() != 0:
        raise ValueError("Host boot recovery requires root and the AWS runtime config on EC2")
    kubectl = shutil.which("kubectl")
    docker = shutil.which("docker")
    if kubectl is None or docker is None:
        raise ValueError("kubectl and docker are required for host boot recovery")

    nodes = _wait_for_nodes(target, kubectl, timeout_seconds)
    target.require_active_context()

    restarted = []
    base = _kubectl_base(target, kubectl)
    for node in nodes:
        state, _ = _probe_node_healthz(base, node, timeout_seconds=min(60, timeout_seconds))
        if state == "tls_mismatch":
            print(f"Refreshing stale kubelet TLS certificate on {node}...")
            subprocess.run([docker, "restart", node], check=True, timeout=60)
            restarted.append(node)

    if restarted:
        _wait_for_nodes(target, kubectl, timeout_seconds)
        for deploy in ("deploy/postgres", "deploy/superset"):
            subprocess.run(
                target.kubectl("rollout", "status", deploy, "--timeout=180s", serving=True),
                check=True, timeout=190,
            )
        for node in restarted:
            state, detail = _probe_node_healthz(base, node, timeout_seconds=60)
            if state != "ok":
                raise RuntimeError(f"Node {node} kubelet healthz still failing after restart: {detail}")

    start_host_forward(target)
    _wait_for_superset_http(SUPERSET_PORT, timeout_seconds=60)
    return restarted


def render_boot_recovery_unit(config_path, *, repo_dir, kubeconfig):
    config_text = shlex.quote(str(config_path))
    repo_text = str(repo_dir)
    kubeconfig_text = str(kubeconfig)
    return (
        "[Unit]\n"
        "Description=Recover k3d node TLS certificates and Superset port-forward after EC2 boot\n"
        "After=docker.service network-online.target\n"
        "Wants=network-online.target\n\n"
        "[Service]\n"
        "Type=oneshot\n"
        "TimeoutStartSec=300\n"
        f"Environment=KUBECONFIG={kubeconfig_text}\n"
        f"WorkingDirectory={repo_text}\n"
        f"ExecStart=/usr/bin/make dashboard-recover CONFIG={config_text}\n\n"
        "[Install]\n"
        "WantedBy=multi-user.target\n"
    )


def enable_boot_recovery(target, config_path, *, repo_dir=None, kubeconfig=None):
    from gh_ecosystem.aws_bootstrap import require_ec2

    require_ec2()
    if target.mode != "aws" or os.geteuid() != 0:
        raise ValueError("Enabling boot recovery requires root and the AWS runtime config on EC2")
    resolved_config = Path(config_path).resolve()
    if not resolved_config.is_file():
        raise ValueError(f"Config file not found: {resolved_config}")
    resolved_repo = Path(repo_dir).resolve() if repo_dir else Path(__file__).resolve().parents[2]
    resolved_kubeconfig = kubeconfig or os.environ.get("KUBECONFIG") or "/root/.kube/config"
    unit_text = render_boot_recovery_unit(
        resolved_config, repo_dir=resolved_repo, kubeconfig=resolved_kubeconfig,
    )
    BOOT_RECOVER_UNIT_PATH.write_text(unit_text, encoding="utf-8")
    BOOT_RECOVER_UNIT_PATH.chmod(0o644)
    subprocess.run(["systemctl", "daemon-reload"], check=True, timeout=15)
    subprocess.run(["systemctl", "enable", BOOT_RECOVER_UNIT], check=True, timeout=15)
    print(f"Enabled {BOOT_RECOVER_UNIT} ({BOOT_RECOVER_UNIT_PATH})")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("local", "ssm", "host", "recover", "enable-boot"))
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
        if args.mode == "recover":
            recover_host(target)
            return 0
        if args.mode == "enable-boot":
            enable_boot_recovery(target, args.config)
            return 0
        if target.mode != "local":
            raise ValueError("Use DASHBOARD_MODE=ssm to reach the AWS dashboard from a laptop")
        target = replace(target, kube_context=f"k3d-{target.cluster_name}")
        return subprocess.call(forward_command(target, args.port))
    except KeyboardInterrupt:
        return 130
    except (OSError, RuntimeError, subprocess.SubprocessError, ValueError) as error:
        parser.exit(1, f"Dashboard access failed: {error}\n")


if __name__ == "__main__":
    raise SystemExit(main())
