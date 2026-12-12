"""Local k3d platform doctor and lifecycle commands."""

import argparse
import json
import os
import re
import secrets
import shutil
import socket
import subprocess
import sys
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path, PurePosixPath

from gh_ecosystem.contracts import validate_contract
from gh_ecosystem.aws_credentials import ROTATING_PROFILE, profile_mount, require_profile_ready, rotating_profile
from gh_ecosystem.deployment import (
    S3_SECRET_VERSION_ANNOTATION, DeploymentTarget, aws_s3_secret_state, profile_admission_lock,
    resolve_profile, resolve_target,
)
from gh_ecosystem.ingest import load_config
from gh_ecosystem.spark_runtime import aws_s3_pod_environment, aws_warehouse_scope


ROOT = Path(__file__).resolve().parents[2]
CLUSTER = "gh"
NAMESPACE = "gh"
SPARK_IMAGE = "gh-spark:3.5.5-iceberg1.10.0"
SUPERSET_IMAGE = "gh-superset:4.1.2"
DEFAULT_HOUR = "2024-01-01-0"
REQUIRED_PORTS = (9000, 8080, 8088)
MIN_DISK_BYTES = 10 * 1024**3
MIN_MEMORY_BYTES = 4 * 1024**3


class CheckError(RuntimeError):
    pass


def run(command, *, check=True, capture=False, input_bytes=None, env=None):
    printable = " ".join(command)
    print(f"+ {printable}", flush=True)
    result = subprocess.run(
        command,
        cwd=ROOT,
        check=False,
        text=not input_bytes,
        input=input_bytes,
        capture_output=capture,
        env=env,
    )
    if check and result.returncode:
        detail = (result.stderr or result.stdout or "").strip()
        raise CheckError(f"command failed ({result.returncode}): {printable}\n{detail}")
    return result


def command_exists(name):
    return shutil.which(name) is not None


def port_is_free(port):
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            sock.bind(("127.0.0.1", port))
        except OSError:
            return False
    return True


def available_memory_bytes():
    for line in Path("/proc/meminfo").read_text(encoding="utf-8").splitlines():
        if line.startswith("MemAvailable:"):
            return int(line.split()[1]) * 1024
    return 0


def ensure_local_config():
    local = ROOT / "config/local.yml"
    if local.exists():
        return local
    example = ROOT / "config/contract-local.example.yml"
    shutil.copyfile(example, local)
    print(f"created {local.relative_to(ROOT)} from {example.relative_to(ROOT)}")
    return local


def config_parity():
    contract = load_config(ROOT / "src/gh_ecosystem/event_contract_v1.json")
    dev = load_config(ROOT / "config/dev.yml")
    local = load_config(ROOT / "config/local.yml")
    validate_contract(contract, dev, local)


def ensure_secret(name, values):
    if kubectl("get", "secret", name, check=False, capture=True).returncode == 0:
        return
    manifest = {
        "apiVersion": "v1",
        "kind": "Secret",
        "metadata": {"name": name, "namespace": NAMESPACE},
        "type": "Opaque",
        "stringData": values,
    }
    kubectl("apply", "-f", "-",
        input_bytes=(json.dumps(manifest) + "\n").encode())


def doctor(_config):
    checks = []

    def check(name, action):
        try:
            detail = action()
        except Exception as error:
            checks.append((name, False, str(error)))
        else:
            checks.append((name, True, detail or "ok"))

    check("docker", lambda: run(["docker", "info"], capture=True).stdout.splitlines()[0])
    check("k3d", lambda: run(["k3d", "version"], capture=True).stdout.splitlines()[0])
    check("kubectl", lambda: run(["kubectl", "version", "--client"], capture=True).stdout.splitlines()[0])
    for port in REQUIRED_PORTS:
        check(f"port {port}", lambda port=port: "free" if port_is_free(port) else (_ for _ in ()).throw(
            CheckError(f"port {port} is already in use")))
    check("disk", lambda: f"{shutil.disk_usage(ROOT).free / 1024**3:.1f} GiB free" if shutil.disk_usage(ROOT).free >= MIN_DISK_BYTES
          else (_ for _ in ()).throw(CheckError(f"need at least {MIN_DISK_BYTES / 1024**3:.0f} GiB free")))
    check("memory", lambda: f"{available_memory_bytes() / 1024**3:.1f} GiB available" if available_memory_bytes() >= MIN_MEMORY_BYTES
          else (_ for _ in ()).throw(CheckError(f"need at least {MIN_MEMORY_BYTES / 1024**3:.0f} GiB available")))
    check("config parity", config_parity)

    failed = False
    for name, ok, detail in checks:
        print(f"{'OK' if ok else 'FAIL':<4} {name:<14} {detail}")
        failed = failed or not ok
    return not failed


def cluster_exists():
    result = run(["k3d", "cluster", "list", CLUSTER], check=False, capture=True)
    return result.returncode == 0 and CLUSTER in result.stdout


def kubectl(*args, namespaced=True, **kwargs):
    target = DeploymentTarget(kube_context=f"k3d-{CLUSTER}", namespace=NAMESPACE)
    return run(target.kubectl(*args, namespaced=namespaced), **kwargs)


def wait_rollout(name, timeout="240s"):
    kubectl("rollout", "status", f"deployment/{name}", f"--timeout={timeout}")


def wait_job(name, timeout="240s"):
    kubectl("wait", "--for=condition=complete", f"job/{name}", f"--timeout={timeout}")


def upload_smoke_fixture(hour, config):
    raw = ROOT / f"data/raw/{hour}.json.gz"
    if not raw.exists():
        run([sys.executable, "-m", "gh_ecosystem.ingest", "--hour", hour, "--config", str(config)])
    pod = kubectl("get", "pod", "-l", "app=minio", "-o", "jsonpath={.items[0].metadata.name}",
                  capture=True).stdout.strip()
    kubectl("cp", str(raw), f"{pod}:/tmp/{hour}.json.gz")
    kubectl("exec", pod, "--", "sh", "-c",
            f'mc alias set local http://127.0.0.1:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" && '
            f'mc cp /tmp/{hour}.json.gz local/raw/{hour}.json.gz')
    kubectl("exec", pod, "--", "sh", "-c",
            'mc alias set local http://127.0.0.1:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" && '
            'mc ls --json local')
    downloaded = kubectl("exec", pod, "--", "sh", "-c",
                         'mc alias set local http://127.0.0.1:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null && '
                         f'mc cat local/raw/{hour}.json.gz | wc -c', capture=True).stdout.strip()
    if not downloaded.isdigit() or int(downloaded) != raw.stat().st_size:
        raise CheckError(f"MinIO download size mismatch: local={raw.stat().st_size}, remote={downloaded!r}")


def read_buckets():
    pod = kubectl("get", "pod", "-l", "app=minio", "-o", "jsonpath={.items[0].metadata.name}",
                  capture=True).stdout.strip()
    output = kubectl("exec", pod, "--", "sh", "-c",
                     'mc alias set local http://127.0.0.1:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null && '
                     'mc ls --json local', capture=True).stdout
    buckets = []
    for line in output.splitlines():
        try:
            item = json.loads(line)
        except json.JSONDecodeError:
            continue
        if item.get("type") == "folder" and item.get("key"):
            buckets.append(item["key"].rstrip("/"))
    return sorted(buckets)


def trino_count():
    output = kubectl("exec", "deploy/trino", "--", "trino", "--execute",
                     "SELECT count(*) FROM tpch.tiny.nation", capture=True).stdout
    numbers = re.findall(r"\d+", output)
    if not numbers:
        raise CheckError(f"Trino returned no count: {output!r}")
    return int(numbers[-1])


def _trino_iceberg_probe():
    for _ in range(15):
        probe = kubectl("exec", "deploy/trino", "--", "trino", "--execute",
                        "SHOW SCHEMAS FROM iceberg", check=False, capture=True)
        detail = (probe.stderr or probe.stdout or "")
        if probe.returncode == 0 or "still initializing" not in detail:
            return probe
        time.sleep(2)
    return probe


def ensure_trino_iceberg_ready():
    probe = _trino_iceberg_probe()
    if probe.returncode != 0:
        kubectl("rollout", "restart", "deployment/trino")
        wait_rollout("trino", "300s")
        probe = _trino_iceberg_probe()
        if probe.returncode != 0:
            detail = (probe.stderr or probe.stdout or "").strip()
            raise CheckError(f"Trino iceberg catalog probe failed after restart:\n{detail}")


def superset_health():
    output = kubectl("exec", "deploy/superset", "--", "python", "-c",
                     "import urllib.request; print(urllib.request.urlopen('http://127.0.0.1:8088/health', timeout=10).read().decode())",
                     capture=True).stdout.strip()
    if not output:
        raise CheckError("Superset health returned an empty response")
    return output


def node_status():
    output = kubectl("get", "nodes", "-o", "json", namespaced=False, capture=True).stdout
    data = json.loads(output)
    nodes = []
    for item in data["items"]:
        conditions = {condition["type"]: condition["status"] for condition in item["status"]["conditions"]}
        nodes.append({"name": item["metadata"]["name"], "ready": conditions.get("Ready") == "True"})
    return nodes


def infrastructure_plan(settings):
    """Render the isolated AWS infrastructure inputs without applying them."""
    target = resolve_target(settings)
    if target.mode != "aws":
        raise ValueError("The infrastructure plan requires deployment.mode=aws")
    mounts = settings["deployment"].get("mounts", {})
    if not isinstance(mounts, dict):
        raise ValueError("deployment.mounts must be an object")
    host_paths = {}
    for volume in ("state", "scratch"):
        value = mounts.get(volume)
        if not isinstance(value, str):
            raise ValueError(f"Missing deployment.mounts.{volume}")
        path = PurePosixPath(value)
        if not path.is_absolute() or len(path.parts) < 3 or ".." in path.parts or ":" in value:
            raise ValueError(f"Invalid deployment.mounts.{volume}")
        host_paths[volume] = path
    state, scratch = host_paths.values()
    if state == scratch or state in scratch.parents or scratch in state.parents:
        raise ValueError("State and scratch must use distinct, non-overlapping mounts")

    ami_id = settings["deployment"].get("ami_id")
    if ami_id is not None and (not isinstance(ami_id, str) or not re.fullmatch(r"ami-[0-9a-f]{17}", ami_id)):
        raise ValueError("deployment.ami_id must be an explicit AMI ID")
    image_pins = settings["deployment"].get("image_pins")
    if image_pins is not None and (
        not isinstance(image_pins, dict)
        or set(image_pins) != {"spark", "superset", "k3s"}
        or not all(isinstance(image, str) and re.fullmatch(r"[^\s@]+@sha256:[0-9a-f]{64}", image)
                   for image in image_pins.values())
    ):
        raise ValueError("deployment.image_pins must specify Spark, Superset and k3s image digests")
    cluster = load_config(ROOT / "k8s/aws/k3d-config.yaml")
    if image_pins:
        cluster["image"] = image_pins["k3s"]
    cluster["metadata"] = {"name": target.cluster_name}
    cluster["volumes"] = [
        {"volume": f"{path}:/srv/gh/{volume}", "nodeFilters": ["server:*", "agent:*"]}
        for volume, path in host_paths.items()
    ]
    return {
        "kube_context": target.kube_context,
        "namespace": target.namespace,
        "k3d": cluster,
        "storage_class": load_config(ROOT / "k8s/aws/storage.yaml"),
        "image_pins": image_pins,
        "ami_id": ami_id,
    }


def up(config, hour, *, render=False):
    if not render and Path(config).resolve() == (ROOT / "config/local.yml").resolve():
        ensure_local_config()
    settings = load_config(config)
    if render:
        print(json.dumps(infrastructure_plan(settings), indent=2))
        return 0
    target = resolve_target(settings)
    if target.mode == "aws":
        target.require_active_context()
        plan = infrastructure_plan(settings)
        if plan["image_pins"] is None or plan["ami_id"] is None:
            raise ValueError("Set deployment.image_pins and deployment.ami_id before using the AWS profile")
        print(json.dumps(plan, indent=2))
        print("Infrastructure plan only. AWS storage and service bootstrap are separate.")
        return 0
    ensure_local_config()
    if not doctor(config):
        return 1
    if not cluster_exists():
        run(["k3d", "cluster", "create", "--config", str(ROOT / "k8s/k3d-config.yaml")])
    run(["docker", "build", "-t", SPARK_IMAGE, "-f", str(ROOT / "k8s/spark/Dockerfile"), str(ROOT / "k8s/spark")])
    run(["k3d", "image", "import", SPARK_IMAGE, "-c", CLUSTER])
    run(["docker", "build", "-t", SUPERSET_IMAGE, "-f", str(ROOT / "k8s/superset/Dockerfile"), str(ROOT / "k8s/superset")])
    run(["k3d", "image", "import", SUPERSET_IMAGE, "-c", CLUSTER])

    kubectl("apply", "-f", str(ROOT / "k8s/namespace.yaml"), namespaced=False)
    ensure_secret("minio-credentials", {
        "MINIO_ROOT_USER": os.environ.get("MINIO_ROOT_USER", "admin"),
        "MINIO_ROOT_PASSWORD": os.environ.get("MINIO_ROOT_PASSWORD", secrets.token_urlsafe(18)),
    })
    kubectl("apply", "-f", str(ROOT / "k8s/minio/minio.yaml"))
    wait_rollout("minio")
    kubectl("delete", "job", "minio-init", "--ignore-not-found=true")
    kubectl("apply", "-f", str(ROOT / "k8s/minio/init-buckets-job.yaml"))
    wait_job("minio-init")

    ensure_secret("postgres-credentials", {
        "POSTGRES_USER": os.environ.get("POSTGRES_USER", "iceberg"),
        "POSTGRES_PASSWORD": os.environ.get("POSTGRES_PASSWORD", secrets.token_urlsafe(18)),
    })
    kubectl("apply", "-f", str(ROOT / "k8s/postgres/postgres.yaml"))
    wait_rollout("postgres")
    kubectl("delete", "job", "postgres-init", "--ignore-not-found=true")
    kubectl("apply", "-f", str(ROOT / "k8s/postgres/init-job.yaml"))
    wait_job("postgres-init")

    kubectl("apply", "-f", str(ROOT / "k8s/spark/spark.yaml"))
    wait_rollout("spark-master")
    wait_rollout("spark-worker")
    kubectl("apply", "-f", str(ROOT / "k8s/trino/trino.yaml"))
    wait_rollout("trino", "300s")
    ensure_trino_iceberg_ready()
    ensure_secret("superset-secret", {
        "SUPERSET_SECRET_KEY": os.environ.get("SUPERSET_SECRET_KEY", secrets.token_urlsafe(32)),
        "SUPERSET_ADMIN_PASSWORD": os.environ.get("SUPERSET_ADMIN_PASSWORD", secrets.token_urlsafe(18)),
    })
    kubectl("apply", "-f", str(ROOT / "k8s/superset/superset.yaml"))
    wait_rollout("superset", "600s")

    upload_smoke_fixture(hour, config)
    kubectl("delete", "job", "spark-smoke", "--ignore-not-found=true")
    kubectl("apply", "-f", str(ROOT / "k8s/spark/smoke-job.yaml"))
    wait_job("spark-smoke", "600s")
    logs = kubectl("logs", "job/spark-smoke", capture=True).stdout
    match = re.search(r"SMOKE_EVENTS=(\d+)", logs)
    if not match:
        raise CheckError(f"Spark smoke result missing from logs:\n{logs[-4000:]}")
    spark_events = int(match.group(1))

    trino_rows = trino_count()
    health = superset_health()
    nodes = node_status()
    if len(nodes) != 3 or not all(node["ready"] for node in nodes):
        raise CheckError(f"expected 3 Ready nodes, got {nodes}")
    buckets = read_buckets()
    if set(buckets) != {"raw", "bronze", "silver", "gold"}:
        raise CheckError(f"unexpected buckets: {buckets}")

    evidence = {
        "issue": "https://github.com/vincentlalo-long/mining-opensource-project/issues/2",
        "run_id": str(uuid.uuid4()),
        "recorded_at": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        "cluster": CLUSTER,
        "namespace": NAMESPACE,
        "config": str(config),
        "smoke_hour": hour,
        "nodes": nodes,
        "buckets": buckets,
        "spark_events": spark_events,
        "trino_nation_rows": trino_rows,
        "superset_health": health,
        "status": "complete",
    }
    path = ROOT / "results/issue_2_smoke.json"
    path.write_text(json.dumps(evidence, indent=2) + "\n", encoding="utf-8")
    print(f"Platform evidence: {path.relative_to(ROOT)}; run_id={evidence['run_id']}")
    return 0


def down(config):
    if resolve_target(load_config(config)).mode == "aws":
        raise CheckError("AWS teardown is not supported by the local cluster lifecycle")
    if not cluster_exists():
        print(f"cluster {CLUSTER} does not exist")
        return 0
    run(["k3d", "cluster", "delete", CLUSTER])
    return 0


def check_profile_switch(target, jobs, pods):
    for job in jobs:
        metadata = job.get("metadata", {})
        name = metadata.get("name", "")
        if (metadata.get("labels", {}).get("app") != "gh-spark-driver"
                and not name.startswith(("bronze-", "silver-", "gold-", "exp-", "fault-", "spark-smoke"))):
            continue
        status = job.get("status", {})
        terminal = any(condition.get("status") == "True" and condition.get("type") in {"Complete", "Failed"}
                       for condition in status.get("conditions", []))
        if not terminal:
            raise CheckError("A Spark driver is active or pending; drain it before switching profiles")
    for pod in pods:
        if (pod.get("metadata", {}).get("namespace") != target.namespace
                and pod.get("status", {}).get("phase") not in {"Failed", "Succeeded"}):
            raise CheckError("Another Spark worker pool is active; drain it before switching profiles")


def _aws_host_capacity():
    """Read live host and cgroup limits without cloud metadata or APIs."""
    if sys.platform != "linux" or Path("/sys/class/dmi/id/sys_vendor").read_text().strip() != "Amazon EC2":
        raise CheckError("Production worker profiles can only be applied on the target EC2 host")
    cpu = len(os.sched_getaffinity(0))
    ram = os.sysconf("SC_PHYS_PAGES") * os.sysconf("SC_PAGE_SIZE")
    cg_root = Path("/sys/fs/cgroup")
    relative = next((line[3:].lstrip("/") for line in Path("/proc/self/cgroup").read_text().splitlines()
                     if line.startswith("0::")), None)
    if relative is None:
        raise CheckError("Cannot prove the AWS process resource boundary without cgroup v2")
    cg_path = cg_root / relative
    for group in (cg_path, *cg_path.parents):
        if group != cg_root and cg_root not in group.parents:
            break
        cpu_limit = group / "cpu.max"
        if cpu_limit.is_file():
            quota, interval = cpu_limit.read_text().split()
            if quota != "max":
                cpu = min(cpu, int(quota) // int(interval))
        memory_limit = group / "memory.max"
        if memory_limit.is_file():
            limit = memory_limit.read_text().strip()
            if limit != "max":
                ram = min(ram, int(limit))
    return cpu, ram / 1024**3


def worker_profile_plan(settings, name=None, workers=None):
    target = resolve_target(settings)
    if target.mode != "aws":
        raise ValueError("Worker profile rendering requires deployment.mode=aws")
    spark = settings["spark"]
    definitions = load_config(ROOT / spark["profile_config"])
    profile = resolve_profile(definitions, name, workers)
    if not re.fullmatch(r"spark://[a-zA-Z0-9.-]+:[0-9]+", spark["master"]):
        raise ValueError("The worker profile requires a Spark Standalone master service")
    worker = load_config(ROOT / "k8s/aws/spark.yaml")
    worker["metadata"]["namespace"] = target.namespace
    worker["spec"]["replicas"] = profile.workers
    worker["spec"]["template"]["metadata"]["annotations"] = {
        "gh-ecosystem/profile": profile.name, "gh-ecosystem/workers": str(profile.workers),
        "gh-ecosystem/executor-cores": str(profile.cores), "gh-ecosystem/executor-heap": f"{profile.heap_gib}g",
    }
    container = worker["spec"]["template"]["spec"]["containers"][0]
    pins = settings["deployment"].get("image_pins") or {}
    container["image"] = pins.get("spark", SPARK_IMAGE)
    container["env"].extend(aws_s3_pod_environment(settings))
    if rotating_profile(settings):
        volume, mount = profile_mount(aws_warehouse_scope(settings))
        worker["spec"]["template"]["spec"]["volumes"].append(volume)
        container["volumeMounts"].append(mount)
    container["args"] = [spark["master"], "--webui-port", "8081", "--cores", str(profile.cores),
                         "--memory", f"{profile.heap_gib}g"]
    limits = {"cpu": str(profile.cores), "memory": f"{profile.memory_gib}Gi"}
    container["resources"] = {"requests": limits, "limits": limits}
    return target, profile, worker


def registered_worker_profile(workers, profile):
    active = [worker for worker in workers if worker.get("state") == "ALIVE"]
    return len(active) == profile.workers and all(
        worker.get("cores") == profile.cores and worker.get("memory") == profile.heap_gib * 1024
        for worker in active
    )


def switch_profile(config, name=None, workers=None, *, apply=False, drain=False):
    settings = load_config(config)
    target, profile, worker = worker_profile_plan(settings, name, workers)
    if drain and not apply:
        raise ValueError("Draining an AWS worker pool requires explicit apply")
    if not apply:
        print(json.dumps({"worker": worker, "spark": profile.spark_settings()}, indent=2))
        return 0
    infrastructure = infrastructure_plan(settings)
    if not infrastructure["image_pins"] or not infrastructure["ami_id"]:
        raise CheckError("AWS worker apply requires explicit image digests and AMI ID")
    profile.remaining(*_aws_host_capacity())
    target.require_active_context()

    def query(*arguments, namespaced=False):
        response = run(target.kubectl("--request-timeout=10s", *arguments, namespaced=namespaced), capture=True)
        return json.loads(response.stdout)["items"]

    script = ("import urllib.request; "
              "print(urllib.request.urlopen('http://127.0.0.1:8080/json/', timeout=5).read().decode())")
    master = settings["deployment"].get("spark_master_deployment", "spark-master")
    if not isinstance(master, str) or not re.fullmatch(r"[a-z](?:[a-z0-9-]{0,61}[a-z0-9])?", master):
        raise ValueError("Invalid deployment.spark_master_deployment")

    def master_status():
        result = run(target.kubectl("--request-timeout=10s", "exec", f"deploy/{master}",
                                   "--", "python3", "-c", script), capture=True)
        info = json.loads(result.stdout)
        if not isinstance(info.get("activeapps"), list) or not isinstance(info.get("workers"), list):
            raise CheckError("Cannot verify applications and workers registered at the Spark master")
        return info

    with profile_admission_lock(settings):
        jobs = query("get", "jobs", "-A", "-o", "json")
        pods = query("get", "pods", "-A", "-l", "app=spark-worker", "-o", "json")
        check_profile_switch(target, jobs, pods)
        active_drivers = query("get", "pods", "-A", "-l", "app=gh-spark-driver", "-o", "json")
        if any(pod.get("status", {}).get("phase") not in {"Succeeded", "Failed"} for pod in active_drivers):
            raise CheckError("A Spark driver pod is active or pending")
        if master_status()["activeapps"]:
            raise CheckError("The Spark master reports active applications")
        deployments = query("get", "deployments", "--field-selector=metadata.name=spark-worker",
                            "-o", "json", namespaced=True)
        if any(item.get("metadata", {}).get("labels", {}).get("gh-ecosystem-profile") != "managed"
               for item in deployments):
            raise CheckError("Refusing to replace a worker deployment outside the managed AWS profile")
        if drain:
            if deployments:
                run(target.kubectl("scale", "deployment/spark-worker", "--replicas=0", "--timeout=120s"))
                run(target.kubectl("rollout", "status", "deployment/spark-worker", "--timeout=120s"))
                deadline = time.monotonic() + 60
                while query("get", "pods", "-l", "app=spark-worker", "-o", "json", namespaced=True):
                    if time.monotonic() >= deadline:
                        raise CheckError("Old Spark worker pods did not drain")
                    time.sleep(2)
            return 0
        if pods or any(item.get("spec", {}).get("replicas", 0) for item in deployments):
            raise CheckError("Drain all old Spark workers before applying a new profile")
        if rotating_profile(settings):
            require_profile_ready(target, aws_warehouse_scope(settings))
            secret_version = ROTATING_PROFILE
        else:
            _, secret_version = aws_s3_secret_state(settings, target)
        worker["spec"]["template"]["metadata"]["annotations"][S3_SECRET_VERSION_ANNOTATION] = secret_version
        run(target.kubectl("--request-timeout=10s", "apply", "-f", "-"),
            input_bytes=json.dumps(worker).encode())
        run(target.kubectl("rollout", "status", "deployment/spark-worker", "--timeout=180s"))
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            if registered_worker_profile(master_status()["workers"], profile):
                return 0
            time.sleep(2)
        raise CheckError("A ready worker failed to register with the requested Spark allocation")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", default=ROOT / "config/dev.yml", type=Path)
    subparsers = parser.add_subparsers(dest="command", required=True)
    subparsers.add_parser("doctor", help="check docker, k3d, kubectl, ports, disk and memory")
    up_parser = subparsers.add_parser("up", help="create the cluster and run the smoke checks")
    up_parser.add_argument("--hour", default=DEFAULT_HOUR)
    up_parser.add_argument("--render", action="store_true", help="render AWS infrastructure without accessing Kubernetes")
    subparsers.add_parser("down", help="delete the k3d cluster")
    profile_parser = subparsers.add_parser("spark-profile", help="render or switch an admitted Spark worker profile")
    profile_parser.add_argument("--profile")
    profile_parser.add_argument("--workers", type=int)
    profile_parser.add_argument("--apply", action="store_true")
    profile_parser.add_argument("--drain", action="store_true")
    args = parser.parse_args(argv)
    try:
        if args.command == "doctor":
            return 0 if doctor(args.config) else 1
        if args.command == "up":
            return up(args.config, args.hour, render=args.render)
        if args.command == "spark-profile":
            return switch_profile(args.config, args.profile, args.workers, apply=args.apply, drain=args.drain)
        if args.command == "down":
            return down(args.config)
    except (CheckError, ValueError, OSError, subprocess.TimeoutExpired) as error:
        print(f"FAIL: {error}")
        return 1
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
