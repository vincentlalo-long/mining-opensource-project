"""Shared Spark runtime adapter for bronze, silver and gold: pinned Docker local Spark or k3d driver Job."""

import argparse
from contextlib import nullcontext
import base64
import copy
import csv
import io
import json
import os
import re
import shutil
import subprocess
import tempfile
import time
import urllib.request
import uuid
import zipfile
from datetime import datetime, timedelta, timezone
from pathlib import Path

from gh_ecosystem.bronze import record_evidence as record_bronze_evidence, resolve_path
from gh_ecosystem.gold.driver import record_gold_evidence
from gh_ecosystem.ingest import EXPERIMENT_COLUMNS, MANIFEST_COLUMNS, load_config, read_csv, read_manifest, write_csv
from gh_ecosystem.deployment import (
    S3_SECRET_VERSION_ANNOTATION, DeploymentTarget, aws_s3_secret_state, inspect_catalog_secret,
    profile_admission_lock, resolve_profile, resolve_target,
)
from gh_ecosystem.platform import CLUSTER, ROOT, SPARK_IMAGE
from gh_ecosystem.silver.driver import record_silver_evidence
from gh_ecosystem.spark_runtime import (
    aws_s3_pod_environment, aws_warehouse_scope, iceberg_warehouse, sql_identifier,
)


# Backwards-compatible alias used by existing tests
record_evidence = record_bronze_evidence

JOB_SPECS = {
    "exp-025": {
        "script": "jobs/run_exp_025.py", "runtime_script": "run_exp_025.py",
        "marker": "EXP_025_RESULT=", "evidence_section": None,
        "needs_manifest": False, "supports_hour": False, "recorder": None,
    },
    "demo-reset": {
        "script": "jobs/reset_demo.py", "runtime_script": "reset_demo.py",
        "marker": "DEMO_RESET_RESULT=", "evidence_section": None,
        "needs_manifest": False, "supports_hour": False, "recorder": None,
    },
    "bronze": {
        "script": "jobs/build_bronze.py",
        "runtime_script": "build_bronze.py",
        "marker": "BRONZE_RESULT=",
        "evidence_section": "bronze",
        "needs_manifest": True,
        "supports_hour": True,
        "recorder": record_bronze_evidence,
    },
    "silver": {
        "script": "jobs/build_silver.py",
        "runtime_script": "build_silver.py",
        "marker": "SILVER_RESULT=",
        "evidence_section": "silver",
        "needs_manifest": False,
        "supports_hour": False,
        "recorder": record_silver_evidence,
    },
    "gold": {
        "script": "jobs/build_gold.py",
        "runtime_script": "build_gold.py",
        "marker": "GOLD_RESULT=",
        "evidence_section": "gold",
        "needs_manifest": False,
        "supports_hour": False,
        "recorder": record_gold_evidence,
    },
    "exp-001": {
        "script": "jobs/run_exp_001.py",
        "runtime_script": "run_exp_001.py",
        "marker": "EXP001_RESULT=",
        "evidence_section": None,
        "needs_manifest": True,
        "supports_hour": False,
        "recorder": None,
    },
    "exp-022": {
        "script": "jobs/run_exp_022.py",
        "runtime_script": "run_exp_022.py",
        "marker": "EXP_022_RESULT=",
        "evidence_section": None,
        "needs_manifest": False,
        "supports_hour": False,
        "recorder": None,
    },
    "exp-023": {
        "script": "jobs/run_exp_023.py",
        "runtime_script": "run_exp_023.py",
        "marker": "EXP_023_RESULT=",
        "evidence_section": None,
        "needs_manifest": False,
        "supports_hour": False,
        "recorder": None,
    },
}


def job_spec(job):
    if job not in JOB_SPECS:
        raise ValueError(f"Unsupported Spark job: {job!r}; expected one of {sorted(JOB_SPECS)}")
    return JOB_SPECS[job]


def run(command, *, capture=False, env=None, input_text=None, check=True):
    result = subprocess.run(command, cwd=ROOT, env=env, input=input_text,
                            text=True, capture_output=capture, check=False)
    if check and result.returncode:
        raise RuntimeError(f"{command[0]} failed ({result.returncode}): " +
                           (result.stderr or result.stdout or "see command output")[-5000:])
    return result


def kube(*args, target=None, serving=False, **kwargs):
    return run((target or DeploymentTarget()).kubectl(*args, serving=serving), **kwargs)


def require_aws_catalog_credentials(config, target):
    """Check scoped Secret references without printing credential values."""
    from gh_ecosystem.aws_credentials import ROTATING_PROFILE, require_profile_ready, rotating_profile

    iceberg_warehouse(config)
    scope = aws_warehouse_scope(config)
    timeout = config["spark"]["job_timeout_seconds"]
    margin = config["deployment"].get("credential_margin_seconds", 300)
    if type(timeout) is not int or timeout <= 0 or type(margin) is not int or margin < 0:
        raise ValueError("AWS credentials require a positive job timeout and a non-negative expiry margin")

    if rotating_profile(config):
        require_profile_ready(target, scope, margin)
        inspect_catalog_secret(target, scope, "jdbc")
        return ROTATING_PROFILE

    s3_secret = f"gh-{scope}-s3-writer"
    expires, version = aws_s3_secret_state(config, target)
    try:
        expiry = datetime.fromisoformat(expires[:-1] + "+00:00" if expires.endswith("Z") else expires)
        if expiry.tzinfo is None:
            raise ValueError("missing offset")
    except ValueError:
        raise ValueError(f"Scoped Secret {s3_secret} has an invalid expiration timestamp") from None
    if expiry <= datetime.now(timezone.utc) + timedelta(seconds=timeout + margin):
        raise ValueError(f"Scoped Secret {s3_secret} expires too soon for the configured stage")
    inspect_catalog_secret(target, scope, "jdbc")
    return version


def host_path(value):
    """Resolve paths from the documented /workspace cluster bundle on the submit host."""
    if value.startswith("/workspace/"):
        return ROOT / value[len("/workspace/"):]
    return resolve_path(value)


def docker_config(config, service_ips=None):
    adapted = copy.deepcopy(config)
    replacements = {"localhost": "host.docker.internal", "127.0.0.1": "host.docker.internal"}
    if service_ips:
        for section, key, service in (("storage", "s3_endpoint", "minio"),
                                      ("iceberg", "jdbc_uri", "postgres")):
            adapted[section][key] = re.sub(r"(?<=//)(localhost|127\.0\.0\.1)(?=:)",
                                           service_ips[service], adapted[section][key])
    else:
        for section, key in (("storage", "s3_endpoint"), ("iceberg", "jdbc_uri")):
            for host, replacement in replacements.items():
                adapted[section][key] = adapted[section][key].replace("//" + host + ":", "//" + replacement + ":")
    return adapted


def spark_arguments(config):
    settings = config["spark"]
    return ["--master", settings["master"], "--driver-memory", settings["driver_memory"],
            "--executor-memory", settings["executor_memory"],
            "--executor-cores", str(settings["executor_cores"]),
            "--num-executors", str(settings["executor_instances"])]


def memory_mib(value):
    match = re.fullmatch(r"([1-9][0-9]*)([kmgt])", value.lower())
    if not match:
        raise ValueError(f"Invalid Spark memory size: {value!r}; use an integer with k/m/g/t")
    size = int(match[1]) * 1024 ** ("kmgt".index(match[2]) + 1)
    return (size + 1024**2 - 1) // 1024**2


def cluster_job(config, name, hour=None, *, job="bronze", target=None):
    from gh_ecosystem.aws_credentials import profile_mount, rotating_profile

    spec = job_spec(job)
    target = target or resolve_target(config)
    memory = memory_mib(config["spark"]["driver_memory"]) + memory_mib(config["spark"]["driver_memory_overhead"])
    driver_cpu = str(config["spark"].get("driver_cores", 2))
    image = SPARK_IMAGE
    if target.mode == "aws":
        image = (config["deployment"].get("image_pins") or {}).get("spark")
        if not isinstance(image, str) or not re.fullmatch(r"[^\s@]+@sha256:[0-9a-f]{64}", image):
            raise ValueError("AWS Spark driver requires a pinned Spark image digest")
    args = spark_arguments(config) + [
        "--conf", "spark.driver.host=$(POD_IP)",
        "--conf", "spark.driver.bindAddress=0.0.0.0",
        "/runtime/" + spec["runtime_script"],
        "--config", "/runtime/config.json",
    ]
    if hour and spec["supports_hour"]:
        args += ["--hour", hour]
    variables = [{"name": "POD_IP", "valueFrom": {"fieldRef": {"fieldPath": "status.podIP"}}},
                 {"name": "PYTHONPATH", "value": "/runtime/package.zip"},
                 {"name": "TZ", "value": "UTC"}]
    jdbc_secret = "postgres-credentials"
    storage_bindings = (
        (config["storage"], "s3_access_key_env", "minio-credentials", "MINIO_ROOT_USER"),
        (config["storage"], "s3_secret_key_env", "minio-credentials", "MINIO_ROOT_PASSWORD"),
    )
    volumes = [{"name": "input", "configMap": {"name": name + "-input"}}]
    mounts = [{"name": "input", "mountPath": "/runtime", "readOnly": True}]
    if target.mode == "aws":
        iceberg_warehouse(config)
        variables.extend(aws_s3_pod_environment(config))
        scope = aws_warehouse_scope(config)
        if rotating_profile(config):
            profile_volume, profile_volume_mount = profile_mount(scope)
            volumes.append(profile_volume)
            mounts.append(profile_volume_mount)
        jdbc_secret = f"gh-{scope}-jdbc-writer"
        storage_bindings = ()
    jdbc_bindings = (
        (config["iceberg"], "jdbc_user_env", jdbc_secret, "POSTGRES_USER"),
        (config["iceberg"], "jdbc_password_env", jdbc_secret, "POSTGRES_PASSWORD"),
    )
    for settings, field, secret, key in (*storage_bindings, *jdbc_bindings):
        variables.append({"name": settings[field], "valueFrom": {"secretKeyRef": {"name": secret, "key": key}}})
    return {"apiVersion": "batch/v1", "kind": "Job", "metadata": {"name": name, "namespace": target.namespace,
                                                                      "labels": {"app": "gh-spark-driver"}},
            "spec": {"backoffLimit": 0, "activeDeadlineSeconds": config["spark"]["job_timeout_seconds"],
                     "ttlSecondsAfterFinished": 3600,
                     "template": {"metadata": {"labels": {"app": "gh-spark-driver"}},
                                  "spec": {"restartPolicy": "Never", "enableServiceLinks": False,
                        "automountServiceAccountToken": False,
                        "containers": [{"name": job, "image": image, "imagePullPolicy": "IfNotPresent",
                            "command": ["/opt/spark/bin/spark-submit"], "args": args, "env": variables,
                            "volumeMounts": mounts,
                            "resources": {"requests": {"cpu": driver_cpu if target.mode == "aws" else "250m", "memory": f"{memory}Mi"},
                                          "limits": {"cpu": driver_cpu if target.mode == "aws" else "2", "memory": f"{memory}Mi"}}}],
                        "volumes": volumes}}}}


def parse_result(logs, *, marker="BRONZE_RESULT="):
    matches = [line.split(marker, 1)[1] for line in logs.splitlines() if marker in line]
    part_marker = marker.rstrip("=") + "_PART="
    parts = [line.split(part_marker, 1)[1] for line in logs.splitlines() if part_marker in line]
    if parts and not matches:
        payload = []
        offset = 0
        for part in parts:
            position, chunk = part.split(":", 1)
            if position != str(offset):
                raise ValueError("Missing or out-of-order Spark result chunk")
            payload.append(chunk)
            offset += len(chunk)
        matches = ["".join(payload)]
    if len(matches) != 1:
        raise ValueError(f"Expected exactly one {marker.rstrip('=')} in Spark logs")
    result = json.loads(matches[0])
    if result.get("status") != "success":
        raise ValueError(f"Spark did not report a successful commit for {marker.rstrip('=')}")
    return result


def check_trino_count(result, count):
    if count != result["table_count"]:
        raise ValueError(f"Spark/Trino count mismatch: Spark={result['table_count']}, Trino={count}")


def _adapt_container_paths(adapted, job):
    adapted["inspection"]["experiments_path"] = f"/tmp/{job}/experiments.csv"
    section = job_spec(job)["evidence_section"]
    if section and section in adapted:
        adapted[section]["evidence_path"] = f"/tmp/{job}/evidence.json"
    return adapted


def cluster_configmap(config, name, hour, owner_uid, *, job="bronze", target=None):
    spec = job_spec(job)
    adapted = _adapt_container_paths(copy.deepcopy(config), job)
    adapted["inspection"]["contract_path"] = "/runtime/contract.json"
    package = io.BytesIO()
    with zipfile.ZipFile(package, "w", zipfile.ZIP_DEFLATED) as archive:
        for path in (ROOT / "src/gh_ecosystem").rglob("*.py"):
            archive.write(path, path.relative_to(ROOT / "src").as_posix())
    data = {
        "config.json": json.dumps(adapted),
        "contract.json": host_path(config["inspection"]["contract_path"]).read_text(encoding="utf-8"),
        spec["runtime_script"]: (ROOT / spec["script"]).read_text(encoding="utf-8"),
    }
    if spec["needs_manifest"]:
        adapted["inspection"]["manifest_path"] = "/runtime/manifest.csv"
        data["config.json"] = json.dumps(adapted)
        manifest = read_manifest(host_path(config["inspection"]["manifest_path"]))
        if hour and (hour not in manifest or manifest[hour]["status"] != "ok"):
            raise ValueError(f"Raw hour {hour} is not verified; run make ingest HOUR={hour}")
        selected = [manifest[hour]] if hour else [r for r in manifest.values() if r["status"] == "ok"]
        stream = io.StringIO()
        writer = csv.DictWriter(stream, fieldnames=MANIFEST_COLUMNS, lineterminator="\n")
        writer.writeheader()
        writer.writerows(selected)
        data["manifest.csv"] = stream.getvalue()
    configmap = {"apiVersion": "v1", "kind": "ConfigMap", "metadata": {
                    "name": name + "-input", "namespace": (target or resolve_target(config)).namespace,
                    "ownerReferences": [{"apiVersion": "batch/v1", "kind": "Job", "name": name, "uid": owner_uid}]},
                 "data": data,
                 "binaryData": {"package.zip": base64.b64encode(package.getvalue()).decode()}}
    if len(json.dumps(configmap).encode()) >= 1024**2:
        raise ValueError(f"{job.title()} inputs exceed the 1 MiB ConfigMap limit; submit a smaller batch")
    return configmap


def validate_worker_deployment(config, deployment, *, secret_version=None):
    from gh_ecosystem.aws_credentials import SESSION_KEYS, profile_mount, rotating_profile

    spark = config["spark"]
    labels = deployment["metadata"].get("labels", {})
    if labels.get("gh-ecosystem-profile") != "managed":
        raise ValueError("The Spark worker deployment is outside the managed AWS profile")
    spec = deployment["spec"]
    annotations = spec["template"]["metadata"].get("annotations", {})
    if secret_version is not None and annotations.get(S3_SECRET_VERSION_ANNOTATION) != secret_version:
        raise ValueError("Spark workers must roll out with the current scoped S3 Secret")
    workers = spark["executor_instances"]
    if (spec.get("replicas") != workers or annotations.get("gh-ecosystem/workers") != str(workers)
            or annotations.get("gh-ecosystem/executor-cores") != str(spark["executor_cores"])
            or annotations.get("gh-ecosystem/executor-heap") != spark["executor_memory"]):
        raise ValueError("The applied worker count, cores or advertised heap do not match Spark settings")
    definitions = load_config(host_path(spark["profile_config"]))
    profile = resolve_profile(definitions, annotations.get("gh-ecosystem/profile"), workers)
    if any(spark.get(name) != value for name, value in profile.spark_settings().items()):
        raise ValueError("Spark driver or executor configuration does not match the admitted profile")
    containers = spec["template"]["spec"]["containers"]
    worker = next((container for container in containers if container["name"] == "spark-worker"), {})
    if config.get("deployment", {}).get("mode") == "aws":
        expected = aws_s3_pod_environment(config)
        names = {entry["name"] for entry in expected}
        actual = [entry for entry in worker.get("env", []) if entry.get("name") in names]
        if actual != expected:
            raise ValueError("Spark worker credentials do not match the selected warehouse scope")
        if rotating_profile(config):
            volume, mount = profile_mount(aws_warehouse_scope(config))
            if (volume not in spec["template"]["spec"].get("volumes", [])
                    or mount not in worker.get("volumeMounts", [])
                    or any(entry["name"] in SESSION_KEYS for entry in worker.get("env", []))):
                raise ValueError("Spark workers must use only the scoped rotating profile volume")
    args = worker.get("args", [])
    limits = {"cpu": str(profile.cores), "memory": f"{profile.memory_gib}Gi"}
    if (args[:1] != [spark["master"]] or args[-4:] !=
            ["--cores", str(profile.cores), "--memory", spark["executor_memory"]]
            or worker.get("resources") != {"requests": limits, "limits": limits}):
        raise ValueError("Actual worker launch resources or advertised heap differ from the admitted profile")
    status = deployment.get("status", {})
    if (status.get("replicas") != workers or status.get("observedGeneration") != deployment["metadata"].get("generation")
            or status.get("updatedReplicas") != workers or status.get("readyReplicas") != workers):
        raise ValueError("The managed Spark worker rollout is not ready")


def cluster_submit(config, hour=None, *, job="bronze"):
    target = resolve_target(config)
    target.require_active_context()
    timeout = config["spark"].get("job_timeout_seconds_by_stage", {}).get(job)
    if timeout is not None:
        if type(timeout) is not int or timeout <= 0:
            raise ValueError(f"Spark job timeout for {job} must be a positive integer")
        config = {**config, "spark": {**config["spark"], "job_timeout_seconds": timeout}}
    lease = profile_admission_lock(config) if target.mode == "aws" else nullcontext()
    with lease:
        return _run_cluster_job(config, target, hour, job)


def _run_cluster_job(config, target, hour, job):
    if target.mode == "aws" and config["deployment"].get("warehouse_scope") == "demo":
        from gh_ecosystem.demo import validate_demo_config
        validate_demo_config(config)
    def submit_kube(*args, **kwargs):
        return kube(*args, target=target, **kwargs)

    spec = job_spec(job)
    name = f"{job}-" + uuid.uuid4().hex[:10]
    if target.mode == "aws":
        secret_version = require_aws_catalog_credentials(config, target)
        deployment = submit_kube("get", "deployment/spark-worker", "-o", "json", capture=True)
        validate_worker_deployment(config, json.loads(deployment.stdout), secret_version=secret_version)
    # Validate the input bound before creating any Kubernetes resources.
    inputs = cluster_configmap(config, name, hour, "pending", job=job, target=target)
    submit_kube("create", "-f", "-", input_text=json.dumps(cluster_job(config, name, hour, job=job, target=target)))
    try:
        job_obj = json.loads(submit_kube("get", "job", name, "-o", "json", capture=True).stdout)
        inputs["metadata"]["ownerReferences"][0]["uid"] = job_obj["metadata"]["uid"]
        # Unique names and create avoid kubectl's last-applied annotation size limit.
        submit_kube("create", "-f", "-", input_text=json.dumps(inputs))
    except Exception:
        submit_kube("delete", "job", name, "--ignore-not-found=true", check=False)
        raise
    deadline = time.monotonic() + config["spark"]["job_timeout_seconds"]
    while time.monotonic() < deadline:
        status = json.loads(submit_kube("get", "job", name, "-o", "json", capture=True).stdout).get("status", {})
        if status.get("succeeded") or status.get("failed"):
            logs = submit_kube("logs", "job/" + name, capture=True).stdout
            print(logs, end="", flush=True)
            if status.get("failed"):
                raise RuntimeError(f"Spark driver Job {name} failed; inspect kubectl logs job/{name} -n {target.namespace}")
            result = parse_result(logs, marker=spec["marker"])
            result["driver_job"] = name
            return result
        time.sleep(2)
    raise TimeoutError(f"Spark driver Job {name} exceeded spark.job_timeout_seconds")


def local_environment(config):
    env = os.environ.copy()
    for section, fields, secret, secret_keys in (
        ("storage", ("s3_access_key_env", "s3_secret_key_env"), "minio-credentials", ("MINIO_ROOT_USER", "MINIO_ROOT_PASSWORD")),
        ("iceberg", ("jdbc_user_env", "jdbc_password_env"), "postgres-credentials", ("POSTGRES_USER", "POSTGRES_PASSWORD")),
    ):
        missing = [field for field in fields if not env.get(config[section][field])]
        if missing and shutil.which("kubectl"):
            data = kube("get", "secret", secret, "-o", "json", capture=True, check=False)
            if data.returncode == 0:
                values = json.loads(data.stdout)["data"]
                for field, key in zip(fields, secret_keys):
                    if field in missing:
                        env[config[section][field]] = base64.b64decode(values[key]).decode()
    required = [config[section][field] for section, fields in
                (("storage", ("s3_access_key_env", "s3_secret_key_env")),
                 ("iceberg", ("jdbc_user_env", "jdbc_password_env"))) for field in fields]
    missing = [key for key in required if not env.get(key)]
    if missing:
        raise ValueError("Missing credential variables: " + ", ".join(missing) + "; set them or run make up")
    return env, required


def docker_submit(config, config_path, hour, env, credential_names, *, job="bronze"):
    spec = job_spec(job)
    if run(["docker", "image", "inspect", SPARK_IMAGE], capture=True, check=False).returncode:
        raise ValueError(f"Missing {SPARK_IMAGE}; run make up to build the Spark runtime")
    ips = None
    network = []
    node = "k3d-" + CLUSTER + "-server-0"
    context = run(["kubectl", "config", "current-context"], capture=True, check=False).stdout.strip() if shutil.which("kubectl") else ""
    if context == "k3d-" + CLUSTER and run(["docker", "inspect", node], capture=True, check=False).returncode == 0:
        ips = {service: kube("get", "service", service, "-o", "jsonpath={.spec.clusterIP}", capture=True).stdout
               for service in ("minio", "postgres")}
        network = ["--network", "container:" + node]
    adapted = _adapt_container_paths(docker_config(config, ips), job)
    if ips is None:
        network += ["--add-host=host.docker.internal:host-gateway"]
    directory = ROOT / "data/runtime"
    directory.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=directory) as temporary:
        path = Path(temporary) / "config.json"
        path.write_text(json.dumps(adapted), encoding="utf-8")
        Path(temporary).chmod(0o755)
        path.chmod(0o644)
        command = ["docker", "run", "--rm", *network, "--env", "TZ=UTC", "--mount", f"type=bind,src={ROOT},dst=/workspace", "-w", "/workspace"]
        for key in credential_names:
            command += ["--env", key]
        command += [SPARK_IMAGE, "/opt/spark/bin/spark-submit", *spark_arguments(config),
                    spec["script"], "--config", "/workspace/" + path.relative_to(ROOT).as_posix()]
        if hour and spec["supports_hour"]:
            command += ["--hour", hour]
        completed = run(command, env=env, capture=True, check=False)
        print(completed.stdout, end="", flush=True)
        if completed.stderr:
            print(completed.stderr, end="", flush=True)
        if completed.returncode:
            raise RuntimeError(f"Spark Docker job failed ({completed.returncode}); see driver logs above")
        return parse_result(completed.stdout, marker=spec["marker"])


def _trino_table_name(config, table):
    catalog = sql_identifier(resolve_target(config).trino_catalog)
    # Trino uses double quotes for identifiers, Spark uses backticks.
    return (catalog + "." + ".".join(sql_identifier(p) for p in table.split(".")[-2:])).replace("`", '"')


def trino_query(config, query):
    target = resolve_target(config)
    target.require_active_context()
    resource = f"deploy/{target.trino_deployment}"
    if shutil.which("kubectl") and kube("get", resource, target=target, serving=True,
                                       capture=True, check=False).returncode == 0:
        output = kube("exec", resource, "--", "trino", "--output-format", "CSV_UNQUOTED", "--execute", query,
                      target=target, serving=True, capture=True).stdout.strip()
        lines = [line for line in output.splitlines() if line.strip()]
        if not lines:
            raise ValueError("Trino returned empty output")
        return [row for row in csv.reader(lines)]
    if target.mode == "aws":
        raise ValueError("Configured Trino deployment is unavailable in the selected context")
    trino_url = config["bronze"]["trino_url"]
    request = urllib.request.Request(trino_url.rstrip("/") + "/v1/statement",
                                     data=query.encode(), headers={"X-Trino-User": "gh-spark-check"}, method="POST")
    rows = []
    while True:
        with urllib.request.urlopen(request, timeout=30) as response:
            page = json.load(response)
        if "error" in page:
            raise ValueError("Trino verification failed: " + page["error"]["message"])
        if page.get("data"):
            rows.extend(page["data"])
        if "nextUri" not in page:
            break
        request = urllib.request.Request(page["nextUri"], headers={"X-Trino-User": "gh-spark-check"})
    if not rows:
        raise ValueError("Trino returned no rows")
    return rows


def trino_count(config, table):
    rows = trino_query(config, "SELECT count(*) FROM " + _trino_table_name(config, table))
    return int(rows[0][0])


def trino_gold_totals(config, table):
    rows = trino_query(
        config,
        "SELECT count(*), coalesce(sum(event_count), 0) FROM " + _trino_table_name(config, table),
    )
    return int(rows[0][0]), int(rows[0][1])


def verify_trino(config, result, job="bronze"):
    if job == "bronze":
        count = trino_count(config, result["table"])
        check_trino_count(result, count)
        result["trino_count"] = count
        return f"{count} events"
    if job == "silver":
        events_count = trino_count(config, result["tables"]["events"])
        push_count = trino_count(config, result["tables"]["push_events"])
        conflicts_count = trino_count(config, result["tables"]["conflicts"])
        if events_count != result["silver_events_written"]:
            raise ValueError(f"Spark/Trino silver.events count mismatch: Spark={result['silver_events_written']}, Trino={events_count}")
        if push_count != result["push_events_written"]:
            raise ValueError(f"Spark/Trino silver.push_events count mismatch: Spark={result['push_events_written']}, Trino={push_count}")
        if conflicts_count != result["conflicts_detected"]:
            raise ValueError(f"Spark/Trino silver.conflicts count mismatch: Spark={result['conflicts_detected']}, Trino={conflicts_count}")
        typed_events = result.get("typed_events", {})
        if typed_events:
            events_table = _trino_table_name(config, result["tables"]["events"])
            source_counts = {
                event_type: int(count) for event_type, count in trino_query(
                    config, f"SELECT event_type, count(*) FROM {events_table} GROUP BY event_type"
                )
            }
            for event_type, details in typed_events.items():
                table = details["table"]
                source_count = source_counts.get(event_type, 0)
                table_count = push_count if table == result["tables"]["push_events"] else trino_count(config, table)
                if not (source_count == table_count == details["source_count"] == details["table_count"]):
                    raise ValueError(
                        f"{table} count mismatch for {event_type}: "
                        f"Spark source={details['source_count']}, table={details['table_count']}; "
                        f"Trino source={source_count}, table={table_count}"
                    )
                details.update(trino_source_count=source_count, trino_table_count=table_count)
        result["trino_events_count"] = events_count
        result["trino_push_events_count"] = push_count
        result["trino_conflicts_count"] = conflicts_count
        summary = f"{events_count} silver events / {push_count} push events / {conflicts_count} conflicts"
        if typed_events:
            summary += f" / {len(typed_events)} typed tables reconciled"
        return summary
    if job == "gold":
        row_count, event_count = trino_gold_totals(config, result["table"])
        if row_count != result["total_metric_rows"] or event_count != result["total_event_count"]:
            raise ValueError(
                f"Spark/Trino gold count mismatch: Spark={result['total_metric_rows']}/{result['total_event_count']}, "
                f"Trino={row_count}/{event_count}"
            )
        community_tables = result.get("community_tables", {})
        for details in community_tables.values():
            table = details["table"]
            count = trino_count(config, table)
            if count != details["row_count"]:
                raise ValueError(
                    f"{table} count mismatch: Spark={details['row_count']}, Trino={count}"
                )
            details["trino_row_count"] = count
        mandatory_tables = result.get("mandatory_tables", {})
        for details in mandatory_tables.values():
            table = details["table"]
            if "event_count" in details:
                t_rows, t_events = trino_gold_totals(config, table)
                if t_rows != details["row_count"] or t_events != details["event_count"]:
                    raise ValueError(
                        f"{table} count mismatch: Spark={details['row_count']}/{details['event_count']}, "
                        f"Trino={t_rows}/{t_events}"
                    )
                if t_events != event_count:
                    raise ValueError(
                        f"{table} event_count mismatch against {result['table']}: "
                        f"gold={event_count}, {table}={t_events}"
                    )
                details["trino_row_count"] = t_rows
                details["trino_event_count"] = t_events
            else:
                count = trino_count(config, table)
                if count != details["row_count"]:
                    raise ValueError(
                        f"{table} count mismatch: Spark={details['row_count']}, Trino={count}"
                    )
                details["trino_row_count"] = count
        result["trino_row_count"] = row_count
        result["trino_event_count"] = event_count
        summary = f"{row_count} gold rows / {event_count} events"
        if community_tables:
            summary += f" / {len(community_tables)} community tables reconciled"
        if mandatory_tables:
            summary += f" / {len(mandatory_tables)} mandatory tables reconciled"
        return summary
    raise ValueError(f"Unsupported job for Trino verification: {job!r}")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    pipeline_jobs = sorted(name for name, spec in JOB_SPECS.items() if spec["recorder"] is not None)
    parser.add_argument("--job", choices=pipeline_jobs, default="bronze")
    parser.add_argument("--config", required=True, type=Path)
    parser.add_argument("--hour")
    args = parser.parse_args(argv)
    spec = job_spec(args.job)
    if args.hour and not spec["supports_hour"]:
        raise ValueError(f"--hour is not supported for {args.job}; {args.job} always rebuilds globally")
    config = load_config(args.config)
    target = resolve_target(config)
    if target.mode == "aws" and config["spark"]["master"].startswith("local"):
        raise ValueError("AWS deployment requires Spark Standalone")
    section = spec["evidence_section"]
    if section not in config or not config[section].get("evidence_path"):
        raise ValueError(
            f"Missing '{section}.evidence_path' in {args.config}; "
            "sync config/local.yml with config/contract-local.example.yml"
        )
    if config["spark"]["master"].startswith("local"):
        env, names = local_environment(config)
        result = docker_submit(config, args.config, args.hour, env, names, job=args.job)
    else:
        result = cluster_submit(config, args.hour, job=args.job)
    summary = verify_trino(config, result, job=args.job)
    config["inspection"]["experiments_path"] = str(host_path(config["inspection"]["experiments_path"]))
    config[section]["evidence_path"] = str(host_path(config[section]["evidence_path"]))
    spec["recorder"](config, args.config, result)
    print(f"Verified Spark/Iceberg/Trino ({args.job}): {summary}; evidence={config[section]['evidence_path']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
