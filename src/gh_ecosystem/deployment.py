"""Resolve and guard deployment-specific Kubernetes and Trino targets."""

from __future__ import annotations

import re
import subprocess
from dataclasses import dataclass
from pathlib import Path

from gh_ecosystem.ingest import _manifest_writer
from gh_ecosystem.spark_runtime import AWS_SESSION_ENV, aws_warehouse_scope


@dataclass(frozen=True)
class DeploymentTarget:
    mode: str = "local"
    cluster_name: str = "gh"
    kube_context: str | None = None
    namespace: str = "gh"
    trino_namespace: str = "gh"
    trino_service: str = "trino"
    trino_deployment: str = "trino"
    trino_catalog: str = "iceberg"

    def kubectl(self, *arguments, serving=False, namespaced=True):
        command = ["kubectl"]
        if self.kube_context:
            command.extend(("--context", self.kube_context))
        if namespaced:
            command.extend(("-n", self.trino_namespace if serving else self.namespace))
        return [*command, *arguments]

    def require_active_context(self):
        if not self.kube_context:
            return
        result = subprocess.run(
            ["kubectl", "config", "current-context"], capture_output=True, text=True, timeout=10,
        )
        if result.returncode or result.stdout.strip() != self.kube_context:
            raise ValueError(f"Expected active Kubernetes context {self.kube_context!r}")


S3_SECRET_VERSION_ANNOTATION = "gh-ecosystem/s3-secret-version"


def inspect_catalog_secret(target, scope, kind):
    temporary = kind == "s3"
    name = f"gh-{scope}-{kind}-writer"
    keys = AWS_SESSION_ENV if temporary else ("POSTGRES_USER", "POSTGRES_PASSWORD")
    fields = '{{index .metadata.annotations "gh-ecosystem/warehouse-scope"}}\n'
    if temporary:
        fields += ('{{index .metadata.annotations "gh-ecosystem/expires-at"}}\n'
                   '{{.metadata.resourceVersion}}\n')
    values = " ".join(f'(index .data "{key}")' for key in keys)
    template = fields + "{{if and " + values + "}}true{{else}}false{{end}}"
    result = subprocess.run(
        target.kubectl("get", "secret", name, "-o", "go-template=" + template),
        capture_output=True, text=True, timeout=10,
    )
    if result.returncode:
        raise ValueError(f"Scoped Secret {name} is missing or unreadable")
    output = result.stdout.splitlines()
    if len(output) != (4 if temporary else 2) or output[0] != scope:
        raise ValueError(f"Scoped Secret {name} does not match warehouse scope {scope}")
    if output[-1] != "true":
        raise ValueError(f"Scoped Secret {name} is incomplete")
    return output


def aws_s3_secret_state(config, target):
    scope = aws_warehouse_scope(config)
    _, expiry, version, _ = inspect_catalog_secret(target, scope, "s3")
    if not version or version == "<no value>":
        raise ValueError(f"Scoped Secret gh-{scope}-s3-writer has no resource version")
    return expiry, version


def resolve_target(config):
    settings = config.get("deployment", {})
    if not isinstance(settings, dict):
        raise ValueError("deployment must be an object")
    mode = settings.get("mode", "local")
    if mode == "local":
        return DeploymentTarget(trino_catalog=config.get("bronze", {}).get("trino_catalog", "iceberg"))
    if mode != "aws":
        raise ValueError("deployment.mode must be local or aws")

    values = {}
    for field in ("cluster_name", "namespace", "trino_namespace", "trino_service", "trino_deployment"):
        value = settings.get(field, "trino" if field == "trino_deployment" else None)
        if not isinstance(value, str) or not re.fullmatch(r"[a-z](?:[a-z0-9-]{0,61}[a-z0-9])?", value):
            raise ValueError(f"Invalid deployment.{field}")
        values[field] = value
    if values["cluster_name"] == DeploymentTarget().cluster_name:
        raise ValueError("AWS deployment cannot target the reserved local cluster")
    context = settings.get("kube_context")
    if context != "k3d-" + values["cluster_name"]:
        raise ValueError("deployment.kube_context must match k3d-<cluster_name>")
    catalog = settings.get("trino_catalog")
    if not isinstance(catalog, str) or not re.fullmatch(r"[a-z][a-z0-9_]*", catalog):
        raise ValueError("Invalid deployment.trino_catalog")
    return DeploymentTarget(mode=mode, kube_context=context, trino_catalog=catalog, **values)

@dataclass(frozen=True)
class ResourceProfile:
    name: str
    workers: int
    cores: int
    heap_gib: int
    memory_gib: int
    reserved_cpu: int
    reserved_memory_gib: int
    driver_cores: int
    driver_heap_gib: int
    driver_overhead_gib: int

    def remaining(self, cpu, memory_gib):
        free_cpu = cpu - self.reserved_cpu - self.workers * self.cores
        free_memory = memory_gib - self.reserved_memory_gib - self.workers * self.memory_gib
        if free_cpu < 1 or free_memory < 1:
            raise ValueError(f"Worker profile {self.name} exceeds the host budget or leaves no headroom")
        return free_cpu, free_memory

    def spark_settings(self):
        return {
            "executor_instances": self.workers, "executor_cores": self.cores,
            "executor_memory": f"{self.heap_gib}g", "driver_memory": f"{self.driver_heap_gib}g",
            "driver_memory_overhead": f"{self.driver_overhead_gib}g", "driver_cores": self.driver_cores,
        }


def resolve_profile(settings, profile=None, workers=None):
    name = profile if profile is not None else settings["default_profile"]
    count = workers if workers is not None else settings["default_workers"]
    if name not in settings["profiles"]:
        raise ValueError(f"Unknown worker profile: {name!r}")
    allocations = settings["profiles"][name]
    if type(count) is not int or count not in (1, 2, 4) or str(count) not in allocations:
        raise ValueError(f"Invalid worker count for profile {name!r}")
    cores, heap, memory = allocations[str(count)]
    host = settings["host"]
    driver = settings["driver"]
    fields = (cores, heap, memory, host["reserved_cpu"], host["reserved_memory_gib"],
              driver["cores"], driver["heap_gib"], driver["overhead_gib"])
    if any(type(value) is not int or value < 1 for value in fields):
        raise ValueError("Resource profile sizes must be positive integers")
    if heap >= memory:
        raise ValueError("The worker pod needs room above the advertised executor heap")
    if (driver["cores"] >= host["reserved_cpu"]
            or driver["heap_gib"] + driver["overhead_gib"] >= host["reserved_memory_gib"]):
        raise ValueError("The host reserve must cover the driver and platform services")
    result = ResourceProfile(name, count, *fields)
    result.remaining(host["cpu"], host["memory_gib"])
    return result

def profile_admission_lock(config):
    state = config["deployment"].get("mounts", {}).get("state")
    if not isinstance(state, str) or not Path(state).is_absolute() or not Path(state).is_dir():
        raise ValueError("AWS profile admission requires an existing absolute host state mount")
    return _manifest_writer(Path(state) / "spark-profile")
