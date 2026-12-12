"""Resolve and guard deployment-specific Kubernetes and Trino targets."""

import re
import subprocess
from dataclasses import dataclass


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
