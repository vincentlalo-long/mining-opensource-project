"""Verify all Gold Iceberg tables and SQL queries in Trino and provision the Superset dashboard."""

import argparse
import base64
import json
import subprocess
import uuid
from datetime import datetime, timezone
from pathlib import Path

from gh_ecosystem.deployment import DeploymentTarget, resolve_target
from gh_ecosystem.ingest import load_config, parse_hour
from gh_ecosystem.serving_spec import (
    CHART_SPECS,
    GOLD_TABLES,
    QUERY_PACK_PATH,
    build_bootstrap_spec,
    load_query_pack,
)

ROOT = Path(__file__).resolve().parents[2]
TRINO_CATALOG = "iceberg"
TRINO_SCHEMA = "gold"
TRINO_TABLE = "event_volume_daily"


_TRINO_HTTP_SCRIPT = """\
import json, sys, urllib.request
sql = sys.stdin.read()
req = urllib.request.Request(
    sys.argv[1],
    data=sql.encode("utf-8"),
    headers={"X-Trino-User": "gh-serve"},
    method="POST",
)
rows = []
while True:
    with urllib.request.urlopen(req, timeout=60) as resp:
        page = json.load(resp)
    if "error" in page:
        raise SystemExit("Trino query failed: " + page["error"].get("message", str(page["error"])))
    if page.get("data"):
        rows.extend(page["data"])
    if "nextUri" not in page:
        break
    req = urllib.request.Request(page["nextUri"], headers={"X-Trino-User": "gh-serve"})
for row in rows:
    print("\\t".join("" if v is None else str(v) for v in row))
"""


def run(command, input_text=None):
    result = subprocess.run(command, input=input_text, text=True, capture_output=True)
    if result.returncode:
        detail = (result.stderr or result.stdout or "").strip()
        raise RuntimeError(f"command failed ({result.returncode}): {' '.join(command)}\n{detail}")
    return result.stdout.strip()


def trino(sql, *, target=None):
    """Execute SQL against Trino HTTP API from deploy/superset without spawning a JVM inside deploy/trino."""
    target = target or DeploymentTarget()
    return run(
        target.kubectl("exec", "-i", "deploy/superset", "--", "python", "-c",
                       _TRINO_HTTP_SCRIPT, f"http://{target.trino_service}:8080/v1/statement", serving=True),
        input_text=sql,
    )


def sql_literal(value):
    return "'" + str(value).replace("'", "''") + "'"


def verify_gold_in_trino(hour=None, *, target=None):
    """Verify all 8 Spark-written Iceberg Gold tables directly in Trino without DDL or INSERT."""
    where_clause = ""
    if hour is not None:
        event_date = parse_hour(hour).strftime("%Y-%m-%d")
        where_clause = f" WHERE event_date = DATE {sql_literal(event_date)}"

    catalog = target.trino_catalog if target else TRINO_CATALOG
    tables = {}
    for spec in GOLD_TABLES:
        table_name = spec["table_name"]
        fqn = f"{catalog}.{TRINO_SCHEMA}.{table_name}"
        if spec["has_event_count"]:
            sql = (
                f"SELECT count(*), coalesce(sum(event_count), 0), count(DISTINCT event_date) "
                f"FROM {fqn}{where_clause}"
            )
            expected_cols = 3
        else:
            sql = f"SELECT count(*), count(DISTINCT event_date) FROM {fqn}{where_clause}"
            expected_cols = 2

        output = trino(sql, target=target) if target else trino(sql)
        lines = [line for line in output.splitlines() if line.strip()]
        if not lines:
            raise RuntimeError(f"Trino verification query returned empty output for {fqn}")
        fields = lines[-1].split("\t")
        if len(fields) != expected_cols:
            raise RuntimeError(f"Unexpected Trino verification output for {fqn}: {output!r}")

        if spec["has_event_count"]:
            entry = {"rows": int(fields[0]), "event_count": int(fields[1]), "dates": int(fields[2])}
            empty = entry["rows"] <= 0 or entry["event_count"] <= 0
        else:
            entry = {"rows": int(fields[0]), "dates": int(fields[1])}
            empty = entry["rows"] <= 0

        if empty:
            raise RuntimeError(
                f"Spark-written Iceberg table {fqn} has no rows"
                + (f" for {hour}" if hour else "")
                + "; run make gold CONFIG=... first"
            )
        tables[table_name] = entry

    primary = tables[TRINO_TABLE]
    return {
        "rows": primary["rows"],
        "event_count": primary["event_count"],
        "dates": primary["dates"],
        "tables": tables,
    }


def verify_query_pack_in_trino(query_pack_path=None, *, target=None):
    """Execute every saved query in k8s/superset/queries.sql against Trino and verify non-empty rows."""
    path = Path(query_pack_path) if query_pack_path is not None else ROOT / QUERY_PACK_PATH
    queries = load_query_pack(path)
    missing = sorted({c["key"] for c in CHART_SPECS} - set(queries))
    if missing:
        raise RuntimeError(f"Query pack {path} is missing queries for charts: {missing}")
    counts = {}
    for key, sql in queries.items():
        query = f"SELECT count(*) FROM (\n{sql}\n) AS _q"
        output = trino(query, target=target) if target else trino(query)
        lines = [line for line in output.splitlines() if line.strip()]
        if not lines:
            raise RuntimeError(f"Trino query pack check returned empty output for {key}")
        raw_count = lines[-1].strip()
        if not raw_count.isdigit():
            raise RuntimeError(f"Unexpected Trino query pack count for {key}: {output!r}")
        row_count = int(raw_count)
        if row_count <= 0:
            raise RuntimeError(f"Saved query {key!r} returned 0 rows in Trino")
        counts[key] = row_count
    return counts


_BOOTSTRAP_LOADER = (
    "import json, sys; "
    "p = json.load(sys.stdin); "
    "ns = {'__name__': '__main__', 'BOOTSTRAP_SPEC': p['spec']}; "
    "exec(compile(p['script'], 'k8s/superset/bootstrap.py', 'exec'), ns)"
)


def bootstrap_superset(spec=None, *, target=None):
    """Stream k8s/superset/bootstrap.py and its declarative spec via stdin into deploy/superset."""
    payload = spec if spec is not None else build_bootstrap_spec()
    if target and spec is None:
        payload["database"]["sqlalchemy_uri"] = (
            f"trino://admin@{target.trino_service}:8080/{target.trino_catalog}/{TRINO_SCHEMA}"
        )
    script = (ROOT / "k8s/superset/bootstrap.py").read_text(encoding="utf-8")
    envelope = json.dumps({"script": script, "spec": payload})
    output = run(
        (target or DeploymentTarget()).kubectl(
            "exec", "-i", "deploy/superset", "--", "python", "-c", _BOOTSTRAP_LOADER, serving=True
        ),
        envelope,
    )
    marker = "SERVING_BOOTSTRAP_JSON="
    for line in reversed(output.splitlines()):
        if line.startswith(marker):
            return json.loads(base64.b64decode(line[len(marker):]).decode("utf-8"))
    raise RuntimeError(f"Superset bootstrap output missing JSON marker:\n{output[-4000:]}")


def serve(config_path, hour=None):
    config_path = Path(config_path)
    target = resolve_target(load_config(config_path))
    target.require_active_context()
    if target.mode == "aws":
        if target.trino_catalog != TRINO_CATALOG:
            raise ValueError("The main Superset bootstrap requires the iceberg catalog")
        trino_result = verify_gold_in_trino(hour=hour, target=target)
        query_pack_result = verify_query_pack_in_trino(target=target)
        superset_result = bootstrap_superset(target=target)
    else:
        trino_result = verify_gold_in_trino(hour=hour)
        query_pack_result = verify_query_pack_in_trino()
        superset_result = bootstrap_superset()
    charts = superset_result.get("charts", {})
    missing_charts = [c["key"] for c in CHART_SPECS if c["key"] not in charts]
    if missing_charts:
        raise RuntimeError(f"Superset bootstrap missing charts: {', '.join(missing_charts)}")
    empty_charts = [key for key, info in charts.items() if info.get("chart_rows", 0) <= 0]
    if empty_charts:
        raise RuntimeError(f"Superset verification returned no rows for chart(s): {', '.join(empty_charts)}")

    resolved_config = config_path.resolve()
    config_label = (
        resolved_config.relative_to(ROOT).as_posix()
        if resolved_config.is_relative_to(ROOT)
        else config_path.as_posix()
    )
    table_fqn = f"{TRINO_CATALOG}.{TRINO_SCHEMA}.{TRINO_TABLE}"
    evidence = {
        "issue": "https://github.com/vincentlalo-long/mining-opensource-project/issues/19",
        "run_id": str(uuid.uuid4()),
        "recorded_at": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        "config": config_label,
        "source_hour": hour,
        "source_table": table_fqn,
        "dashboard_url": superset_result.get("dashboard_url"),
        "gold_rows": trino_result["rows"],
        "gold_event_count": trino_result["event_count"],
        "trino": {
            "catalog": TRINO_CATALOG,
            "schema": TRINO_SCHEMA,
            "table": TRINO_TABLE,
            **trino_result,
        },
        "query_pack": query_pack_result,
        "superset": superset_result,
        "status": "complete",
    }
    path = ROOT / "results/issue_19_serving.json"
    path.write_text(json.dumps(evidence, indent=2) + "\n", encoding="utf-8")
    print(f"Serving evidence: {path.relative_to(ROOT).as_posix()}")
    print(f"Trino: {len(trino_result['tables'])} gold tables verified, {len(query_pack_result)} saved queries verified")
    print(f"Superset dashboard ({len(charts)} charts): {superset_result.get('dashboard_url')}")
    return evidence


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", default=str(ROOT / "config/dev.yml"), type=Path)
    parser.add_argument("--hour", default="2024-01-01-0")
    args = parser.parse_args(argv)
    serve(args.config, args.hour)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
