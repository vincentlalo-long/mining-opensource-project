"""Verify the Spark-written gold Iceberg table in Trino and bootstrap one Superset chart."""

import argparse
import base64
import json
import subprocess
import uuid
from datetime import datetime, timezone
from pathlib import Path

from gh_ecosystem.ingest import load_config, parse_hour

ROOT = Path(__file__).resolve().parents[2]
NAMESPACE = "gh"
TRINO_CATALOG = "iceberg"
TRINO_SCHEMA = "gold"
TRINO_TABLE = "event_volume_daily"


def run(command, input_text=None):
    result = subprocess.run(command, input=input_text, text=True, capture_output=True)
    if result.returncode:
        detail = (result.stderr or result.stdout or "").strip()
        raise RuntimeError(f"command failed ({result.returncode}): {' '.join(command)}\n{detail}")
    return result.stdout.strip()


def trino(sql):
    return run(["kubectl", "-n", NAMESPACE, "exec", "deploy/trino", "--",
                "trino", "--output-format", "TSV", "--execute", sql])


def sql_literal(value):
    return "'" + str(value).replace("'", "''") + "'"


def verify_gold_in_trino(hour=None):
    """Query the Spark-written Iceberg gold table directly without inserting from local JSONL."""
    where_clause = ""
    if hour is not None:
        event_date = parse_hour(hour).strftime("%Y-%m-%d")
        where_clause = f" WHERE event_date = DATE {sql_literal(event_date)}"
    output = trino(
        f"SELECT count(*), coalesce(sum(event_count), 0), count(DISTINCT event_date) "
        f"FROM {TRINO_CATALOG}.{TRINO_SCHEMA}.{TRINO_TABLE}{where_clause}"
    )
    lines = [line for line in output.splitlines() if line.strip()]
    if not lines:
        raise RuntimeError("Trino verification query returned empty output")
    fields = lines[-1].split("\t")
    if len(fields) != 3:
        raise RuntimeError(f"Unexpected Trino verification output: {output!r}")
    result = {"rows": int(fields[0]), "event_count": int(fields[1]), "dates": int(fields[2])}
    if result["rows"] <= 0 or result["event_count"] <= 0:
        raise RuntimeError(
            f"Spark-written Iceberg table {TRINO_CATALOG}.{TRINO_SCHEMA}.{TRINO_TABLE} has no rows"
            + (f" for {hour}" if hour else "")
            + "; run make gold CONFIG=... first"
        )
    return result


def bootstrap_superset():
    script = (ROOT / "k8s/superset/bootstrap.py").read_text(encoding="utf-8")
    output = run(["kubectl", "-n", NAMESPACE, "exec", "-i", "deploy/superset", "--", "python", "-"], script)
    marker = "SERVING_BOOTSTRAP_JSON="
    for line in reversed(output.splitlines()):
        if line.startswith(marker):
            return json.loads(base64.b64decode(line[len(marker):]).decode())
    raise RuntimeError(f"Superset bootstrap output missing JSON marker:\n{output[-4000:]}")


def serve(config_path, hour=None):
    config_path = Path(config_path)
    load_config(config_path)
    trino_result = verify_gold_in_trino(hour=hour)

    superset_result = bootstrap_superset()
    if superset_result.get("chart_rows", 0) <= 0:
        raise RuntimeError(f"Superset verification returned no rows: {superset_result}")

    resolved_config = config_path.resolve()
    config_label = (
        resolved_config.relative_to(ROOT).as_posix()
        if resolved_config.is_relative_to(ROOT)
        else config_path.as_posix()
    )
    table_fqn = f"{TRINO_CATALOG}.{TRINO_SCHEMA}.{TRINO_TABLE}"
    evidence = {
        "issue": "https://github.com/vincentlalo-long/mining-opensource-project/issues/14",
        "run_id": str(uuid.uuid4()),
        "recorded_at": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        "config": config_label,
        "source_hour": hour,
        "source_table": table_fqn,
        "gold_rows": trino_result["rows"],
        "gold_event_count": trino_result["event_count"],
        "trino": {
            "catalog": TRINO_CATALOG,
            "schema": TRINO_SCHEMA,
            "table": TRINO_TABLE,
            **trino_result,
        },
        "superset": superset_result,
        "status": "complete",
    }
    path = ROOT / "results/issue_14_serving.json"
    path.write_text(json.dumps(evidence, indent=2) + "\n", encoding="utf-8")
    print(f"Serving evidence: {path.relative_to(ROOT).as_posix()}")
    print(f"Trino: {trino_result['rows']} rows / {trino_result['event_count']} events from {table_fqn}")
    print(f"Superset chart: {superset_result.get('chart_url')}")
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
