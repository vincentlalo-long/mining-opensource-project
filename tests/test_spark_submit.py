"""Submission adapters preserve the same Bronze job and keep secrets out of manifests."""

import copy
import json
import csv
import io
import os
import stat
import tempfile
import unittest
from contextlib import redirect_stdout
from datetime import datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from gh_ecosystem.ingest import MANIFEST_COLUMNS, load_config, write_csv
from gh_ecosystem import spark_submit


ROOT = Path(__file__).resolve().parents[1]
LOCAL = load_config(ROOT / "config/contract-local.example.yml")
CLUSTER = load_config(ROOT / "config/contract-cluster.example.yml")


class SubmissionTests(unittest.TestCase):
    def test_aws_driver_uses_scoped_session_and_jdbc_secrets(self):
        for scope, namespace, trino_catalog in (("main", "gh", "iceberg"), ("demo", "gh-demo", "iceberg_demo")):
            with self.subTest(scope=scope):
                config = copy.deepcopy(CLUSTER)
                config["deployment"] = {
                    "mode": "aws", "cluster_name": "gh-aws", "kube_context": "k3d-gh-aws",
                    "namespace": namespace, "trino_namespace": "gh", "trino_service": "trino",
                    "trino_catalog": trino_catalog, "warehouse_scope": scope,
                    "image_pins": {"spark": "spark@sha256:" + "a" * 64},
                }
                config["iceberg"]["warehouse"] = f"s3://fixture-curated/warehouse/{scope}"
                config["storage"].pop("s3_access_key_env")
                config["storage"].pop("s3_secret_key_env")
                job = spark_submit.cluster_job(config, "test-driver")
                environment = job["spec"]["template"]["spec"]["containers"][0]["env"]
                entries = {var["name"]: var for var in environment}
                for key in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN"):
                    self.assertEqual(entries[key]["valueFrom"]["secretKeyRef"],
                                     {"name": f"gh-{scope}-s3-writer", "key": key})
                for field in ("jdbc_user_env", "jdbc_password_env"):
                    entry = entries[config["iceberg"][field]]
                    self.assertEqual(entry["valueFrom"]["secretKeyRef"]["name"], f"gh-{scope}-jdbc-writer")
                self.assertEqual(entries["AWS_EC2_METADATA_DISABLED"]["value"], "true")

    def test_failed_docker_job_prints_both_logs_and_does_not_accept_a_result(self):
        with tempfile.TemporaryDirectory() as directory:
            output = io.StringIO()
            responses = [SimpleNamespace(returncode=0, stdout=""),
                         SimpleNamespace(returncode=1, stdout="driver traceback", stderr="Spark cleanup")]
            with patch.object(spark_submit, "ROOT", Path(directory)), \
                 patch.object(spark_submit.shutil, "which", return_value=None), \
                 patch.object(spark_submit, "run", side_effect=responses), redirect_stdout(output):
                with self.assertRaisesRegex(RuntimeError, "Docker"):
                    spark_submit.docker_submit(LOCAL, "config/local.yml", None, {}, [])
            self.assertIn("driver traceback", output.getvalue())
            self.assertIn("Spark cleanup", output.getvalue())

    def test_only_verified_local_and_cluster_runs_publish_all_metrics(self):
        for master in ("local[*]", "spark://master:7077"):
            for outcome in (2, 3, RuntimeError("Trino unavailable")):
                with self.subTest(master=master, outcome=outcome), tempfile.TemporaryDirectory() as directory:
                    root = Path(directory)
                    config = copy.deepcopy(LOCAL)
                    config["spark"]["master"] = master
                    evidence = root / "evidence.json"
                    csv_path = root / "experiments.csv"
                    config["bronze"]["evidence_path"] = str(evidence)
                    config["inspection"]["experiments_path"] = str(csv_path)
                    config_path = root / "config.yml"
                    config_path.write_text(json.dumps(config), encoding="utf-8")
                    evidence.write_text('{"previous": true}', encoding="utf-8")
                    write_csv(csv_path, spark_submit.EXPERIMENT_COLUMNS, [])
                    before = (evidence.read_bytes(), csv_path.read_bytes())
                    result = {"status": "success", "total_events": 2, "table_count": 2,
                              "table": "gh_ecosystem.bronze.events", "run_id": "test",
                              "recorded_at": "2024-01-01T00:00:00Z", "source_files": ["https://example.org/raw.gz"]}

                    def verify(*args):
                        self.assertNotIn("KUBECONFIG", os.environ)
                        self.assertEqual((evidence.read_bytes(), csv_path.read_bytes()), before)
                        if isinstance(outcome, Exception):
                            raise outcome
                        return outcome

                    with patch.dict(os.environ), \
                         patch.object(spark_submit, "local_environment", return_value=({}, [])), \
                         patch.object(spark_submit, "docker_submit", return_value=result), \
                         patch.object(spark_submit, "cluster_submit", return_value=result), \
                         patch.object(spark_submit, "trino_count", side_effect=verify):
                        os.environ.pop("KUBECONFIG", None)
                        if outcome == 2:
                            self.assertEqual(spark_submit.main(["--config", str(config_path)]), 0)
                        else:
                            with self.assertRaises((ValueError, RuntimeError)):
                                spark_submit.main(["--config", str(config_path)])
                    if outcome == 2:
                        saved = load_config(evidence)
                        self.assertEqual(saved["trino_count"], 2)
                        self.assertEqual(saved["config"], config_path.as_posix())
                        rows = spark_submit.read_csv(csv_path, spark_submit.EXPERIMENT_COLUMNS)
                        self.assertEqual({r["metric"] for r in rows},
                                         {"bronze.raw_event_count", "bronze.table_event_count", "bronze.trino_event_count"})
                        self.assertEqual(len(rows), 3)
                        self.assertEqual({r["run_id"] for r in rows}, {"test"})
                        self.assertEqual({r["config"] for r in rows}, {config_path.as_posix()})
                    else:
                        self.assertEqual((evidence.read_bytes(), csv_path.read_bytes()), before)

    def test_docker_reads_config_and_returns_logs_without_writing_host_results(self):
        for context in ("other-cluster", "k3d-gh"):
            with self.subTest(context=context), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                result = {"status": "success", "table_count": 2}
                original = copy.deepcopy(LOCAL)
                commands = []

                def command(args, **kwargs):
                    if args[:3] == ["kubectl", "config", "current-context"]:
                        return SimpleNamespace(returncode=0, stdout=context)
                    if args[:2] == ["docker", "run"]:
                        commands.append(args)
                        config_path = root / args[args.index("--config") + 1].removeprefix("/workspace/")
                        adapted = load_config(config_path)
                        self.assertEqual(adapted["bronze"]["evidence_path"], "/tmp/bronze/evidence.json")
                        self.assertEqual(adapted["inspection"]["experiments_path"], "/tmp/bronze/experiments.csv")
                        if os.name != "nt":
                            self.assertEqual(stat.S_IMODE(config_path.parent.stat().st_mode), 0o755)
                            self.assertEqual(stat.S_IMODE(config_path.stat().st_mode), 0o644)
                        self.assertTrue(kwargs["capture"])
                        return SimpleNamespace(returncode=0, stdout="noise\nBRONZE_RESULT=" + json.dumps(result), stderr="")
                    return SimpleNamespace(returncode=0, stdout="")

                with patch.object(spark_submit, "ROOT", root), \
                     patch.object(spark_submit, "run", side_effect=command), \
                     patch.object(spark_submit.shutil, "which", return_value="kubectl"), \
                     patch.object(spark_submit, "kube", return_value=SimpleNamespace(stdout="10.43.0.10")):
                    self.assertEqual(spark_submit.docker_submit(LOCAL, "config/local.yml", None, {}, []), result)
                self.assertEqual(LOCAL, original)
                self.assertEqual(list((root / "data/runtime").iterdir()), [])
                self.assertFalse((root / "results").exists())
                if context == "other-cluster":
                    self.assertIn("--add-host=host.docker.internal:host-gateway", commands[0])
                else:
                    self.assertIn("container:k3d-gh-server-0", commands[0])
                    self.assertNotIn("--add-host=host.docker.internal:host-gateway", commands[0])

    def test_docker_overlay_maps_host_endpoints_without_changing_input_config(self):
        original = copy.deepcopy(LOCAL)
        adapted = spark_submit.docker_config(LOCAL)
        self.assertEqual(LOCAL, original)
        self.assertEqual(adapted["storage"]["s3_endpoint"], "http://host.docker.internal:9000")
        self.assertIn("host.docker.internal:5432", adapted["iceberg"]["jdbc_uri"])
        self.assertEqual(adapted["storage"]["spark_raw_dir"], "data/raw")

    def test_cluster_job_uses_secrets_and_configured_master_and_resources(self):
        config = copy.deepcopy(CLUSTER)
        config["storage"]["s3_access_key_env"] = "CUSTOM_ACCESS"
        manifest = spark_submit.cluster_job(config, "bronze-test", "2024-01-01-0")
        container = manifest["spec"]["template"]["spec"]["containers"][0]
        self.assertEqual(container["command"], ["/opt/spark/bin/spark-submit"])
        self.assertIn("spark://spark-master:7077", container["args"])
        self.assertIn("/runtime/build_bronze.py", container["args"])
        env = {item["name"]: item for item in container["env"]}
        self.assertEqual(env["CUSTOM_ACCESS"]["valueFrom"]["secretKeyRef"]["key"], "MINIO_ROOT_USER")
        self.assertNotIn("password", json.dumps(container["args"]).lower())
        self.assertEqual(manifest["spec"]["backoffLimit"], 0)

    def test_missing_or_conflicting_result_is_rejected(self):
        with self.assertRaisesRegex(ValueError, "BRONZE_RESULT"):
            spark_submit.parse_result("Spark exited without evidence")
        result = {"status": "success", "table_count": 2}
        self.assertEqual(spark_submit.parse_result("BRONZE_RESULT=" + json.dumps(result)), result)
        with self.assertRaisesRegex(ValueError, "count mismatch"):
            spark_submit.check_trino_count(result, 3)

    def test_driver_container_memory_tracks_the_configured_heap(self):
        config = copy.deepcopy(CLUSTER)
        config["spark"]["driver_memory"] = "4g"
        config["spark"]["driver_memory_overhead"] = "512m"
        job = spark_submit.cluster_job(config, "bronze-test", None)
        limit = job["spec"]["template"]["spec"]["containers"][0]["resources"]["limits"]["memory"]
        self.assertEqual(limit, "4608Mi")

    def test_cluster_inputs_only_include_the_requested_hour(self):
        with tempfile.TemporaryDirectory() as directory:
            config = copy.deepcopy(CLUSTER)
            config["inspection"]["manifest_path"] = str(Path(directory) / "manifest.csv")
            rows = []
            for offset in range(2000):
                stamp = datetime(2024, 1, 1) + timedelta(hours=offset)
                hour = f"{stamp:%Y-%m-%d}-{stamp.hour}"
                rows.append({"hour": hour, "status": "ok", "ingested_at": "2024-04-01T00:00:00Z",
                             "source_url": "https://example.org/" + "x" * 200 + "/" + hour})
            write_csv(config["inspection"]["manifest_path"], MANIFEST_COLUMNS, rows)
            inputs = spark_submit.cluster_configmap(config, "test", "2024-01-01-0", "job-uid")
            selected = list(csv.DictReader(io.StringIO(inputs["data"]["manifest.csv"])))
            self.assertEqual([r["hour"] for r in selected], ["2024-01-01-0"])
            self.assertLess(len(json.dumps(inputs).encode()), 262144)
            self.assertEqual(inputs["metadata"]["ownerReferences"][0]["uid"], "job-uid")

    def test_local_default_does_not_use_an_unconfigured_native_spark(self):
        with tempfile.TemporaryDirectory() as directory:
            config = copy.deepcopy(LOCAL)
            config["bronze"]["evidence_path"] = str(Path(directory) / "evidence.json")
            config["inspection"]["experiments_path"] = str(Path(directory) / "experiments.csv")
            path = Path(directory) / "config.yml"
            path.write_text(json.dumps(config), encoding="utf-8")
            result = {"status": "success", "total_events": 2, "table_count": 2, "run_id": "test", "recorded_at": "2024-01-01T00:00:00Z",
                      "table": "gh_ecosystem.bronze.events", "source_files": []}
            with patch.dict(os.environ, {"KUBECONFIG": "custom-kubeconfig.yml"}), \
                 patch("gh_ecosystem.spark_submit.local_environment", return_value=({}, [])), \
                 patch("gh_ecosystem.spark_submit.shutil.which", return_value="/stock/bin/spark-submit"), \
                 patch("gh_ecosystem.spark_submit.run", side_effect=AssertionError("unconfigured native Spark invoked")), \
                 patch("gh_ecosystem.spark_submit.docker_submit", return_value=result) as submit, \
                 patch("gh_ecosystem.spark_submit.trino_count", return_value=2):
                self.assertEqual(spark_submit.main(["--config", str(path)]), 0)
                submit.assert_called_once()
                self.assertEqual(os.environ["KUBECONFIG"], "custom-kubeconfig.yml")

    def test_silver_and_gold_jobs_submit_and_verify_trino_before_recording(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            config = copy.deepcopy(LOCAL)
            silver_ev = root / "silver.json"
            gold_ev = root / "gold.json"
            csv_path = root / "experiments.csv"
            config["silver"]["evidence_path"] = str(silver_ev)
            config["gold"]["evidence_path"] = str(gold_ev)
            config["inspection"]["experiments_path"] = str(csv_path)
            config_path = root / "config.yml"
            config_path.write_text(json.dumps(config), encoding="utf-8")
            write_csv(csv_path, spark_submit.EXPERIMENT_COLUMNS, [])

            silver_result = {
                "status": "success", "run_id": "s-run", "recorded_at": "2024-01-01T00:00:00Z",
                "source_table": "gh_ecosystem.bronze.events",
                "tables": {
                    "events": "gh_ecosystem.silver.events",
                    "push_events": "gh_ecosystem.silver.push_events",
                    "conflicts": "gh_ecosystem.silver.conflicts",
                },
                "bronze_records_read": 153619, "silver_events_written": 153619,
                "duplicates_removed": 0, "conflicts_detected": 0, "push_events_written": 110370,
            }
            with patch.object(spark_submit, "local_environment", return_value=({}, [])), \
                 patch.object(spark_submit, "docker_submit", return_value=silver_result), \
                 patch.object(spark_submit, "trino_count", side_effect=[153619, 110370, 0]):
                self.assertEqual(spark_submit.main(["--job", "silver", "--config", str(config_path)]), 0)

            saved_silver = load_config(silver_ev)
            self.assertEqual(saved_silver["trino_events_count"], 153619)
            self.assertEqual(saved_silver["trino_push_events_count"], 110370)
            self.assertEqual(saved_silver["trino_conflicts_count"], 0)
            self.assertEqual(saved_silver["config"], config_path.as_posix())

            # Failure paths must leave silver evidence and CSV untouched
            before_silver = (silver_ev.read_bytes(), csv_path.read_bytes())
            for counts in ([153619, 110370, 1], [153618, 110370, 0]):
                with patch.object(spark_submit, "local_environment", return_value=({}, [])), \
                     patch.object(spark_submit, "docker_submit", return_value=copy.deepcopy(silver_result)), \
                     patch.object(spark_submit, "trino_count", side_effect=counts):
                    with self.assertRaisesRegex(ValueError, "count mismatch"):
                        spark_submit.main(["--job", "silver", "--config", str(config_path)])
                self.assertEqual((silver_ev.read_bytes(), csv_path.read_bytes()), before_silver)

            gold_result = {
                "status": "success", "run_id": "g-run", "recorded_at": "2024-01-01T00:01:00Z",
                "source_table": "gh_ecosystem.silver.events",
                "table": "gh_ecosystem.gold.event_volume_daily",
                "total_metric_rows": 15, "total_event_count": 153619,
            }
            with patch.object(spark_submit, "local_environment", return_value=({}, [])), \
                 patch.object(spark_submit, "docker_submit", return_value=gold_result), \
                 patch.object(spark_submit, "trino_gold_totals", return_value=(15, 153619)):
                self.assertEqual(spark_submit.main(["--job", "gold", "--config", str(config_path)]), 0)

            saved_gold = load_config(gold_ev)
            self.assertEqual(saved_gold["trino_row_count"], 15)
            self.assertEqual(saved_gold["trino_event_count"], 153619)
            self.assertEqual(saved_gold["config"], config_path.as_posix())

            # Failure path must leave gold evidence and CSV untouched
            before_gold = (gold_ev.read_bytes(), csv_path.read_bytes())
            with patch.object(spark_submit, "local_environment", return_value=({}, [])), \
                 patch.object(spark_submit, "docker_submit", return_value=copy.deepcopy(gold_result)), \
                 patch.object(spark_submit, "trino_gold_totals", return_value=(14, 153619)):
                with self.assertRaisesRegex(ValueError, "count mismatch"):
                    spark_submit.main(["--job", "gold", "--config", str(config_path)])
            self.assertEqual((gold_ev.read_bytes(), csv_path.read_bytes()), before_gold)

    def test_typed_silver_reconciles_trino_counts_before_recording(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            config = copy.deepcopy(LOCAL)
            evidence = root / "silver.json"
            csv_path = root / "experiments.csv"
            config["silver"]["evidence_path"] = str(evidence)
            config["inspection"]["experiments_path"] = str(csv_path)
            config_path = root / "config.yml"
            config_path.write_text(json.dumps(config), encoding="utf-8")
            write_csv(csv_path, spark_submit.EXPERIMENT_COLUMNS, [])

            tables = {name: f"gh_ecosystem.silver.{name}" for name in (
                "events", "conflicts", "push_events", "create_events", "release_events",
            )}
            silver_result = {
                "status": "success", "run_id": "typed-run", "recorded_at": "2024-01-01T00:00:00Z",
                "source_table": "gh_ecosystem.bronze.events", "tables": tables,
                "bronze_records_read": 5, "silver_events_written": 5, "duplicates_removed": 0,
                "conflicts_detected": 0, "push_events_written": 3,
                "typed_events": {
                    kind: {"table": tables[table], "source_count": count, "table_count": count}
                    for kind, table, count in (
                        ("PushEvent", "push_events", 3), ("CreateEvent", "create_events", 2),
                        ("ReleaseEvent", "release_events", 0),
                    )
                },
            }
            table_counts = {tables[name]: count for name, count in (
                ("events", 5), ("conflicts", 0), ("push_events", 3),
                ("create_events", 2), ("release_events", 0),
            )}
            source_counts = [["PushEvent", "3"], ["CreateEvent", "2"]]
            cli = ["--job", "silver", "--config", str(config_path)]
            with patch.object(spark_submit, "local_environment", return_value=({}, [])), \
                 patch.object(spark_submit, "docker_submit", side_effect=lambda *a, **kw: copy.deepcopy(silver_result)), \
                 patch.object(spark_submit, "trino_query", return_value=source_counts) as query, \
                 patch.object(spark_submit, "trino_count", side_effect=lambda config, table: table_counts[table]) as count:
                self.assertEqual(spark_submit.main(cli), 0)
                query.assert_called_once_with(config, 'SELECT event_type, count(*) FROM "iceberg"."silver"."events" GROUP BY event_type')
                self.assertCountEqual([call.args[1] for call in count.call_args_list], tables.values())
                saved = load_config(evidence)["typed_events"]
                self.assertEqual(saved["CreateEvent"]["trino_source_count"], 2)
                self.assertEqual(saved["CreateEvent"]["trino_table_count"], 2)
                self.assertEqual(saved["ReleaseEvent"]["trino_source_count"], 0)
                self.assertEqual(saved["ReleaseEvent"]["trino_table_count"], 0)
                with csv_path.open(newline="", encoding="utf-8") as stream:
                    metrics = {row["metric"]: row["value"] for row in csv.DictReader(stream)}
                self.assertEqual(metrics["silver.trino_create_events_count"], "2")
                self.assertEqual(metrics["silver.trino_release_events_count"], "0")

                before = (evidence.read_bytes(), csv_path.read_bytes())
                table_counts[tables["create_events"]] = 1
                with self.assertRaisesRegex(ValueError, "silver\\.create_events.*count mismatch"):
                    spark_submit.main(cli)
                self.assertEqual((evidence.read_bytes(), csv_path.read_bytes()), before)

                table_counts[tables["create_events"]] = 2
                query.return_value = [["PushEvent", "3"], ["CreateEvent", "1"], ["IssuesEvent", "1"]]
                with self.assertRaisesRegex(ValueError, "silver\\.create_events.*count mismatch"):
                    spark_submit.main(cli)
                self.assertEqual((evidence.read_bytes(), csv_path.read_bytes()), before)

    def test_missing_evidence_section_fails_before_submitting_spark(self):
        with tempfile.TemporaryDirectory() as directory:
            config = copy.deepcopy(LOCAL)
            del config["silver"]
            path = Path(directory) / "legacy_local.yml"
            path.write_text(json.dumps(config), encoding="utf-8")
            with patch.object(spark_submit, "docker_submit", side_effect=AssertionError("should not submit")), \
                 patch.object(spark_submit, "cluster_submit", side_effect=AssertionError("should not submit")):
                with self.assertRaisesRegex(ValueError, "silver\\.evidence_path"):
                    spark_submit.main(["--job", "silver", "--config", str(path)])

    def test_trino_query_http_fallback_drains_all_next_uri_pages(self):
        pages = [
            {"data": [[1]], "nextUri": "http://localhost:8080/v1/statement/2"},
            {"data": [[2]], "nextUri": "http://localhost:8080/v1/statement/3"},
            {"data": [[3]]},
        ]

        class FakeResponse:
            def __init__(self, payload):
                self._payload = payload

            def __enter__(self):
                return io.StringIO(json.dumps(self._payload))

            def __exit__(self, *args):
                return False

        with patch.object(spark_submit.shutil, "which", return_value=None), \
             patch.object(spark_submit.urllib.request, "urlopen", side_effect=[FakeResponse(p) for p in pages]) as mock_open:
            rows = spark_submit.trino_query(LOCAL, "SELECT 1")
        self.assertEqual(rows, [[1], [2], [3]])
        self.assertEqual(mock_open.call_count, 3)

    def test_silver_and_gold_reject_hour_flag_and_omit_manifest_in_configmap(self):
        with tempfile.TemporaryDirectory() as directory:
            config = copy.deepcopy(CLUSTER)
            path = Path(directory) / "config.yml"
            path.write_text(json.dumps(config), encoding="utf-8")
            for job in ("silver", "gold"):
                with self.assertRaisesRegex(ValueError, "--hour"):
                    spark_submit.main(["--job", job, "--config", str(path), "--hour", "2024-01-01-0"])
                cm = spark_submit.cluster_configmap(config, f"{job}-test", None, "uid-1", job=job)
                self.assertNotIn("manifest.csv", cm["data"])
                self.assertIn(f"build_{job}.py", cm["data"])
                job_manifest = spark_submit.cluster_job(config, f"{job}-test", None, job=job)
                self.assertIn(f"/runtime/build_{job}.py", job_manifest["spec"]["template"]["spec"]["containers"][0]["args"])

    def test_gold_community_tables_reconcile_trino_counts_before_recording(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            config = copy.deepcopy(LOCAL)
            evidence = root / "gold.json"
            csv_path = root / "experiments.csv"
            config["gold"]["evidence_path"] = str(evidence)
            config["inspection"]["experiments_path"] = str(csv_path)
            config_path = root / "config.yml"
            config_path.write_text(json.dumps(config), encoding="utf-8")
            write_csv(csv_path, spark_submit.EXPERIMENT_COLUMNS, [])

            community_tables = {
                "community_development_daily": {
                    "table": "gh_ecosystem.gold.community_development_daily",
                    "row_count": 4,
                },
                "issue_pr_relationships_daily": {
                    "table": "gh_ecosystem.gold.issue_pr_relationships_daily",
                    "row_count": 0,
                },
                "repository_growth_daily": {
                    "table": "gh_ecosystem.gold.repository_growth_daily",
                    "row_count": 4,
                },
            }
            gold_result = {
                "status": "success",
                "run_id": "gold-17-run",
                "recorded_at": "2024-01-01T00:00:00Z",
                "source_table": "gh_ecosystem.silver.events",
                "table": "gh_ecosystem.gold.event_volume_daily",
                "tables": {
                    "event_volume_daily": "gh_ecosystem.gold.event_volume_daily",
                    **{name: details["table"] for name, details in community_tables.items()},
                },
                "community_tables": community_tables,
                "total_metric_rows": 15,
                "total_event_count": 100,
            }
            table_counts = {
                "gh_ecosystem.gold.community_development_daily": 4,
                "gh_ecosystem.gold.issue_pr_relationships_daily": 0,
                "gh_ecosystem.gold.repository_growth_daily": 4,
            }
            cli = ["--job", "gold", "--config", str(config_path)]
            with patch.object(spark_submit, "local_environment", return_value=({}, [])), \
                 patch.object(spark_submit, "docker_submit", side_effect=lambda *a, **kw: copy.deepcopy(gold_result)), \
                 patch.object(spark_submit, "trino_gold_totals", return_value=(15, 100)), \
                 patch.object(spark_submit, "trino_count", side_effect=lambda cfg, table: table_counts[table]) as count:
                self.assertEqual(spark_submit.main(cli), 0)
                self.assertCountEqual([c.args[1] for c in count.call_args_list], table_counts.keys())
                saved = load_config(evidence)
                self.assertEqual(saved["community_tables"]["issue_pr_relationships_daily"]["trino_row_count"], 0)
                with csv_path.open(newline="", encoding="utf-8") as stream:
                    csv_rows = list(csv.DictReader(stream))
                self.assertEqual({row["experiment_id"] for row in csv_rows}, {"ISSUE-17"})
                metrics = {row["metric"]: row["value"] for row in csv_rows}
                self.assertEqual(metrics["gold.trino_community_development_daily_row_count"], "4")
                self.assertEqual(metrics["gold.trino_issue_pr_relationships_daily_row_count"], "0")

                before = (evidence.read_bytes(), csv_path.read_bytes())
                table_counts["gh_ecosystem.gold.repository_growth_daily"] = 3
                with self.assertRaisesRegex(ValueError, "gold\\.repository_growth_daily.*count mismatch"):
                    spark_submit.main(cli)
                self.assertEqual((evidence.read_bytes(), csv_path.read_bytes()), before)

    def test_gold_mandatory_tables_reconcile_trino_counts_before_recording(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            config = copy.deepcopy(LOCAL)
            evidence = root / "gold.json"
            csv_path = root / "experiments.csv"
            config["gold"]["evidence_path"] = str(evidence)
            config["inspection"]["experiments_path"] = str(csv_path)
            config_path = root / "config.yml"
            config_path.write_text(json.dumps(config), encoding="utf-8")
            write_csv(csv_path, spark_submit.EXPERIMENT_COLUMNS, [])

            community_tables = {
                "community_development_daily": {
                    "table": "gh_ecosystem.gold.community_development_daily",
                    "row_count": 4,
                },
                "issue_pr_relationships_daily": {
                    "table": "gh_ecosystem.gold.issue_pr_relationships_daily",
                    "row_count": 0,
                },
                "repository_growth_daily": {
                    "table": "gh_ecosystem.gold.repository_growth_daily",
                    "row_count": 4,
                },
            }
            mandatory_tables = {
                "active_repositories_daily": {
                    "table": "gh_ecosystem.gold.active_repositories_daily",
                    "row_count": 2,
                },
                "temporal_activity": {
                    "table": "gh_ecosystem.gold.temporal_activity",
                    "row_count": 20,
                    "event_count": 100,
                },
                "repository_activity_daily": {
                    "table": "gh_ecosystem.gold.repository_activity_daily",
                    "row_count": 4,
                    "event_count": 100,
                },
                "contributor_concentration_daily": {
                    "table": "gh_ecosystem.gold.contributor_concentration_daily",
                    "row_count": 4,
                },
            }
            gold_result = {
                "status": "success",
                "run_id": "gold-16-run",
                "recorded_at": "2024-01-01T00:00:00Z",
                "source_table": "gh_ecosystem.silver.events",
                "table": "gh_ecosystem.gold.event_volume_daily",
                "tables": {
                    "event_volume_daily": "gh_ecosystem.gold.event_volume_daily",
                    **{name: details["table"] for name, details in community_tables.items()},
                    **{name: details["table"] for name, details in mandatory_tables.items()},
                },
                "community_tables": community_tables,
                "mandatory_tables": mandatory_tables,
                "total_metric_rows": 15,
                "total_event_count": 100,
            }
            table_counts = {
                "gh_ecosystem.gold.community_development_daily": 4,
                "gh_ecosystem.gold.issue_pr_relationships_daily": 0,
                "gh_ecosystem.gold.repository_growth_daily": 4,
                "gh_ecosystem.gold.active_repositories_daily": 2,
                "gh_ecosystem.gold.contributor_concentration_daily": 4,
            }
            table_totals = {
                "gh_ecosystem.gold.event_volume_daily": (15, 100),
                "gh_ecosystem.gold.temporal_activity": (20, 100),
                "gh_ecosystem.gold.repository_activity_daily": (4, 100),
            }
            cli = ["--job", "gold", "--config", str(config_path)]
            with patch.object(spark_submit, "local_environment", return_value=({}, [])), \
                 patch.object(spark_submit, "docker_submit", side_effect=lambda *a, **kw: copy.deepcopy(gold_result)), \
                 patch.object(spark_submit, "trino_gold_totals", side_effect=lambda cfg, table: table_totals[table]) as totals, \
                 patch.object(spark_submit, "trino_count", side_effect=lambda cfg, table: table_counts[table]) as count:
                self.assertEqual(spark_submit.main(cli), 0)
                self.assertCountEqual([c.args[1] for c in totals.call_args_list], table_totals.keys())
                self.assertCountEqual([c.args[1] for c in count.call_args_list], table_counts.keys())
                saved = load_config(evidence)
                self.assertEqual(saved["mandatory_tables"]["temporal_activity"]["trino_event_count"], 100)
                self.assertEqual(saved["mandatory_tables"]["active_repositories_daily"]["trino_row_count"], 2)
                with csv_path.open(newline="", encoding="utf-8") as stream:
                    csv_rows = list(csv.DictReader(stream))
                self.assertEqual({row["experiment_id"] for row in csv_rows}, {"ISSUE-16"})
                metrics = {row["metric"]: row["value"] for row in csv_rows}
                self.assertEqual(metrics["gold.trino_temporal_activity_event_count"], "100")
                self.assertEqual(metrics["gold.trino_repository_activity_daily_event_count"], "100")
                self.assertEqual(metrics["gold.trino_contributor_concentration_daily_row_count"], "4")

                before = (evidence.read_bytes(), csv_path.read_bytes())
                table_totals["gh_ecosystem.gold.temporal_activity"] = (20, 99)
                with self.assertRaisesRegex(ValueError, "gold\\.temporal_activity.*count mismatch"):
                    spark_submit.main(cli)
                self.assertEqual((evidence.read_bytes(), csv_path.read_bytes()), before)

                table_totals["gh_ecosystem.gold.temporal_activity"] = (20, 100)
                table_counts["gh_ecosystem.gold.contributor_concentration_daily"] = 3
                with self.assertRaisesRegex(ValueError, "gold\\.contributor_concentration_daily.*count mismatch"):
                    spark_submit.main(cli)
                self.assertEqual((evidence.read_bytes(), csv_path.read_bytes()), before)
