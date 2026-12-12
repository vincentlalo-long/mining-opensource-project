import gzip
import hashlib
import io
import json
import subprocess
import tempfile
import unittest
from contextlib import redirect_stdout
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch
from urllib.error import HTTPError

from gh_ecosystem.ingest import EXPERIMENT_COLUMNS, MANIFEST_COLUMNS, load_config, read_csv, write_csv
from gh_ecosystem.pipeline import build_range, ingest_range, main, matches_minio, range_hours, record_run, stage_raw


ROOT = Path(__file__).resolve().parents[1]


class PipelineTests(unittest.TestCase):
    def test_profile_main_cold_warm_and_failure_keep_input_identity(self):
        with tempfile.TemporaryDirectory() as directory:
            config = load_config(ROOT / "config/contract-local.example.yml")
            config["profiling"] = {"evidence_dir": str(Path(directory) / "profiles")}
            config["storage"]["raw_dir"] = str(Path(directory) / "raw")
            config["inspection"]["manifest_path"] = str(Path(directory) / "manifest.csv")
            config["inspection"]["experiments_path"] = str(Path(directory) / "experiments.csv")
            write_csv(Path(config["inspection"]["experiments_path"]), EXPERIMENT_COLUMNS, [])
            row = {"hour": "2024-01-01-0", "sha256": "synthetic", "compressed_bytes": "3"}
            for reused, fail in ((False, False), (True, False), (True, True)):
                with patch("gh_ecosystem.pipeline.load_config", return_value=config), \
                        patch("gh_ecosystem.pipeline.acquire_sample", return_value=(None, row, None, reused)), \
                        patch("gh_ecosystem.pipeline.stage_raw"), \
                        patch("gh_ecosystem.pipeline.build_range", side_effect=RuntimeError("fixture") if fail else None), \
                        patch("gh_ecosystem.pipeline.record_run"), \
                        patch("sys.stderr", io.StringIO()):
                    args = ["--from", row["hour"], "--to", row["hour"], "--config", "fixture.yml"]
                    if fail:
                        with self.assertRaises(SystemExit):
                            main(args)
                    else:
                        main(args)
            records = [json.loads(path.read_text()) for path in Path(config["profiling"]["evidence_dir"]).glob("*.json")]
            self.assertEqual(len(records), 3)
            self.assertEqual(len({record["run_id"] for record in records}), 3)
            self.assertEqual(len({record["input_digest"] for record in records}), 1)
            self.assertEqual(sum(record["cache"]["reused"] for record in records), 2)
            self.assertEqual(sum(record["status"] == "failed" for record in records), 1)

    def test_profile_records_failed_and_verified_stages_without_changing_outputs(self):
        from gh_ecosystem.profiling import PipelineProfile, measured
        with tempfile.TemporaryDirectory() as directory:
            config = load_config(ROOT / "config/contract-local.example.yml")
            config["profiling"] = {"evidence_dir": directory}
            config["inspection"]["experiments_path"] = str(Path(directory) / "experiments.csv")
            write_csv(Path(config["inspection"]["experiments_path"]), EXPERIMENT_COLUMNS, [])
            rows = [{"hour": "2024-01-01-0", "sha256": "abc", "compressed_bytes": "3"}]
            with PipelineProfile(config, "fixture.yml", ["2024-01-01-0"]) as profile:
                profile.inputs(rows)
                profile.cache(True)
                with patch("gh_ecosystem.profiling.time.perf_counter", side_effect=[10.0, 12.0]):
                    self.assertEqual(measured("bronze.submit_wait", lambda: {"table_count": 1}), {"table_count": 1})
                with self.assertRaises(RuntimeError):
                    measured("silver.verify", lambda: (_ for _ in ()).throw(RuntimeError("SECRET_VALUE")))
            evidence = json.loads(profile.path.read_text())
            self.assertEqual(evidence["status"], "failed")
            self.assertEqual(evidence["stages"][0]["seconds"], 2.0)
            self.assertEqual(evidence["stages"][1]["status"], "failed")
            self.assertNotIn("SECRET_VALUE", profile.path.read_text())
            self.assertEqual(evidence["cache"], {"reused": 1, "downloaded": 0})
            ledger = read_csv(Path(config["inspection"]["experiments_path"]), EXPERIMENT_COLUMNS)
            self.assertTrue(ledger)
            self.assertEqual({row["run_id"] for row in ledger}, {evidence["run_id"]})
            self.assertEqual(evidence["optimizations"]["multi_day_bronze"], "retain_daily_pending_aws_pilot")
            self.assertIsNone(evidence["resources"]["executor_shuffle_bytes"])

    def test_profile_separates_submission_wait_and_trino_verification(self):
        from gh_ecosystem.profiling import PipelineProfile
        from gh_ecosystem.pipeline import submit_job

        def verify(config, result, job):
            # The real verifier mutates nested result dicts after submission.
            result["trino_row_count"] = 1
            return "1 event"

        with tempfile.TemporaryDirectory() as directory:
            config = load_config(ROOT / "config/contract-cluster.example.yml")
            config["profiling"] = {"evidence_dir": directory}
            config["inspection"]["experiments_path"] = str(Path(directory) / "experiments.csv")
            write_csv(Path(config["inspection"]["experiments_path"]), EXPERIMENT_COLUMNS, [])
            result = {"table_count": 1}
            with PipelineProfile(config, "fixture.yml", ["2024-01-01-0"]) as profile, \
                    patch("gh_ecosystem.spark_submit.cluster_submit", return_value=result), \
                    patch("gh_ecosystem.spark_submit.verify_trino", side_effect=verify) as verify_mock:
                self.assertIs(submit_job(config, Path("fixture.yml"), "bronze"), result)
            verify_mock.assert_called_once()
            evidence = json.loads(profile.path.read_text())
            self.assertEqual([s["name"] for s in evidence["stages"]], ["bronze.submit_wait", "bronze.verify"])
            self.assertEqual(evidence["status"], "success")
            submit_wait, verify_stage = evidence["stages"]
            self.assertEqual(submit_wait["output"]["table_count"], 1)
            self.assertNotIn("trino_row_count", submit_wait["output"])
            self.assertEqual(
                submit_wait["output_digest"],
                hashlib.sha256(json.dumps(submit_wait["output"], sort_keys=True).encode()).hexdigest(),
            )
            self.assertEqual(verify_stage["output"]["trino_row_count"], 1)

    def test_record_run_reuses_active_profile_identity(self):
        from gh_ecosystem.profiling import PipelineProfile
        with tempfile.TemporaryDirectory() as directory:
            config = load_config(ROOT / "config/contract-local.example.yml")
            config["profiling"] = {"evidence_dir": str(Path(directory) / "profiles")}
            config["inspection"]["experiments_path"] = str(Path(directory) / "experiments.csv")
            write_csv(Path(config["inspection"]["experiments_path"]), EXPERIMENT_COLUMNS, [])
            rows = [{"hour": "2024-01-01-0", "sha256": "abc", "compressed_bytes": "3",
                     "source_url": "https://gharchive.org/2024-01-01-0.json.gz"}]
            results = {
                "bronze": {"table": "gh_ecosystem.bronze.events", "total_events": 1, "trino_count": 1},
                "silver": {"tables": {"events": "gh_ecosystem.silver.events"}, "trino_events_count": 1},
                "gold": {"tables": {"volume": "gh_ecosystem.gold.event_volume_daily"},
                         "trino_row_count": 1, "trino_event_count": 1},
            }
            with PipelineProfile(config, Path("fixture.yml"), ["2024-01-01-0"]) as profile, \
                    patch("gh_ecosystem.pipeline.data_file_bytes", return_value=0):
                record_run(config, Path("fixture.yml"), rows, results)
            ledger = read_csv(Path(config["inspection"]["experiments_path"]), EXPERIMENT_COLUMNS)
            issue_rows = [row for row in ledger if row["experiment_id"] == "ISSUE-18"]
            self.assertTrue(issue_rows)
            self.assertEqual({row["run_id"] for row in ledger}, {profile.evidence["run_id"]})

    def test_disabled_profile_is_identity_and_writes_nothing(self):
        from gh_ecosystem.profiling import PipelineProfile, measured
        with tempfile.TemporaryDirectory() as directory:
            config = load_config(ROOT / "config/contract-local.example.yml")
            config.pop("profiling", None)
            config["inspection"]["experiments_path"] = str(Path(directory) / "experiments.csv")
            write_csv(Path(config["inspection"]["experiments_path"]), EXPERIMENT_COLUMNS, [])
            with PipelineProfile(config, "fixture.yml", ["2024-01-01-0"]) as profile:
                self.assertFalse(profile.enabled)
                self.assertEqual(measured("stage", lambda: {"a": 1}), {"a": 1})
            self.assertEqual(list(Path(directory).iterdir()),
                             [Path(config["inspection"]["experiments_path"])])
            config["profiling"] = {"evidence_dir": ""}
            with PipelineProfile(config, "fixture.yml", ["2024-01-01-0"]) as empty_profile:
                self.assertFalse(empty_profile.enabled)
            self.assertEqual(list(Path(directory).iterdir()),
                             [Path(config["inspection"]["experiments_path"])])

    def test_aws_main_admits_only_scoped_credentials_with_enough_time(self):
        args = ["--from", "2024-01-01-0", "--to", "2024-01-01-0", "--config", "fixture.yml"]
        near_expiry = (datetime.now(timezone.utc) + timedelta(seconds=60)).isoformat()
        for case, scopes, returncode, expected in (
            ("missing", ["", ""], 1, "missing"),
            ("invalid", ["main\ninvalid\n123\ntrue", "main\ntrue"], 0, "expiration"),
            ("other scope", ["demo\n2099-01-01T00:00:00Z\n123\ntrue", "main\ntrue"], 0, "scope"),
            ("empty session", ["main\n2099-01-01T00:00:00Z\n123\nfalse", "main\ntrue"], 0, "incomplete"),
            ("missing version", ["main\n2099-01-01T00:00:00Z\n\ntrue", "main\ntrue"], 0, "resource version"),
            ("expired", ["main\n2000-01-01T00:00:00Z\n123\ntrue", "main\ntrue"], 0, "expires too soon"),
            ("near expiry", [f"main\n{near_expiry}\n123\ntrue", "main\ntrue"], 0, "expires too soon"),
            ("other JDBC scope", ["main\n2099-01-01T00:00:00Z\n123\ntrue", "demo\ntrue"], 0, "scope"),
            ("valid", ["main\n2099-01-01T00:00:00Z\n123\ntrue", "main\ntrue"], 0, None),
        ):
            with self.subTest(case=case), tempfile.TemporaryDirectory() as directory:
                config = load_config(ROOT / "config/contract-cluster.example.yml")
                config["deployment"] = load_config(ROOT / "config/aws.example.yml")["deployment"]
                config["iceberg"]["warehouse"] = "s3://fixture-curated/warehouse/main"
                config["storage"].update(backend="aws_s3", raw_input="pre_staged")
                config["inspection"]["manifest_path"] = str(Path(directory) / "manifest.csv")
                config["inspection"]["experiments_path"] = str(Path(directory) / "experiments.csv")
                write_csv(Path(config["inspection"]["experiments_path"]), EXPERIMENT_COLUMNS, [])

                def kubectl(command, **kwargs):
                    if command[1:3] == ["config", "current-context"]:
                        return subprocess.CompletedProcess(command, 0, stdout="k3d-gh-aws\n")
                    self.assertEqual(command[1:7], ["--context", "k3d-gh-aws", "-n", "gh", "get", "secret"])
                    secret = command[7]
                    self.assertIn(secret, ("gh-main-s3-writer", "gh-main-jdbc-writer"))
                    output = scopes[0 if secret == "gh-main-s3-writer" else 1]
                    return subprocess.CompletedProcess(command, returncode, stdout=output, stderr="not for logs")

                rows = [{"hour": "2024-01-01-0", "status": "ok"}]
                with patch("gh_ecosystem.pipeline.load_config", return_value=config), \
                        patch.dict('os.environ',{'AWS_ACCESS_KEY_ID':'fixture','AWS_SECRET_ACCESS_KEY':'fixture','AWS_SESSION_TOKEN':'fixture','GH_INGEST_EXPIRES_AT':'2099-01-01T00:00:00Z'},clear=True), \
                        patch("subprocess.run", side_effect=kubectl), \
                        patch("gh_ecosystem.pipeline.load_staged_rows", return_value=rows) as stage, \
                        patch("gh_ecosystem.pipeline.submit_job", return_value={"total_events": 1}) as submit, \
                        patch("gh_ecosystem.pipeline.record_run"):
                    if expected is None:
                        main(args)
                        stage.assert_called_once()
                        self.assertEqual([call.args[2] for call in submit.call_args_list], ["bronze", "silver", "gold"])
                    else:
                        error = io.StringIO()
                        with self.assertRaises(SystemExit), patch("sys.stderr", error):
                            main(args)
                        self.assertIn(expected, error.getvalue())
                        self.assertNotIn("not for logs", error.getvalue())
                        stage.assert_not_called()
                        submit.assert_not_called()

    def test_minio_stat_accepts_json_lines_and_rejects_invalid_shapes(self):
        row = {"compressed_bytes": "3", "sha256": "abc"}
        stat = json.dumps({"size": 3, "metadata": {"X-Amz-Meta-Sha256": "abc"}})
        for output in (stat, 'warning: retry\n{"status":"info"}\n' + stat + '\n'):
            with self.subTest(output=output):
                self.assertTrue(matches_minio(subprocess.CompletedProcess([], 0, output.encode()), row))
        for output in ('warning only', '{}', '[]', 'null', '{"size":3,"metadata":[]}',
                       stat.replace('abc', 'wrong'), stat.replace('"size": 3', '"size": 4')):
            with self.subTest(output=output):
                self.assertFalse(matches_minio(subprocess.CompletedProcess([], 0, output.encode()), row))

    def test_local_manifest_outside_checkout(self):
        with tempfile.TemporaryDirectory() as directory, tempfile.TemporaryDirectory() as checkout:
            config_path = ROOT / "config/contract-local.example.yml"
            config = load_config(config_path)
            config["inspection"]["manifest_path"] = str(Path(directory) / "manifest.csv")
            rows = [{"hour": "2024-01-01-0", "status": "ok"}]

            def submit(settings, path, job):
                if job == "bronze":
                    manifest = Path(checkout) / settings["inspection"]["manifest_path"]
                    self.assertTrue(manifest.is_relative_to(Path(checkout)))
                    self.assertEqual(read_csv(manifest, MANIFEST_COLUMNS)[0]["hour"], rows[0]["hour"])
                return {"total_events": 1}

            with patch("gh_ecosystem.spark_submit.ROOT", Path(checkout)), \
                    patch("gh_ecosystem.pipeline.submit_job", side_effect=submit):
                self.assertEqual(build_range(config, config_path, rows)["bronze"]["total_events"], 1)
            self.assertEqual(list((Path(checkout) / "data/runtime").iterdir()), [])

    def test_one_hour(self):
        hours = range_hours("2024-01-01-0", "2024-01-01-0")
        self.assertEqual(hours, ["2024-01-01-0"])

    def test_inclusive_range_across_midnight(self):
        hours = range_hours("2024-01-01-23", "2024-01-02-1")
        self.assertEqual(hours, ["2024-01-01-23", "2024-01-02-0", "2024-01-02-1"])

    def test_backfill_has_720_hours(self):
        hours = range_hours("2024-01-01-0", "2024-01-30-23")
        self.assertEqual(len(hours), 720)
        self.assertEqual(len(set(hours)), 720)

    def test_invalid_and_reversed_ranges(self):
        for start, end in [("2024-01-01-00", "2024-01-02-1"), ("2024-01-02-0", "2024-01-01-23")]:
            with self.subTest(start=start, end=end), self.assertRaises(ValueError):
                range_hours(start, end)

    def test_resume_after_middle_hour_fails(self):
        with tempfile.TemporaryDirectory() as directory:
            config = load_config(ROOT / "config/contract-local.example.yml")
            config["storage"]["raw_dir"] = directory
            manifest = Path(directory) / "manifest.csv"
            config["inspection"]["manifest_path"] = str(manifest)
            hours = range_hours("2024-01-01-0", "2024-01-01-2")

            def archive():
                response = io.BytesIO(gzip.compress(b'{"id":"test"}\n'))
                response.headers = {"Content-Length": str(response.getbuffer().nbytes)}
                return response

            unavailable = HTTPError("https://example.invalid", 404, "Not Found", {}, None)
            with patch("urllib.request.urlopen", side_effect=[archive(), unavailable]), redirect_stdout(io.StringIO()):
                with self.assertRaisesRegex(RuntimeError, "Ingest failed for 2024-01-01-1"):
                    ingest_range(config, hours)
            first, second = read_csv(manifest, MANIFEST_COLUMNS)
            self.assertEqual((first["status"], second["status"]), ("ok", "failed"))

            with patch("urllib.request.urlopen", side_effect=[archive(), archive()]) as download:
                with redirect_stdout(io.StringIO()):
                    ingest_range(config, hours)
            self.assertEqual([c.args[0].full_url.rsplit("/", 1)[-1] for c in download.call_args_list],
                             [f"{hour}.json.gz" for hour in hours[1:]])
            rows = read_csv(manifest, MANIFEST_COLUMNS)
            self.assertEqual([row["hour"] for row in rows], hours)
            self.assertEqual({row["status"] for row in rows}, {"ok"})
            self.assertEqual(rows[0], first)

    def test_only_selected_hours_reach_bronze_and_curated_runs_once(self):
        with tempfile.TemporaryDirectory() as directory:
            config_path = ROOT / "config/contract-local.example.yml"
            config = load_config(config_path)
            manifest = Path(directory) / "manifest.csv"
            config["inspection"]["manifest_path"] = str(manifest)
            rows = [{"hour": hour, "status": "ok"} for hour in range_hours("2024-01-01-22", "2024-01-02-1")]
            write_csv(manifest, MANIFEST_COLUMNS, rows)
            expected = read_csv(manifest, MANIFEST_COLUMNS)[1:]
            jobs = []
            batches = []

            def submit(settings, path, job):
                self.assertEqual(path, config_path)
                selected = read_csv(Path(directory) / settings["inspection"]["manifest_path"], MANIFEST_COLUMNS)
                if job == "bronze":
                    batches.append(selected)
                else:
                    self.assertEqual(selected, read_csv(manifest, MANIFEST_COLUMNS))
                jobs.append(job)
                return {"total_events": len(selected)}

            with patch("gh_ecosystem.spark_submit.ROOT", Path(directory)), \
                    patch("gh_ecosystem.pipeline.submit_job", side_effect=submit):
                first = build_range(config, config_path, expected)
                second = build_range(config, config_path, expected)
            self.assertEqual(jobs, ["bronze", "bronze", "silver", "gold"] * 2)
            self.assertEqual(batches, [expected[:1], expected[1:]] * 2)
            self.assertEqual(first["bronze"]["total_events"], 3)
            self.assertEqual(first, second)
            self.assertEqual(list((Path(directory) / "data/runtime").iterdir()), [])

    def test_failed_silver_skips_gold(self):
        with tempfile.TemporaryDirectory() as directory:
            config_path = ROOT / "config/contract-cluster.example.yml"
            config = load_config(config_path)
            config["inspection"]["manifest_path"] = str(Path(directory) / "manifest.csv")
            with patch("gh_ecosystem.pipeline.submit_job", side_effect=[{"total_events": 0}, RuntimeError("driver failed")]) as submit:
                with self.assertRaisesRegex(RuntimeError, "Silver failed for 2024-01-01-0.*driver failed"):
                    build_range(config, config_path, [{"hour": "2024-01-01-0", "status": "ok"}])
            self.assertEqual([call.args[2] for call in submit.call_args_list], ["bronze", "silver"])

    def test_stage_raw_resumes_upload_and_skips_verified_objects(self):
        with tempfile.TemporaryDirectory() as directory:
            config = load_config(ROOT / "config/contract-cluster.example.yml")
            config["storage"]["spark_raw_dir"] = "s3a://raw/test-prefix"
            row = {"hour": "2024-01-01-0", "compressed_bytes": "3", "sha256": "abc"}
            archive = Path(directory) / "archive"
            archive.write_bytes(b"raw")
            row["local_path"] = str(archive)
            missing = subprocess.CompletedProcess([], 1, b"", b"not found")
            verified = subprocess.CompletedProcess([], 0, json.dumps({
                "size": 3, "metadata": {"X-Amz-Meta-Sha256": "abc"},
            }).encode(), b"")
            with redirect_stdout(io.StringIO()), patch("gh_ecosystem.pipeline.minio_command",
                                                       side_effect=[missing, missing, verified, verified]) as mc, \
                    patch("gh_ecosystem.pipeline.upload_minio", side_effect=[RuntimeError("connection reset"), None]) as upload:
                with self.assertRaisesRegex(RuntimeError, "Stage raw failed for 2024-01-01-0: connection reset"):
                    stage_raw(config, [row])
                stage_raw(config, [row])
                stage_raw(config, [row])
            self.assertEqual(upload.call_count, 2)
            self.assertEqual(mc.call_count, 4)
            self.assertEqual(mc.call_args.args[-1], "pipeline/raw/test-prefix/2024-01-01-0.json.gz")

    def test_raw_budget_counts_cached_files_and_bounds_streamed_download(self):
        with tempfile.TemporaryDirectory() as directory:
            config = load_config(ROOT / "config/contract-local.example.yml")
            config["storage"]["raw_dir"] = directory
            manifest = Path(directory) / "manifest.csv"
            config["inspection"]["manifest_path"] = str(manifest)
            content = gzip.compress(b'{"id":"test"}\n')
            config["capacity"]["raw_budget_bytes"] = 2 * len(content) - 1
            hours = range_hours("2024-01-01-0", "2024-01-01-1")

            def archive():
                response = io.BytesIO(content)
                response.headers = {}
                return response

            with patch("urllib.request.urlopen", return_value=archive()), redirect_stdout(io.StringIO()):
                ingest_range(config, hours[:1])
            with patch("urllib.request.urlopen", return_value=archive()) as download, redirect_stdout(io.StringIO()):
                with self.assertRaisesRegex(RuntimeError, "2024-01-01-1.*remaining configured budget"):
                    ingest_range(config, hours[1:])
            download.assert_called_once()
            rows = read_csv(manifest, MANIFEST_COLUMNS)
            self.assertEqual([row["status"] for row in rows], ["ok", "failed"])
            self.assertFalse((Path(directory) / f"{hours[1]}.json.gz").exists())
            self.assertEqual(list(Path(directory).glob("*.part")), [])

    def test_records_actual_file_sizes_without_rewriting_prior_rows(self):
        with tempfile.TemporaryDirectory() as directory:
            config_path = ROOT / "config/contract-local.example.yml"
            config = load_config(config_path)
            csv_path = Path(directory) / "experiments.csv"
            config["inspection"]["experiments_path"] = str(csv_path)
            rows = [{"source_url": "start", "compressed_bytes": "4"}, {"source_url": "end", "compressed_bytes": "6"}]
            contract = json.loads((ROOT / "src/gh_ecosystem/event_contract_v1.json").read_text())
            silver_tables = {table["name"].split(".")[1]: "catalog." + table["name"]
                             for table in contract["silver"] if "payload_columns" in table}
            silver_tables.update(events="catalog.silver.events", conflicts="catalog.silver.conflicts")
            results = {
                "bronze": {"table": "catalog.bronze.events", "total_events": 10, "trino_count": 12},
                "silver": {"tables": silver_tables, "trino_events_count": 11},
                "gold": {"table": "catalog.gold.event_volume_daily", "trino_row_count": 2, "trino_event_count": 11},
            }
            sizes = list(range(1, len(silver_tables) + 3))
            with patch("gh_ecosystem.spark_submit.trino_query", side_effect=[[[str(size)]] for size in sizes] * 2) as query:
                record_run(config, config_path, rows, results)
                first = read_csv(csv_path, EXPERIMENT_COLUMNS)
                record_run(config, config_path, rows, results)
            self.assertIn('FROM "iceberg"."bronze"."events$files" WHERE content = 0', query.call_args_list[0].args[1])
            all_rows = read_csv(csv_path, EXPERIMENT_COLUMNS)
            self.assertEqual(all_rows[:len(first)], first)
            self.assertEqual(len({row["run_id"] for row in all_rows}), 2)
            metrics = {row["metric"]: row["value"] for row in first}
            self.assertEqual(metrics["raw.verified_hours"], "2")
            self.assertEqual(metrics["raw.compressed_bytes"], "10")
            self.assertEqual(len(sizes), 15)
            self.assertEqual(metrics["curated.active_data_bytes"], str(sum(sizes)))
            self.assertEqual(len([key for key in metrics if key.endswith(".active_data_bytes")]), 16)
            for table in silver_tables.values():
                self.assertIn(table.removeprefix("catalog.") + ".active_data_bytes", metrics)

    def test_records_all_gold_tables_when_gold_tables_dict_is_present(self):
        with tempfile.TemporaryDirectory() as directory:
            config_path = ROOT / "config/contract-local.example.yml"
            config = load_config(config_path)
            csv_path = Path(directory) / "experiments.csv"
            config["inspection"]["experiments_path"] = str(csv_path)
            rows = [{"source_url": "start", "compressed_bytes": "4"}]
            gold_tables = {
                "event_volume_daily": "catalog.gold.event_volume_daily",
                "community_development_daily": "catalog.gold.community_development_daily",
                "issue_pr_relationships_daily": "catalog.gold.issue_pr_relationships_daily",
                "repository_growth_daily": "catalog.gold.repository_growth_daily",
            }
            results = {
                "bronze": {"table": "catalog.bronze.events", "total_events": 10, "trino_count": 10},
                "silver": {"tables": {"events": "catalog.silver.events"}, "trino_events_count": 10},
                "gold": {
                    "table": "catalog.gold.event_volume_daily",
                    "tables": gold_tables,
                    "trino_row_count": 2,
                    "trino_event_count": 10,
                },
            }
            # 1 bronze + 1 silver + 4 gold = 6 tables
            sizes = [10, 20, 30, 40, 50, 60]
            with patch("gh_ecosystem.spark_submit.trino_query", side_effect=[[[str(size)]] for size in sizes]):
                record_run(config, config_path, rows, results)
            recorded = read_csv(csv_path, EXPERIMENT_COLUMNS)
            metrics = {row["metric"]: row["value"] for row in recorded}
            self.assertEqual(metrics["curated.active_data_bytes"], str(sum(sizes)))
            for table in gold_tables.values():
                self.assertIn(table.removeprefix("catalog.") + ".active_data_bytes", metrics)
