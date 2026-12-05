import gzip
import io
import json
import subprocess
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest.mock import patch
from urllib.error import HTTPError

from gh_ecosystem.ingest import EXPERIMENT_COLUMNS, MANIFEST_COLUMNS, load_config, read_csv, write_csv
from gh_ecosystem.pipeline import build_range, ingest_range, matches_minio, range_hours, record_run, stage_raw


ROOT = Path(__file__).resolve().parents[1]


class PipelineTests(unittest.TestCase):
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
