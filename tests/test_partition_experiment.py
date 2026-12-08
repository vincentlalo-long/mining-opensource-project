"""Unit tests and optional real Spark/Iceberg tests for EXP-022 (Issue #22)."""

import copy
import json
import os
import tempfile
import unittest
import uuid
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import patch

from gh_ecosystem import experiments, spark_submit
from gh_ecosystem.ingest import EXPERIMENT_COLUMNS, load_config, read_csv
from gh_ecosystem.partition_experiment import (
    LAYOUT_STATES,
    QUERY_NAMES,
    choose_query_targets,
    evidence_path_for_config,
    payload_to_experiment_result,
    run_partition_benchmark,
    summarize_layout_files,
)


ROOT = Path(__file__).resolve().parents[1]
LOCAL = load_config(ROOT / "config/contract-local.example.yml")
CLUSTER = load_config(ROOT / "config/contract-cluster.example.yml")


def _sample_payload(*, run_id=None, recorded_at="2026-12-08T00:00:00Z"):
    def _state(layout, compacted, part_count, file_count, total_bytes, small_files, skew, q_files, q_bytes):
        return {
            "table": f"gh_ecosystem.experiments.exp_022_{layout}",
            "layout": layout,
            "compacted": compacted,
            "files": {
                "partition_count": part_count,
                "file_count": file_count,
                "total_records": 1000,
                "total_bytes": total_bytes,
                "avg_file_bytes": total_bytes / file_count,
                "min_file_bytes": 1024 if small_files else total_bytes // file_count,
                "max_file_bytes": total_bytes // 2,
                "small_file_threshold_bytes": 1048576,
                "small_file_count": small_files,
                "small_file_ratio": small_files / file_count,
                "min_partition_bytes": 1024,
                "max_partition_bytes": int(total_bytes * 0.7),
                "partition_skew_ratio": skew,
                "max_partition_share": 0.7 if layout == "day_type" else 0.55,
                "largest_partitions": [],
                "smallest_partitions": [],
            },
            "queries": {
                q: {
                    "files_scanned": q_files[q],
                    "skipped_files": max(file_count - q_files[q], 0),
                    "scan_bytes": q_bytes[q],
                    "partition_matched_files": q_files[q],
                    "partition_matched_bytes": q_bytes[q],
                    "rows_returned": 5,
                    "top_result_events": 100,
                    "latency_seconds": 0.25,
                    "min_latency_seconds": 0.2,
                    "max_latency_seconds": 0.3,
                    "all_latencies_seconds": [0.2, 0.25, 0.3],
                    "spark_scan_metrics": {},
                    "plan_excerpt": "BatchScan",
                }
                for q in QUERY_NAMES
            },
        }

    return {
        "status": "success",
        "experiment_id": "EXP-022",
        "run_id": run_id or str(uuid.uuid4()),
        "recorded_at": recorded_at,
        "source_table": "gh_ecosystem.silver.events",
        "scope": {
            "event_count": 1000,
            "day_count": 2,
            "event_type_count": 4,
            "min_date": "2024-01-01",
            "max_date": "2024-01-02",
            "days": ["2024-01-01", "2024-01-02"],
            "write_tasks": 4,
            "timed_runs": 3,
            "target_day": "2024-01-01",
            "target_day_events": 600,
            "dominant_event_type": "PushEvent",
            "dominant_event_count": 420,
            "selective_event_type": "ForkEvent",
            "selective_event_count": 30,
        },
        "tables": {
            "day": "gh_ecosystem.experiments.exp_022_day",
            "day_type": "gh_ecosystem.experiments.exp_022_day_type",
        },
        "builds": {
            "day": {"table": "gh_ecosystem.experiments.exp_022_day", "partition_spec": "days(created_at)", "write_tasks": 4, "build_seconds": 1.2},
            "day_type": {"table": "gh_ecosystem.experiments.exp_022_day_type", "partition_spec": "days(created_at), event_type", "write_tasks": 4, "build_seconds": 1.8},
        },
        "compactions": {
            "day": {"compaction_seconds": 0.7, "target_file_size_bytes": 134217728, "rewritten_data_files_count": 8, "added_data_files_count": 2, "rewritten_bytes_count": 20000000},
            "day_type": {"compaction_seconds": 1.1, "target_file_size_bytes": 134217728, "rewritten_data_files_count": 32, "added_data_files_count": 8, "rewritten_bytes_count": 20000000},
        },
        "states": {
            "day_raw": _state("day", False, 2, 8, 20000000, 0, 1.1, {"q_day_all": 4, "q_day_selective_type": 4, "q_day_dominant_type": 4}, {"q_day_all": 11000000, "q_day_selective_type": 11000000, "q_day_dominant_type": 11000000}),
            "day_compacted": _state("day", True, 2, 2, 19500000, 0, 1.1, {"q_day_all": 1, "q_day_selective_type": 1, "q_day_dominant_type": 1}, {"q_day_all": 10700000, "q_day_selective_type": 10700000, "q_day_dominant_type": 10700000}),
            "day_type_raw": _state("day_type", False, 8, 32, 20500000, 24, 5.6, {"q_day_all": 16, "q_day_selective_type": 4, "q_day_dominant_type": 4}, {"q_day_all": 11200000, "q_day_selective_type": 400000, "q_day_dominant_type": 8000000}),
            "day_type_compacted": _state("day_type", True, 8, 8, 20000000, 6, 5.6, {"q_day_all": 4, "q_day_selective_type": 1, "q_day_dominant_type": 1}, {"q_day_all": 11000000, "q_day_selective_type": 350000, "q_day_dominant_type": 7800000}),
        },
    }


class PartitionExperimentUnitTests(unittest.TestCase):
    def test_summarize_layout_files_computes_small_files_and_skew(self):
        files = [
            {"file_path": "f1", "file_size_in_bytes": 4_000_000, "record_count": 700, "partition_key": "day=2024-01-01/event_type=PushEvent"},
            {"file_path": "f2", "file_size_in_bytes": 4_000_000, "record_count": 200, "partition_key": "day=2024-01-01/event_type=PushEvent"},
            {"file_path": "f3", "file_size_in_bytes": 500_000, "record_count": 80, "partition_key": "day=2024-01-01/event_type=IssuesEvent"},
            {"file_path": "f4", "file_size_in_bytes": 500_000, "record_count": 20, "partition_key": "day=2024-01-01/event_type=ForkEvent"},
        ]
        summary = summarize_layout_files(files, small_file_threshold_bytes=1_000_000)
        self.assertEqual(summary["partition_count"], 3)
        self.assertEqual(summary["file_count"], 4)
        self.assertEqual(summary["total_records"], 1000)
        self.assertEqual(summary["total_bytes"], 9_000_000)
        self.assertAlmostEqual(summary["avg_file_bytes"], 2_250_000.0)
        self.assertEqual(summary["min_file_bytes"], 500_000)
        self.assertEqual(summary["max_file_bytes"], 4_000_000)
        self.assertEqual(summary["small_file_count"], 2)
        self.assertAlmostEqual(summary["small_file_ratio"], 0.5)
        # Max partition = 8M, avg partition = 3M -> skew ratio = 8/3
        self.assertAlmostEqual(summary["partition_skew_ratio"], 8_000_000 / 3_000_000)
        self.assertAlmostEqual(summary["max_partition_share"], 8_000_000 / 9_000_000)
        self.assertEqual(summary["largest_partitions"][0]["partition"], "day=2024-01-01/event_type=PushEvent")

    def test_summarize_layout_files_rejects_empty_or_negative(self):
        with self.assertRaises(ValueError):
            summarize_layout_files([])
        with self.assertRaises(ValueError):
            summarize_layout_files([{"file_path": "f1", "file_size_in_bytes": -1, "record_count": 1, "partition_key": "p"}])

    def test_choose_query_targets_prefers_busiest_day_push_and_fork(self):
        counts = [
            {"event_date": "2024-01-01", "event_type": "PushEvent", "event_count": 50},
            {"event_date": "2024-01-01", "event_type": "ForkEvent", "event_count": 5},
            {"event_date": "2024-01-02", "event_type": "PushEvent", "event_count": 100},
            {"event_date": "2024-01-02", "event_type": "ForkEvent", "event_count": 10},
            {"event_date": "2024-01-02", "event_type": "GollumEvent", "event_count": 2},
        ]
        targets = choose_query_targets(counts)
        self.assertEqual(targets["target_day"], "2024-01-02")
        self.assertEqual(targets["dominant_event_type"], "PushEvent")
        self.assertEqual(targets["selective_event_type"], "ForkEvent")

    def test_choose_query_targets_falls_back_without_push_or_fork(self):
        counts = [
            {"event_date": "2024-01-01", "event_type": "WatchEvent", "event_count": 30},
            {"event_date": "2024-01-01", "event_type": "ReleaseEvent", "event_count": 4},
        ]
        targets = choose_query_targets(counts)
        self.assertEqual(targets["dominant_event_type"], "WatchEvent")
        self.assertEqual(targets["selective_event_type"], "ReleaseEvent")

    def test_payload_to_experiment_result_validates_and_emits_all_metrics(self):
        payload = _sample_payload()
        result = payload_to_experiment_result(payload)
        self.assertIn("gh_ecosystem.silver.events", result.source_file)
        # 11 scope/build/compaction + 4 states * (10 file stats + 3 queries * 3 stats) = 87
        self.assertEqual(len(result.measurements), 87)
        metric_names = {m.metric for m in result.measurements}
        for state in LAYOUT_STATES:
            self.assertIn(f"exp022.{state}.file_count", metric_names)
            self.assertIn(f"exp022.{state}.avg_file_bytes", metric_names)
            self.assertIn(f"exp022.{state}.small_file_count", metric_names)
            self.assertIn(f"exp022.{state}.partition_skew_ratio", metric_names)
            for q in QUERY_NAMES:
                self.assertIn(f"exp022.{state}.{q}.scan_bytes", metric_names)
                self.assertIn(f"exp022.{state}.{q}.latency_seconds", metric_names)

        broken = copy.deepcopy(payload)
        broken["states"]["day_compacted"]["files"]["total_records"] = 999
        with self.assertRaisesRegex(ValueError, "record count mismatch"):
            payload_to_experiment_result(broken)

    def test_make_exp_022_runs_local_and_cluster_and_appends_rows(self):
        for label, base_cfg, submit_attr, expected_name in (
            ("local", LOCAL, "docker_submit", "issue_22_partition_ab.json"),
            ("cluster", CLUSTER, "cluster_submit", "issue_22_partition_ab_cluster.json"),
        ):
            with self.subTest(label=label), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                csv_path = root / "experiments.csv"
                cfg = copy.deepcopy(base_cfg)
                cfg["inspection"]["experiments_path"] = str(csv_path)
                cfg_path = root / f"{label}.yml"
                cfg_path.write_text(json.dumps(cfg), encoding="utf-8")

                payloads = [
                    _sample_payload(run_id=f"{label}-run-1", recorded_at="2026-12-08T01:00:00Z"),
                    _sample_payload(run_id=f"{label}-run-2", recorded_at="2026-12-08T02:00:00Z"),
                ]
                self.assertEqual(evidence_path_for_config(cfg), root / expected_name)
                with patch.object(spark_submit, "local_environment", return_value=({}, [])), \
                     patch.object(spark_submit, submit_attr, side_effect=payloads) as mock_submit:
                    first = experiments.run_experiment("EXP-022", cfg_path)
                    second = experiments.run_experiment("EXP-022", cfg_path)

                self.assertEqual(mock_submit.call_count, 2)
                self.assertEqual(mock_submit.call_args.kwargs["job"], "exp-022")
                self.assertEqual(first["run_id"], f"{label}-run-1")
                self.assertEqual(second["run_id"], f"{label}-run-2")
                self.assertEqual(second["recorded_at"], "2026-12-08T02:00:00Z")
                self.assertEqual(first["rows_written"], 87)
                self.assertTrue((root / expected_name).exists())
                saved_json = json.loads((root / expected_name).read_text(encoding="utf-8"))
                self.assertEqual(saved_json["config"], cfg_path.as_posix())
                self.assertEqual(saved_json["run_id"], second["run_id"])
                self.assertEqual(saved_json["recorded_at"], second["recorded_at"])

                rows = read_csv(csv_path, EXPERIMENT_COLUMNS)
                self.assertEqual(len(rows), 174)
                self.assertEqual({row["experiment_id"] for row in rows}, {"EXP-022"})
                second_rows = [row for row in rows if row["run_id"] == saved_json["run_id"]]
                self.assertEqual(len(second_rows), 87)
                self.assertEqual({row["recorded_at"] for row in second_rows}, {saved_json["recorded_at"]})
                self.assertEqual(
                    csv_path.read_text(encoding="utf-8").splitlines()[0],
                    ",".join(EXPERIMENT_COLUMNS),
                )

    def test_cluster_configmap_and_job_support_exp_022(self):
        cm = spark_submit.cluster_configmap(CLUSTER, "exp-022-test", None, "uid-1", job="exp-022")
        self.assertNotIn("manifest.csv", cm["data"])
        self.assertIn("run_exp_022.py", cm["data"])
        job_manifest = spark_submit.cluster_job(CLUSTER, "exp-022-test", None, job="exp-022")
        container = job_manifest["spec"]["template"]["spec"]["containers"][0]
        self.assertEqual(container["name"], "exp-022")
        self.assertIn("/runtime/run_exp_022.py", container["args"])

    def test_cli_module_execution_shares_experiment_result_identity(self):
        import importlib.util
        import sys

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            csv_path = root / "experiments.csv"
            cfg = copy.deepcopy(LOCAL)
            cfg["inspection"]["experiments_path"] = str(csv_path)
            cfg_path = root / "local.yml"
            cfg_path.write_text(json.dumps(cfg), encoding="utf-8")

            spec = importlib.util.spec_from_file_location("__main__", experiments.__file__)
            fake_main = importlib.util.module_from_spec(spec)
            saved_main = sys.modules.get("__main__")
            saved_exp = sys.modules.pop("gh_ecosystem.experiments", None)
            sys.modules["__main__"] = fake_main
            try:
                with patch.object(spark_submit, "local_environment", return_value=({}, [])), \
                     patch.object(spark_submit, "docker_submit", return_value=_sample_payload()), \
                     patch.object(sys, "argv", ["experiments", "--id", "EXP-022", "--config", str(cfg_path)]):
                    with self.assertRaises(SystemExit) as exited:
                        spec.loader.exec_module(fake_main)
                self.assertEqual(exited.exception.code, 0)
            finally:
                if saved_main is not None:
                    sys.modules["__main__"] = saved_main
                if saved_exp is not None:
                    sys.modules["gh_ecosystem.experiments"] = saved_exp
                else:
                    sys.modules.pop("gh_ecosystem.experiments", None)
            rows = read_csv(csv_path, EXPERIMENT_COLUMNS)
            self.assertEqual(len(rows), 87)
            self.assertEqual({row["experiment_id"] for row in rows}, {"EXP-022"})


@unittest.skipUnless(os.environ.get("PARTITION_SPARK_TEST") == "1", "use make test-partition-spark")
class PartitionExperimentSparkTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession

        cls.temporary = tempfile.TemporaryDirectory()
        cls.root = Path(cls.temporary.name)
        cls.spark = (
            SparkSession.builder.master("local[2]")
            .appName("exp-022-regression")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.shuffle.partitions", "4")
            .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
            .config("spark.sql.catalog.gh_ecosystem", "org.apache.iceberg.spark.SparkCatalog")
            .config("spark.sql.catalog.gh_ecosystem.type", "hadoop")
            .config("spark.sql.catalog.gh_ecosystem.warehouse", str(cls.root / "warehouse"))
            .getOrCreate()
        )
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()
        cls.temporary.cleanup()

    def setUp(self):
        for table in (
            "silver.events",
            "experiments.exp_022_day",
            "experiments.exp_022_day_type",
        ):
            self.spark.sql(f"DROP TABLE IF EXISTS gh_ecosystem.{table} PURGE")
        self.spark.sql("CREATE NAMESPACE IF NOT EXISTS gh_ecosystem.silver")
        self.spark.sql(
            "CREATE TABLE gh_ecosystem.silver.events ("
            "event_id string NOT NULL, event_type string NOT NULL, actor_id bigint NOT NULL, "
            "repo_id bigint NOT NULL, org_id bigint, created_at timestamp NOT NULL, "
            "payload string NOT NULL, ingested_at timestamp NOT NULL, source_file string NOT NULL"
            ") USING iceberg PARTITIONED BY (days(created_at))"
        )
        self.directory = tempfile.TemporaryDirectory(dir=self.root)
        self.addCleanup(self.directory.cleanup)
        self.path = Path(self.directory.name)
        self.config = copy.deepcopy(LOCAL)
        self.config["iceberg"]["warehouse"] = str(self.root / "warehouse")
        self.config["inspection"]["experiments_path"] = str(self.path / "experiments.csv")
        self.config_path = self.path / "config.yml"
        self.config_path.write_text(json.dumps(self.config), encoding="utf-8")

    def test_layout_ab_compaction_pruning_and_skew_separation(self):
        from gh_ecosystem.bronze import bronze_schema

        contract = load_config(ROOT / "src/gh_ecosystem/event_contract_v1.json")
        ing = datetime(2024, 1, 3, 0, 0, tzinfo=timezone.utc)
        rows = []
        idx = 0
        # Seed 2 UTC days with realistic GH Archive skew (PushEvent dominant, Fork/Gollum/Release small).
        day_specs = (
            (datetime(2024, 1, 1, 10, 0, tzinfo=timezone.utc), "https://data.gharchive.org/2024-01-01-10.json.gz", 1.0),
            (datetime(2024, 1, 2, 10, 0, tzinfo=timezone.utc), "https://data.gharchive.org/2024-01-02-10.json.gz", 0.8),
        )
        type_counts = (
            ("PushEvent", 300),
            ("PullRequestEvent", 60),
            ("IssuesEvent", 40),
            ("ForkEvent", 12),
            ("GollumEvent", 6),
        )
        for stamp, src, factor in day_specs:
            for event_type, base_count in type_counts:
                for n in range(int(base_count * factor)):
                    idx += 1
                    payload = json.dumps({"idx": idx, "msg": "x" * (800 if event_type == "PushEvent" else 120)})
                    rows.append((
                        f"e-{idx}",
                        event_type,
                        (idx % 25) + 1,
                        (idx % 10) + 1,
                        None,
                        stamp,
                        payload,
                        ing,
                        src,
                    ))

        self.spark.createDataFrame(rows, bronze_schema(contract)).writeTo("gh_ecosystem.silver.events").append()

        result = run_partition_benchmark(self.config_path, spark=self.spark, timed_runs=2)
        self.assertEqual(result["scope"]["event_count"], len(rows))
        self.assertEqual(result["scope"]["day_count"], 2)
        self.assertEqual(result["scope"]["event_type_count"], 5)
        self.assertEqual(result["scope"]["target_day"], "2024-01-01")
        self.assertEqual(result["scope"]["dominant_event_type"], "PushEvent")
        self.assertEqual(result["scope"]["selective_event_type"], "ForkEvent")

        states = result["states"]
        for state in LAYOUT_STATES:
            self.assertEqual(states[state]["files"]["total_records"], len(rows), msg=state)

        # Layout B (day + event_type) creates strictly more partitions, files and skew than Layout A (day).
        self.assertGreater(
            states["day_type_raw"]["files"]["partition_count"],
            states["day_raw"]["files"]["partition_count"],
        )
        self.assertGreater(
            states["day_type_raw"]["files"]["file_count"],
            states["day_raw"]["files"]["file_count"],
        )
        self.assertGreater(
            states["day_type_compacted"]["files"]["partition_skew_ratio"],
            states["day_compacted"]["files"]["partition_skew_ratio"],
        )

        # Compaction reduces file counts on both layouts.
        self.assertGreater(result["compactions"]["day"]["rewritten_data_files_count"], 0)
        self.assertGreater(result["compactions"]["day_type"]["rewritten_data_files_count"], 0)
        self.assertLess(
            states["day_compacted"]["files"]["file_count"],
            states["day_raw"]["files"]["file_count"],
        )
        self.assertLess(
            states["day_type_compacted"]["files"]["file_count"],
            states["day_type_raw"]["files"]["file_count"],
        )

        # Even after compaction, day+event_type keeps 5x more files than day.
        self.assertEqual(states["day_compacted"]["files"]["file_count"], 2)
        self.assertEqual(states["day_type_compacted"]["files"]["file_count"], 10)

        # Separate pruning benefit vs small-file overhead:
        # 1) Selective query (ForkEvent) scans strictly fewer bytes on day+event_type than on day.
        self.assertLess(
            states["day_type_compacted"]["queries"]["q_day_selective_type"]["scan_bytes"],
            states["day_compacted"]["queries"]["q_day_selective_type"]["scan_bytes"],
        )
        # 2) Full-day query opens strictly more files on day+event_type than on day.
        self.assertGreater(
            states["day_type_compacted"]["queries"]["q_day_all"]["files_scanned"],
            states["day_compacted"]["queries"]["q_day_all"]["files_scanned"],
        )

        # End-to-end compatibility with experiments.record_measurements.
        exp_result = payload_to_experiment_result(result)
        outcome = experiments.record_measurements("EXP-022", self.config, self.config_path, exp_result)
        self.assertEqual(outcome["rows_written"], 87)
        self.assertEqual(
            (self.path / "experiments.csv").read_text(encoding="utf-8").splitlines()[0],
            ",".join(EXPERIMENT_COLUMNS),
        )


if __name__ == "__main__":
    unittest.main()
