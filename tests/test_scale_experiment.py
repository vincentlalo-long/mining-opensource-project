"""Unit tests and optional real Spark/Iceberg tests for EXP-023 (Issue #23)."""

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
from gh_ecosystem.scale_experiment import (
    analyze_scaling_and_dominant_cost,
    evidence_path_for_config,
    payload_to_experiment_result,
    resolve_source_table,
    run_scale_benchmark,
    select_scale_slices,
    summarize_task_durations,
)


ROOT = Path(__file__).resolve().parents[1]
LOCAL = load_config(ROOT / "config/contract-local.example.yml")
CLUSTER = load_config(ROOT / "config/contract-cluster.example.yml")


def _sample_scale_payload(*, run_id=None, recorded_at="2026-12-08T12:00:00Z"):
    runs = [
        {
            "label": "scale_10m",
            "target_events": 10_000_000,
            "event_count": 11_400_000,
            "day_count": 3,
            "min_date": "2024-01-01",
            "max_date": "2024-01-03",
            "worker_count": 2,
            "total_cores": 4,
            "wall_seconds": 40.0,
            "throughput_events_per_second": 285_000.0,
            "files_scanned": 3,
            "skipped_files": 27,
            "scan_bytes": 3_000_000_000,
            "shuffle_read_bytes": 1_200_000_000,
            "shuffle_write_bytes": 1_250_000_000,
            "memory_bytes_spilled": 0,
            "disk_bytes_spilled": 0,
            "peak_memory_bytes": 120_000_000,
            "stage_count": 3,
            "task_count": 64,
            "task_duration_p50_ms": 420.0,
            "task_duration_p95_ms": 980.0,
            "task_duration_max_ms": 1450.0,
            "task_skew_ratio": 1450.0 / 420.0,
            "rows_returned": 50,
            "top_repo_events": 120_000,
            "plan_summary": {
                "exchange_count": 2,
                "hash_agg_count": 4,
                "sort_count": 0,
                "scan_metrics": {},
                "plan_excerpt": "BatchScan -> HashAggregate -> Exchange -> HashAggregate",
            },
            "stages": [],
        },
        {
            "label": "scale_50m",
            "target_events": 50_000_000,
            "event_count": 50_200_000,
            "day_count": 13,
            "min_date": "2024-01-01",
            "max_date": "2024-01-13",
            "worker_count": 2,
            "total_cores": 4,
            "wall_seconds": 210.0,
            "throughput_events_per_second": 239_047.6,
            "files_scanned": 13,
            "skipped_files": 17,
            "scan_bytes": 13_000_000_000,
            "shuffle_read_bytes": 5_400_000_000,
            "shuffle_write_bytes": 5_500_000_000,
            "memory_bytes_spilled": 512_000_000,
            "disk_bytes_spilled": 128_000_000,
            "peak_memory_bytes": 240_000_000,
            "stage_count": 3,
            "task_count": 64,
            "task_duration_p50_ms": 1900.0,
            "task_duration_p95_ms": 4800.0,
            "task_duration_max_ms": 7200.0,
            "task_skew_ratio": 7200.0 / 1900.0,
            "rows_returned": 50,
            "top_repo_events": 145_000,
            "plan_summary": {
                "exchange_count": 2,
                "hash_agg_count": 4,
                "sort_count": 0,
                "scan_metrics": {},
                "plan_excerpt": "BatchScan -> HashAggregate -> Exchange -> HashAggregate",
            },
            "stages": [],
        },
        {
            "label": "scale_100m",
            "target_events": 100_000_000,
            "event_count": 104_500_000,
            "day_count": 27,
            "min_date": "2024-01-01",
            "max_date": "2024-01-27",
            "worker_count": 2,
            "total_cores": 4,
            "wall_seconds": 490.0,
            "throughput_events_per_second": 213_265.3,
            "files_scanned": 27,
            "skipped_files": 3,
            "scan_bytes": 27_000_000_000,
            "shuffle_read_bytes": 11_400_000_000,
            "shuffle_write_bytes": 11_600_000_000,
            "memory_bytes_spilled": 2_000_000_000,
            "disk_bytes_spilled": 500_000_000,
            "peak_memory_bytes": 260_000_000,
            "stage_count": 3,
            "task_count": 64,
            "task_duration_p50_ms": 4100.0,
            "task_duration_p95_ms": 11_000.0,
            "task_duration_max_ms": 17_500.0,
            "task_skew_ratio": 17_500.0 / 4100.0,
            "rows_returned": 50,
            "top_repo_events": 152_000,
            "plan_summary": {
                "exchange_count": 2,
                "hash_agg_count": 4,
                "sort_count": 0,
                "scan_metrics": {},
                "plan_excerpt": "BatchScan -> HashAggregate -> Exchange -> HashAggregate",
            },
            "stages": [],
        },
    ]
    return {
        "status": "success",
        "experiment_id": "EXP-023",
        "run_id": run_id or str(uuid.uuid4()),
        "recorded_at": recorded_at,
        "source_table": "gh_ecosystem.silver.events",
        "scale_mode": "target_scales",
        "cluster": {
            "master": "spark://spark-master:7077",
            "shuffle_partitions": 32,
            "driver_memory": "768m",
            "executor_memory": "512m",
            "executor_cores": 1,
            "configured_executor_instances": 2,
            "worker_count": 2,
            "total_cores": 4,
            "cluster_executors": 2,
        },
        "scope": {
            "total_source_events": 116_000_000,
            "total_source_days": 30,
            "min_date": "2024-01-01",
            "max_date": "2024-01-30",
        },
        "query_name": "daily_repo_activity_and_contributor_hhi_top50",
        "scale_runs": runs,
        "analysis": analyze_scaling_and_dominant_cost(runs),
    }


class ScaleExperimentUnitTests(unittest.TestCase):
    def test_select_scale_slices_picks_10m_50m_100m_day_prefixes(self):
        days = [{"event_date": f"2024-01-{day:02d}", "event_count": 3_900_000} for day in range(1, 31)]
        mode, slices = select_scale_slices(days)
        self.assertEqual(mode, "target_scales")
        self.assertEqual([s["label"] for s in slices], ["scale_10m", "scale_50m", "scale_100m"])
        self.assertEqual(slices[0]["day_count"], 3)
        self.assertEqual(slices[0]["expected_events"], 11_700_000)
        self.assertEqual(slices[1]["day_count"], 13)
        self.assertEqual(slices[1]["expected_events"], 50_700_000)
        self.assertEqual(slices[2]["day_count"], 26)
        self.assertEqual(slices[2]["expected_events"], 101_400_000)

    def test_select_scale_slices_proportional_smoke_and_full_scale_enforcement(self):
        small_days = [
            {"event_date": "2024-01-01", "event_count": 200_000},
            {"event_date": "2024-01-02", "event_count": 200_000},
            {"event_date": "2024-01-03", "event_count": 200_000},
        ]
        mode, slices = select_scale_slices(small_days)
        self.assertEqual(mode, "proportional_smoke")
        self.assertEqual([s["day_count"] for s in slices], [1, 2, 3])
        self.assertTrue(all(not s["label"].startswith("scale_10") for s in slices))

        with self.assertRaisesRegex(ValueError, "100000000"):
            select_scale_slices(small_days, require_full_scales=True)

    def test_select_scale_slices_never_mislabels_unreached_50m_or_100m_targets(self):
        mid_days = [{"event_date": f"2024-01-{day:02d}", "event_count": 4_000_000} for day in range(1, 6)]
        mode, slices = select_scale_slices(mid_days)
        self.assertEqual(mode, "target_scales")
        self.assertEqual([s["label"] for s in slices], ["scale_10m"])
        self.assertEqual(slices[0]["expected_events"], 12_000_000)

        fifty_m_days = [{"event_date": f"2024-01-{day:02d}", "event_count": 4_000_000} for day in range(1, 16)]
        mode_50, slices_50 = select_scale_slices(fifty_m_days)
        self.assertEqual(mode_50, "target_scales")
        self.assertEqual([s["label"] for s in slices_50], ["scale_10m", "scale_50m"])
        self.assertEqual(slices_50[1]["expected_events"], 52_000_000)

    def test_exp_023_cluster_example_config_enforces_silver_and_two_workers(self):
        cfg = load_config(ROOT / "config/exp-023-cluster.example.yml")
        self.assertEqual(resolve_source_table(cfg), ("silver", "events"))
        self.assertTrue(cfg["scale"]["require_full_scales"])
        self.assertEqual(cfg["spark"]["executor_instances"], 2)
        self.assertEqual(cfg["spark"]["shuffle_partitions"], 128)

    def test_summarize_task_durations_computes_percentiles_and_skew(self):
        stats = summarize_task_durations([100, 100, 100, 100, 500])
        self.assertEqual(stats["task_count"], 5)
        self.assertAlmostEqual(stats["p50_ms"], 100.0)
        self.assertAlmostEqual(stats["max_ms"], 500.0)
        self.assertAlmostEqual(stats["skew_ratio"], 5.0)
        self.assertEqual(summarize_task_durations([])["task_count"], 0)

    def test_analyze_scaling_and_dominant_cost_classifies_shuffle_spill_and_sublinear(self):
        payload = _sample_scale_payload()
        analysis = analyze_scaling_and_dominant_cost(payload["scale_runs"])
        self.assertEqual(analysis["dominant_cost"], "shuffle")
        self.assertEqual(analysis["scaling_behavior"], "sublinear_throughput")
        self.assertLess(analysis["throughput_efficiency_ratio"], 0.85)

        fast_runs = copy.deepcopy(payload["scale_runs"])
        fast_runs[-1]["throughput_events_per_second"] = fast_runs[0]["throughput_events_per_second"] * 1.5
        self.assertEqual(
            analyze_scaling_and_dominant_cost(fast_runs)["scaling_behavior"],
            "near_linear_or_superlinear_throughput",
        )

        spill_runs = copy.deepcopy(payload["scale_runs"])
        spill_runs[-1]["memory_bytes_spilled"] = 20_000_000_000
        self.assertEqual(analyze_scaling_and_dominant_cost(spill_runs)["dominant_cost"], "spill")

    def test_payload_to_experiment_result_emits_metrics_and_preserves_run_id(self):
        payload = _sample_scale_payload(run_id="exp-023-fixed", recorded_at="2026-12-08T12:30:00Z")
        result = payload_to_experiment_result(payload)
        self.assertEqual(result.run_id, "exp-023-fixed")
        self.assertEqual(result.recorded_at, "2026-12-08T12:30:00Z")
        # 6 scope/analysis metrics + 3 scales * 18 per-scale metrics = 60
        self.assertEqual(len(result.measurements), 60)
        names = {m.metric for m in result.measurements}
        for label in ("scale_10m", "scale_50m", "scale_100m"):
            self.assertIn(f"exp023.{label}.event_count", names)
            self.assertIn(f"exp023.{label}.wall_seconds", names)
            self.assertIn(f"exp023.{label}.shuffle_read_bytes", names)
            self.assertIn(f"exp023.{label}.shuffle_write_bytes", names)
            self.assertIn(f"exp023.{label}.worker_count", names)
            self.assertIn(f"exp023.{label}.task_skew_ratio", names)

    def test_make_exp_023_runs_local_and_cluster_with_matching_json_and_csv_run_id(self):
        for label, base_cfg, submit_attr, expected_name in (
            ("local", LOCAL, "docker_submit", "issue_23_scale.json"),
            ("cluster", CLUSTER, "cluster_submit", "issue_23_scale_cluster.json"),
        ):
            with self.subTest(label=label), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                csv_path = root / "experiments.csv"
                cfg = copy.deepcopy(base_cfg)
                cfg["inspection"]["experiments_path"] = str(csv_path)
                cfg_path = root / f"{label}.yml"
                cfg_path.write_text(json.dumps(cfg), encoding="utf-8")

                payloads = [
                    _sample_scale_payload(run_id=f"{label}-scale-1", recorded_at="2026-12-08T12:00:00Z"),
                    _sample_scale_payload(run_id=f"{label}-scale-2", recorded_at="2026-12-08T13:00:00Z"),
                ]
                self.assertEqual(evidence_path_for_config(cfg), root / expected_name)
                with patch.object(spark_submit, "local_environment", return_value=({}, [])), \
                     patch.object(spark_submit, submit_attr, side_effect=payloads) as mock_submit:
                    first = experiments.run_experiment("EXP-023", cfg_path)
                    second = experiments.run_experiment("EXP-023", cfg_path)

                self.assertEqual(mock_submit.call_count, 2)
                self.assertEqual(mock_submit.call_args.kwargs["job"], "exp-023")
                self.assertEqual(first["run_id"], f"{label}-scale-1")
                self.assertEqual(second["run_id"], f"{label}-scale-2")
                self.assertEqual(first["rows_written"], 60)

                saved_json = json.loads((root / expected_name).read_text(encoding="utf-8"))
                self.assertEqual(saved_json["config"], cfg_path.as_posix())
                self.assertEqual(saved_json["run_id"], second["run_id"])
                self.assertEqual(saved_json["recorded_at"], second["recorded_at"])

                rows = read_csv(csv_path, EXPERIMENT_COLUMNS)
                self.assertEqual(len(rows), 120)
                second_rows = [row for row in rows if row["run_id"] == saved_json["run_id"]]
                self.assertEqual(len(second_rows), 60)
                self.assertEqual({row["recorded_at"] for row in second_rows}, {saved_json["recorded_at"]})

    def test_cluster_configmap_and_job_support_exp_023(self):
        cm = spark_submit.cluster_configmap(CLUSTER, "exp-023-test", None, "uid-1", job="exp-023")
        self.assertNotIn("manifest.csv", cm["data"])
        self.assertIn("run_exp_023.py", cm["data"])
        job_manifest = spark_submit.cluster_job(CLUSTER, "exp-023-test", None, job="exp-023")
        container = job_manifest["spec"]["template"]["spec"]["containers"][0]
        self.assertEqual(container["name"], "exp-023")
        self.assertIn("/runtime/run_exp_023.py", container["args"])

    def test_resolve_source_table_defaults_to_silver_and_allows_config_override(self):
        self.assertEqual(resolve_source_table(CLUSTER), ("silver", "events"))
        cfg = copy.deepcopy(CLUSTER)
        cfg["scale"] = {"source_table": "bronze.events"}
        self.assertEqual(resolve_source_table(cfg), ("bronze", "events"))
        cfg["scale"] = {"source_table": "invalid_table_name"}
        with self.assertRaises(ValueError):
            resolve_source_table(cfg)


@unittest.skipUnless(os.environ.get("SCALE_SPARK_TEST") == "1", "use make test-scale-spark")
class ScaleExperimentSparkTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession

        cls.temporary = tempfile.TemporaryDirectory()
        cls.root = Path(cls.temporary.name)
        cls.spark = (
            SparkSession.builder.master("local[2]")
            .appName("exp-023-regression")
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
        self.spark.sql("DROP TABLE IF EXISTS gh_ecosystem.silver.events PURGE")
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

    def test_multi_scale_query_captures_plan_shuffle_skew_and_records_csv(self):
        from gh_ecosystem.bronze import bronze_schema

        contract = load_config(ROOT / "src/gh_ecosystem/event_contract_v1.json")
        ing = datetime(2024, 1, 5, 0, 0, tzinfo=timezone.utc)
        rows = []
        idx = 0
        for day in range(1, 5):
            stamp = datetime(2024, 1, day, 10, 0, tzinfo=timezone.utc)
            src = f"https://data.gharchive.org/2024-01-{day:02d}-10.json.gz"
            for n in range(250):
                idx += 1
                # Skew repo_id=1 heavily while spreading remaining events across 20 repos.
                repo_id = 1 if n < 120 else (n % 20) + 2
                actor_id = (n % 15) + 1
                event_type = "PushEvent" if n % 3 != 0 else "PullRequestEvent"
                rows.append((f"e-{idx}", event_type, actor_id, repo_id, None, stamp, "{}", ing, src))

        self.spark.createDataFrame(rows, bronze_schema(contract)).writeTo("gh_ecosystem.silver.events").append()

        result = run_scale_benchmark(
            self.config_path,
            spark=self.spark,
            target_scales=(("scale_s1", 250), ("scale_s2", 500), ("scale_s3", 1000)),
        )
        self.assertEqual(result["scale_mode"], "target_scales")
        self.assertEqual(len(result["scale_runs"]), 3)
        self.assertEqual([r["event_count"] for r in result["scale_runs"]], [250, 500, 1000])
        self.assertEqual([r["day_count"] for r in result["scale_runs"]], [1, 2, 4])

        for run in result["scale_runs"]:
            self.assertGreater(run["wall_seconds"], 0.0)
            self.assertGreaterEqual(run["worker_count"], 1)
            self.assertGreater(run["files_scanned"], 0)
            self.assertGreater(run["scan_bytes"], 0)
            self.assertGreater(run["shuffle_write_bytes"], 0)
            self.assertGreater(run["shuffle_read_bytes"], 0)
            self.assertGreaterEqual(run["plan_summary"]["exchange_count"], 2)
            self.assertIn("BatchScan", run["plan_summary"]["plan_excerpt"])
            self.assertGreater(run["rows_returned"], 0)

        exp_result = payload_to_experiment_result(result)
        outcome = experiments.record_measurements(
            "EXP-023",
            self.config,
            self.config_path,
            exp_result,
            run_id=exp_result.run_id,
            recorded_at=exp_result.recorded_at,
        )
        self.assertEqual(outcome["rows_written"], 60)
        self.assertEqual(outcome["run_id"], result["run_id"])
        self.assertEqual(outcome["recorded_at"], result["recorded_at"])


if __name__ == "__main__":
    unittest.main()
