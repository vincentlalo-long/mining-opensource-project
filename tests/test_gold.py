"""Gold metric unit tests and optional real Spark/Iceberg regression tests."""

import copy
import json
import os
import tempfile
import unittest
from datetime import date, datetime, timezone
from pathlib import Path

from gh_ecosystem.gold import driver as gold_driver
from gh_ecosystem.gold.activity import compute_event_volume_daily
from gh_ecosystem.ingest import load_config


ROOT = Path(__file__).resolve().parents[1]
LOCAL = load_config(ROOT / "config/contract-local.example.yml")


class GoldUnitTests(unittest.TestCase):
    def test_compute_event_volume_daily(self):
        events = [
            {"created_at": "2024-01-01T01:00:00Z", "event_type": "PushEvent"},
            {"created_at": "2024-01-01T02:00:00Z", "event_type": "PushEvent"},
            {"created_at": "2024-01-01T03:00:00Z", "event_type": "CreateEvent"},
            {"created_at": "2024-01-02T04:00:00Z", "event_type": "WatchEvent"},
        ]
        metrics = compute_event_volume_daily(events)
        self.assertEqual(len(metrics), 3)

        metric_dict = {(m["event_date"], m["event_type"]): m["event_count"] for m in metrics}
        self.assertEqual(metric_dict[("2024-01-01", "PushEvent")], 2)
        self.assertEqual(metric_dict[("2024-01-01", "CreateEvent")], 1)
        self.assertEqual(metric_dict[("2024-01-02", "WatchEvent")], 1)

    def test_compute_event_volume_daily_fails_on_missing_fields(self):
        with self.assertRaises(ValueError):
            compute_event_volume_daily([{"event_id": "1", "event_type": "PushEvent"}])
        with self.assertRaises(ValueError):
            compute_event_volume_daily([{"event_id": "1", "created_at": "2024-01-01T00:00:00Z"}])


@unittest.skipUnless(os.environ.get("GOLD_SPARK_TEST") == "1", "use make test-gold-spark")
class GoldSparkTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession
        cls.temporary = tempfile.TemporaryDirectory()
        cls.root = Path(cls.temporary.name)
        cls.spark = (
            SparkSession.builder.master("local[2]")
            .appName("gold-regression")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.shuffle.partitions", "2")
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
        for table in ("silver.events", "gold.event_volume_daily"):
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
        self.config["gold"] = {"evidence_path": str(self.path / "gold_evidence.json")}
        self.config_path = self.path / "config.yml"
        self.config_path.write_text(json.dumps(self.config), encoding="utf-8")

    def seed_silver(self, rows):
        from gh_ecosystem.bronze import bronze_schema
        contract = load_config(ROOT / "src/gh_ecosystem/event_contract_v1.json")
        df = self.spark.createDataFrame(rows, bronze_schema(contract))
        df.writeTo("gh_ecosystem.silver.events").append()

    def test_event_volume_daily_rows_idempotency_and_stale_partition_cleanup(self):
        d1 = datetime(2024, 1, 1, 10, 0, tzinfo=timezone.utc)
        d2 = datetime(2024, 1, 2, 10, 0, tzinfo=timezone.utc)
        ing = datetime(2024, 1, 1, 11, 0, tzinfo=timezone.utc)
        self.seed_silver([
            ("e1", "PushEvent", 1, 10, None, d1, "{}", ing, "https://data.gharchive.org/2024-01-01-10.json.gz"),
            ("e2", "PushEvent", 2, 10, None, d1, "{}", ing, "https://data.gharchive.org/2024-01-01-10.json.gz"),
            ("e3", "WatchEvent", 3, 20, None, d1, "{}", ing, "https://data.gharchive.org/2024-01-01-10.json.gz"),
            ("e4", "PushEvent", 4, 30, None, d2, "{}", ing, "https://data.gharchive.org/2024-01-02-10.json.gz"),
        ])

        result = gold_driver.build_gold(self.config_path, spark=self.spark)
        self.assertEqual(result["total_metric_rows"], 3)
        self.assertEqual(result["total_event_count"], 4)
        self.assertEqual(result["partitions"], {"2024-01-01": 2, "2024-01-02": 1})
        self.assertEqual(result["partition_fields"], ["event_date"])
        self.assertFalse(list(self.path.rglob("*.jsonl")))

        # Row-level assertions on gold.event_volume_daily
        gold_rows = {
            (r.event_date, r.event_type): r.event_count
            for r in self.spark.table("gh_ecosystem.gold.event_volume_daily").collect()
        }
        self.assertEqual(gold_rows, {
            (date(2024, 1, 1), "PushEvent"): 2,
            (date(2024, 1, 1), "WatchEvent"): 1,
            (date(2024, 1, 2), "PushEvent"): 1,
        })

        # Idempotent rerun
        rerun = gold_driver.build_gold(self.config_path, spark=self.spark)
        self.assertEqual(rerun["total_metric_rows"], 3)
        self.assertEqual(rerun["total_event_count"], 4)

        # Removing day 2 removes stale gold partition
        self.spark.sql("DELETE FROM gh_ecosystem.silver.events WHERE event_id = 'e4'")
        cleaned = gold_driver.build_gold(self.config_path, spark=self.spark)
        self.assertEqual(cleaned["total_metric_rows"], 2)
        self.assertEqual(cleaned["total_event_count"], 3)
        self.assertEqual(cleaned["partitions"], {"2024-01-01": 2})
        self.assertEqual(self.spark.table("gh_ecosystem.gold.event_volume_daily.partitions").count(), 1)

    def test_blank_event_type_fails_without_corrupting_existing_snapshot(self):
        d1 = datetime(2024, 1, 1, 10, 0, tzinfo=timezone.utc)
        ing = datetime(2024, 1, 1, 11, 0, tzinfo=timezone.utc)
        self.seed_silver([
            ("e1", "PushEvent", 1, 10, None, d1, "{}", ing, "https://data.gharchive.org/2024-01-01-10.json.gz"),
        ])
        gold_driver.build_gold(self.config_path, spark=self.spark)

        # Inject a row with a blank event_type
        self.seed_silver([
            ("e2", "   ", 2, 20, None, d1, "{}", ing, "https://data.gharchive.org/2024-01-01-10.json.gz"),
        ])
        with self.assertRaisesRegex(ValueError, "invalid gold group"):
            gold_driver.build_gold(self.config_path, spark=self.spark)

        # Previous gold snapshot remains intact
        gold_rows = self.spark.table("gh_ecosystem.gold.event_volume_daily").collect()
        self.assertEqual(len(gold_rows), 1)
        self.assertEqual((gold_rows[0].event_date, gold_rows[0].event_type, gold_rows[0].event_count),
                         (date(2024, 1, 1), "PushEvent", 1))


if __name__ == "__main__":
    unittest.main()
