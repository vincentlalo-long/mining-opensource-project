"""Silver deduplication, typed PushEvent extraction and optional real Spark/Iceberg tests."""

import copy
import json
import os
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path

from gh_ecosystem.ingest import load_config
from gh_ecosystem.silver import driver as silver_driver
from gh_ecosystem.silver.events import extract_push_event, normalize_timestamp


ROOT = Path(__file__).resolve().parents[1]
LOCAL = load_config(ROOT / "config/contract-local.example.yml")


class SilverUnitTests(unittest.TestCase):
    def test_extract_push_event_typed_fields(self):
        record = {
            "event_id": "1001",
            "event_type": "PushEvent",
            "actor_id": 50,
            "repo_id": 100,
            "org_id": 200,
            "created_at": "2024-01-01T00:15:00Z",
            "payload": '{"push_id": 777, "size": 2, "distinct_size": 1, "ref": "refs/heads/main", "head": "abc", "before": "def", "commits": [{"sha": "abc"}]}',
        }
        push = extract_push_event(record)
        self.assertIsNotNone(push)
        self.assertEqual(push["push_id"], 777)
        self.assertEqual(push["size"], 2)
        self.assertEqual(push["distinct_size"], 1)
        self.assertEqual(push["ref"], "refs/heads/main")
        self.assertEqual(push["commit_count"], 1)

        dt_record = {**record, "created_at": datetime(2024, 1, 1, 0, 15, tzinfo=timezone.utc)}
        dt_push = extract_push_event(dt_record)
        self.assertEqual(dt_push["created_at"], datetime(2024, 1, 1, 0, 15, tzinfo=timezone.utc))

    def test_naive_datetime_uses_local_to_utc_conversion(self):
        # Naive datetime represents OS-local wall time (matches PySpark TimestampType.fromInternal)
        aware_utc = datetime(2024, 1, 1, 20, 0, tzinfo=timezone.utc)
        naive_local = aware_utc.astimezone().replace(tzinfo=None)
        self.assertEqual(normalize_timestamp(naive_local), aware_utc)
        self.assertEqual(silver_driver._canonical_created_at(naive_local), "2024-01-01T20:00:00Z")

    def test_location_clause_uses_zone_bucket_only_for_s3_warehouse(self):
        s3_cfg = copy.deepcopy(LOCAL)
        self.assertEqual(silver_driver._location_clause(s3_cfg, "silver", "events"), " LOCATION 's3://silver/events'")
        self.assertEqual(silver_driver._location_clause(s3_cfg, "gold", "event_volume_daily"), " LOCATION 's3://gold/event_volume_daily'")
        local_cfg = copy.deepcopy(LOCAL)
        local_cfg["iceberg"]["warehouse"] = "/tmp/warehouse"
        self.assertEqual(silver_driver._location_clause(local_cfg, "silver", "events"), "")

    def test_extract_push_event_rejects_malformed_types(self):
        record = {
            "event_id": "1001",
            "event_type": "PushEvent",
            "actor_id": 50,
            "repo_id": 100,
            "org_id": None,
            "created_at": "2024-01-01T00:15:00Z",
            "payload": '{"size": "not an int"}',
        }
        with self.assertRaises(ValueError):
            extract_push_event(record)

    def test_extract_push_event_ignores_other_types(self):
        record = {
            "event_id": "1002",
            "event_type": "WatchEvent",
            "actor_id": 50,
            "repo_id": 100,
            "org_id": None,
            "created_at": "2024-01-01T00:15:00Z",
            "payload": "{}",
        }
        self.assertIsNone(extract_push_event(record))

    def test_canonical_content_hash_matches_string_and_datetime(self):
        base = {
            "event_id": "1001",
            "event_type": "PushEvent",
            "actor_id": 1,
            "repo_id": 2,
            "org_id": None,
            "created_at": "2024-01-01T00:15:00Z",
            "payload": '{"a":1}',
        }
        as_dt = {**base, "created_at": datetime(2024, 1, 1, 0, 15, tzinfo=timezone.utc)}
        self.assertEqual(
            silver_driver.canonical_content_hash(base),
            silver_driver.canonical_content_hash(as_dt),
        )

    def test_deduplicate_records_tie_breaking_and_conflict_evidence(self):
        records = [
            {
                "event_id": "duplicate_1",
                "event_type": "PushEvent",
                "actor_id": 1,
                "repo_id": 2,
                "org_id": None,
                "created_at": "2024-01-01T00:00:00Z",
                "ingested_at": "2024-01-01T01:00:00Z",
                "source_file": "https://data.gharchive.org/2024-01-01-1.json.gz",
                "payload": '{"msg": "b"}',
            },
            {
                "event_id": "duplicate_1",
                "event_type": "PushEvent",
                "actor_id": 1,
                "repo_id": 2,
                "org_id": None,
                "created_at": "2024-01-01T00:00:00Z",
                "ingested_at": "2024-01-01T00:00:00Z",
                "source_file": "https://data.gharchive.org/2024-01-01-0.json.gz",
                "payload": '{"msg": "a"}',
            },
            {
                "event_id": "unique_2",
                "event_type": "CreateEvent",
                "actor_id": 3,
                "repo_id": 4,
                "org_id": None,
                "created_at": "2024-01-01T00:00:00Z",
                "ingested_at": "2024-01-01T00:00:00Z",
                "source_file": "https://data.gharchive.org/2024-01-01-0.json.gz",
                "payload": "{}",
            },
        ]
        deduped, conflicts = silver_driver.deduplicate_records(records)
        self.assertEqual(len(deduped), 2)
        dup = [r for r in deduped if r["event_id"] == "duplicate_1"][0]
        self.assertEqual(dup["source_file"], "https://data.gharchive.org/2024-01-01-0.json.gz")
        self.assertEqual(len(conflicts), 1)
        self.assertEqual(conflicts[0]["event_id"], "duplicate_1")
        self.assertEqual(conflicts[0]["occurrences"], 2)


@unittest.skipUnless(os.environ.get("SILVER_SPARK_TEST") == "1", "use make test-silver-spark")
class SilverSparkTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession
        cls.temporary = tempfile.TemporaryDirectory()
        cls.root = Path(cls.temporary.name)
        cls.spark = (
            SparkSession.builder.master("local[2]")
            .appName("silver-regression")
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
        for table in ("bronze.events", "silver.events", "silver.push_events", "silver.conflicts"):
            self.spark.sql(f"DROP TABLE IF EXISTS gh_ecosystem.{table} PURGE")
        self.spark.sql("CREATE NAMESPACE IF NOT EXISTS gh_ecosystem.bronze")
        self.spark.sql(
            "CREATE TABLE gh_ecosystem.bronze.events ("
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
        self.config["inspection"]["contract_path"] = str(ROOT / "src/gh_ecosystem/event_contract_v1.json")
        self.config["inspection"]["experiments_path"] = str(self.path / "experiments.csv")
        self.config["silver"] = {"evidence_path": str(self.path / "silver_evidence.json")}
        self.config_path = self.path / "config.yml"
        self.config_path.write_text(json.dumps(self.config), encoding="utf-8")

    def seed_bronze(self, rows):
        from gh_ecosystem.bronze import bronze_schema
        contract = load_config(ROOT / "src/gh_ecosystem/event_contract_v1.json")
        df = self.spark.createDataFrame(rows, bronze_schema(contract))
        df.writeTo("gh_ecosystem.bronze.events").append()

    def test_global_dedup_tie_breakers_typed_columns_and_stale_partition_cleanup(self):
        t0 = datetime(2024, 1, 1, 0, 10, tzinfo=timezone.utc)
        t1 = datetime(2024, 1, 2, 0, 10, tzinfo=timezone.utc)
        ing0 = datetime(2024, 1, 1, 1, 0, tzinfo=timezone.utc)
        ing1 = datetime(2024, 1, 1, 2, 0, tzinfo=timezone.utc)

        # Compute hash order for tie-breaker #3 (same ingested_at, same source_file, different payload)
        p_a = '{"push_id":301,"size":1,"commits":[]}'
        p_b = '{"push_id":302,"size":9,"commits":[]}'
        rec_a = {"event_id": "e4", "event_type": "PushEvent", "actor_id": 4, "repo_id": 40, "org_id": None, "created_at": t0, "payload": p_a}
        rec_b = {**rec_a, "payload": p_b}
        expected_e4_push_id = 301 if silver_driver.canonical_content_hash(rec_a) < silver_driver.canonical_content_hash(rec_b) else 302

        self.seed_bronze([
            # Tie-breaker #1 (ingested_at): ing0 beats ing1
            ("e1", "PushEvent", 1, 10, None, t0, '{"push_id":100,"size":2,"distinct_size":1,"ref":"refs/heads/main","head":"h1","before":"b1","commits":[{"sha":"a"}]}', ing1, "https://data.gharchive.org/2024-01-01-0.json.gz"),
            ("e1", "PushEvent", 1, 10, None, t0, '{"push_id":100,"size":2,"distinct_size":1,"ref":"refs/heads/main","head":"h1","before":"b1","commits":[{"sha":"a"}]}', ing0, "https://data.gharchive.org/2024-01-01-1.json.gz"),
            # Tie-breaker #2 (lexical source_file): ...-0 beats ...-1 with same ingested_at
            ("e2", "PushEvent", 2, 20, 30, t1, '{"push_id":201,"size":3,"commits":[]}', ing0, "https://data.gharchive.org/2024-01-02-1.json.gz"),
            ("e2", "PushEvent", 2, 20, 30, t1, '{"push_id":200,"size":1,"commits":[]}', ing0, "https://data.gharchive.org/2024-01-02-0.json.gz"),
            # Tie-breaker #3 (canonical content hash): same ingested_at and source_file
            ("e4", "PushEvent", 4, 40, None, t0, p_a, ing0, "https://data.gharchive.org/2024-01-01-0.json.gz"),
            ("e4", "PushEvent", 4, 40, None, t0, p_b, ing0, "https://data.gharchive.org/2024-01-01-0.json.gz"),
            # Non-PushEvent
            ("e3", "WatchEvent", 3, 30, None, t0, '{"action":"started"}', ing0, "https://data.gharchive.org/2024-01-01-0.json.gz"),
        ])

        result = silver_driver.build_silver(self.config_path, spark=self.spark)
        self.assertEqual(result["bronze_records_read"], 7)
        self.assertEqual(result["silver_events_written"], 4)
        self.assertEqual(result["duplicates_removed"], 3)
        self.assertEqual(result["conflicts_detected"], 2)
        self.assertEqual(result["push_events_written"], 3)
        self.assertEqual(result["partitions"], {"2024-01-01": 3, "2024-01-02": 1})
        self.assertFalse(list(self.path.rglob("*.jsonl")))

        # Row-level assertions on silver.push_events
        push_rows = {r.event_id: r for r in self.spark.table("gh_ecosystem.silver.push_events").collect()}
        self.assertEqual(push_rows["e1"].push_id, 100)
        self.assertEqual(push_rows["e1"].size, 2)
        self.assertEqual(push_rows["e1"].distinct_size, 1)
        self.assertEqual(push_rows["e1"].ref, "refs/heads/main")
        self.assertEqual(push_rows["e1"].commit_count, 1)
        self.assertEqual(push_rows["e2"].push_id, 200)
        self.assertEqual(push_rows["e2"].org_id, 30)
        self.assertEqual(push_rows["e4"].push_id, expected_e4_push_id)

        # Row-level assertions on silver.conflicts
        conflict_rows = {r.event_id: r for r in self.spark.table("gh_ecosystem.silver.conflicts").collect()}
        self.assertEqual(set(conflict_rows), {"e2", "e4"})
        self.assertEqual(conflict_rows["e2"].occurrences, 2)
        self.assertEqual(len(conflict_rows["e2"].distinct_hashes), 2)

        # Re-running is idempotent
        rerun = silver_driver.build_silver(self.config_path, spark=self.spark)
        self.assertEqual(rerun["silver_events_written"], 4)
        self.assertEqual(rerun["push_events_written"], 3)

        # Removing 2024-01-02 from bronze removes stale partition from silver tables
        self.spark.sql("DELETE FROM gh_ecosystem.bronze.events WHERE event_id = 'e2'")
        cleaned = silver_driver.build_silver(self.config_path, spark=self.spark)
        self.assertEqual(cleaned["partitions"], {"2024-01-01": 3})
        self.assertEqual(cleaned["push_events_written"], 2)
        self.assertEqual(self.spark.table("gh_ecosystem.silver.events.partitions").count(), 1)
        self.assertEqual(self.spark.table("gh_ecosystem.silver.push_events.partitions").count(), 1)

    def test_malformed_push_payload_does_not_corrupt_existing_snapshot(self):
        t0 = datetime(2024, 1, 1, 0, 10, tzinfo=timezone.utc)
        ing0 = datetime(2024, 1, 1, 1, 0, tzinfo=timezone.utc)
        self.seed_bronze([
            ("good", "PushEvent", 1, 10, None, t0, '{"push_id":10,"size":1,"commits":[]}', ing0, "https://data.gharchive.org/2024-01-01-0.json.gz"),
        ])
        silver_driver.build_silver(self.config_path, spark=self.spark)

        # Inject a malformed PushEvent payload (size is a string, not an int)
        self.seed_bronze([
            ("bad", "PushEvent", 2, 20, None, t0, '{"push_id":20,"size":"not-an-int","commits":[]}', ing0, "https://data.gharchive.org/2024-01-01-1.json.gz"),
        ])
        with self.assertRaises(Exception):
            silver_driver.build_silver(self.config_path, spark=self.spark)

        # Previous snapshots remain intact
        self.assertEqual([r.event_id for r in self.spark.table("gh_ecosystem.silver.events").collect()], ["good"])
        self.assertEqual([r.event_id for r in self.spark.table("gh_ecosystem.silver.push_events").collect()], ["good"])


if __name__ == "__main__":
    unittest.main()
