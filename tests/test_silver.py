"""Silver deduplication, typed payload extraction and Spark/Iceberg tests."""

import copy
import json
import os
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path

from gh_ecosystem.ingest import load_config
from gh_ecosystem.silver import driver as silver_driver
from gh_ecosystem.silver.events import extract_push_event, extract_typed_event, normalize_timestamp


ROOT = Path(__file__).resolve().parents[1]
LOCAL = load_config(ROOT / "config/contract-local.example.yml")
CONTRACT = load_config(ROOT / LOCAL["inspection"]["contract_path"])
TYPED_TABLES = {table["event_type"]: table for table in CONTRACT["silver"] if "payload_columns" in table}


class SilverUnitTests(unittest.TestCase):
    def test_extracts_typed_columns_for_every_mandatory_event(self):
        issue = {"id": 20, "number": 2}
        pull_request = {"id": 30, "number": 3}
        comment = {"id": 40, "body": "Related to #3"}
        samples = {
            "CreateEvent": ({"ref": None, "ref_type": "repository"}, {"ref": None, "ref_type": "repository"}),
            "DeleteEvent": ({"ref": "test", "ref_type": "branch"}, {"ref": "test", "ref_type": "branch"}),
            "ForkEvent": ({"forkee": {"id": 99, "full_name": "alice/demo"}}, {"forkee_id": 99, "forkee_full_name": "alice/demo"}),
            "IssueCommentEvent": (
                {"action": "created", "issue": {**issue, "pull_request": {"url": "https://example.com/pr/2"}}, "comment": comment},
                {"issue_id": 20, "issue_number": 2, "comment_id": 40,
                 "comment_body": "Related to #3", "pull_request_url": "https://example.com/pr/2"},
            ),
            "IssuesEvent": ({"action": "opened", "issue": issue}, {"action": "opened", "issue_number": 2, "pull_request_url": None}),
            "PullRequestEvent": (
                {"action": "closed", "number": 3,
                 "pull_request": {**pull_request, "body": "Fixes #2", "merged": False, "base": {"ref": "main"}}},
                {"pull_request_id": 30, "pull_request_number": 3, "body": "Fixes #2",
                 "merged": False, "base_ref": "main", "head_ref": None},
            ),
            "PullRequestReviewEvent": (
                {"action": "created", "pull_request": pull_request, "review": {"id": 50, "state": "approved"}},
                {"review_id": 50, "review_state": "approved", "pull_request_id": 30},
            ),
            "PullRequestReviewCommentEvent": (
                {"action": "created", "pull_request": pull_request, "comment": {**comment, "path": "main.py"}},
                {"comment_id": 40, "path": "main.py", "pull_request_number": 3},
            ),
            "PushEvent": ({"commits": [], "size": 0}, {"commit_count": 0, "size": 0, "ref": None}),
            "ReleaseEvent": (
                {"action": "published", "release": {"id": 60, "tag_name": "v1", "draft": False, "prerelease": True}},
                {"release_id": 60, "tag_name": "v1", "draft": False, "prerelease": True},
            ),
            "WatchEvent": ({"action": "started"}, {"action": "started"}),
        }
        self.assertEqual(TYPED_TABLES.keys(), samples.keys())
        for event_type, (payload, expected) in samples.items():
            with self.subTest(event_type=event_type):
                table = TYPED_TABLES[event_type]
                record = self.typed_record(event_type, json.dumps(payload))
                extracted = extract_typed_event(record, table)
                self.assertEqual(extracted["event_id"], "sample")
                self.assertEqual(extracted["event_type"], event_type)
                self.assertEqual(extracted["created_at"], record["created_at"])
                self.assertEqual(extracted.keys(), set(table["common_columns"]) | table["payload_columns"].keys())
                for column, value in expected.items():
                    self.assertIs(type(extracted[column]), type(value))
                    self.assertEqual(extracted[column], value)

    @staticmethod
    def typed_record(event_type, payload):
        return {
            "event_id": "sample", "event_type": event_type, "actor_id": 1, "repo_id": 2,
            "org_id": None, "created_at": "2024-01-01T00:00:00Z", "payload": payload,
        }

    def test_rejects_malformed_payloads_with_event_id_and_field(self):
        cases = (
            ("IssuesEvent", {"action": "opened", "issue": {}}, r"required field payload\.issue\.id is missing"),
            ("IssuesEvent", {"action": "opened", "issue": {"id": None}}, r"required field payload\.issue\.id is null"),
            ("IssuesEvent", {"action": "opened", "issue": {"id": "1"}}, r"payload\.issue\.id must be bigint"),
            ("IssuesEvent", {"action": "opened", "issue": {"id": True}}, r"payload\.issue\.id must be bigint"),
            ("IssuesEvent", {"action": "opened", "issue": {"id": 2**63}}, r"payload\.issue\.id is outside"),
            ("IssuesEvent", {"action": "opened", "issue": []}, r"payload\.issue\.id must be inside"),
            ("IssuesEvent", {"action": "opened", "issue": {"id": 1, "number": 2, "pull_request": []}}, r"payload\.issue\.pull_request\.url must be inside"),
            ("ReleaseEvent", {"action": "published", "release": {"id": 2, "tag_name": "v1", "draft": 1}}, r"payload\.release\.draft must be boolean"),
            ("PushEvent", {"ref": 42}, r"payload\.ref must be string"),
            ("PushEvent", {"commits": {}}, r"payload\.commits must be an array"),
            ("WatchEvent", "[", r"payload is invalid JSON"),
            ("WatchEvent", "[]", r"payload must be a JSON object"),
        )
        for event_type, payload, error in cases:
            with self.subTest(event_type=event_type, payload=payload):
                with self.assertRaisesRegex(ValueError, rf"{event_type} event_id=sample {error}"):
                    extract_typed_event(self.typed_record(event_type, payload), TYPED_TABLES[event_type])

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

    def test_aws_curated_tables_use_their_own_warehouse_prefix(self):
        for scope in ("main", "demo"):
            with self.subTest(scope=scope):
                config = copy.deepcopy(LOCAL)
                config["deployment"] = {"mode": "aws", "warehouse_scope": scope}
                root = f"s3://fixture-curated/warehouse/{scope}"
                config["iceberg"]["warehouse"] = root
                self.assertEqual(silver_driver._location_clause(config, "silver", "events"),
                                 f" LOCATION '{root}/silver/events'")
                self.assertEqual(silver_driver._location_clause(config, "gold", "event_volume_daily"),
                                 f" LOCATION '{root}/gold/event_volume_daily'")

    def test_aws_demo_rejects_main_or_ambiguous_warehouse_paths(self):
        config = copy.deepcopy(LOCAL)
        config["deployment"] = {"mode": "aws", "warehouse_scope": "demo"}
        for path in ("s3://fixture-curated/warehouse/main", "s3://fixture-curated",
                     "s3://fixture-curated/warehouse/../demo", "/tmp/warehouse/demo", None):
            with self.subTest(path=path):
                config["iceberg"]["warehouse"] = path
                with self.assertRaisesRegex(ValueError, "iceberg.warehouse"):
                    silver_driver._location_clause(config, "silver", "events")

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
        self.assertEqual(result["typed_events"]["WatchEvent"], {
            "table": "gh_ecosystem.silver.watch_events", "source_count": 1, "table_count": 1,
        })
        self.assertEqual(result["typed_events"]["ForkEvent"]["table_count"], 0)
        self.assertEqual(self.spark.table("gh_ecosystem.silver.watch_events").first().action, "started")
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
        self.spark.sql("DELETE FROM gh_ecosystem.bronze.events WHERE event_id IN ('e2', 'e3')")
        cleaned = silver_driver.build_silver(self.config_path, spark=self.spark)
        self.assertEqual(cleaned["partitions"], {"2024-01-01": 2})
        self.assertEqual(cleaned["push_events_written"], 2)
        self.assertEqual(self.spark.table("gh_ecosystem.silver.events.partitions").count(), 1)
        self.assertEqual(self.spark.table("gh_ecosystem.silver.push_events.partitions").count(), 1)
        self.assertEqual(cleaned["typed_events"]["WatchEvent"]["table_count"], 0)
        self.assertEqual(self.spark.table("gh_ecosystem.silver.watch_events.partitions").count(), 0)

    def test_malformed_typed_payload_does_not_corrupt_existing_snapshot(self):
        t0 = datetime(2024, 1, 1, 0, 10, tzinfo=timezone.utc)
        ing0 = datetime(2024, 1, 1, 1, 0, tzinfo=timezone.utc)
        self.seed_bronze([
            ("good", "PushEvent", 1, 10, None, t0, '{"push_id":10,"size":1,"commits":[]}', ing0, "https://data.gharchive.org/2024-01-01-0.json.gz"),
        ])
        silver_driver.build_silver(self.config_path, spark=self.spark)

        # Inject a malformed typed payload after the first Iceberg commit.
        self.seed_bronze([
            ("bad", "ForkEvent", 2, 20, None, t0, '{"forkee":{"id":"20"}}', ing0, "https://data.gharchive.org/2024-01-01-1.json.gz"),
        ])
        with self.assertRaisesRegex(Exception, r"ForkEvent event_id=bad payload\.forkee\.id must be bigint"):
            silver_driver.build_silver(self.config_path, spark=self.spark)

        # Previous snapshots remain intact
        self.assertEqual([r.event_id for r in self.spark.table("gh_ecosystem.silver.events").collect()], ["good"])
        self.assertEqual([r.event_id for r in self.spark.table("gh_ecosystem.silver.push_events").collect()], ["good"])
        self.assertEqual(self.spark.table("gh_ecosystem.silver.fork_events").count(), 0)

    def test_empty_redacted_payload_is_retained_with_null_typed_fields(self):
        # Pre-create an existing Iceberg typed table with legacy NOT NULL payload columns
        # to verify ALTER TABLE ... DROP NOT NULL evolution works before overwrite.
        self.spark.sql("CREATE NAMESPACE IF NOT EXISTS gh_ecosystem.silver")
        self.spark.sql("DROP TABLE IF EXISTS gh_ecosystem.silver.issue_comment_events PURGE")
        self.spark.sql(
            "CREATE TABLE gh_ecosystem.silver.issue_comment_events ("
            "event_id string NOT NULL, event_type string NOT NULL, actor_id bigint NOT NULL, "
            "repo_id bigint NOT NULL, org_id bigint, created_at timestamp NOT NULL, "
            "action string NOT NULL, issue_id bigint NOT NULL, issue_number bigint NOT NULL, "
            "comment_id bigint NOT NULL, comment_body string, pull_request_url string"
            ") USING iceberg PARTITIONED BY (days(created_at))"
        )
        t0 = datetime(2024, 1, 7, 22, 35, tzinfo=timezone.utc)
        ing0 = datetime(2024, 1, 8, 0, 0, tzinfo=timezone.utc)
        self.seed_bronze([
            ("e_ok", "PushEvent", 1, 10, None, t0, '{"push_id":10,"size":1,"commits":[]}', ing0, "https://data.gharchive.org/2024-01-07-22.json.gz"),
            ("34634096758", "IssueCommentEvent", 2, 20, None, t0, "{}", ing0, "https://data.gharchive.org/2024-01-07-22.json.gz"),
        ])
        result = silver_driver.build_silver(self.config_path, spark=self.spark)
        self.assertEqual(result["silver_events_written"], 2)
        self.assertEqual(result["typed_events"]["IssueCommentEvent"]["table_count"], 1)
        row = self.spark.table("gh_ecosystem.silver.issue_comment_events").first()
        self.assertEqual(row.event_id, "34634096758")
        self.assertIsNone(row.action)
        self.assertIsNone(row.issue_id)


if __name__ == "__main__":
    unittest.main()
