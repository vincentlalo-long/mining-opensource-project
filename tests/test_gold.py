"""Gold metric unit tests and optional real Spark/Iceberg regression tests."""

import copy
import json
import os
import sys
import tempfile
import unittest
from datetime import date, datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from gh_ecosystem.gold import driver as gold_driver
from gh_ecosystem.gold.activity import compute_event_volume_daily
from gh_ecosystem.gold.community import (
    compute_community_development_daily,
    compute_issue_pr_relationships_daily,
    compute_repository_growth_daily,
)
from gh_ecosystem.gold.metrics import (
    compute_active_repositories_daily,
    compute_contributor_concentration_daily,
    compute_repository_activity_daily,
    compute_temporal_activity,
    prepare_mandatory_tables,
)
from gh_ecosystem.ingest import EXPERIMENT_COLUMNS, load_config, read_csv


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

    def test_record_gold_evidence_records_community_tables_as_issue_17(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            config = copy.deepcopy(LOCAL)
            evidence_path = root / "gold_evidence.json"
            csv_path = root / "experiments.csv"
            config["gold"]["evidence_path"] = str(evidence_path)
            config["inspection"]["experiments_path"] = str(csv_path)
            result = {
                "status": "success",
                "run_id": "gold-run-17",
                "recorded_at": "2024-01-01T00:00:00Z",
                "zone": "gold",
                "metric": "event_volume_daily",
                "source_table": "gh_ecosystem.silver.events",
                "table": "gh_ecosystem.gold.event_volume_daily",
                "tables": {
                    "event_volume_daily": "gh_ecosystem.gold.event_volume_daily",
                    "community_development_daily": "gh_ecosystem.gold.community_development_daily",
                    "issue_pr_relationships_daily": "gh_ecosystem.gold.issue_pr_relationships_daily",
                    "repository_growth_daily": "gh_ecosystem.gold.repository_growth_daily",
                },
                "total_metric_rows": 15,
                "total_event_count": 100,
                "trino_row_count": 15,
                "trino_event_count": 100,
                "community_tables": {
                    "community_development_daily": {
                        "table": "gh_ecosystem.gold.community_development_daily",
                        "row_count": 4,
                        "trino_row_count": 4,
                    },
                    "issue_pr_relationships_daily": {
                        "table": "gh_ecosystem.gold.issue_pr_relationships_daily",
                        "row_count": 0,
                        "trino_row_count": 0,
                    },
                    "repository_growth_daily": {
                        "table": "gh_ecosystem.gold.repository_growth_daily",
                        "row_count": 4,
                        "trino_row_count": 4,
                    },
                },
            }
            gold_driver.record_gold_evidence(config, root / "config.yml", result)
            rows = read_csv(csv_path, EXPERIMENT_COLUMNS)
            self.assertEqual({row["experiment_id"] for row in rows}, {"ISSUE-17"})
            metrics = {row["metric"]: row["value"] for row in rows}
            self.assertEqual(metrics["gold.community_development_daily_row_count"], "4")
            self.assertEqual(metrics["gold.trino_community_development_daily_row_count"], "4")
            self.assertEqual(metrics["gold.issue_pr_relationships_daily_row_count"], "0")
            self.assertEqual(metrics["gold.trino_issue_pr_relationships_daily_row_count"], "0")
            self.assertEqual(metrics["gold.repository_growth_daily_row_count"], "4")
            self.assertEqual(metrics["gold.trino_repository_growth_daily_row_count"], "4")

    def test_build_gold_validates_community_tables_before_overwriting_event_volume(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            config = copy.deepcopy(LOCAL)
            config_path = root / "config.yml"
            config_path.write_text(json.dumps(config), encoding="utf-8")

            aggregated = MagicMock()
            aggregated.count.return_value = 3
            aggregated.where.return_value.count.return_value = 0
            aggregated.agg.return_value.first.return_value = [10]
            aggregated.writeTo.side_effect = AssertionError(
                "must not overwrite gold.event_volume_daily before community validation"
            )

            chain = MagicMock()
            chain.select.return_value = chain
            chain.groupBy.return_value = chain
            chain.agg.return_value = chain
            chain.orderBy.return_value = chain
            chain.persist.return_value = aggregated

            spark = MagicMock()
            spark.table.return_value = chain

            fake_pyspark = SimpleNamespace(StorageLevel=SimpleNamespace(DISK_ONLY="DISK_ONLY"))
            fake_sql = SimpleNamespace(functions=MagicMock())
            with patch.dict(sys.modules, {"pyspark": fake_pyspark, "pyspark.sql": fake_sql}), \
                 patch.object(gold_driver, "_ensure_gold_table", side_effect=AssertionError("must not ensure gold table before validation")):
                with self.assertRaisesRegex(RuntimeError, "community validation failed"):
                    with patch(
                        "gh_ecosystem.gold.driver.prepare_community_tables",
                        side_effect=RuntimeError("community validation failed"),
                    ):
                        gold_driver.build_gold(config_path, spark=spark)

    def test_record_gold_evidence_records_mandatory_tables_as_issue_16(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            config = copy.deepcopy(LOCAL)
            evidence_path = root / "gold_evidence.json"
            csv_path = root / "experiments.csv"
            config["gold"]["evidence_path"] = str(evidence_path)
            config["inspection"]["experiments_path"] = str(csv_path)
            result = {
                "status": "success",
                "run_id": "gold-run-16",
                "recorded_at": "2024-01-01T00:00:00Z",
                "zone": "gold",
                "metric": "event_volume_daily",
                "source_table": "gh_ecosystem.silver.events",
                "table": "gh_ecosystem.gold.event_volume_daily",
                "tables": {
                    "event_volume_daily": "gh_ecosystem.gold.event_volume_daily",
                    "community_development_daily": "gh_ecosystem.gold.community_development_daily",
                    "issue_pr_relationships_daily": "gh_ecosystem.gold.issue_pr_relationships_daily",
                    "repository_growth_daily": "gh_ecosystem.gold.repository_growth_daily",
                    "active_repositories_daily": "gh_ecosystem.gold.active_repositories_daily",
                    "temporal_activity": "gh_ecosystem.gold.temporal_activity",
                    "repository_activity_daily": "gh_ecosystem.gold.repository_activity_daily",
                    "contributor_concentration_daily": "gh_ecosystem.gold.contributor_concentration_daily",
                },
                "total_metric_rows": 15,
                "total_event_count": 100,
                "trino_row_count": 15,
                "trino_event_count": 100,
                "community_tables": {
                    "community_development_daily": {
                        "table": "gh_ecosystem.gold.community_development_daily",
                        "row_count": 4,
                        "trino_row_count": 4,
                    },
                    "issue_pr_relationships_daily": {
                        "table": "gh_ecosystem.gold.issue_pr_relationships_daily",
                        "row_count": 0,
                        "trino_row_count": 0,
                    },
                    "repository_growth_daily": {
                        "table": "gh_ecosystem.gold.repository_growth_daily",
                        "row_count": 4,
                        "trino_row_count": 4,
                    },
                },
                "mandatory_tables": {
                    "active_repositories_daily": {
                        "table": "gh_ecosystem.gold.active_repositories_daily",
                        "row_count": 2,
                        "trino_row_count": 2,
                    },
                    "temporal_activity": {
                        "table": "gh_ecosystem.gold.temporal_activity",
                        "row_count": 20,
                        "event_count": 100,
                        "trino_row_count": 20,
                        "trino_event_count": 100,
                    },
                    "repository_activity_daily": {
                        "table": "gh_ecosystem.gold.repository_activity_daily",
                        "row_count": 4,
                        "event_count": 100,
                        "trino_row_count": 4,
                        "trino_event_count": 100,
                    },
                    "contributor_concentration_daily": {
                        "table": "gh_ecosystem.gold.contributor_concentration_daily",
                        "row_count": 4,
                        "trino_row_count": 4,
                    },
                },
            }
            gold_driver.record_gold_evidence(config, root / "config.yml", result)
            rows = read_csv(csv_path, EXPERIMENT_COLUMNS)
            self.assertEqual({row["experiment_id"] for row in rows}, {"ISSUE-16"})
            metrics = {row["metric"]: row["value"] for row in rows}
            self.assertEqual(metrics["gold.active_repositories_daily_row_count"], "2")
            self.assertEqual(metrics["gold.trino_active_repositories_daily_row_count"], "2")
            self.assertEqual(metrics["gold.temporal_activity_row_count"], "20")
            self.assertEqual(metrics["gold.temporal_activity_event_count"], "100")
            self.assertEqual(metrics["gold.trino_temporal_activity_event_count"], "100")
            self.assertEqual(metrics["gold.repository_activity_daily_row_count"], "4")
            self.assertEqual(metrics["gold.trino_repository_activity_daily_event_count"], "100")
            self.assertEqual(metrics["gold.contributor_concentration_daily_row_count"], "4")
            self.assertEqual(metrics["gold.trino_contributor_concentration_daily_row_count"], "4")

    def test_build_gold_validates_mandatory_tables_before_overwriting_event_volume(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            config = copy.deepcopy(LOCAL)
            config_path = root / "config.yml"
            config_path.write_text(json.dumps(config), encoding="utf-8")

            aggregated = MagicMock()
            aggregated.count.return_value = 3
            aggregated.where.return_value.count.return_value = 0
            aggregated.agg.return_value.first.return_value = [10]
            aggregated.writeTo.side_effect = AssertionError(
                "must not overwrite gold.event_volume_daily before mandatory validation"
            )

            chain = MagicMock()
            chain.select.return_value = chain
            chain.groupBy.return_value = chain
            chain.agg.return_value = chain
            chain.orderBy.return_value = chain
            chain.persist.return_value = aggregated

            spark = MagicMock()
            spark.table.return_value = chain

            community_frame = MagicMock()
            prepared_community = {"frames": {"community_development_daily": community_frame}}

            fake_pyspark = SimpleNamespace(StorageLevel=SimpleNamespace(DISK_ONLY="DISK_ONLY"))
            fake_sql = SimpleNamespace(functions=MagicMock())
            with patch.dict(sys.modules, {"pyspark": fake_pyspark, "pyspark.sql": fake_sql}), \
                 patch.object(gold_driver, "_ensure_gold_table", side_effect=AssertionError("must not ensure gold table before validation")), \
                 patch("gh_ecosystem.gold.driver.prepare_community_tables", return_value=prepared_community), \
                 patch(
                     "gh_ecosystem.gold.driver.prepare_mandatory_tables",
                     side_effect=RuntimeError("mandatory validation failed"),
                 ) as mock_prepare_mandatory:
                with self.assertRaisesRegex(RuntimeError, "mandatory validation failed"):
                    gold_driver.build_gold(config_path, spark=spark)
            mock_prepare_mandatory.assert_called_once_with(spark, config, expected_events=10)
            community_frame.unpersist.assert_called_once()
            aggregated.unpersist.assert_called_once()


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
        for table in (
            "silver.events",
            "silver.pull_request_events",
            "silver.issue_comment_events",
            "silver.issues_events",
            "gold.event_volume_daily",
            "gold.community_development_daily",
            "gold.issue_pr_relationships_daily",
            "gold.repository_growth_daily",
            "gold.active_repositories_daily",
            "gold.temporal_activity",
            "gold.repository_activity_daily",
            "gold.contributor_concentration_daily",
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
        self.spark.sql(
            "CREATE TABLE gh_ecosystem.silver.pull_request_events ("
            "event_id string NOT NULL, event_type string NOT NULL, actor_id bigint NOT NULL, "
            "repo_id bigint NOT NULL, org_id bigint, created_at timestamp NOT NULL, "
            "action string NOT NULL, pull_request_id bigint NOT NULL, pull_request_number bigint NOT NULL, "
            "body string, merged boolean, base_ref string, head_ref string"
            ") USING iceberg PARTITIONED BY (days(created_at))"
        )
        self.spark.sql(
            "CREATE TABLE gh_ecosystem.silver.issue_comment_events ("
            "event_id string NOT NULL, event_type string NOT NULL, actor_id bigint NOT NULL, "
            "repo_id bigint NOT NULL, org_id bigint, created_at timestamp NOT NULL, "
            "action string NOT NULL, issue_id bigint NOT NULL, issue_number bigint NOT NULL, "
            "comment_id bigint NOT NULL, comment_body string, pull_request_url string"
            ") USING iceberg PARTITIONED BY (days(created_at))"
        )
        self.spark.sql(
            "CREATE TABLE gh_ecosystem.silver.issues_events ("
            "event_id string NOT NULL, event_type string NOT NULL, actor_id bigint NOT NULL, "
            "repo_id bigint NOT NULL, org_id bigint, created_at timestamp NOT NULL, "
            "action string NOT NULL, issue_id bigint NOT NULL, issue_number bigint NOT NULL, "
            "body string, pull_request_url string"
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

    def seed_typed_silver(self, *, pr_rows=(), comment_rows=(), issue_rows=()):
        from gh_ecosystem.bronze import bronze_schema
        from gh_ecosystem.silver.driver import typed_event_schema
        contract = load_config(ROOT / "src/gh_ecosystem/event_contract_v1.json")
        common_schema = bronze_schema(contract)
        specs = {entry["name"]: entry for entry in contract["silver"]}
        for table_name, rows in (
            ("silver.pull_request_events", pr_rows),
            ("silver.issue_comment_events", comment_rows),
            ("silver.issues_events", issue_rows),
        ):
            if not rows:
                continue
            df = self.spark.createDataFrame(rows, typed_event_schema(specs[table_name], common_schema))
            df.writeTo(f"gh_ecosystem.{table_name}").append()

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

    def test_community_tables_match_python_reference_and_are_idempotent(self):
        d1 = datetime(2024, 1, 1, 10, 0, tzinfo=timezone.utc)
        d3 = datetime(2024, 1, 3, 10, 0, tzinfo=timezone.utc)
        ing = datetime(2024, 1, 3, 11, 0, tzinfo=timezone.utc)
        src = "https://data.gharchive.org/2024-01-01-10.json.gz"
        self.seed_silver([
            ("e1", "PushEvent", 1, 10, None, d1, "{}", ing, src),
            ("e2", "PullRequestEvent", 2, 10, None, d1, "{}", ing, src),
            ("e3", "IssueCommentEvent", 1, 10, None, d1, "{}", ing, src),
            ("e4", "IssuesEvent", 3, 10, None, d1, "{}", ing, src),
            ("e5", "PushEvent", 1, 20, None, d1, "{}", ing, src),
            # Calendar gap: repo 10 skips Day 2 and reappears on Day 3
            ("e6", "PushEvent", 1, 10, None, d3, "{}", ing, src),
            ("e7", "PushEvent", 4, 10, None, d3, "{}", ing, src),
        ])
        self.seed_typed_silver(
            pr_rows=[
                ("e2", "PullRequestEvent", 2, 10, None, d1, "opened", 100, 5,
                 "Fixes #1, see #2, Fixes\u00a0#4, caféfixes #6, See #123456, "
                 "See acme/fixes#42, body { color:\n #654321; border: 1px solid #234567; "
                 "box-shadow: 0 2px 4px #345678, 0 0 1px #456789; "
                 "background: linear-gradient(90deg, #111, #222222); /* see #789 */ }, "
                 "ignore #5, #0, #aabbcc, org/repo#9, https://x.test/a#7",
                 False, "main", "feat"),
            ],
            comment_rows=[
                ("e3", "IssueCommentEvent", 1, 10, None, d1, "created", 100, 5, 200,
                 "Also closes #2 and #3", "https://api.github.com/repos/a/b/pulls/5"),
            ],
            issue_rows=[
                ("e4", "IssuesEvent", 3, 10, None, d1, "opened", 300, 1, "bug", None),
            ],
        )

        result = gold_driver.build_gold(self.config_path, spark=self.spark)
        self.assertEqual(
            set(result["tables"]),
            {
                "event_volume_daily",
                "community_development_daily",
                "issue_pr_relationships_daily",
                "repository_growth_daily",
                "active_repositories_daily",
                "temporal_activity",
                "repository_activity_daily",
                "contributor_concentration_daily",
            },
        )
        silver_dicts = [r.asDict(recursive=False) for r in self.spark.table("gh_ecosystem.silver.events").collect()]
        pr_dicts = [r.asDict(recursive=False) for r in self.spark.table("gh_ecosystem.silver.pull_request_events").collect()]
        comment_dicts = [r.asDict(recursive=False) for r in self.spark.table("gh_ecosystem.silver.issue_comment_events").collect()]
        issue_dicts = [r.asDict(recursive=False) for r in self.spark.table("gh_ecosystem.silver.issues_events").collect()]

        def normalize(rows):
            normalized = []
            for row in rows:
                copy_row = dict(row)
                if isinstance(copy_row.get("event_date"), date):
                    copy_row["event_date"] = copy_row["event_date"].isoformat()
                normalized.append(copy_row)
            return sorted(normalized, key=lambda r: (r["event_date"], r["repo_id"]))

        self.assertEqual(
            normalize(r.asDict(recursive=False) for r in self.spark.table("gh_ecosystem.gold.community_development_daily").collect()),
            normalize(compute_community_development_daily(silver_dicts)),
        )
        self.assertEqual(
            normalize(r.asDict(recursive=False) for r in self.spark.table("gh_ecosystem.gold.issue_pr_relationships_daily").collect()),
            normalize(compute_issue_pr_relationships_daily(pr_dicts, comment_dicts, issue_dicts)),
        )
        self.assertEqual(
            normalize(r.asDict(recursive=False) for r in self.spark.table("gh_ecosystem.gold.repository_growth_daily").collect()),
            normalize(compute_repository_growth_daily(silver_dicts)),
        )

        # Idempotent rerun
        rerun = gold_driver.build_gold(self.config_path, spark=self.spark)
        self.assertEqual(
            {k: v["row_count"] for k, v in rerun["community_tables"].items()},
            {k: v["row_count"] for k, v in result["community_tables"].items()},
        )

        # Removing Day 3 cleans stale partitions in community and growth tables
        self.spark.sql("DELETE FROM gh_ecosystem.silver.events WHERE event_id IN ('e6', 'e7')")
        cleaned = gold_driver.build_gold(self.config_path, spark=self.spark)
        self.assertEqual(cleaned["community_tables"]["community_development_daily"]["partitions"], {"2024-01-01": 2})
        self.assertEqual(cleaned["community_tables"]["repository_growth_daily"]["partitions"], {"2024-01-01": 2})

    def test_empty_typed_silver_writes_zero_row_issue_pr_table(self):
        d1 = datetime(2024, 1, 1, 10, 0, tzinfo=timezone.utc)
        ing = datetime(2024, 1, 1, 11, 0, tzinfo=timezone.utc)
        self.seed_silver([
            ("e1", "PushEvent", 1, 10, None, d1, "{}", ing, "https://data.gharchive.org/2024-01-01-10.json.gz"),
        ])
        result = gold_driver.build_gold(self.config_path, spark=self.spark)
        self.assertEqual(result["community_tables"]["issue_pr_relationships_daily"]["row_count"], 0)
        self.assertEqual(self.spark.table("gh_ecosystem.gold.issue_pr_relationships_daily").count(), 0)
        self.assertEqual(result["community_tables"]["community_development_daily"]["row_count"], 1)
        self.assertEqual(result["community_tables"]["repository_growth_daily"]["row_count"], 1)

    def test_community_validation_failure_preserves_all_gold_snapshots(self):
        d1 = datetime(2024, 1, 1, 10, 0, tzinfo=timezone.utc)
        ing = datetime(2024, 1, 1, 11, 0, tzinfo=timezone.utc)
        src = "https://data.gharchive.org/2024-01-01-10.json.gz"
        self.seed_silver([
            ("e1", "PushEvent", 1, 10, None, d1, "{}", ing, src),
            ("e2", "PullRequestEvent", 2, 10, None, d1, "{}", ing, src),
        ])
        self.seed_typed_silver(
            pr_rows=[("e2", "PullRequestEvent", 2, 10, None, d1, "opened", 100, 5, "Fixes #1", False, "main", "feat")],
        )
        gold_driver.build_gold(self.config_path, spark=self.spark)

        # Inject a new silver event so event_volume_daily would change if committed,
        # while dropping silver.pull_request_events triggers a failure during community preparation.
        self.seed_silver([
            ("e3", "WatchEvent", 3, 20, None, d1, "{}", ing, src),
        ])
        self.spark.sql("DROP TABLE gh_ecosystem.silver.pull_request_events PURGE")
        with self.assertRaises(Exception):
            gold_driver.build_gold(self.config_path, spark=self.spark)

        self.assertEqual(self.spark.table("gh_ecosystem.gold.event_volume_daily").count(), 2)
        self.assertEqual(self.spark.table("gh_ecosystem.gold.community_development_daily").count(), 1)
        self.assertEqual(self.spark.table("gh_ecosystem.gold.issue_pr_relationships_daily").count(), 1)
        self.assertEqual(self.spark.table("gh_ecosystem.gold.repository_growth_daily").count(), 1)
        self.assertEqual(self.spark.table("gh_ecosystem.gold.active_repositories_daily").count(), 1)
        self.assertEqual(self.spark.table("gh_ecosystem.gold.temporal_activity").count(), 2)
        self.assertEqual(self.spark.table("gh_ecosystem.gold.repository_activity_daily").count(), 1)
        self.assertEqual(self.spark.table("gh_ecosystem.gold.contributor_concentration_daily").count(), 1)

    def test_mandatory_tables_match_python_reference_reconcile_and_are_idempotent(self):
        d1_h0 = datetime(2024, 1, 1, 0, 15, tzinfo=timezone.utc)
        d1_h10 = datetime(2024, 1, 1, 10, 30, tzinfo=timezone.utc)
        d2_h23 = datetime(2024, 1, 2, 23, 45, tzinfo=timezone.utc)
        ing = datetime(2024, 1, 3, 0, 0, tzinfo=timezone.utc)
        src = "https://data.gharchive.org/2024-01-01-0.json.gz"
        self.seed_silver([
            ("e1", "PushEvent", 1, 10, None, d1_h0, "{}", ing, src),
            ("e2", "PushEvent", 1, 10, None, d1_h0, "{}", ing, src),
            ("e3", "IssuesEvent", 1, 10, None, d1_h10, "{}", ing, src),
            ("e4", "PullRequestEvent", 2, 10, None, d1_h10, "{}", ing, src),
            ("e5", "ForkEvent", 3, 20, None, d1_h10, "{}", ing, src),
            ("e6", "WatchEvent", 4, 20, None, d1_h10, "{}", ing, src),
            ("e7", "PushEvent", 1, 10, None, d2_h23, "{}", ing, src),
        ])

        result = gold_driver.build_gold(self.config_path, spark=self.spark)
        silver_dicts = [r.asDict(recursive=False) for r in self.spark.table("gh_ecosystem.silver.events").collect()]

        def normalize(rows, key_fn):
            normalized = []
            for row in rows:
                copy_row = dict(row)
                if isinstance(copy_row.get("event_date"), date):
                    copy_row["event_date"] = copy_row["event_date"].isoformat()
                normalized.append(copy_row)
            return sorted(normalized, key=key_fn)

        self.assertEqual(
            normalize(
                (r.asDict(recursive=False) for r in self.spark.table("gh_ecosystem.gold.active_repositories_daily").collect()),
                lambda r: r["event_date"],
            ),
            normalize(compute_active_repositories_daily(silver_dicts), lambda r: r["event_date"]),
        )
        self.assertEqual(
            normalize(
                (r.asDict(recursive=False) for r in self.spark.table("gh_ecosystem.gold.temporal_activity").collect()),
                lambda r: (r["event_date"], r["event_hour"], r["event_type"]),
            ),
            normalize(compute_temporal_activity(silver_dicts), lambda r: (r["event_date"], r["event_hour"], r["event_type"])),
        )
        self.assertEqual(
            normalize(
                (r.asDict(recursive=False) for r in self.spark.table("gh_ecosystem.gold.repository_activity_daily").collect()),
                lambda r: (r["event_date"], r["repo_id"]),
            ),
            normalize(compute_repository_activity_daily(silver_dicts), lambda r: (r["event_date"], r["repo_id"])),
        )

        actual_conc = normalize(
            (r.asDict(recursive=False) for r in self.spark.table("gh_ecosystem.gold.contributor_concentration_daily").collect()),
            lambda r: (r["event_date"], r["repo_id"]),
        )
        expected_conc = normalize(compute_contributor_concentration_daily(silver_dicts), lambda r: (r["event_date"], r["repo_id"]))
        self.assertEqual(len(actual_conc), len(expected_conc))
        for actual, expected in zip(actual_conc, expected_conc):
            self.assertEqual((actual["event_date"], actual["repo_id"]), (expected["event_date"], expected["repo_id"]))
            self.assertAlmostEqual(actual["top_contributor_share"], expected["top_contributor_share"], places=9)
            self.assertAlmostEqual(actual["contributor_hhi"], expected["contributor_hhi"], places=9)

        # Reconciliation invariants & partitioning metadata
        mandatory = result["mandatory_tables"]
        self.assertEqual(mandatory["temporal_activity"]["event_count"], 7)
        self.assertEqual(mandatory["repository_activity_daily"]["event_count"], 7)
        for entity, details in mandatory.items():
            self.assertEqual(details["partition_fields"], ["event_date"], msg=entity)
            self.assertTrue(details["data_files"], msg=entity)

        # Idempotent rerun
        rerun = gold_driver.build_gold(self.config_path, spark=self.spark)
        self.assertEqual(
            {k: v["row_count"] for k, v in rerun["mandatory_tables"].items()},
            {k: v["row_count"] for k, v in mandatory.items()},
        )

        # Removing day 2 cleans stale partitions across all 4 mandatory tables
        self.spark.sql("DELETE FROM gh_ecosystem.silver.events WHERE event_id = 'e7'")
        cleaned = gold_driver.build_gold(self.config_path, spark=self.spark)
        for entity in (
            "active_repositories_daily",
            "temporal_activity",
            "repository_activity_daily",
            "contributor_concentration_daily",
        ):
            self.assertEqual(set(cleaned["mandatory_tables"][entity]["partitions"]), {"2024-01-01"}, msg=entity)
            self.assertEqual(self.spark.table(f"gh_ecosystem.gold.{entity}.partitions").count(), 1, msg=entity)

    def test_mandatory_reconciliation_failure_preserves_all_gold_snapshots(self):
        d1 = datetime(2024, 1, 1, 10, 0, tzinfo=timezone.utc)
        ing = datetime(2024, 1, 1, 11, 0, tzinfo=timezone.utc)
        src = "https://data.gharchive.org/2024-01-01-10.json.gz"
        self.seed_silver([
            ("e1", "PushEvent", 1, 10, None, d1, "{}", ing, src),
            ("e2", "IssuesEvent", 2, 10, None, d1, "{}", ing, src),
        ])
        gold_driver.build_gold(self.config_path, spark=self.spark)

        # Add a new event so a commit would change every Gold table, then force a real
        # reconciliation mismatch inside prepare_mandatory_tables (exercising its except/unpersist path).
        self.seed_silver([
            ("e3", "WatchEvent", 3, 20, None, d1, "{}", ing, src),
        ])
        with patch(
            "gh_ecosystem.gold.driver.prepare_mandatory_tables",
            side_effect=lambda spk, cfg, *, expected_events=None: prepare_mandatory_tables(
                spk, cfg, expected_events=(expected_events or 0) + 1
            ),
        ):
            with self.assertRaisesRegex(ValueError, "Gold reconciliation mismatch"):
                gold_driver.build_gold(self.config_path, spark=self.spark)

        # All 8 previous Gold snapshots remain untouched (still reflecting the original 2 events / 1 repo).
        self.assertEqual(self.spark.table("gh_ecosystem.gold.event_volume_daily").count(), 2)
        self.assertEqual(self.spark.table("gh_ecosystem.gold.community_development_daily").count(), 1)
        self.assertEqual(self.spark.table("gh_ecosystem.gold.issue_pr_relationships_daily").count(), 0)
        self.assertEqual(self.spark.table("gh_ecosystem.gold.repository_growth_daily").count(), 1)
        self.assertEqual(self.spark.table("gh_ecosystem.gold.active_repositories_daily").count(), 1)
        self.assertEqual(self.spark.table("gh_ecosystem.gold.temporal_activity").count(), 2)
        self.assertEqual(self.spark.table("gh_ecosystem.gold.repository_activity_daily").count(), 1)
        self.assertEqual(self.spark.table("gh_ecosystem.gold.contributor_concentration_daily").count(), 1)


if __name__ == "__main__":
    unittest.main()
