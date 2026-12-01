"""Bronze contracts and optional real Spark/Iceberg regression tests."""

import copy
import gzip
import json
import os
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path

from gh_ecosystem import bronze
from gh_ecosystem.ingest import MANIFEST_COLUMNS, load_config, write_csv


ROOT = Path(__file__).resolve().parents[1]
CONTRACT = load_config(ROOT / "src/gh_ecosystem/event_contract_v1.json")
LOCAL = load_config(ROOT / "config/contract-local.example.yml")
STAMP = "2024-01-02T00:00:00Z"


def event(event_id="one", created_at="2024-01-01T00:10:00Z"):
    return {"id": event_id, "type": "FutureEvent", "actor": {"id": 1},
            "repo": {"id": 2}, "created_at": created_at,
            "payload": {"text": "Tiếng Việt", "nested": [None, False, {"n": 42}]}}


class BronzeUnitTests(unittest.TestCase):
    def test_extract_event_date_normalizes_timezone(self):
        self.assertEqual(bronze.extract_event_date("2024-01-02T01:00:00+07:00"), "2024-01-01")

    def test_projection_preserves_payload_and_timestamp_types(self):
        record = bronze.project_line(json.dumps(event()), "raw/hour.json.gz", STAMP, CONTRACT)
        self.assertEqual(record["created_at"], datetime(2024, 1, 1, 0, 10, tzinfo=timezone.utc))
        self.assertEqual(record["ingested_at"], datetime(2024, 1, 2, tzinfo=timezone.utc))
        self.assertEqual(json.loads(record["payload"]), event()["payload"])
        self.assertIsNone(record["org_id"])
        self.assertEqual(record["source_file"], "raw/hour.json.gz")

    def test_projection_rejects_invalid_records_with_source_context(self):
        invalid = ["[]", "null", "not json"]
        for key, value in (("id", 123), ("actor", {"id": True}), ("payload", []),
                           ("payload", {"bad": float("nan")}), ("created_at", "2024-01-01T00:00:00")):
            raw = event()
            raw[key] = value
            invalid.append(json.dumps(raw))
        for line in invalid:
            with self.subTest(line=line), self.assertRaisesRegex(ValueError, "raw/hour.json.gz"):
                bronze.project_line(line, "raw/hour.json.gz", STAMP, CONTRACT)

    def test_sources_require_successful_manifest_entries(self):
        with tempfile.TemporaryDirectory() as directory:
            config = copy.deepcopy(LOCAL)
            config["storage"]["spark_raw_dir"] = directory
            config["inspection"]["manifest_path"] = str(Path(directory) / "manifest.csv")
            write_csv(config["inspection"]["manifest_path"], MANIFEST_COLUMNS,
                      [{"hour": "2024-01-01-0", "status": "failed", "error": "network"}])
            with self.assertRaisesRegex(ValueError, "2024-01-01-0.*make ingest"):
                bronze.select_sources(config, "2024-01-01-0")

    def test_sources_are_sorted_and_keep_manifest_provenance(self):
        with tempfile.TemporaryDirectory() as directory:
            config = copy.deepcopy(LOCAL)
            config["storage"]["spark_raw_dir"] = "s3a://custom_raw/archives"
            config["inspection"]["manifest_path"] = str(Path(directory) / "manifest.csv")
            rows = [{"hour": f"2024-01-01-{h}", "status": "ok", "ingested_at": STAMP}
                    for h in (10, 2)]
            write_csv(config["inspection"]["manifest_path"], MANIFEST_COLUMNS, rows)
            sources = bronze.select_sources(config)
            self.assertEqual([s["hour"] for s in sources], ["2024-01-01-2", "2024-01-01-10"])
            self.assertEqual(sources[0]["path"], "s3a://custom_raw/archives/2024-01-01-2.json.gz")
            self.assertEqual(sources[0]["ingested_at"], STAMP)


@unittest.skipUnless(os.environ.get("BRONZE_SPARK_TEST") == "1", "use make test-bronze-spark")
class BronzeSparkTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession
        cls.temporary = tempfile.TemporaryDirectory()
        cls.root = Path(cls.temporary.name)
        cls.spark = (SparkSession.builder.master("local[2]").appName("bronze-regression")
                     .config("spark.sql.session.timeZone", "UTC")
                     .config("spark.sql.shuffle.partitions", "2")
                     .config("spark.sql.catalog.gh_ecosystem", "org.apache.iceberg.spark.SparkCatalog")
                     .config("spark.sql.catalog.gh_ecosystem.type", "hadoop")
                     .config("spark.sql.catalog.gh_ecosystem.warehouse", str(cls.root / "warehouse"))
                     .getOrCreate())
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()
        cls.temporary.cleanup()

    def setUp(self):
        self.spark.sql("DROP TABLE IF EXISTS gh_ecosystem.bronze.events PURGE")
        self.directory = tempfile.TemporaryDirectory(dir=self.root)
        self.addCleanup(self.directory.cleanup)
        self.path = Path(self.directory.name)
        self.config = copy.deepcopy(LOCAL)
        self.config["storage"]["raw_dir"] = str(self.path / "raw")
        self.config["storage"]["spark_raw_dir"] = str(self.path / "raw")
        self.config["inspection"]["manifest_path"] = str(self.path / "manifest.csv")
        self.config["inspection"]["contract_path"] = str(ROOT / "src/gh_ecosystem/event_contract_v1.json")
        self.config["inspection"]["experiments_path"] = str(self.path / "experiments.csv")
        self.config["bronze"] = {"evidence_path": str(self.path / "evidence.json")}
        self.config["iceberg"]["warehouse"] = str(self.root / "warehouse")
        self.config_path = self.path / "config.yml"
        self.config_path.write_text(json.dumps(self.config), encoding="utf-8")
        self.manifest = {}

    def archive(self, hour, records):
        raw = self.path / "raw"
        raw.mkdir(exist_ok=True)
        with gzip.open(raw / f"{hour}.json.gz", "wt", encoding="utf-8") as stream:
            for record in records:
                stream.write(json.dumps(record) + "\n")
        self.manifest[hour] = {"hour": hour, "status": "ok", "ingested_at": STAMP}
        write_csv(self.config["inspection"]["manifest_path"], MANIFEST_COLUMNS, self.manifest.values())

    def build(self, hour):
        return bronze.build_bronze(self.config_path, hour, spark=self.spark)

    def test_schema_payload_partitioning_and_duplicate_retention(self):
        self.archive("2024-01-01-0", [event(), event()])
        result = self.build("2024-01-01-0")
        self.assertFalse((self.path / "evidence.json").exists())
        self.assertFalse((self.path / "experiments.csv").exists())
        table = self.spark.table("gh_ecosystem.bronze.events")
        self.assertEqual(table.count(), 2)
        self.assertEqual(result["total_events"], 2)
        self.assertEqual(table.schema["payload"].dataType.simpleString(), "string")
        self.assertEqual(table.schema["actor_id"].dataType.simpleString(), "bigint")
        self.assertEqual(table.schema["created_at"].dataType.simpleString(), "timestamp")
        self.assertEqual(json.loads(table.first()["payload"]), event()["payload"])
        self.assertEqual(result["partitions"], {"2024-01-01": 2})
        self.assertEqual(len(result["partition_fields"]), 1)
        self.assertEqual(self.build("2024-01-01-0")["table_count"], 2)
        self.assertFalse(list(self.path.rglob("*.jsonl")))

    def test_hour_rerun_preserves_other_hours_and_removes_stale_partitions(self):
        self.archive("2024-01-01-0", [event("a")])
        self.build("2024-01-01-0")
        self.archive("2024-01-01-1", [event("b", "2024-01-01T01:00:00Z")])
        self.build("2024-01-01-1")
        self.archive("2024-01-01-0", [event("corrected", "2024-01-02T00:00:00Z")])
        self.build("2024-01-01-0")
        self.assertEqual({r.event_id for r in self.spark.table("gh_ecosystem.bronze.events").collect()},
                         {"b", "corrected"})
        self.archive("2024-01-01-0", [])
        result = self.build("2024-01-01-0")
        self.assertEqual(result["partitions"], {"2024-01-01": 1})
        self.assertEqual(result["table_count"], 1)
        self.assertEqual(self.spark.table("gh_ecosystem.bronze.events.partitions").count(), 1)

    def test_invalid_input_does_not_change_the_existing_snapshot(self):
        self.archive("2024-01-01-0", [event("valid")])
        self.build("2024-01-01-0")
        self.archive("2024-01-01-0", [event("bad", "no timestamp")])
        with self.assertRaises(Exception):
            self.build("2024-01-01-0")
        self.assertEqual(self.spark.table("gh_ecosystem.bronze.events").first().event_id, "valid")


if __name__ == "__main__":
    unittest.main()
