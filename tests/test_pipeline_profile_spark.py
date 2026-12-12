import gzip
import hashlib
import json
import os
import tempfile
import unittest
from pathlib import Path

from gh_ecosystem.ingest import EXPERIMENT_COLUMNS, load_config, write_csv
from gh_ecosystem.pipeline import ingest_range, stage_raw


ROOT = Path(__file__).resolve().parents[1]


@unittest.skipUnless(os.environ.get("PIPELINE_SPARK_TEST") == "1",
                     "set PIPELINE_SPARK_TEST=1 with make test-pipeline-spark")
class PipelineSparkProfileTests(unittest.TestCase):
    def test_real_synthetic_cold_warm_warehouse_parity(self):
        from pyspark.sql import SparkSession
        from gh_ecosystem.bronze import build_bronze
        from gh_ecosystem.silver.driver import build_silver
        from gh_ecosystem.gold.driver import build_gold
        from gh_ecosystem.profiling import PipelineProfile, measured
        from gh_ecosystem.scale_experiment import _collect_stage_metrics_since, _current_max_stage_id

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = root / "source"
            source.mkdir()
            hour = "2024-01-01-0"
            event = {"id": "fixture-one", "type": "PushEvent", "actor": {"id": 1},
                     "repo": {"id": 2}, "created_at": "2024-01-01T00:10:00Z",
                     "payload": {"push_id": 1, "size": 1, "commits": []}}
            content = gzip.compress((json.dumps(event) + "\n").encode())
            (source / f"{hour}.json.gz").write_bytes(content)
            config = load_config(ROOT / "config/contract-local.example.yml")
            config["source"]["base_url"] = source.as_uri()
            config["storage"].update(raw_dir=str(root / "raw"), spark_raw_dir=str(root / "raw"))
            config["inspection"].update(
                manifest_path=str(root / "manifest.csv"), experiments_path=str(root / "experiments.csv"),
                contract_path=str(ROOT / "src/gh_ecosystem/event_contract_v1.json"),
            )
            config["profiling"] = {"evidence_dir": str(root / "profiles")}
            config["iceberg"]["warehouse"] = str(root / "warehouse")
            config_path = root / "config.yml"
            config_path.write_text(json.dumps(config))
            write_csv(root / "experiments.csv", EXPERIMENT_COLUMNS, [])
            spark = (SparkSession.builder.master("local[2]").appName("pipeline-profile-fixture")
                     .config("spark.sql.session.timeZone", "UTC")
                     .config("spark.sql.shuffle.partitions", "2")
                     .config("spark.sql.catalog.gh_ecosystem", "org.apache.iceberg.spark.SparkCatalog")
                     .config("spark.sql.catalog.gh_ecosystem.type", "hadoop")
                     .config("spark.sql.catalog.gh_ecosystem.warehouse", str(root / "warehouse"))
                     .getOrCreate())
            spark.sparkContext.setLogLevel("ERROR")
            try:
                digests = []
                profiles = []
                for expected_reuse in (0, 1):
                    with PipelineProfile(config, config_path, [hour]) as profile:
                        rows = ingest_range(config, [hour])
                        profile.inputs(rows)
                        self.assertEqual(rows[0]["sha256"], hashlib.sha256(content).hexdigest())
                        stage_raw(config, rows)
                        previous = _current_max_stage_id(spark)
                        bronze = measured("bronze.local_execute", lambda: build_bronze(config_path, spark=spark))
                        silver = measured("silver.local_execute", lambda: build_silver(config_path, spark=spark))
                        gold = measured("gold.local_execute", lambda: build_gold(config_path, spark=spark))
                        self.assertEqual(bronze["table_count"], 1)
                        self.assertEqual(silver["silver_events_written"], 1)
                        self.assertEqual(gold["total_event_count"], 1)
                        tables = ["gh_ecosystem.bronze.events", *silver["tables"].values(), *gold["tables"].values()]
                        contents = {
                            table: sorted(spark.table(table).toJSON().collect()) for table in sorted(set(tables))
                        }
                        digest = hashlib.sha256(json.dumps(contents, sort_keys=True).encode()).hexdigest()
                        profile.evidence["warehouse_content_sha256"] = digest
                        profile.evidence["resources"]["spark_stage_metrics"] = _collect_stage_metrics_since(spark, previous)
                        profile.sample_resources(
                            driver_heap_used_bytes=int(spark._jvm.java.lang.management.ManagementFactory.getMemoryMXBean().getHeapMemoryUsage().getUsed()),
                            scratch_bytes=sum(path.stat().st_size for path in root.rglob("*") if path.is_file()),
                        )
                    evidence = json.loads(profile.path.read_text())
                    self.assertEqual(evidence["cache"]["reused"], expected_reuse)
                    self.assertEqual(evidence["resources"]["spark_stage_metrics"]["source"], "spark_ui_rest")
                    self.assertGreater(evidence["resources"]["driver_heap_sample_peak_bytes"], 0)
                    digests.append(digest)
                    profiles.append(evidence)
                self.assertEqual(digests[0], digests[1])
                self.assertEqual(profiles[0]["input_digest"], profiles[1]["input_digest"])
                self.assertNotEqual(profiles[0]["run_id"], profiles[1]["run_id"])
                evidence_dir = os.environ.get("PIPELINE_PROFILE_FIXTURE_EVIDENCE")
                if evidence_dir:
                    output = Path(evidence_dir)
                    output.mkdir(parents=True, exist_ok=True)
                    for evidence in profiles:
                        (output / (evidence["run_id"] + ".json")).write_text(json.dumps(evidence, indent=2))
                    (output / "experiments.csv").write_bytes((root / "experiments.csv").read_bytes())
            finally:
                spark.stop()
