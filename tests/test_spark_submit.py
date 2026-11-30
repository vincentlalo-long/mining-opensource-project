"""Submission adapters preserve the same Bronze job and keep secrets out of manifests."""

import copy
import json
import csv
import io
import tempfile
import unittest
from datetime import datetime, timedelta
from pathlib import Path
from unittest.mock import patch

from gh_ecosystem.ingest import MANIFEST_COLUMNS, load_config, write_csv
from gh_ecosystem import spark_submit


ROOT = Path(__file__).resolve().parents[1]
LOCAL = load_config(ROOT / "config/contract-local.example.yml")
CLUSTER = load_config(ROOT / "config/contract-cluster.example.yml")


class SubmissionTests(unittest.TestCase):
    def test_docker_overlay_maps_host_endpoints_without_changing_input_config(self):
        original = copy.deepcopy(LOCAL)
        adapted = spark_submit.docker_config(LOCAL)
        self.assertEqual(LOCAL, original)
        self.assertEqual(adapted["storage"]["s3_endpoint"], "http://host.docker.internal:9000")
        self.assertIn("host.docker.internal:5432", adapted["iceberg"]["jdbc_uri"])
        self.assertEqual(adapted["storage"]["spark_raw_dir"], "data/raw")

    def test_cluster_job_uses_secrets_and_configured_master_and_resources(self):
        config = copy.deepcopy(CLUSTER)
        config["storage"]["s3_access_key_env"] = "CUSTOM_ACCESS"
        manifest = spark_submit.cluster_job(config, "bronze-test", "2024-01-01-0")
        container = manifest["spec"]["template"]["spec"]["containers"][0]
        self.assertEqual(container["command"], ["/opt/spark/bin/spark-submit"])
        self.assertIn("spark://spark-master:7077", container["args"])
        self.assertIn("/runtime/build_bronze.py", container["args"])
        env = {item["name"]: item for item in container["env"]}
        self.assertEqual(env["CUSTOM_ACCESS"]["valueFrom"]["secretKeyRef"]["key"], "MINIO_ROOT_USER")
        self.assertNotIn("password", json.dumps(container["args"]).lower())
        self.assertEqual(manifest["spec"]["backoffLimit"], 0)

    def test_missing_or_conflicting_result_is_rejected(self):
        with self.assertRaisesRegex(ValueError, "BRONZE_RESULT"):
            spark_submit.parse_result("Spark exited without evidence")
        result = {"status": "success", "table_count": 2}
        self.assertEqual(spark_submit.parse_result("BRONZE_RESULT=" + json.dumps(result)), result)
        with self.assertRaisesRegex(ValueError, "count mismatch"):
            spark_submit.check_trino_count(result, 3)

    def test_driver_container_memory_tracks_the_configured_heap(self):
        config = copy.deepcopy(CLUSTER)
        config["spark"]["driver_memory"] = "4g"
        config["spark"]["driver_memory_overhead"] = "512m"
        job = spark_submit.cluster_job(config, "bronze-test", None)
        limit = job["spec"]["template"]["spec"]["containers"][0]["resources"]["limits"]["memory"]
        self.assertEqual(limit, "4608Mi")

    def test_cluster_inputs_only_include_the_requested_hour(self):
        with tempfile.TemporaryDirectory() as directory:
            config = copy.deepcopy(CLUSTER)
            config["inspection"]["manifest_path"] = str(Path(directory) / "manifest.csv")
            rows = []
            for offset in range(2000):
                stamp = datetime(2024, 1, 1) + timedelta(hours=offset)
                hour = f"{stamp:%Y-%m-%d}-{stamp.hour}"
                rows.append({"hour": hour, "status": "ok", "ingested_at": "2024-04-01T00:00:00Z",
                             "source_url": "https://example.org/" + "x" * 200 + "/" + hour})
            write_csv(config["inspection"]["manifest_path"], MANIFEST_COLUMNS, rows)
            inputs = spark_submit.cluster_configmap(config, "test", "2024-01-01-0", "job-uid")
            selected = list(csv.DictReader(io.StringIO(inputs["data"]["manifest.csv"])))
            self.assertEqual([r["hour"] for r in selected], ["2024-01-01-0"])
            self.assertLess(len(json.dumps(inputs).encode()), 262144)
            self.assertEqual(inputs["metadata"]["ownerReferences"][0]["uid"], "job-uid")

    def test_local_default_does_not_use_an_unconfigured_native_spark(self):
        with tempfile.TemporaryDirectory() as directory:
            config = copy.deepcopy(LOCAL)
            config["bronze"]["evidence_path"] = str(Path(directory) / "evidence.json")
            config["inspection"]["experiments_path"] = str(Path(directory) / "experiments.csv")
            path = Path(directory) / "config.yml"
            path.write_text(json.dumps(config), encoding="utf-8")
            result = {"status": "success", "table_count": 2, "run_id": "test", "recorded_at": "2024-01-01T00:00:00Z",
                      "table": "gh_ecosystem.bronze.events", "source_files": []}
            with patch("gh_ecosystem.spark_submit.local_environment", return_value=({}, [])), \
                 patch("gh_ecosystem.spark_submit.shutil.which", return_value="/stock/bin/spark-submit"), \
                 patch("gh_ecosystem.spark_submit.run", side_effect=AssertionError("unconfigured native Spark invoked")), \
                 patch("gh_ecosystem.spark_submit.docker_submit", return_value=result) as submit, \
                 patch("gh_ecosystem.spark_submit.trino_count", return_value=2):
                self.assertEqual(spark_submit.main(["--config", str(path)]), 0)
                submit.assert_called_once()
