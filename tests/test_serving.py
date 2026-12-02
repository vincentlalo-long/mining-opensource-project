"""Unit tests for Trino/Superset serving orchestration reading Spark-written Iceberg gold."""

import base64
import json
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from gh_ecosystem import serving


class ServingTests(unittest.TestCase):
    def test_sql_literal_escapes_single_quotes(self):
        self.assertEqual(serving.sql_literal("Push'Event"), "'Push''Event'")

    def test_verify_gold_in_trino_reads_spark_table_without_ddl_or_insert(self):
        sql_calls = []

        def fake_trino(sql):
            sql_calls.append(sql)
            return "15\t153619\t1"

        with mock.patch.object(serving, "trino", side_effect=fake_trino):
            result = serving.verify_gold_in_trino("2024-01-01-0")

        self.assertEqual(result, {"rows": 15, "event_count": 153619, "dates": 1})
        self.assertEqual(len(sql_calls), 1)
        self.assertIn("FROM iceberg.gold.event_volume_daily WHERE event_date = DATE '2024-01-01'", sql_calls[0])
        self.assertNotIn("INSERT", sql_calls[0])
        self.assertNotIn("CREATE TABLE", sql_calls[0])

    def test_verify_gold_in_trino_rejects_invalid_hour_and_empty_table(self):
        with self.assertRaises(ValueError):
            serving.verify_gold_in_trino("2024-01-01-00")

        with mock.patch.object(serving, "trino", return_value="0\t0\t0"):
            with self.assertRaisesRegex(RuntimeError, "make gold"):
                serving.verify_gold_in_trino("2024-01-01-0")

    def test_bootstrap_superset_decodes_marker_and_rejects_missing_marker(self):
        payload = {"database_id": 1, "dataset_id": 1, "chart_id": 1, "chart_rows": 15}
        encoded = base64.b64encode(json.dumps(payload).encode()).decode()
        with mock.patch.object(serving, "run", return_value=f"noise\nSERVING_BOOTSTRAP_JSON={encoded}"):
            self.assertEqual(serving.bootstrap_superset(), payload)

        with mock.patch.object(serving, "run", return_value="no marker here"):
            with self.assertRaises(RuntimeError):
                serving.bootstrap_superset()

    def test_serve_reads_spark_gold_table_and_writes_posix_evidence(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            root = Path(temp_dir)
            (root / "results").mkdir()
            config_path = root / "config" / "local.yml"
            config_path.parent.mkdir()
            config_path.write_text(
                json.dumps({"iceberg": {"file_format": "parquet"}}),
                encoding="utf-8",
            )

            superset_payload = {"database_id": 1, "dataset_id": 1, "chart_id": 1, "chart_rows": 15}
            with (
                mock.patch.object(serving, "ROOT", root),
                mock.patch.object(serving, "verify_gold_in_trino", return_value={"rows": 15, "event_count": 153619, "dates": 1}) as verify_mock,
                mock.patch.object(serving, "bootstrap_superset", return_value=superset_payload),
            ):
                evidence = serving.serve(config_path, "2024-01-01-0")

            verify_mock.assert_called_once_with(hour="2024-01-01-0")
            saved = json.loads((root / "results" / "issue_14_serving.json").read_text(encoding="utf-8"))
            self.assertEqual(saved, evidence)
            self.assertEqual(saved["config"], "config/local.yml")
            self.assertEqual(saved["source_table"], "iceberg.gold.event_volume_daily")
            self.assertNotIn("gold_file", saved)
            self.assertEqual(saved["gold_rows"], 15)
            self.assertEqual(saved["gold_event_count"], 153619)
            self.assertEqual(saved["status"], "complete")

            with (
                mock.patch.object(serving, "ROOT", root),
                mock.patch.object(serving, "verify_gold_in_trino", return_value={"rows": 15, "event_count": 153619, "dates": 1}),
                mock.patch.object(serving, "bootstrap_superset", return_value={"chart_rows": 0}),
            ):
                with self.assertRaises(RuntimeError):
                    serving.serve(config_path, "2024-01-01-0")


if __name__ == "__main__":
    unittest.main()
