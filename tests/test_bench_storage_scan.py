"""Network-free unit tests for EXP-001 storage, scan, and analytical query benchmark."""

import gzip
import json
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from gh_ecosystem.bench_storage_scan import (
    build_analytical_query,
    compute_comparison_metrics,
    measure_raw_storage,
    resolve_scope_sources,
)
from gh_ecosystem.experiments import EXPERIMENTS, Measurement, build_rows, run_experiment
from gh_ecosystem.ingest import MANIFEST_COLUMNS, write_csv


def _write_gzip_json(path, records):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with gzip.open(path, "wt", encoding="utf-8", newline="\n") as stream:
        for record in records:
            stream.write(json.dumps(record) + "\n")
    return path


def _manifest_row(hour, local_path, *, compressed_bytes="100"):
    return {
        "hour": hour,
        "source_url": f"https://data.gharchive.org/{hour}.json.gz",
        "local_path": str(local_path),
        "sha256": "abc",
        "compressed_bytes": str(compressed_bytes),
        "downloaded_at": "2026-12-01T00:00:00Z",
        "status": "ok",
        "ingested_at": "2026-12-01T00:00:00Z",
        "error": "",
    }


class BenchStorageScanTests(unittest.TestCase):
    def test_exp_001_is_registered(self):
        self.assertIn("EXP-001", EXPERIMENTS)
        self.assertEqual(EXPERIMENTS["EXP-001"].experiment_id, "EXP-001")

    def test_resolve_scope_sources_filters_hour_range(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            manifest = root / "manifest.csv"
            write_csv(
                manifest,
                MANIFEST_COLUMNS,
                [
                    _manifest_row("2024-01-01-0", root / "2024-01-01-0.json.gz"),
                    _manifest_row("2024-01-01-1", root / "2024-01-01-1.json.gz"),
                    _manifest_row("2024-01-01-2", root / "2024-01-01-2.json.gz"),
                ],
            )
            config = {
                "source": {"base_url": "https://data.gharchive.org"},
                "storage": {"spark_raw_dir": str(root)},
                "inspection": {"manifest_path": str(manifest)},
            }
            scoped = resolve_scope_sources(config, from_hour="2024-01-01-0", to_hour="2024-01-01-1")
            self.assertEqual([s["hour"] for s in scoped], ["2024-01-01-0", "2024-01-01-1"])

            with self.assertRaises(ValueError):
                resolve_scope_sources(config, from_hour="2024-01-01-2", to_hour="2024-01-01-0")
            with self.assertRaises(ValueError):
                resolve_scope_sources(config, from_hour="2024-01-02-0", to_hour="2024-01-02-1")

    def test_measure_raw_storage_streams_compressed_and_uncompressed_bytes(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            rec0 = {"id": "1", "type": "PushEvent"}
            rec1 = {"id": "2", "type": "WatchEvent"}
            gz0 = _write_gzip_json(root / "2024-01-01-0.json.gz", [rec0])
            gz1 = _write_gzip_json(root / "2024-01-01-1.json.gz", [rec1])
            sources = [
                {"hour": "2024-01-01-0", "path": str(gz0)},
                {"hour": "2024-01-01-1", "path": str(gz1)},
            ]
            totals = measure_raw_storage(sources)
            expected_raw = sum(
                len((json.dumps(r) + "\n").encode("utf-8")) for r in (rec0, rec1)
            )
            self.assertEqual(totals["archive_count"], 2)
            self.assertEqual(totals["compressed_bytes"], gz0.stat().st_size + gz1.stat().st_size)
            self.assertEqual(totals["uncompressed_bytes"], expected_raw)

    def test_build_analytical_query_contains_filter_groupby_and_limit(self):
        sql = build_analytical_query("exp001_raw_events", event_type="PushEvent", limit=15)
        self.assertIn("FROM exp001_raw_events", sql)
        self.assertIn("WHERE event_type = 'PushEvent'", sql)
        self.assertIn("GROUP BY repo_id", sql)
        self.assertIn("COUNT(DISTINCT actor_id)", sql)
        self.assertIn("LIMIT 15", sql)

    def test_compute_comparison_metrics_builds_valid_experiment_rows(self):
        measurements = tuple(
            Measurement(m["metric"], m["value"], m["unit"], m.get("source_file"))
            for m in compute_comparison_metrics(
                raw_storage={"compressed_bytes": 100_000_000, "uncompressed_bytes": 500_000_000, "archive_count": 2},
                iceberg_storage={"storage_bytes": 40_000_000, "file_count": 4, "record_count": 200_000},
                raw_event_count=200_000,
                iceberg_event_count=200_000,
                raw_full_scan_seconds=10.0,
                iceberg_full_scan_seconds=2.0,
                raw_projected_scan_seconds=8.0,
                iceberg_projected_scan_seconds=0.5,
                raw_query_cold_seconds=12.0,
                raw_query_warm_seconds=10.0,
                iceberg_query_cold_seconds=2.5,
                iceberg_query_warm_seconds=1.25,
                result_parity=True,
                raw_physical_bytes=100_000_000,
                iceberg_physical_bytes=10_000_000,
            )
        )
        rows = build_rows(
            "EXP-001",
            run_id="run-1",
            recorded_at="2026-12-07T00:00:00Z",
            config_label="config/local.yml",
            source_file="https://data.gharchive.org/2024-01-01-0.json.gz",
            measurements=measurements,
        )
        by_metric = {row["metric"]: row["value"] for row in rows}
        self.assertEqual(by_metric["storage.compression_ratio_vs_gz"], 2.5)
        self.assertEqual(by_metric["storage.compression_ratio_vs_raw"], 12.5)
        self.assertEqual(by_metric["query.speedup_warm"], 8.0)
        self.assertEqual(by_metric["query.result_parity"], 1)
        self.assertEqual(by_metric["scan.reduction_ratio"], 10.0)

    def test_run_experiment_exp_001_dispatches_and_appends_csv(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            csv_path = root / "results" / "experiments.csv"
            cfg_path = root / "config.json"
            cfg_path.write_text(
                json.dumps({"inspection": {"experiments_path": str(csv_path)}}),
                encoding="utf-8",
            )
            fake_result = {
                "source_file": "https://data.gharchive.org/2024-01-01-0.json.gz",
                "measurements": list(
                    compute_comparison_metrics(
                        raw_storage={"compressed_bytes": 1000, "uncompressed_bytes": 4000, "archive_count": 1},
                        iceberg_storage={"storage_bytes": 500, "file_count": 1, "record_count": 100},
                        raw_event_count=100,
                        iceberg_event_count=100,
                        raw_full_scan_seconds=1.0,
                        iceberg_full_scan_seconds=0.2,
                        raw_projected_scan_seconds=0.8,
                        iceberg_projected_scan_seconds=0.1,
                        raw_query_cold_seconds=1.5,
                        raw_query_warm_seconds=1.0,
                        iceberg_query_cold_seconds=0.4,
                        iceberg_query_warm_seconds=0.25,
                        result_parity=True,
                    )
                ),
                "summary": "fake EXP-001",
            }
            with mock.patch("gh_ecosystem.bench_storage_scan.run_storage_scan_benchmark", return_value=fake_result):
                outcome = run_experiment("EXP-001", cfg_path)
            self.assertEqual(outcome["experiment_id"], "EXP-001")
            self.assertEqual(outcome["rows_written"], 24)
            self.assertTrue(csv_path.is_file())


if __name__ == "__main__":
    unittest.main()
