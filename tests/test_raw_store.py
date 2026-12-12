import gzip
import hashlib
import json
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from gh_ecosystem import ingest, pipeline, raw_store


class RawStoreTests(unittest.TestCase):
    def setUp(self):
        guard=patch.dict("os.environ",{k:"fixture" for k in ("AWS_ACCESS_KEY_ID","AWS_SECRET_ACCESS_KEY","AWS_SESSION_TOKEN")},clear=True)
        guard.start();self.addCleanup(guard.stop)
        import os
        os.environ["GH_INGEST_EXPIRES_AT"]="2099-01-01T00:00:00Z"
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name)
        self.hour = "2024-01-01-23"
        self.archive = self.path / (self.hour + ".json.gz")
        self.archive.write_bytes(gzip.compress(b'{"fixture":true}\n'))
        self.sha = hashlib.sha256(self.archive.read_bytes()).hexdigest()
        self.config = {
            "source": {"base_url": "https://source.example"},
            "storage": {"backend": "aws_s3", "raw_input": "pre_staged",
                        "spark_raw_dir": "s3a://raw-fixture/warehouse/raw", "s3_region": "ap-southeast-1"},
            "inspection": {"manifest_path": str(self.path / "raw.csv"), "timeout_seconds": 10, "chunk_bytes": 64},
        }
        self.row = dict.fromkeys(ingest.MANIFEST_COLUMNS, "")
        self.row.update(hour=self.hour, source_url=f'https://source.example/{self.hour}.json.gz',
                        sha256=self.sha, compressed_bytes=str(self.archive.stat().st_size), status="ok",
                        ingested_at="2024-01-02T00:00:00Z", local_path=str(self.archive))

    def head(self, sha=None):
        return SimpleNamespace(returncode=0, stderr="", stdout=json.dumps(
            {"ContentLength": self.archive.stat().st_size, "Metadata": {"sha256": sha or self.sha}}))

    def error(self, code):
        return SimpleNamespace(returncode=1, stdout="", stderr=f"An error occurred ({code}) when calling HeadObject")

    def test_pre_staged_cross_midnight_uses_only_head(self):
        hours = [self.hour, "2024-01-02-0"]
        rows = [self.row, {**self.row, "hour": hours[1], "source_url": "https://source.example/2024-01-02-0.json.gz"}]
        ingest.write_csv(self.config["inspection"]["manifest_path"], ingest.MANIFEST_COLUMNS, rows)
        with patch.object(raw_store.subprocess, "run", return_value=self.head()) as command:
            self.assertEqual(raw_store.load_staged_rows(self.config, hours), rows)
        self.assertEqual(len(command.call_args_list), 2)
        for c in command.call_args_list:
            self.assertIn("head-object", c.args[0])
            self.assertNotIn("put-object", c.args[0])

    def test_missing_manifest_hour_blocks_even_the_first_head(self):
        ingest.write_csv(self.config["inspection"]["manifest_path"], ingest.MANIFEST_COLUMNS, [self.row])
        with patch.object(raw_store.subprocess, "run") as command:
            with self.assertRaisesRegex(ValueError, "2024-01-02-0"):
                raw_store.load_staged_rows(self.config, [self.hour, "2024-01-02-0"])
        command.assert_not_called()

    def test_forbidden_and_conflicting_objects_never_upload(self):
        for response, error in [(self.error("403"), RuntimeError), (self.head("0" * 64), ValueError)]:
            with self.subTest(error=error), patch.object(raw_store.subprocess, "run", return_value=response) as command:
                with self.assertRaises(error):
                    pipeline.stage_raw(self.config, [self.row])
                self.assertEqual(command.call_count, 1)

    def test_conditional_put_then_replay_skips_upload(self):
        with patch.object(raw_store.subprocess, "run", side_effect=[self.error("404"), self.head(), self.head(), self.head()]) as command:
            pipeline.stage_raw(self.config, [self.row])
            pipeline.stage_raw(self.config, [self.row])
        self.assertEqual(len(command.call_args_list), 4)
        put = command.call_args_list[1].args[0]
        self.assertIn("put-object", put)
        self.assertEqual(put[put.index("--if-none-match") + 1], "*")
        self.assertIn("--checksum-sha256", put)
        self.assertIn(f"sha256={self.sha}", put)

    def test_competing_immutable_put_checks_final_bytes(self):
        with patch.object(raw_store.subprocess, "run", side_effect=[self.error("404"), self.error("412"), self.head("0" * 64)]):
            with self.assertRaisesRegex(ValueError, "checksum"):
                pipeline.stage_raw(self.config, [self.row])

    def test_pipeline_pre_staged_does_not_download_and_missing_object_never_submits(self):
        self.config["inspection"]["experiments_path"] = str(self.path / "experiments.csv")
        self.config["spark"] = {"master": "spark://fixture:7077"}
        ingest.write_csv(self.config["inspection"]["manifest_path"], ingest.MANIFEST_COLUMNS, [self.row])
        config_path = self.path / "fixture.yml"
        config_path.write_text(json.dumps(self.config), encoding="utf-8")
        args = ["--from", self.hour, "--to", self.hour, "--config", str(config_path)]
        with patch.object(raw_store.subprocess, "run", return_value=self.head()), \
                patch.object(pipeline, "ingest_range") as ingest_raw, \
                patch.object(pipeline, "stage_raw") as stage, \
                patch.object(pipeline, "build_range") as build, patch.object(pipeline, "record_run"):
            pipeline.main(args)
        ingest_raw.assert_not_called()
        stage.assert_not_called()
        self.assertEqual(build.call_args.args[2], [self.row])
        with patch.object(raw_store.subprocess, "run", return_value=self.error("404")), \
                patch.object(pipeline, "build_range") as build:
            with self.assertRaises(SystemExit):
                pipeline.main(args)
        build.assert_not_called()

    def test_existing_conflict_late_in_range_prevents_any_put(self):
        later = {**self.row, "hour": "2024-01-02-0",
                 "source_url": "https://source.example/2024-01-02-0.json.gz"}
        with patch.object(raw_store.subprocess, "run", side_effect=[self.error("404"), self.head("0" * 64)]) as command:
            with self.assertRaisesRegex(ValueError, "checksum"):
                pipeline.stage_raw(self.config, [self.row, later])
        self.assertTrue(all("head-object" in entry.args[0] for entry in command.call_args_list))

    def test_transient_conditional_conflict_retries_with_same_precondition(self):
        responses = [self.error("404"), self.error("409"), self.error("404"), self.head(), self.head()]
        with patch.object(raw_store.subprocess, "run", side_effect=responses) as command:
            pipeline.stage_raw(self.config, [self.row])
        puts = [call.args[0] for call in command.call_args_list if "put-object" in call.args[0]]
        self.assertEqual(len(puts), 2)
        self.assertEqual(puts[0], puts[1])

    def test_synthetic_day_exact_scope_and_preflight_missing_final_hour(self):
        hours = [f"2024-01-01-{hour}" for hour in range(24)]
        rows = [{**self.row, "hour": hour, "source_url": f"https://source.example/{hour}.json.gz"}
                for hour in hours]
        path = self.config["inspection"]["manifest_path"]
        ingest.write_csv(path, ingest.MANIFEST_COLUMNS, rows)
        with patch.object(raw_store.subprocess, "run", return_value=self.head()) as command:
            self.assertEqual(raw_store.load_staged_rows(self.config, hours), rows)
        self.assertEqual(command.call_count, 24)
        ingest.write_csv(path, ingest.MANIFEST_COLUMNS, rows[:-1])
        with patch.object(raw_store.subprocess, "run") as command:
            with self.assertRaisesRegex(ValueError, "2024-01-01-23"):
                raw_store.load_staged_rows(self.config, hours)
        command.assert_not_called()

    def test_matching_hash_on_invalid_gzip_stops_before_put(self):
        bad = b"not a gzip archive"
        self.archive.write_bytes(bad)
        row = {**self.row, "sha256": hashlib.sha256(bad).hexdigest(), "compressed_bytes": str(len(bad))}
        with patch.object(raw_store.subprocess, "run", return_value=self.error("404")) as command:
            with self.assertRaisesRegex(ValueError, "invalid gzip"):
                pipeline.stage_raw(self.config, [row])
        self.assertEqual(command.call_count, 1)

    def test_mocked_object_round_trip_preserves_uploaded_gzip_and_hash(self):
        objects = {}

        def command(args, **_kwargs):
            key = args[args.index("--key") + 1]
            if args[2] == "put-object":
                self.assertNotIn(key, objects)
                self.assertEqual(args[args.index("--if-none-match") + 1], "*")
                data = Path(args[args.index("--body") + 1]).read_bytes()
                checksum = args[args.index("--metadata") + 1].removeprefix("sha256=")
                self.assertEqual(hashlib.sha256(data).hexdigest(), checksum)
                objects[key] = (data, checksum)
                return SimpleNamespace(returncode=0, stderr="", stdout="{}")
            if key not in objects:
                return self.error("404")
            data, checksum = objects[key]
            return SimpleNamespace(returncode=0, stderr="", stdout=json.dumps(
                {"ContentLength": len(data), "Metadata": {"sha256": checksum}}))

        ingest.write_csv(self.config["inspection"]["manifest_path"], ingest.MANIFEST_COLUMNS, [self.row])
        with patch.object(raw_store.subprocess, "run", side_effect=command):
            pipeline.stage_raw(self.config, [self.row])
            pipeline.stage_raw(self.config, [self.row])
            self.assertEqual(raw_store.load_staged_rows(self.config, [self.hour]), [self.row])
        self.assertEqual(len(objects), 1)
        self.assertEqual(gzip.decompress(next(iter(objects.values()))[0]), b'{"fixture":true}\n')
