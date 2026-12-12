import json
import hashlib
import copy
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch
from gh_ecosystem import aws_hardening as hard

class HardeningTests(unittest.TestCase):
    def test_raw_cache_copy_preserves_origin_and_resumes_after_verification(self):
        from gh_ecosystem.ingest import MANIFEST_COLUMNS, read_manifest, write_csv

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            original, scratch = root / "old", root / "scratch"
            original.mkdir()
            scratch.mkdir()
            updated = scratch / "raw"
            hour = "2024-01-01-0"
            archive = original / f"{hour}.json.gz"
            content = b"verified archive"
            archive.write_bytes(content)
            old_manifest = original / "aws_manifest.csv"
            new_manifest = updated / old_manifest.name
            write_csv(old_manifest, MANIFEST_COLUMNS, [{"hour": hour, "status": "ok", "local_path": str(archive),
                      "sha256": hashlib.sha256(content).hexdigest(), "compressed_bytes": len(content)}])
            source = {
                "storage": {"backend": "aws_s3", "raw_dir": str(original), "spark_raw_dir": "s3a://bucket/raw"},
                "inspection": {"manifest_path": str(old_manifest), "chunk_bytes": 1024},
                "deployment": {"warehouse_scope": "main", "mounts": {"scratch": str(scratch)}},
                "bootstrap": {"filesystem_uuids": {"scratch": "pinned"}},
                "capacity": {"raw_budget_bytes": 1024},
            }
            destination = copy.deepcopy(source)
            destination["storage"]["raw_dir"] = str(updated)
            destination["inspection"]["manifest_path"] = str(new_manifest)
            with patch("gh_ecosystem.aws_bootstrap.require_ec2"), patch.object(hard.os, "geteuid", return_value=0, create=True), \
                    patch.object(hard.subprocess, "run", return_value=Mock(stdout="pinned\n")):
                self.assertEqual(hard.migrate_raw_cache(source, destination), 1)
                self.assertEqual(hard.migrate_raw_cache(source, destination), 0)
            self.assertEqual(archive.read_bytes(), content)
            self.assertEqual((updated / archive.name).read_bytes(), content)
            self.assertEqual(read_manifest(new_manifest)[hour]["local_path"], str(updated / archive.name))
            self.assertEqual(read_manifest(old_manifest)[hour]["local_path"], str(archive))

    def test_optional_budget_and_approved_region(self):
        from test_aws_platform import AwsPlatformTests
        from gh_ecosystem import aws_platform
        c=AwsPlatformTests().settings()
        c['infra']['budget_email']=None
        self.assertIsNone(aws_platform.settings_from(c)['budget_email'])
        c['infra']['region']='ap-southeast-1'
        with self.assertRaises(ValueError):aws_platform.settings_from(c)

    def test_expired_session_never_executes_a_batch(self):
        with tempfile.TemporaryDirectory() as d:
            c={'deployment':{'mode':'aws'},'backfill':{'batch_hours':1,'checkpoint_path':str(Path(d)/'state.json')}}
            with patch('gh_ecosystem.pipeline.prepare_raw') as prepare, self.assertRaisesRegex(ValueError, 'expired'):
                hard.backfill_range(c, Path('cfg'), ['2024-01-01-0'], check_ttl=Mock(side_effect=ValueError('expired')))
            prepare.assert_not_called()
    def test_local_digest_does_not_pull_and_all_nodes_are_verified(self):
        image='fixture/image@sha256:'+'a'*64
        calls=[]
        def run(cmd,**kw):
            calls.append(cmd)
            if cmd[:3]==['docker','image','inspect']:return json.dumps([{'RepoDigests':[image]}])
            if cmd[:3]==['k3d','node','list']:return '[{"name":"k3d-gh-aws-agent-0","role":"agent"},{"name":"lb","role":"loadbalancer"}]'
            return json.dumps({'status':{'repoDigests':[image]}})
        hard.import_image(image,'gh-aws',run)
        self.assertFalse(any(c[:2]==['docker','pull'] for c in calls))
        self.assertFalse(any(c[:3]==['k3d','image','import'] for c in calls))
        self.assertTrue(any('k3d-gh-aws-agent-0' in c and 'crictl' in c for c in calls))
    def test_wrong_local_digest_is_rejected(self):
        with self.assertRaises(ValueError):
            hard.import_image('x@sha256:'+'a'*64,'gh-aws',lambda *a,**k:'[{"RepoDigests":[]}]')
    def test_backfill_resumes_bronze_and_curated_without_rebuilding_completed_stages(self):
        from gh_ecosystem.ingest import MANIFEST_COLUMNS, write_csv

        with tempfile.TemporaryDirectory() as directory:
            checkpoint = Path(directory) / "state.json"
            manifest = Path(directory) / "manifest.csv"
            config = {
                "deployment": {"mode": "aws"},
                "inspection": {"manifest_path": str(manifest)},
                "source": {"base_url": "https://example.test"},
                "backfill": {"batch_hours": 24, "checkpoint_path": str(checkpoint)},
            }
            hours = ["2024-01-01-23", "2024-01-02-0"]
            rows = {
                hour: {"hour": hour, "status": "ok", "source_url": f"https://example.test/{hour}.json.gz",
                       "compressed_bytes": "10", "sha256": "a" * 64, "ingested_at": "now"}
                for hour in hours
            }
            write_csv(manifest, MANIFEST_COLUMNS, rows.values())
            first = {"table": "catalog.bronze.events", "total_events": 3, "trino_count": 3}
            second = {"table": first["table"], "total_events": 6, "trino_count": 9}
            with patch("gh_ecosystem.pipeline.prepare_raw", side_effect=lambda _, batch: [rows[h] for h in batch]) as raw, \
                    patch("gh_ecosystem.pipeline.build_bronze_range", side_effect=[first, RuntimeError("Bronze failed"), second]), \
                    patch("gh_ecosystem.pipeline.run_stage", side_effect=[{}, RuntimeError("Gold failed"), {}]) as stage, \
                    patch("gh_ecosystem.pipeline.record_run") as record:
                def backfill():
                    hard.backfill_range(config, Path("cfg"), hours, check_ttl=Mock())

                with self.assertRaisesRegex(RuntimeError, "Bronze failed"):
                    backfill()
                self.assertEqual(json.loads(checkpoint.read_text())["bronze"], [first])
                stage.assert_not_called()

                with self.assertRaisesRegex(RuntimeError, "Gold failed"):
                    backfill()
                self.assertEqual(set(json.loads(checkpoint.read_text())["curated"]), {"silver"})
                record.assert_not_called()

                backfill()
                backfill()
                self.assertEqual([call.args[1] for call in raw.call_args_list], [[hours[0]], [hours[1]], [hours[1]]])
                self.assertEqual([call.args[2] for call in stage.call_args_list], ["silver", "gold", "gold"])
                self.assertEqual(record.call_args.args[3]["bronze"]["total_events"], 9)
                record.assert_called_once()
                self.assertTrue(json.loads(checkpoint.read_text())["complete"])
