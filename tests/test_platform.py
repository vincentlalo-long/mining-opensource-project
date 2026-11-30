"""Host resource checks used by make doctor must work on Windows and Linux."""

import unittest
import shutil
import os
import io
import json
import tempfile
from contextlib import redirect_stdout
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from gh_ecosystem.platform import CheckError, available_memory_bytes, doctor, up
from gh_ecosystem import platform


class PlatformTests(unittest.TestCase):
    def test_main_up_creates_local_config_before_reading_kubeconfig(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "config").mkdir()
            config = root / "config/local.yml"
            (root / "config/contract-local.example.yml").write_text(
                json.dumps({"spark": {"kubeconfig_path": "data/kubeconfig.yml"}}), encoding="utf-8")
            commands = []

            def command(args, **kwargs):
                commands.append(args)
                self.assertTrue(config.exists())
                self.assertEqual(os.environ["KUBECONFIG"], str(root / "data/kubeconfig.yml"))
                raise CheckError("stop after config initialization")

            with patch.object(platform, "ROOT", root), patch.dict(os.environ), \
                 patch.object(platform, "doctor", return_value=True), \
                 patch.object(platform, "cluster_exists", return_value=True), \
                 patch.object(platform, "run", side_effect=command):
                self.assertEqual(platform.main(["--config", str(config), "up"]), 1)
            self.assertEqual(commands[0][:3], ["k3d", "kubeconfig", "merge"])

    def test_doctor_reports_missing_file_or_kubeconfig_key_without_crashing(self):
        with tempfile.TemporaryDirectory() as directory:
            config = Path(directory) / "local.yml"
            for contents in (None, {"spark": {}}):
                with self.subTest(contents=contents):
                    if contents is not None:
                        config.write_text(json.dumps(contents), encoding="utf-8")
                    output = io.StringIO()
                    with patch.object(platform, "run", return_value=SimpleNamespace(stdout="ok")), \
                         patch.object(platform, "available_memory_bytes", return_value=8 * 1024**3), \
                         patch.object(platform.shutil, "disk_usage", return_value=SimpleNamespace(free=100 * 1024**3)), \
                         patch.object(platform, "config_parity"), redirect_stdout(output):
                        self.assertEqual(platform.main(["--config", str(config), "doctor"]), 1)
                    self.assertIn("FAIL config parity", output.getvalue())

    def test_host_reports_available_physical_memory(self):
        self.assertGreater(available_memory_bytes(), 0)

    def test_clusterip_services_do_not_require_free_host_ports(self):
        with patch("gh_ecosystem.platform.run", return_value=SimpleNamespace(stdout="ok")), \
             patch("gh_ecosystem.platform.available_memory_bytes", return_value=8 * 1024**3), \
             patch("gh_ecosystem.platform.shutil.disk_usage", return_value=shutil._ntuple_diskusage(100 * 1024**3, 0, 100 * 1024**3)), \
             patch("gh_ecosystem.platform.config_parity"):
            self.assertTrue(doctor(None))

    def test_up_selects_the_k3d_context_before_applying_resources(self):
        commands = []

        def command(args, **kwargs):
            commands.append(args)
            if args[0] == "docker":
                raise CheckError("stop before image build")
            return SimpleNamespace(returncode=0, stdout="")

        config = Path(__file__).resolve().parents[1] / "config/contract-local.example.yml"
        with patch("gh_ecosystem.platform.ensure_local_config"), \
             patch.dict(os.environ, {"KUBECONFIG": "data/test-kubeconfig.yml"}), \
             patch("gh_ecosystem.platform.doctor", return_value=True), \
             patch("gh_ecosystem.platform.cluster_exists", return_value=True), \
             patch("gh_ecosystem.platform.run", side_effect=command):
            with self.assertRaisesRegex(CheckError, "stop before image build"):
                up(config, "2024-01-01-0")
        self.assertEqual(commands[0][:4], ["k3d", "kubeconfig", "merge", "gh"])
