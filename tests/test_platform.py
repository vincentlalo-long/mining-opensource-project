"""Host resource checks used by make doctor must work on Windows and Linux."""

import unittest
import shutil
import os
from types import SimpleNamespace
from unittest.mock import patch

from gh_ecosystem.platform import CheckError, available_memory_bytes, doctor, up


class PlatformTests(unittest.TestCase):
    def test_host_reports_available_physical_memory(self):
        self.assertGreater(available_memory_bytes(), 0)

    def test_clusterip_services_do_not_require_free_host_ports(self):
        with patch("gh_ecosystem.platform.run", return_value=SimpleNamespace(stdout="ok")), \
             patch("gh_ecosystem.platform.port_is_free", return_value=False), \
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

        with patch("gh_ecosystem.platform.ensure_local_config"), \
             patch.dict(os.environ, {"KUBECONFIG": "data/test-kubeconfig.yml"}), \
             patch("gh_ecosystem.platform.doctor", return_value=True), \
             patch("gh_ecosystem.platform.cluster_exists", return_value=True), \
             patch("gh_ecosystem.platform.run", side_effect=command):
            with self.assertRaisesRegex(CheckError, "stop before image build"):
                up(None, "2024-01-01-0")
        self.assertEqual(commands[0][:4], ["k3d", "kubeconfig", "merge", "gh"])
