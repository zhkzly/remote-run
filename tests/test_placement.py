"""Pure-stdlib unit tests for compute-pool requirement normalization and candidate placement."""
from __future__ import annotations

from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from remote_run_local import placement


def _make_fleet():
    return {
        "all_hosts": True,
        "hosts": [
            {
                "host": "box-3060",
                "status": "ready",
                "bound": True,
                "is_default": True,
                "workspace_state": "ready",
                "is_wsl2": False,
                "configured_devices": [0],
                "bound_gpus": [0],
                "resources": {
                    "is_wsl2": False,
                    "cpu_count": 16,
                    "loadavg": [0.2, 0.2, 0.2],
                    "ram_available_gib": 28.0,
                    "swap_used_gib": 0.0,
                    "root_disk_free_gib": 60.0,
                },
                "active_run_details": [],
                "gpus": [
                    {
                        "index": 0,
                        "name": "RTX 3060",
                        "memory_mib": 12288,
                        "memory_free_mib": 11881,
                        "lock_free": True,
                        "locked_by_runs": [],
                    }
                ],
                "idle_gpu_count": 1,
                "gpu_idle": True,
            },
            {
                "host": "wsl-5090",
                "status": "ready",
                "bound": True,
                "is_default": False,
                "workspace_state": "ready",
                "is_wsl2": True,
                "configured_devices": [0],
                "bound_gpus": [0],
                "resources": {
                    "is_wsl2": True,
                    "cpu_count": 8,
                    "loadavg": [0.1, 0.2, 0.3],
                    "ram_available_gib": 14.5,
                    "swap_used_gib": 0.0,
                    "root_disk_free_gib": 140.0,
                },
                "active_run_details": [],
                "gpus": [
                    {
                        "index": 0,
                        "name": "RTX 5090",
                        "memory_mib": 32607,
                        "memory_free_mib": None,
                        "lock_free": True,
                        "locked_by_runs": [],
                    }
                ],
                "idle_gpu_count": 1,
                "gpu_idle": True,
            },
        ],
    }


class PlacementTests(unittest.TestCase):
    def test_normalize_requirements_validation_and_check_paths(self):
        norm = placement.normalize_requirements({
            "min_vram_gib": 8,
            "min_ram_gib": 12.5,
            "min_cpus": 4,
            "min_disk_gib": 20,
            "paths": ["shared:datasets/v1", "workspace:ckpt", "env:DATA_ROOT/fold0", "~/bin", "/opt/data"],
            "cmds": ["python3"],
            "hosts": ["box-3060"],
            "exclude_hosts": ["wsl-5090"],
            "exclude_wsl2": True,
            "allow_unbound": True,
        })
        self.assertEqual(norm["min_vram_gib"], 8.0)
        self.assertEqual(norm["min_cpus"], 4)
        self.assertTrue(norm["exclude_wsl2"])

        with self.assertRaisesRegex(ValueError, "Unknown key"):
            placement.normalize_requirements({"bogus": 1})
        with self.assertRaisesRegex(ValueError, "min_cpus"):
            placement.normalize_requirements({"min_cpus": 0})
        with self.assertRaisesRegex(ValueError, "min_cpus"):
            placement.normalize_requirements({"min_cpus": True})
        with self.assertRaisesRegex(ValueError, "min_vram_gib"):
            placement.normalize_requirements({"min_vram_gib": -1})
        with self.assertRaisesRegex(ValueError, "Invalid path check"):
            placement.normalize_requirements({"paths": ["relative/no_prefix"]})
        with self.assertRaisesRegex(ValueError, "relative"):
            placement.normalize_requirements({"paths": ["shared:../escape"]})

    def test_evaluate_fleet_fit_vs_fast_wsl2_vram_and_busy_gpus(self):
        fleet = _make_fleet()

        # 1. policy="fit" packs onto smaller 12GB GPU when both idle; spills to 5090 if 3060 busy.
        fit_plan = placement.evaluate_fleet(fleet, policy="fit", want_gpu=True)
        self.assertEqual(fit_plan["idle_candidates"], ["box-3060", "wsl-5090"])
        self.assertEqual(fit_plan["recommended_host"], "box-3060")

        fast_plan = placement.evaluate_fleet(fleet, policy="fast", want_gpu=True)
        self.assertEqual(fast_plan["idle_candidates"], ["wsl-5090", "box-3060"])

        pref_plan = placement.evaluate_fleet(fleet, policy="fit", prefer_hosts=["wsl-5090"], want_gpu=True)
        self.assertEqual(pref_plan["idle_candidates"], ["wsl-5090", "box-3060"])

        # 2. 3-valued WSL2 VRAM check: >12GB rejects 3060 cleanly and emits WSL2 warning for 5090.
        vram24 = placement.evaluate_fleet(fleet, require={"min_vram_gib": 24}, want_gpu=True)
        self.assertEqual(vram24["idle_candidates"], ["wsl-5090"])
        self.assertEqual(len(vram24["rejected"]), 1)
        self.assertIn("vram_total_insufficient", vram24["rejected"][0]["reasons"][0])
        self.assertEqual(len(vram24["warnings"]), 1)
        self.assertIn("WSL2", vram24["warnings"][0])

        # 3. Busy GPU with temporarily low free VRAM must classify as BUSY (not permanently rejected!).
        fleet_busy = _make_fleet()
        fleet_busy["hosts"][1]["gpus"][0]["lock_free"] = False
        fleet_busy["hosts"][1]["gpus"][0]["locked_by_runs"] = ["rr-other"]
        fleet_busy["hosts"][1]["gpus"][0]["memory_free_mib"] = 200
        busy_plan = placement.evaluate_fleet(fleet_busy, require={"min_vram_gib": 24}, want_gpu=True)
        self.assertEqual(busy_plan["idle_candidates"], [])
        self.assertEqual(len(busy_plan["busy_candidates"]), 1)
        self.assertEqual(busy_plan["busy_candidates"][0]["host"], "wsl-5090")
        self.assertEqual(busy_plan["busy_candidates"][0]["blocked_by_runs"], ["rr-other"])

        # 4. External low free VRAM on an UNLOCKED GPU still rejects cleanly.
        fleet_ext = _make_fleet()
        fleet_ext["hosts"][0]["gpus"][0]["memory_free_mib"] = 2000
        ext_plan = placement.evaluate_fleet(fleet_ext, require={"min_vram_gib": 8}, want_gpu=True)
        self.assertEqual(ext_plan["idle_candidates"], ["wsl-5090"])
        self.assertIn("vram_free_insufficient", ext_plan["rejected"][0]["reasons"][0])

        # 5. RAM, CPU, WSL2, unbound, and workspace active guards.
        ram_plan = placement.evaluate_fleet(fleet, require={"min_ram_gib": 20}, want_gpu=True)
        self.assertEqual(ram_plan["idle_candidates"], ["box-3060"])
        wsl_excl = placement.evaluate_fleet(fleet, require={"exclude_wsl2": True}, want_gpu=True)
        self.assertEqual(wsl_excl["idle_candidates"], ["box-3060"])

        fleet_ub = _make_fleet()
        fleet_ub["hosts"][1]["bound"] = False
        self.assertEqual(placement.evaluate_fleet(fleet_ub, want_gpu=True)["idle_candidates"], ["box-3060"])
        self.assertEqual(
            placement.evaluate_fleet(fleet_ub, require={"allow_unbound": True}, want_gpu=True)["idle_candidates"],
            ["box-3060", "wsl-5090"],
        )

        # If no hosts are bound at all, require_bound is disabled automatically.
        fleet_none_bound = _make_fleet()
        for h in fleet_none_bound["hosts"]:
            h["bound"] = False
        self.assertEqual(
            placement.evaluate_fleet(fleet_none_bound, want_gpu=True)["idle_candidates"],
            ["box-3060", "wsl-5090"],
        )

        # Sync collision: active run on same project + workspace moves host to busy_candidates.
        fleet_ws = _make_fleet()
        fleet_ws["hosts"][0]["active_run_details"] = [
            {"run_id": "rr-cpu-same", "status": "running", "same_project": True}
        ]
        ws_plan = placement.evaluate_fleet(fleet_ws, want_gpu=False, checking_sync=True, workspace_id="default")
        self.assertEqual(ws_plan["idle_candidates"], ["wsl-5090"])
        self.assertEqual(ws_plan["busy_candidates"][0]["host"], "box-3060")
        self.assertEqual(ws_plan["busy_candidates"][0]["reason"], "workspace_active")

        # CPU preference favors pure CPU host over GPU host.
        fleet_cpu = _make_fleet()
        fleet_cpu["hosts"].append({
            "host": "cpu-builder",
            "status": "ready",
            "bound": True,
            "is_default": False,
            "workspace_state": "ready",
            "is_wsl2": False,
            "configured_devices": [],
            "resources": {"is_wsl2": False, "cpu_count": 32, "loadavg": [0.1], "ram_available_gib": 60.0, "swap_used_gib": 0.0, "root_disk_free_gib": 100.0},
            "active_run_details": [],
            "gpus": [],
        })
        cpu_plan = placement.evaluate_fleet(fleet_cpu, want_gpu=False, policy="fit")
        self.assertEqual(cpu_plan["idle_candidates"][0], "cpu-builder")


if __name__ == "__main__":
    unittest.main()
