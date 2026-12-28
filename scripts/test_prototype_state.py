#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
# Copyright (c) 2026 Robyn Kirkman
import json
from pathlib import Path
import tempfile
import unittest

from prototype_state import preserve_generation, reset_state


class PrototypeStateTest(unittest.TestCase):
    def test_explicit_reset_discards_all_namespaces_and_journals(self):
        with tempfile.TemporaryDirectory() as temporary:
            installation = Path(temporary) / "installation"
            installation.mkdir()
            root = installation / "data"
            for name in ("berkeleydb", "sol_n2_bulk-v4", "puppis_a_bulk-v4", "management"):
                (root / name).mkdir(parents=True)
                (root / name / "discarded").write_text("previous build")
            outside = installation / "unrelated"
            outside.write_text("keep")
            (root / "external-link").symlink_to(outside)
            first = reset_state(root, root, "build-one")
            self.assertEqual({".prototype-build.json"}, {p.name for p in root.iterdir()})
            self.assertEqual("keep", outside.read_text())
            (root / "new-build-fixture").write_text("discard this too")
            second = reset_state(root, root, "build-two")
            self.assertNotEqual(first["reset_id"], second["reset_id"])
            self.assertEqual("build-two", json.loads((root / ".prototype-build.json").read_text())["build"])
            self.assertEqual({".prototype-build.json"}, {p.name for p in root.iterdir()})
            self.assertFalse(second["old_data_preserved"])

    def test_upgrade_and_rollback_hold_the_existing_generation_and_state(self):
        with tempfile.TemporaryDirectory() as temporary:
            installation = Path(temporary) / "installation"
            installation.mkdir()
            root = installation / "data"
            first = preserve_generation(root, root, "absent", "build-one")
            for name in ("berkeleydb", "bulk", "management"):
                (root / name).mkdir()
                (root / name / "sentinel").write_text(name)
            upgraded = preserve_generation(root, root, "build-one", "build-two")
            with self.assertRaises(ValueError):
                preserve_generation(root, root, "build-one", "unexpected")
            rollback = preserve_generation(root, root, "build-two", "build-one")
            self.assertEqual(first["reset_id"], upgraded["reset_id"])
            self.assertEqual(first, rollback)
            self.assertEqual({"berkeleydb", "bulk", "management"},
                             {path.read_text() for path in root.glob("*/sentinel")})

    def test_wrong_or_indirect_target_rejects_before_effects(self):
        with tempfile.TemporaryDirectory() as temporary:
            installation = Path(temporary) / "installation"
            installation.mkdir()
            root = installation / "data"
            root.mkdir()
            (root / "sentinel").write_text("keep")
            with self.assertRaises(ValueError):
                reset_state(root, installation / "different", "build")
            self.assertTrue((root / "sentinel").exists())
            indirect = installation / "link" / "data"
            (installation / "link").symlink_to(installation, target_is_directory=True)
            with self.assertRaises(ValueError):
                reset_state(indirect, indirect, "build")
            self.assertTrue((root / "sentinel").exists())
            with self.assertRaises(ValueError):
                reset_state(Path("/data"), Path("/data"), "build")


if __name__ == "__main__":
    unittest.main()
