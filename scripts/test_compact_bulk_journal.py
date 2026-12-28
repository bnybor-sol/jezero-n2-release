#!/usr/bin/env python3

import fcntl
import json
import subprocess
import tempfile
import unittest
from pathlib import Path


SCRIPT = Path(__file__).with_name("compact-bulk-journal.py")


class CompactBulkJournalTest(unittest.TestCase):
    def fixture(self, directory: Path) -> None:
        (directory / ".lock").touch()
        (directory / "cursor.key").write_bytes(b"x" * 32)
        (directory / "target.json").write_text(
            json.dumps({"target": "fixture", "primary": "p_", "contract": "n2-bulk-v6"})
        )
        (directory / "p_dead.json").write_text("{}")
        (directory / ".bulk-dead.tmp").write_text("temporary")

    def test_dry_run_and_apply_preserve_identity(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            directory = Path(temp)
            self.fixture(directory)
            dry = subprocess.run(
                [str(SCRIPT), str(directory)], text=True, capture_output=True, check=True
            )
            self.assertEqual(2, json.loads(dry.stdout)["files"])
            subprocess.run(
                [str(SCRIPT), str(directory), "--apply"], check=True, capture_output=True
            )
            self.assertEqual({".lock", "cursor.key", "target.json"}, {p.name for p in directory.iterdir()})

    def test_refuses_live_lock(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            directory = Path(temp)
            self.fixture(directory)
            with (directory / ".lock").open("a+b") as lock:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                result = subprocess.run(
                    [str(SCRIPT), str(directory), "--apply"], text=True, capture_output=True
                )
            self.assertNotEqual(0, result.returncode)
            self.assertIn("still holds", result.stderr)


if __name__ == "__main__":
    unittest.main()
