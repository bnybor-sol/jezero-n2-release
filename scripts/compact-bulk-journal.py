#!/usr/bin/env python3
"""Retire legacy terminal/cursor JSON after the N2 service is quiesced.

Current releases recover unfinished writes from the journal and replay compacted terminal
writes from graph lifecycle records. This one-time compactor removes the historical
unbounded JSON archive while preserving the immutable target manifest and cursor key.
"""

from __future__ import annotations

import argparse
import fcntl
import json
import os
from pathlib import Path


KEEP = {".lock", "cursor.key", "target.json"}


def candidates(directory: Path) -> list[Path]:
    return [
        path
        for path in directory.iterdir()
        if path.is_file()
        and path.name not in KEEP
        and (path.suffix == ".json" or path.name.startswith(".bulk-"))
    ]


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("directory", type=Path)
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args()

    directory = args.directory.resolve()
    manifest = directory / "target.json"
    cursor_key = directory / "cursor.key"
    lock_path = directory / ".lock"
    if not manifest.is_file() or not cursor_key.is_file() or not lock_path.exists():
        raise SystemExit("refusing: journal target.json, cursor.key, or .lock is missing")
    target = json.loads(manifest.read_text(encoding="utf-8"))
    if not {"target", "primary", "contract"}.issubset(target):
        raise SystemExit("refusing: target.json is not a current journal manifest")

    with lock_path.open("a+b") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise SystemExit("refusing: the N2 service still holds the journal lock")

        victims = candidates(directory)
        total = sum(path.stat().st_size for path in victims)
        print(
            json.dumps(
                {
                    "directory": str(directory),
                    "target": target,
                    "files": len(victims),
                    "bytes": total,
                    "apply": args.apply,
                },
                sort_keys=True,
            )
        )
        if not args.apply:
            return 0

        for path in victims:
            path.unlink()
        descriptor = os.open(directory, os.O_RDONLY)
        try:
            os.fsync(descriptor)
        finally:
            os.close(descriptor)
        print(json.dumps({"removed_files": len(victims), "removed_bytes": total}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
