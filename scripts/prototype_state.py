#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
# Copyright (c) 2026 Robyn Kirkman
"""Installation generation metadata and the explicitly invoked N2 reset."""
from __future__ import annotations

import argparse
import fcntl
import json
import os
from pathlib import Path
import re
import shutil
import tempfile
import uuid


def sync_directory(path: Path) -> None:
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def publish_json(path: Path, value: dict) -> None:
    fd, name = tempfile.mkstemp(dir=path.parent, prefix=f".{path.name}.")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            json.dump(value, stream, sort_keys=True, separators=(",", ":"))
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(name, path)
        sync_directory(path.parent)
    finally:
        Path(name).unlink(missing_ok=True)


def checked_root(state_root: Path, expected_root: Path) -> Path:
    root = Path(os.path.abspath(state_root))
    expected = Path(os.path.abspath(expected_root))
    if root != expected or root.name != "data" or len(root.parts) < 5:
        raise ValueError("Reset must name the exact configured prototype data root")
    if root.resolve() != root or not root.parent.is_dir():
        raise ValueError("Prototype reset root must be a direct installation directory")
    for line in Path("/proc/self/mountinfo").read_text().splitlines():
        mount = re.sub(r"\\([0-7]{3})", lambda m: chr(int(m[1], 8)), line.split()[4])
        if Path(mount).is_relative_to(root):
            raise ValueError("Prototype reset root contains a mount")
    return root


def preserve_generation(state_root: Path, expected_root: Path, previous: str, build: str) -> dict:
    """Change only the active build marker, preserving the database generation."""
    root = checked_root(state_root, expected_root)
    marker = root / ".prototype-build.json"
    if previous == "absent":
        root.mkdir(mode=0o700, exist_ok=True)
        if marker.exists():
            raise ValueError("First installation already has a generation marker")
        if any(root.iterdir()):
            raise ValueError("First installation requires an empty, unclaimed state directory")
        state = {"format": "n2-prototype-build-v1", "reset_id": str(uuid.uuid4())}
    else:
        if marker.is_symlink():
            raise ValueError("Generation marker must be a direct file")
        state = json.loads(marker.read_text())
        if (state.get("format") != "n2-prototype-build-v1" or state.get("build") != previous
                or str(uuid.UUID(state["reset_id"])) != state["reset_id"]):
            raise ValueError("Existing database generation does not match the recorded build")
    state["build"] = build
    publish_json(marker, state)
    return state


def reset_state(state_root: Path, expected_root: Path, build: str, *, reset_id: str | None = None) -> dict:
    """Caller has stopped all workers for this exact prototype backend.

    Only the explicitly requested reset discards every namespace and matching operation state.
    """
    if not build or any(c.isspace() for c in build):
        raise ValueError("A concrete immutable build identity is required")
    root = checked_root(state_root, expected_root)
    lock_path = root.parent / ".prototype-reset.lock"
    with lock_path.open("a+b") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        checked_root(root, expected_root)
        if root.exists():
            if not root.is_dir():
                raise ValueError("Prototype state root is not a directory")
            shutil.rmtree(root)
        root.mkdir(mode=0o700)
        receipt = {
            "format": "n2-prototype-build-v1",
            "build": build,
            "reset_id": reset_id or str(uuid.uuid4()),
            "entire_database_reset": True,
            "all_namespaces_reset": True,
            "bulk_and_management_reset": True,
            "old_data_preserved": False,
        }
        marker = root / ".prototype-build.json"
        sync_directory(root.parent)
        publish_json(marker, receipt)
        if set(root.iterdir()) != {marker}:
            raise RuntimeError("Prototype reset did not establish empty state")
        return receipt


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", required=True, type=Path)
    parser.add_argument("--expected-root", required=True, type=Path)
    parser.add_argument("--build", required=True)
    parser.add_argument("--workers-stopped", required=True, action="store_true")
    args = parser.parse_args()
    print(json.dumps(reset_state(args.root, args.expected_root, args.build), sort_keys=True))


if __name__ == "__main__":
    main()
