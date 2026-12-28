#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
# Copyright (c) 2026 Robyn Kirkman
"""Publish local overlay policy as the file's designated operating-system owner."""
import argparse
import fcntl
import json
import os
from pathlib import Path
import re
import stat
import sys
import tempfile
from uuid import uuid4



def valid_grant(grant):
    required = {"enabled", "graph_id", "namespace", "subjects", "ids", "all_records"}
    return (isinstance(grant, dict) and required <= grant.keys() <= required | {"transitive"}
            and all(type(grant[key]) is bool for key in ("enabled", "all_records"))
            and type(grant.get("transitive", False)) is bool
            and isinstance(grant["graph_id"], str) and bool(grant["graph_id"])
            and isinstance(grant["namespace"], str)
            and re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,127}", grant["namespace"])
            and isinstance(grant["subjects"], list)
            and all(isinstance(x, str) and x.strip() == x and x for x in grant["subjects"])
            and isinstance(grant["ids"], list)
            and all(isinstance(x, str) and re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,127}[a-f0-9]{64}", x)
                    for x in grant["ids"])
            and (not grant["enabled"] or grant["subjects"])
            and (not grant["all_records"] or not grant["ids"]))

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("file", type=Path)
    parser.add_argument("--expect", required=True, help="Observed policy revision or 'absent'")
    parser.add_argument("--kind", required=True, choices=("primary-export", "primary-exports", "sol-overlay-export"))
    args = parser.parse_args()
    os.umask(0o077)
    target = args.file.absolute()
    if target.parent != target.parent.resolve() or target.parent.stat().st_uid != os.geteuid():
        parser.error("Run as the policy directory's designated owner")
    if target.parent.stat().st_mode & 0o022:
        parser.error("The policy directory must be writable only by its owner")
    data = sys.stdin.buffer.read(262145)
    if len(data) > 262144:
        parser.error("Oversized policy")
    desired = json.loads(data)
    if args.kind == "primary-export":
        if not valid_grant(desired):
            parser.error("Invalid primary export policy")
    elif args.kind == "primary-exports":
        if (not isinstance(desired, dict) or desired.keys() != {"grants"}
                or not isinstance(desired["grants"], list)
                or not all(valid_grant(grant) for grant in desired["grants"])):
            parser.error("Invalid primary export grant list")
        graphs = {grant["graph_id"] for grant in desired["grants"]}
        prefixes = {grant["namespace"] for grant in desired["grants"]}
        if len(graphs) != len(desired["grants"]) or len(prefixes) != len(desired["grants"]):
            parser.error("A recipient graph and namespace must identify a single grant")
    elif (not isinstance(desired, dict) or desired.keys() != {"assertion_ids"}
          or not isinstance(desired["assertion_ids"], list)
          or not all(isinstance(x, str) and re.fullmatch(r"[a-f0-9]{64}", x)
                     for x in desired["assertion_ids"])):
        parser.error("Invalid Sol overlay sharing policy")
    with os.fdopen(os.open(target.with_name(target.name + ".lock"),
                           os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600), "a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        try:
            metadata = target.lstat()
        except FileNotFoundError:
            current = "absent"
        else:
            if not stat.S_ISREG(metadata.st_mode) or metadata.st_uid != os.geteuid() or metadata.st_mode & 0o077:
                parser.error("Unexpected policy ownership or permissions")
            current = json.loads(target.read_bytes())["revision"]
        if current != args.expect:
            parser.error("Policy revision changed")
        revision = str(uuid4())
        document = json.dumps(dict(desired, revision=revision), separators=(",", ":"), ensure_ascii=False)
        if len(document.encode()) > 262144:
            parser.error("Oversized policy")
        with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=target.parent, delete=False) as temp:
            try:
                temp.write(document)
                temp.flush()
                os.fsync(temp.fileno())
                os.replace(temp.name, target)
                descriptor = os.open(target.parent, os.O_RDONLY | os.O_DIRECTORY)
                try:
                    os.fsync(descriptor)
                finally:
                    os.close(descriptor)
            finally:
                Path(temp.name).unlink(missing_ok=True)
        print(revision)


if __name__ == "__main__":
    main()
