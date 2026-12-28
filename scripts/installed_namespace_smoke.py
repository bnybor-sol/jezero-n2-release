#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
# Copyright (c) 2026 Robyn Kirkman
"""Exercise synthetic fixtures and compare populated upgrade and rollback state."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import os
from pathlib import Path
import re
import runpy
import shutil
import subprocess
import sys
import tempfile

HERE = Path(__file__).resolve().parent
Client = runpy.run_path(str(HERE / "package-smoke.py"), run_name="support")["Client"]
acceptance = runpy.run_path(str(HERE / "namespace_acceptance.py"), run_name="support")


def digest(value):
    return hashlib.sha256(value.encode()).hexdigest()


def normalize(value):
    if isinstance(value, list):
        return [normalize(item) for item in value]
    if isinstance(value, dict) and "@value" in value:
        raw = value["@value"]
        if value.get("@type") == "g:Map":
            return {key: normalize(item) for key, item in zip(raw[::2], raw[1::2])}
        return normalize(raw)
    return value


class Session:
    def __init__(self, java, runtime, profile):
        self.java = java
        self.runtime = runtime
        self.profile = profile
        self.client = None
        self.restart()

    def restart(self):
        if self.client is not None:
            self.client.close()
        classpath = str(self.runtime / "app.jar") + os.pathsep + str(self.runtime / "lib/*")
        self.client = Client(self.java, classpath, self.profile)


def graph_query(client, traversal):
    return normalize(client.tool("execute_gremlin", {"query": traversal})["results"])


def sample_ids(client, namespace):
    node_key, edge_key = namespace + "node_id", namespace + "edge_id"
    identity = re.compile(re.escape(namespace) + r"[0-9a-f]{64}")
    scope = f"has('{namespace}namespace','{namespace}')"

    def sample(selection, key, limit):
        ids = graph_query(client, f"{selection}.limit({limit}).values('{key}')")
        if len(ids) > limit or any(not identity.fullmatch(item) for item in ids):
            raise ValueError("Invalid preservation sample identity")
        return sorted(set(ids))

    roots = sample(f"g.V().{scope}.limit(128).hasLabel('{namespace}source_root')", node_key, 4)
    vertices = set(roots) | set(sample(f"g.V().{scope}", node_key, 12))
    edges = set(sample(f"g.E().{scope}", edge_key, 12))
    for root in roots:
        adjacency = f"g.V().has('{node_key}','{root}').outE().{scope}"
        edges.update(sample(adjacency, edge_key, 4))
        vertices.update(sample(f"{adjacency}.limit(4).inV().{scope}", node_key, 4))
        bindings = f"{adjacency}.limit(16).has('{namespace}relation_kind','{namespace}primary_binding')"
        edges.update(sample(bindings, edge_key, 2))
    return dict(roots=roots, vertices=sorted(vertices), edges=sorted(edges))


def snapshot(client, namespace, sample):
    def exact(kind, key, identifiers):
        records = {}
        for identity in identifiers:
            rows = graph_query(client, f"g.{kind}().has('{key}','{identity}').limit(2).valueMap()")
            if len(rows) != 1:
                raise ValueError("Missing or duplicate preservation sample element " + identity)
            records[identity] = digest(json.dumps(rows[0], sort_keys=True))
        return records

    return dict(roots=sample["roots"],
                vertices=exact("V", namespace + "node_id", sample["vertices"]),
                edges=exact("E", namespace + "edge_id", sample["edges"]))


def make_profile(path, root, namespace, configuration=None):
    if configuration is None:
        text = (f"namespace.primary-prefix={namespace}\n"
                "management.enabled=true\nbulk.enabled=true\nbulk.bootstrap-schema=true\n"
                f"bulk.state-directory={root}/data/bulk\nmanagement.state-directory={root}/data/management\n"
                f"janusgraph.storage.directory={root}/data/berkeleydb\n"
                "janusgraph.storage.berkeleyje.ext.je.freeDisk=0\nmcp.max-request-bytes=1048576\n"
                "bulk.hydration-bytes=8388608\nquery.timeout-ms=30000\n")
    else:
        text = configuration.read_text()
        if f"namespace.primary-prefix={namespace}" not in text.splitlines():
            raise ValueError("Rehearsal namespace does not match the installation")
        # The preservation scan reads a private copy over local stdio.
        text += "\nquery.max-result-bytes=8388608\nmcp.max-response-bytes=33554432\n"
    path.write_text(text + "\nmcp.transport=stdio\nroot.principals=stdio\n"
                    "bulk.work-visits=2\nbulk.response-bytes=16384\n")
    path.chmod(0o600)


def compare(target, previous, java, profile, namespace):
    observations = []
    sample = None
    for runtime in [target, previous, target]:
        session = Session(java, runtime, profile)
        try:
            if sample is None:
                sample = sample_ids(session.client, namespace)
            observations.append(snapshot(session.client, namespace, sample))
        finally:
            session.client.close()
    if any(observation != observations[0] for observation in observations[1:]):
        raise ValueError("Upgrade or rollback changed the preserved graph sample")
    return observations[0]


def rehearse(args, root):
    state = args.rehearse_data or args.rehearse_config.parent.parent / "data"
    copy = root / "preserved-data"
    shutil.copytree(state, copy, symlinks=True)
    if any(path.is_symlink() for path in copy.rglob("*")):
        raise ValueError("Rehearsal requires direct state files")
    # Berkeley JE recreates these process locks. A stopped installation can
    # leave the lock files in its data tree even after no process owns them.
    for lock in copy.rglob("je.lck"):
        lock.unlink()
    profile = root / "preserved.properties"
    make_profile(profile, root, args.namespace, args.rehearse_config)
    command = ["unshare", "-Ur", "-m", "--propagation", "private", "sh", "-ec",
               'mount --bind "$1" "$2"; shift 2; exec "$@"',
               "rehearsal", str(copy), str(state), sys.executable, str(Path(__file__).resolve()),
               "--target", str(args.target), "--previous", str(args.previous), "--java", args.java,
               "--namespace", args.namespace, "--build", args.build, "--compare-profile", str(profile)]
    result = subprocess.run(command, check=True, stdout=subprocess.PIPE, text=True, timeout=3600)
    sample = json.loads(result.stdout)
    return dict(sampled_roots=len(sample["roots"]), sampled_vertices=len(sample["vertices"]),
                sampled_edges=len(sample["edges"]), sample_sha256=digest(json.dumps(sample, sort_keys=True)),
                verified_upgrade=True, verified_rollback=True)


def synthetic_acceptance(args, root):
    profile = root / "profile.properties"
    make_profile(profile, root, args.namespace)
    session = Session(args.java, args.target, profile)
    try:
        prefix = "isolated-" + args.build
        result = acceptance["run"](session, prefix, args.namespace)
        result["boolean_search"] = acceptance["run_boolean"](session.client, prefix, require_slices=True)
        result["query_priorities"] = acceptance["run_query_priorities"](session.client, result["boolean_search"])
        result["compact_write"] = acceptance["run_compact"](session.client, prefix)
        result["nested_write"] = acceptance["run_nested"](session, prefix, args.namespace)
        result["phrase_parent_comparison"] = acceptance["run_phrase_parents"](session, prefix, args.namespace)
        return result
    finally:
        session.client.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--target", required=True, type=Path)
    parser.add_argument("--java", default="java")
    parser.add_argument("--output", type=Path)
    parser.add_argument("--build", required=True)
    parser.add_argument("--namespace", choices=["sol_n2_", "puppis_", "kirkman_archive_"], default="sol_n2_")
    parser.add_argument("--rehearse-config", type=Path)
    parser.add_argument("--rehearse-data", type=Path)
    parser.add_argument("--previous", type=Path)
    parser.add_argument("--compare-profile", type=Path, help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.compare_profile:
        print(json.dumps(compare(args.target, args.previous, args.java, args.compare_profile, args.namespace)))
        return
    temporary_parent = args.rehearse_config.parent.parent if args.rehearse_config else None
    with tempfile.TemporaryDirectory(prefix="n2-build-smoke-", dir=temporary_parent) as temporary:
        root = Path(temporary)
        if args.rehearse_config:
            if not args.previous:
                parser.error("--rehearse-config requires --previous")
            with ThreadPoolExecutor(max_workers=2) as executor:
                synthetic = executor.submit(synthetic_acceptance, args, root)
                preservation = executor.submit(rehearse, args, root)
                result = synthetic.result()
                result["preservation"] = preservation.result()
        else:
            result = synthetic_acceptance(args, root)
    result.update(build=args.build, fixture_basis="synthetic inputs on isolated storage")
    if args.output:
        args.output.write_text(json.dumps(result, indent=2) + "\n")
    print(json.dumps({key: val for key, val in result.items()
                      if key not in {"source_ids", "concept_ids", "synonym_edge_ids"}}))


if __name__ == "__main__":
    main()
