#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
# Copyright (c) 2026 Robyn Kirkman
"""Smoke distribution classpaths against BDB, Neptune fixtures, and optional HBase."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import queue
import subprocess
import tempfile
import threading
import time
from uuid import uuid4
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


class Client:
    def __init__(self, java, classpath, config):
        self.process = subprocess.Popen(
            [
                java,
                "-cp",
                classpath,
                "us.solkirkman.jezero.JezeroN2",
                "--config",
                str(config),
            ],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            bufsize=1,
        )
        self.output, self.errors = queue.Queue(), []
        threading.Thread(
            target=lambda: [self.output.put(line) for line in self.process.stdout],
            daemon=True,
        ).start()
        threading.Thread(
            target=lambda: [self.errors.append(line) for line in self.process.stderr],
            daemon=True,
        ).start()
        self.identity = 0
        try:
            self.rpc(
                "initialize",
                {
                    "protocolVersion": "2025-06-18",
                    "capabilities": {},
                    "clientInfo": {"name": "packaged-smoke", "version": "1"},
                },
            )
            self.send({"jsonrpc": "2.0", "method": "notifications/initialized"})
        except BaseException:
            self.process.stdin.close()
            try:
                self.process.wait(timeout=30)
            except subprocess.TimeoutExpired:
                self.process.terminate()
                self.process.wait(timeout=30)
            raise

    def send(self, value):
        self.process.stdin.write(json.dumps(value) + "\n")
        self.process.stdin.flush()

    def rpc(self, method, params):
        self.identity += 1
        self.send(
            {"jsonrpc": "2.0", "id": self.identity, "method": method, "params": params}
        )
        # A preserved development graph can contain thousands of durable managed
        # operations. Startup reconciliation is bounded by the outer rehearsal,
        # and may legitimately take longer than an empty-package smoke test.
        until = time.monotonic() + (1200 if method == "initialize" else 45)
        while time.monotonic() < until:
            try:
                line = self.output.get(timeout=min(0.25, max(0.1, until - time.monotonic())))
            except queue.Empty:
                status = self.process.poll()
                if status is not None:
                    raise RuntimeError(
                        f"Packaged server exited with status {status}: "
                        + "".join(self.errors[-20:])
                    )
                continue
            try:
                value = json.loads(line)
            except json.JSONDecodeError as error:
                raise AssertionError(
                    "Non-protocol stdout: " + repr(line[:300])
                ) from error
            if value.get("id") == self.identity:
                if "error" in value:
                    raise AssertionError(value["error"])
                return value["result"]
        raise AssertionError("No protocol response")

    def tool(self, name, arguments, error=False):
        request = arguments.get("request", {})
        if name in {"insert_source_trees", "bind_source_concepts"} and {"trees", "assignments", "batch"} & request.keys():
            arguments = {**arguments, "request": {"language": "und", **request}}
        result = self.rpc("tools/call", {"name": name, "arguments": arguments})
        assert bool(result.get("isError")) == error, result
        return result.get("structuredContent", result)

    def manage(self, request):
        result = self.tool("manage_graph", {"request": request})
        until = time.monotonic() + 90
        while result["status"] in ("accepted", "running") and time.monotonic() < until:
            time.sleep(0.05)
            result = self.tool(
                "manage_graph",
                {
                    "request": {
                        "operation": "get_operation",
                        "operation_id": request["operation_id"],
                    }
                },
            )
        assert result["status"] == "succeeded", result
        return result

    def close(self):
        self.process.stdin.close()
        try:
            assert self.process.wait(timeout=30) == 0, "".join(self.errors[-10:])
        finally:
            if self.process.poll() is None:
                self.process.terminate()
                self.process.wait(timeout=30)


def show_cookie_recall(client):
    """Show original passages found by explicitly recorded concept synonyms."""
    dough = "Somebody ate half the dough before the oven was hot."
    trays = "The first tray came out round. The second tray came out Ohio."
    ornament = "The ornament stays on the table if nobody gets flour on it."
    roots = [
        {
            "ref": "dough",
            "text": dough,
            "is": "missing cookie dough",
            "parts": [
                {"quote": "Somebody", "is": "somebody", "also": ["culprit"]},
                {"quote": "dough", "also": ["cookies"]},
            ],
        },
        {
            "ref": "trays",
            "text": trays,
            "is": "two trays of cookies",
            "parts": [
                {"quote": "tray", "occurrence": 2, "also": ["cookies"]},
                {"quote": "Ohio", "also": ["misshapen"]},
            ],
        },
        {
            "ref": "ornament",
            "text": ornament,
            "is": "keeping the table ornament clean",
            "parts": [{"quote": "ornament"}],
        },
    ]
    for root in roots:
        batch_id = f"cookie-demo-{root['ref']}"
        receipt = client.tool("ingest_source_trees", {"request": {
            "batch_id": batch_id,
            "language": "en",
            "roots": [root],
        }})
        deadline = time.monotonic() + 60
        while receipt["status"] in ("accepted", "in_progress") and time.monotonic() < deadline:
            time.sleep(0.1)
            receipt = client.tool("ingest_source_trees", {"request": {
                "batch_id": batch_id, "status": True,
            }})
        assert receipt["status"] == "complete" and receipt["results_complete"], receipt
        row, = receipt["results"]
        assert row["root_complete"] and row["result"]["status"] == "complete", row

    terms = ("culprit", "cookies", "misshapen", "ornament")
    lookup = client.tool("lookup_search_terms", {"request": {
        "terms": [{"ref": term, "term": term, "language": "en"} for term in terms],
    }})
    assert lookup["lookup_complete"] and lookup["results_complete"], lookup
    concepts = {
        group["ref"]: next(
            candidate["concept"]["id"] for candidate in group["candidates"]
            if candidate["concept"]["content"] == group["ref"]
        )
        for group in lookup["records"]
    }

    print("Cookie recall demo (synthetic sources)")
    queries = [
        ("culprit", "cookies", [dough]),
        ("misshapen", "cookies", [trays]),
        ("culprit", "ornament", []),
    ]
    for left, right, expected in queries:
        page = client.tool("get_source_results", {"request": {
            "search_tree": {
                "node_type": "source_root",
                "children": [{"concept_id": concepts[term]} for term in (left, right)],
            },
            "antonym_search": False,
            "thesaurus": False,
        }})
        matches = [row["text"] for row in page["records"]]
        while page.get("next_cursor"):
            page = client.tool("get_source_results", {"request": {"cursor": page["next_cursor"]}})
            matches.extend(row["text"] for row in page["records"])
        assert page["results_complete"] and matches == expected, (left, right, matches, page)
        print(f"  {left} + {right} -> {matches[0] if matches else '(no matches)'}")


def main():
    from namespace_acceptance import run_boolean

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--java", default="java")
    parser.add_argument("--hbase-host", default="127.0.0.1")
    parser.add_argument("--hbase-port", type=int, help="ZooKeeper port for a disposable HBase instance")
    parser.add_argument(
        "--root", type=Path, default=Path(__file__).resolve().parents[1]
    )
    args = parser.parse_args()
    root = args.root.resolve()
    classpath = (
        lambda module: str(root / module / "target" / (module + "-0.1.0-SNAPSHOT.jar"))
        + os.pathsep
        + str(root / module / "target/lib/*")
    )
    with tempfile.TemporaryDirectory(prefix="jezero-package-smoke-") as temporary:
        directory = Path(temporary)
        config = directory / "jg.properties"
        config.write_text(
            "namespace.primary-prefix=sol_n2_\nmcp.transport=stdio\nroot.principals=stdio\nmanagement.enabled=true\nbulk.enabled=true\nbulk.bootstrap-schema=true\nbulk.state-directory=bulk\n"
            "janusgraph.storage.directory=data\n"
            "janusgraph.storage.berkeleyje.ext.je.freeDisk=0\n"
        )
        client = Client(args.java, classpath("jezero-jg-bdb"), config)
        try:
            assert {t["name"] for t in client.rpc("tools/list", {})["tools"]} == {
                "execute_gremlin",
                "manage_graph",
                "ingest_source_trees",
                "insert_source_trees",
                "bind_source_concepts",
                "get_source_concept_paths",
                "get_source_results",
                "get_source_metadata",
                "lookup_search_terms",
                "assert_concept_synonym",
            }
            client.manage(
                {
                    "operation": "ensure_schema",
                    "operation_id": "smoke-schema",
                    "schema": {
                        "vertices": [{"name": "sol_n2_smoke"}],
                        "properties": [
                            {
                                "name": "sol_n2_smoke_key",
                                "type": "string",
                                "cardinality": "SINGLE",
                            }
                        ],
                    },
                }
            )
            client.manage(
                {
                    "operation": "ensure_index",
                    "operation_id": "smoke-index",
                    "index": {
                        "name": "sol_n2_smoke_index",
                        "kind": "composite",
                        "element": "vertex",
                        "keys": ["sol_n2_smoke_key"],
                        "unique": False,
                    },
                }
            )
            create = (
                "g.addV('sol_n2_smoke').property('sol_n2_identity_key','fixture-1')"
                ".property('sol_n2_smoke_key','value').values('sol_n2_node_id')"
            )
            preimage = b"".join(
                len(field).to_bytes(8, "big") + field
                for field in (b"n2-raw-vertex-v1", b"smoke", b"fixture-1")
            )
            address = "sol_n2_" + hashlib.sha256(preimage).hexdigest()
            assert client.tool("execute_gremlin", {"query": create}) == {"results": [address]}
            client.tool("execute_gremlin", {"query": create}, error=True)
            assert client.tool(
                "execute_gremlin", {"query": "g.V().hasLabel('sol_n2_smoke').values('sol_n2_node_id')"}
            ) == {"results": [address]}
            client.tool(
                "execute_gremlin",
                {
                    "query": "g.addV('sol_n2_forbidden').property('sol_n2_identity_key','fixture-2').iterate();g.getGraph().openManagement()"
                },
                error=True,
            )
            assert "0" in json.dumps(
                client.tool(
                    "execute_gremlin", {"query": "g.V().hasLabel('sol_n2_forbidden').count()"}
                )
            )
            forest_request = {
                "operation_id": "packaged-forest",
                "trees": [
                    {
                        "tree_ref": name,
                        "content": "original " + name,
                        "operations": [
                            {
                                "op": "push",
                                "node_ref": "atom",
                                "content": "semantic atom " + name,
                            },
                            {"op": "pop"},
                        ],
                    }
                    for name in ["first", "second"]
                ],
            }
            forest = client.tool("insert_source_trees", {"request": forest_request})
            assert forest["status"] == "complete", forest
            leaves = [
                r for r in forest["records"] if r.get("node_type") == "source_leaf"
            ]
            assert len(leaves) == 2
            for invalid in (
                "0" * 64,
                "sol_n2_00000000-0000-0000-0000-000000000000",
                "sol_n2_" + "F" * 64,
            ):
                rejected = client.tool(
                    "get_source_concept_paths",
                    {"request": {"source_nodes": [{"ref": "invalid", "id": invalid}]}},
                    error=True,
                )
                assert rejected["code"] == "INVALID_ID", rejected
            binding = client.tool(
                "bind_source_concepts",
                {
                    "request": {
                        "operation_id": "packaged-bindings",
                        "new_concepts": [
                            {
                                "ref": "sense",
                                "content": "explicit selected sense",
                                "vocabulary": [],
                            }
                        ],
                        "assignments": [
                            {
                                "ref": r["tree_ref"],
                                "source_id": r["id"],
                                "selections": [
                                    {"new_ref": "sense", "relation": "synonym"}
                                ],
                            }
                            for r in leaves
                        ],
                    }
                },
            )
            assert binding["status"] == "complete", binding
            assert len([x for x in binding["records"] if x["record_type"] == "binding"]) == 2
            concept = binding["records"][0]["concept_id"]
            paths = client.tool(
                "get_source_concept_paths",
                {"request": {"concept_nodes": [{"ref": "selected", "id": concept}]}},
            )
            assert paths["status"] == "complete", paths
            source_results = client.tool(
                "get_source_results",
                {"request": {"concept_nodes": [{"ref": "selected", "id": concept}]}},
            )
            assert source_results["status"] == "complete", source_results
            assert {r["text"] for r in source_results["records"]} == {"original first", "original second"}
            assert all(set(r) == {"source_id", "text", "writer_principal", "score",
                                      "source_locator", "original_author", "original_timestamp"}
                       and r["writer_principal"] for r in source_results["records"])
            run_boolean(client, "packaged-bdb")

            assert (
                len([r for r in paths["records"] if r["record_type"] == "association"])
                == 2
            )
        finally:
            client.close()
        client = Client(args.java, classpath("jezero-jg-bdb"), config)
        try:
            assert "value" in json.dumps(
                client.tool(
                    "execute_gremlin",
                    {"query": "g.V().has('sol_n2_smoke_key','value').values('sol_n2_smoke_key')"},
                )
            )
            assert (
                client.manage(
                    {"operation": "get_operation", "operation_id": "smoke-index"}
                )["status"]
                == "succeeded"
            )
            replay = client.tool("insert_source_trees", {"request": forest_request})
            if replay.get("replay_compacted"):
                assert replay["operation_id"] == forest_request["operation_id"]
                assert replay["status"] == "complete" and replay["results_code"] == "REPLAY_COMPACTED", replay
            else:
                rows = list(replay["records"])
                while replay.get("next_cursor"):
                    replay = client.tool("insert_source_trees", {"request": {"cursor": replay["next_cursor"]}})
                    rows.extend(replay["records"])
                assert [r for r in rows if r.get("record_type") == "mapping"] == [
                    r for r in forest["records"] if r.get("record_type") == "mapping"
                ], replay
            reopened = client.tool("get_source_results", {
                "request": {"concept_nodes": [{"ref": "selected", "id": concept}]}
            })
            assert reopened["records"] == source_results["records"], reopened
            show_cookie_recall(client)
        finally:
            client.close()
        print("BDB packaged schema/index/query/reopen/journal/stdout smoke passed")

        class Handler(BaseHTTPRequestHandler):
            requests = 0

            def log_message(self, *_):
                pass

            def do_POST(self):
                Handler.requests += 1
                data = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                assert data == {"gremlin": 'g.V().or(__.has("sol_n2_namespace","sol_n2_")).count()'}
                result = json.dumps(
                    {"status": {"code": 200}, "result": {"data": [42]}}
                ).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(result)))
                self.end_headers()
                self.wfile.write(result)

        fixture = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=fixture.serve_forever, daemon=True).start()
        config = directory / "neptune.properties"
        config.write_text(
            "namespace.primary-prefix=sol_n2_\nmcp.transport=stdio\nroot.principals=stdio\nmanagement.enabled=true\nneptune.auth=none\n"
            "neptune.allow-http=true\nneptune.endpoint=http://127.0.0.1:"
            + str(fixture.server_port)
            + "/gremlin\n"
        )
        client = Client(args.java, classpath("jezero-neptune"), config)
        try:
            caps = client.manage({"operation": "capabilities"})
            assert caps["backend"] == "neptune"
            client.tool(
                "manage_graph",
                {
                    "request": {
                        "operation": "ensure_index",
                        "operation_id": "ddl",
                        "index": {
                            "name": "custom",
                            "kind": "composite",
                            "element": "vertex",
                            "keys": ["key"],
                            "unique": True,
                        },
                    }
                },
                error=True,
            )
            assert Handler.requests == 0
            assert client.tool("execute_gremlin", {"query": "g.V().count()"})[
                "results"
            ] == [42]
            assert Handler.requests == 1
        finally:
            client.close()
            fixture.shutdown()
            fixture.server_close()
        print("Neptune packaged provider/capability/unsupported-DDL/query smoke passed")

        if args.hbase_port is not None:
            config = directory / "hbase.properties"
            config.write_text(
                "namespace.primary-prefix=sol_n2_\nmcp.transport=stdio\nroot.principals=stdio\n"
                "management.enabled=true\nbulk.enabled=true\nbulk.bootstrap-schema=true\n"
                "bulk.state-directory=hbase-bulk\nmanagement.state-directory=hbase-management\n"
                "janusgraph.storage.backend=hbase\n"
                f"janusgraph.storage.hostname={args.hbase_host}\n"
                f"janusgraph.storage.port={args.hbase_port}\n"
                f"janusgraph.storage.hbase.table=jezero_rollback_smoke_{uuid4().hex}\n"
            )
            client = Client(args.java, classpath("jezero-jg-hbase"), config)
            try:
                assert {t["name"] for t in client.rpc("tools/list", {})["tools"]} == {
                    "execute_gremlin", "manage_graph", "ingest_source_trees", "insert_source_trees",
                    "bind_source_concepts", "get_source_concept_paths", "get_source_results",
                    "lookup_search_terms", "assert_concept_synonym", "get_source_metadata",
                }
                forest = client.tool("insert_source_trees", {"request": forest_request})
                assert forest["status"] == "complete", forest
                root_id = next(r["id"] for r in forest["records"] if r.get("node_type") == "source_root")
                assignment = {
                    "operation_id": "hbase-bind",
                    "on_failure": "retry",
                    "new_concepts": [{"ref": "concept", "content": "HBase packaged concept"},
                                     {"ref": "alternative", "content": "HBase packaged alternative"}],
                    "assignments": [{
                        "ref": "source", "source_id": root_id,
                        "selections": [{"new_ref": "concept", "relation": "synonym"}],
                        "synonyms": [{"new_ref": "alternative"}],
                    }],
                }
                result = client.tool("bind_source_concepts", {"request": assignment})
                assert result["status"] == "complete", result
                discovery = client.tool("insert_source_trees", {"request": {
                    "operation_id": "hbase-one-hop",
                    "trees": [{
                        "tree_ref": "lookup", "content": "HBase candidate lookup",
                        "vocabulary": [{"term": "HBase packaged concept", "language": "und",
                                        "relation": "synonym"}],
                        "operations": [{"op": "push", "node_ref": "leaf", "content": "data"},
                                       {"op": "pop"}],
                    }],
                }})
                group = next(r for r in discovery["records"]
                             if r["record_type"] == "candidate_group" and r["node_ref"] == "root")
                assert {c["concept"]["content"] for c in group["candidates"]} == {
                    "HBase packaged concept", "HBase packaged alternative",
                }, group
                assert {e["kind"] for e in group["candidate_evidence"]} == {"lexical", "synonym"}
            finally:
                client.close()
            client = Client(args.java, classpath("jezero-jg-hbase"), config)
            try:
                assert client.tool("bind_source_concepts", {"request": assignment}) == result
                recall = client.tool("get_source_concept_paths", {
                    "request": {"source_nodes": [{"ref": "seed", "id": root_id}]}
                })
                assert any(r["record_type"] == "association" for r in recall["records"]), recall
                original = client.tool("get_source_results", {
                    "request": {"source_nodes": [{"ref": "seed", "id": root_id}]}
                })
                row, = original["records"]
                assert row["source_id"] == root_id and row["text"] == "original first", original
                assert set(row) == {"source_id", "text", "writer_principal", "score",
                                    "source_locator", "original_author", "original_timestamp"} and row["writer_principal"], original
                run_boolean(client, "packaged-hbase")
            finally:
                client.close()
            print("HBase packaged insert/bind/recall and terminal replay passed")


if __name__ == "__main__":
    main()
