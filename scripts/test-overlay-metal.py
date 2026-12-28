#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
# Copyright (c) 2026 Robyn Kirkman
"""Four-store acceptance with two real, disposable Berkeley JE primaries."""
import argparse
import base64
import datetime
import ipaddress
import ssl
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import padding, rsa
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import json
from pathlib import Path
import runpy
import secrets
import socket
import sqlite3
import subprocess
import sys
import tempfile
import time
from urllib.error import URLError
from urllib.request import Request, urlopen
from uuid import uuid4

from namespace_acceptance import operations, qualified_hash

HERE = Path(__file__).resolve().parent
Client = runpy.run_path(str(HERE / "package-smoke.py"), run_name="support")["Client"]


def ports(count):
    with ExitStack() as stack:
        sockets = [stack.enter_context(socket.socket()) for _ in range(count)]
        for listener in sockets:
            listener.bind(("127.0.0.1", 0))
        return [listener.getsockname()[1] for listener in sockets]


def key(root, name):
    (root / name).write_text(secrets.token_urlsafe(48))
    return str(root / name)


def call(port, path, body, credential):
    req = Request(f"http://127.0.0.1:{port}{path}", data=json.dumps(body).encode(),
                  headers={"Authorization": "Bearer " + Path(credential).read_text(),
                           "Content-Type": "application/json"})
    with urlopen(req, timeout=15) as response:
        return json.load(response)


def change_policy(file, kind, data):
    previous = json.loads(file.read_bytes())["revision"] if file.exists() else "absent"
    subprocess.run([sys.executable, str(HERE / "overlay-policy.py"), str(file),
                    "--kind", kind, "--expect", previous],
                   input=json.dumps(data), text=True, capture_output=True, check=True)


class Primary:
    def __init__(self, root, classpath, side, namespace, primary_port, mcp_port, coord_port, issuer,
                 hbase_port=None, *, multiple_recipients=False):
        self.root = root / side
        self.root.mkdir(mode=0o700)
        self.side = side
        self.namespace = namespace
        self.primary_port = primary_port
        self.mcp_port = mcp_port
        self.classpath = classpath
        self.main = "us.solkirkman.jezero.JezeroN2"
        self.command = ["java", f"-Djavax.net.ssl.trustStore={issuer.trust}",
                        "-Djavax.net.ssl.trustStorePassword=changeit", "-cp", classpath, self.main, "--config"]
        self.primary_key = key(self.root, "primary.key")
        self.gateway_key = key(self.root, "gateway.key")
        self.marker = self.root / "generation.json"
        self.marker.write_text(json.dumps({"reset_id": str(uuid4())}))
        self.policy = self.root / "export.json"
        self.subject = side + "-fixture"
        self.config = self.root / "profile.properties"
        self.base_config = f"""namespace.primary-prefix={namespace}
management.enabled=true
bulk.enabled=true
bulk.bootstrap-schema=true
bulk.state-directory=bulk
management.state-directory=management
"""
        if hbase_port:
            self.base_config += (f"janusgraph.storage.backend=hbase\njanusgraph.storage.hostname=127.0.0.1\n"
                                 f"janusgraph.storage.port={hbase_port}\n"
                                 f"janusgraph.storage.hbase.table=n2_feed_{side}_{uuid4().hex}\n")
        else:
            self.base_config += "janusgraph.storage.directory=data\njanusgraph.storage.berkeleyje.ext.je.freeDisk=0\n"
        other, prefix = ("puppis", "puppis_") if side == "sol" else ("sol", "sol_n2_")
        self.server_config = self.base_config + f"""
mcp.transport=http
mcp.auth=oauth2
mcp.port={mcp_port}
oauth.issuer={issuer.url}
oauth.resource=https://n2.invalid/mcp
oauth.allowed-subjects={self.subject},{self.subject}-ordinary
oauth.root-subjects={self.subject}
oauth.semantic-maintenance-namespace={namespace}
overlay.primary-port={primary_port}
overlay.primary-key-file={self.primary_key}
overlay.graph-id={side}-graph
overlay.local-subjects={self.subject}
overlay.generation-file={self.marker}
overlay.export-file={self.policy}
overlay.export-recipient-graph={other}-graph
overlay.export-recipient-namespace={prefix}
overlay.coordinator-port={coord_port}
overlay.gateway-key-file={self.gateway_key}
overlay.gateway-subjects={self.subject}
overlay.mcp-path=/admin/mcp
"""
        if multiple_recipients:
            self.server_config = "\n".join(line for line in self.server_config.split("\n")
                                           if not line.startswith("overlay.export-recipient-"))
        self.process = None
        self.recipient = {"graph_id": other + "-graph", "namespace": prefix, "subjects": [other + "-fixture"]}

    def export(self, enabled, ids=(), all_records=False):
        change_policy(self.policy, "primary-export",
                      dict(self.recipient, enabled=enabled, ids=list(ids), all_records=all_records))

    def export_peers(self, *recipients):
        change_policy(self.policy, "primary-exports", {"grants": [
            {"graph_id": peer.side + "-graph", "namespace": peer.namespace, "subjects": [peer.subject],
             "enabled": enabled, "all_records": True, "ids": [], "transitive": transitive}
            for peer, enabled, transitive in recipients]})

    def seed(self, names):
        self.config.write_text(self.base_config + "\nmcp.transport=stdio\nroot.principals=stdio\n")
        client = Client("java", self.classpath, self.config)
        call, write, pages = operations(lambda: client)
        try:
            bodies = {name: f"  exact evidence from {self.side} {name} " + "fixture " * 75 + "\r\n" for name in names}
            request = {"operation_id": "fixture-sources", "trees": [
                {"tree_ref": name, "content": body, "operations": [
                    {"op": "push", "node_ref": "atom", "content": name}, {"op": "pop"}]} for name, body in bodies.items()]}
            writes, _ = pages("insert_source_trees", write("insert_source_trees", request))
            mappings = [row for row in writes if row["record_type"] == "mapping"]
            sources = {row["tree_ref"]: row["id"] for row in mappings if row["node_ref"] == "root"}
            bind = {"operation_id": "fixture-bind", "new_concepts": [
                {"ref": name, "content": name, "language": "en"} for name in names], "assignments": [
                {"ref": f"{row['tree_ref']}-{row['node_ref']}", "source_id": row["id"],
                 "selections": [{"new_ref": row["tree_ref"], "relation": "synonym"}]} for row in mappings]}
            write("bind_source_concepts", bind)
            concepts = {name: qualified_hash(self.namespace, "n2-concept-sha256-v3", "concept_leaf", "en", name) for name in names}
            for name in names:
                rows, _ = pages("get_source_results", call("get_source_results", {"search_tree": {"concept_id": concepts[name]}}))
                assert [(r["source_id"], r["text"]) for r in rows] == [(sources[name], bodies[name])], rows
            return bodies, sources, concepts
        finally:
            client.close()

    def start(self):
        self.config.write_text(self.server_config)
        with (self.root / "server.log").open("a") as log:
            self.process = subprocess.Popen([*self.command, str(self.config)], stdout=log, stderr=log)
        for _ in range(150):
            if self.process.poll() is not None:
                break
            try:
                with urlopen(f"http://127.0.0.1:{self.mcp_port}/.well-known/oauth-protected-resource/admin/mcp",
                             timeout=0.2) as response:
                    assert json.load(response)["resource"] == "https://n2.invalid/admin/mcp"
                return
            except URLError:
                time.sleep(0.1)
        raise RuntimeError((self.root / "server.log").read_text())

    def stop(self):
        if self.process and self.process.poll() is None:
            stop(self.process)
        self.process = None


def stop(process):
    process.terminate()
    try:
        process.wait(timeout=15)
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait()


def base64url(data):
    return base64.urlsafe_b64encode(data).decode().rstrip("=")


class Issuer:
    def __init__(self, root, cleanup):
        self.key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
        numbers = self.key.public_key().public_numbers()
        jwks = json.dumps({"keys": [{"kid": "n2-fixture", "kty": "RSA", "alg": "RS256", "use": "sig",
                                      "n": base64url(numbers.n.to_bytes(256, "big")),
                                      "e": base64url(numbers.e.to_bytes(3, "big"))}]}).encode()
        name = x509.Name([x509.NameAttribute(x509.NameOID.COMMON_NAME, "127.0.0.1")])
        now = datetime.datetime.now(datetime.timezone.utc)
        cert = (x509.CertificateBuilder().subject_name(name).issuer_name(name)
                .public_key(self.key.public_key()).serial_number(x509.random_serial_number())
                .not_valid_before(now - datetime.timedelta(minutes=1))
                .not_valid_after(now + datetime.timedelta(hours=1))
                .add_extension(x509.SubjectAlternativeName([x509.IPAddress(ipaddress.ip_address("127.0.0.1"))]), False)
                .sign(self.key, hashes.SHA256()))
        certificate, private = root / "issuer.pem", root / "issuer-key.pem"
        certificate.write_bytes(cert.public_bytes(serialization.Encoding.PEM))
        private.write_bytes(self.key.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8,
                                                   serialization.NoEncryption()))
        private.chmod(0o600)
        self.trust = root / "trust.p12"
        subprocess.run(["keytool", "-importcert", "-noprompt", "-alias", "fixture", "-file", str(certificate),
                        "-keystore", str(self.trust), "-storepass", "changeit"], check=True, capture_output=True)

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                if self.path != "/.well-known/jwks.json":
                    self.send_error(404)
                    return
                self.send_response(200)
                self.send_header("Content-Length", str(len(jwks)))
                self.end_headers()
                self.wfile.write(jwks)

            def log_message(self, *_args):
                pass

        server = HTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"https://127.0.0.1:{server.server_port}/"
        tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        tls.load_cert_chain(certificate, private)
        server.socket = tls.wrap_socket(server.socket, server_side=True)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        cleanup.callback(server.server_close)
        cleanup.callback(server.shutdown)

    def token(self, subject, path):
        header = base64url(b'{"alg":"RS256","kid":"n2-fixture"}')
        payload = base64url(json.dumps({"iss": self.url, "aud": "https://n2.invalid" + path, "sub": subject,
                                       "scope": "graph:execute", "exp": int(time.time()) + 600}).encode())
        signed = f"{header}.{payload}".encode()
        return signed.decode() + "." + base64url(self.key.sign(signed, padding.PKCS1v15(), hashes.SHA256()))


class HttpMcp:
    def __init__(self, primary, issuer, path, subject=None):
        self.url = f"http://127.0.0.1:{primary.mcp_port}{path}"
        self.headers = {"Authorization": "Bearer " + issuer.token(subject or primary.subject, path),
                        "Content-Type": "application/json", "Accept": "application/json, text/event-stream"}
        self.request_id = 0
        initialized = self.rpc("initialize", {"protocolVersion": "2025-06-18", "capabilities": {},
                                               "clientInfo": {"name": "overlay-fixture", "version": "1"}})
        self.headers["MCP-Protocol-Version"] = initialized["protocolVersion"]
        self.rpc("notifications/initialized", {}, notify=True)

    def rpc(self, method, params, notify=False, failure=False):
        self.request_id += 1
        body = {"jsonrpc": "2.0", "method": method, "params": params}
        if not notify:
            body["id"] = self.request_id
        request = Request(self.url, data=json.dumps(body).encode(), headers=self.headers)
        with urlopen(request, timeout=35) as response:
            if response.headers.get("Mcp-Session-Id"):
                self.headers["Mcp-Session-Id"] = response.headers["Mcp-Session-Id"]
            raw = response.read().decode().strip()
        if notify:
            return None
        raw = next((line[5:].strip() for line in raw.splitlines() if line.startswith("data:")), raw)
        assert raw, (method, response.status, dict(response.headers))
        try:
            payload = json.loads(raw)
        except json.JSONDecodeError as error:
            raise AssertionError((method, raw[:300])) from error
        if "error" in payload:
            assert failure, payload
            return payload["error"]
        return payload["result"]

    def tools(self):
        return {tool["name"] for tool in self.rpc("tools/list", {})["tools"]}

    def tool(self, name, request, failure=False, wrapped=True):
        if name in {"insert_source_trees", "bind_source_concepts"} and {"trees", "assignments", "batch"} & request.keys():
            request = {"language": "und", **request}
        body = {"request": request} if wrapped else request
        value = self.rpc("tools/call", {"name": name, "arguments": body}, failure=failure)
        if "code" in value or value.get("isError"):
            assert failure, value
        return value.get("structuredContent", value)


def run(root, classpath, hbase_port=None):
    sp, pp, sm, pm, cp = ports(5)
    with ExitStack() as cleanup:
        issuer = Issuer(root, cleanup)
        sol = Primary(root, classpath, "sol", "sol_n2_", sp, sm, cp, issuer,hbase_port)
        puppis = Primary(root, classpath, "puppis", "puppis_", pp, pm, cp, issuer,hbase_port)
        sb, sr, sc = sol.seed(("sol-one", "sol-two"))
        pb, pr, pc = puppis.seed(("puppis-one", "puppis-two"))
        sol.export(False)
        puppis.export(True, all_records=True)
        overlays = {p.side: str(p.root / "records.db") for p in (sol, puppis)}
        coord_config = root / "coordinator.json"
        coord_config.write_text(json.dumps({
            "port": cp, "primaries": {p.side: {"graph_id": p.side + "-graph", "namespace": p.namespace,
                                                "port": p.primary_port, "key_file": p.primary_key} for p in (sol, puppis)},
            "gateways": [{"profile": p.side, "subjects": [p.subject], "key_file": p.gateway_key} for p in (sol, puppis)],
            "overlays": overlays,
        }))
        coordinator = subprocess.Popen([sys.executable, str(HERE / "overlay-coordinator.py"), str(coord_config)])
        cleanup.callback(stop, coordinator)
        for p in (sol, puppis):
            cleanup.callback(p.stop)
            p.start()
        sadmin = HttpMcp(sol, issuer, "/admin/mcp")
        padmin = HttpMcp(puppis, issuer, "/admin/mcp")
        normal = HttpMcp(sol, issuer, "/mcp", sol.subject + "-ordinary")
        owner = HttpMcp(sol, issuer, "/mcp")
        smaint = HttpMcp(sol, issuer, "/management/mcp")
        pmaint = HttpMcp(puppis, issuer, "/management/mcp")

        def state(client):
            return client.tool("n2_overlay", {"operation": "get_state"})

        def enable(client, enabled=True, failure=False):
            return client.tool("n2_overlay", {"operation": "set_enabled", "enabled": enabled,
                               "expected_revision": state(client)["revision"]}, failure=failure)

        def recall(*concepts):
            if len(concepts) == 1:
                return {"search_tree": {"concept_id": concepts[0]}}
            return {"search_tree": {"node_type": "source_root",
                    "children": [{"concept_id": concepts[0]}],
                    "branches": [{"via": "descendant", "tree": {"concept_id": concepts[1]},
                                  "exclude": True}]}}

        def read_all(client, tool, request):
            result = client.tool(tool, request)
            rows = list(result["records"])
            while result.get("next_cursor"):
                result = client.tool(tool, {"cursor": result["next_cursor"]})
                rows.extend(result["records"])
            assert result.get("results_complete"), result
            return rows

        def replay_completed(client, tool, request, original):
            replay = client.tool(tool, request)
            assert replay == original or (
                replay["operation_id"] == original["operation_id"]
                and replay["status"] == "complete"
                and replay.get("replay_compacted") is True
                and replay.get("results_code") == "REPLAY_COMPACTED"
            ), replay

        assert sadmin.tools() == padmin.tools() == {"n2_overlay"}
        assert "get_source_results" in normal.tools() and "assert_concept_synonym" in normal.tools()
        assert "n2_overlay" not in normal.tools() | smaint.tools()
        assert "get_source_results" not in smaint.tools() and "execute_gremlin" in smaint.tools()
        for operation in ("open_mount", "lookup_terms", "source_results", "assert_synonym"):
            rejected = sadmin.tool("n2_overlay", {"operation": operation}, failure=True)
            assert rejected.get("code") == "INVALID_REQUEST" or rejected.get("isError"), rejected
        assert sadmin.tool("get_source_results", recall(sc["sol-one"]), failure=True)["code"] == -32601
        assert not state(sadmin)["enabled"]
        assert enable(padmin, failure=True)["code"] == "EXPORT_DENIED"
        assert normal.tool("get_source_results", recall(pc["puppis-one"]), failure=True)
        assert enable(sadmin)["enabled"]
        rows = normal.tool("lookup_search_terms", {"terms": [{"ref": "p", "term": "puppis-one", "language": "en"}]})
        assert pc["puppis-one"] in json.dumps(rows), rows
        rows = read_all(normal, "get_source_results", recall(pc["puppis-one"]))
        assert [(r["source_id"], r["text"]) for r in rows] == [(pr["puppis-one"], pb["puppis-one"])], rows
        assert read_all(owner, "get_source_results", recall(pc["puppis-one"])) == rows
        path = read_all(normal, "get_source_concept_paths", {"concept_nodes": [{"ref": "puppis", "id": pc["puppis-one"]}]})
        assert pr["puppis-one"] in json.dumps(path), path

        intent = {"operation_id": "fixture-cross-primary-synonym", "endpoints": [sc["sol-one"], pc["puppis-one"]],
                  "evidence": [pr["puppis-one"], sr["sol-one"]]}
        link = normal.tool("assert_concept_synonym", intent)
        assert link["status"] == "complete" and link["synonym_id"].startswith(sol.namespace), link
        replay_completed(normal, "assert_concept_synonym", intent, link)
        for concept in (sc["sol-one"], pc["puppis-one"]):
            matches = read_all(normal, "get_source_results", recall(concept))
            assert {r["source_id"]: r["text"] for r in matches} == {
                pr["puppis-one"]: pb["puppis-one"], sr["sol-one"]: sb["sol-one"]}, matches
            assert all(r["matched_root_ids"] for r in matches), matches
        assert read_all(normal, "get_source_results",
                        recall(sc["sol-one"], pc["puppis-one"])) == []

        def pending(client):
            result = client.tool("list_semantic_maintenance_work", {})
            records = result["records"]
            while result["cursor"]:
                result = client.tool("list_semantic_maintenance_work", {"cursor": result["cursor"]})
                records.extend(result["records"])
            return {record["source_id"]: record["review_revision"] for record in records}

        def review(client, prefix, source, revision, assertions=None):
            detail = client.tool("inspect_semantic_maintenance_source",
                                 {"source_id": source, "expected_review_revision": revision})
            assert detail["review_status"] == "pending" and detail["records"], detail
            result = client.tool("review_source_concepts", {"operation_id": prefix + "-review",
                                 "source_id": source, "expected_review_revision": revision,
                                 "outcome": "asserted" if assertions else "reviewed_no_assertions",
                                 "assertions": assertions or []})
            assert result["status"] == "complete", result

        source = pr["puppis-one"]
        review(pmaint, "puppis", source, pending(pmaint)[source])
        assert source not in pending(pmaint)
        spine = pending(smaint)
        assert set(spine) == set(sr.values()) | set(pr.values()), spine
        review(smaint, "sol", source, spine[source], [{"kind": "category", "narrower": pc["puppis-one"],
                "broader": sc["sol-two"], "evidence": [source]}])
        assert source not in pending(smaint) and source not in pending(pmaint)
        # A later independent pass can add evidence to a previously reviewed revision.
        again = {"operation_id": "sol-second-pass", "source_id": source,
                 "expected_review_revision": spine[source], "outcome": "asserted", "assertions": [
                 {"kind": "ordering", "earlier": sr["sol-one"], "later": source,
                  "evidence": [sr["sol-one"], source]}]}
        additional = smaint.tool("review_source_concepts", again)
        assert additional["status"] == "complete" and len(additional["witness_ids"]) == 1, additional
        replay_completed(smaint, "review_source_concepts", again, additional)

        assert enable(sadmin, False)["enabled"] is False
        assert normal.tool("get_source_results", recall(pc["puppis-one"]), failure=True)
        rows = read_all(normal, "get_source_results", recall(sc["sol-one"]))
        assert [r["source_id"] for r in rows] == [sr["sol-one"]], rows
        assert enable(sadmin)["enabled"]
        sol.stop()
        sol.start()
        restarted = HttpMcp(sol, issuer, "/mcp", sol.subject + "-ordinary")
        assert len(read_all(restarted, "get_source_results", recall(sc["sol-one"]))) == 2
        assert source not in pending(HttpMcp(sol, issuer, "/management/mcp"))
        puppis.export(False)
        assert restarted.tool("get_source_results", recall(sc["sol-one"]), failure=True)
        puppis.export(True, all_records=True)
        assert len(read_all(restarted, "get_source_results", recall(sc["sol-one"]))) == 2
        pnormal = HttpMcp(puppis, issuer, "/mcp")
        new_batch = "fixture-later-publication"
        accepted = pnormal.tool("ingest_source_trees", {"batch_id": new_batch, "language": "en", "roots": [{
            "ref": "later", "text": "A later published fixture", "is": "later fixture", "parts": [{"quote": "fixture"}]
        }]})
        later = accepted["source_ids"][0]
        deadline = time.monotonic() + 90
        while True:
            result = pnormal.tool("ingest_source_trees", {"batch_id": new_batch, "status": True})
            if result["status"] == "complete":
                assert result["results"][0]["result"]["status"] == "complete", result
                break
            assert time.monotonic() < deadline and not result["resume_required"], result
            time.sleep(.25)
        assert pending(HttpMcp(sol, issuer, "/management/mcp"))[later] == pending(pmaint)[later]
        # Exercise overlapping inserts through the receiving endpoint and real coordinator.
        trees = []
        for i in range(12):
            steps = []
            for j in range(3):
                steps.extend([{"op": "push", "node_ref": f"b{j}", "content": f"branch {i} {j}"},
                              {"op": "push", "node_ref": f"l{j}", "content": f"leaf {i} {j}"},
                              {"op": "pop"}, {"op": "pop"}])
            trees.append({"tree_ref": f"t{i}", "content": f"independent root {i}", "operations": steps})
        batch_id = "overlay-disjoint-inserts"
        page = restarted.tool("insert_source_trees", {"batch_id": batch_id, "batch": trees})
        deadline = time.monotonic() + 180
        while page["status"] == "in_progress":
            assert not page["resume_required"] and time.monotonic() < deadline, page
            time.sleep(.25)
            page = restarted.tool("insert_source_trees", {"batch_id": batch_id, "status": True})
        completed, mappings = set(), set()
        while True:
            for row in page["results"]:
                result = row["result"]
                assert result["status"] == "complete" and not result.get("candidate_discovery_incomplete"), result
                mappings.update(r["id"] for r in result["records"] if r["record_type"] == "mapping")
                if row["root_complete"]:
                    completed.add(row["index"])
            if not page.get("next_cursor"):
                break
            page = restarted.tool("insert_source_trees", {"cursor": page["next_cursor"]})
        assert page["results_complete"] and completed == set(range(12)) and len(mappings) == 84
        # Revocation between insert and result replay preserves local mappings.
        puppis.export(False)
        page = restarted.tool("insert_source_trees", {"batch_id": batch_id, "status": True})
        seen, omitted = set(), False
        while True:
            for row in page["results"]:
                result = row["result"]
                assert result["status"] == "complete"
                omitted |= bool(result.get("candidate_discovery_incomplete"))
                assert all(r["record_type"] != "candidate_group" for r in result["records"])
                seen.update(r["id"] for r in result["records"] if r["record_type"] == "mapping")
            if not page.get("next_cursor"):
                break
            page = restarted.tool("insert_source_trees", {"cursor": page["next_cursor"]})
        assert omitted and seen == mappings and page["results_complete"]
    return {"primaries": 2, "engine": "HBase" if hbase_port else "Berkeley JE", "checks": ["admin-only overlay control",
            "all-principal normal graph view", "one-way export", "exact and Boolean retrieval", "path discovery",
            "local-only synonym writes and replay", "independent review state and local assertions", "new published root reaches both review queues", "toggle and restart"]}




def check_release_fence():
    coordinator_module = runpy.run_path(str(HERE / "overlay-coordinator.py"), run_name="fixture")
    Coordinator = coordinator_module["Coordinator"]
    OverlayError = coordinator_module["OverlayError"]
    revoked = False

    class PrimaryStub:
        def __init__(self, name):
            self.name = self.graph = name
            self.namespace = name + "_"

        def read(self, receiver, subject, request, *, forwarded=False, generations=None):
            nonlocal revoked
            operation = request["operation"]
            if self.name == "middle" and revoked:
                raise OverlayError("EXPORT_DENIED")
            if self.name == "origin":
                assert receiver.name == "middle" and subject == "middle-admin" and forwarded
                if operation == "find":
                    revoked = True
            boundary = {"graph_id": self.graph, "generation": "generation", "instance": self.graph,
                        "revision": "data", "export_revision": self.graph + "-grant"}
            if operation == "boundary":
                return boundary, [{"scope_recheck": True, "fenced_edge_exports": True}]
            return boundary, []

    coordinator = Coordinator.__new__(Coordinator)
    coordinator.legacy = False
    coordinator.state_lock = threading.Lock()
    coordinator.primaries = {p: PrimaryStub(p) for p in ("receiver", "middle", "origin")}
    coordinator.policy_for = {
        "receiver": ("receiver-policy", {"middle": "receiver-admin"}),
        "middle": ("middle-policy", {"origin": "middle-admin"}),
        "origin": ("origin-policy", {}),
    }.__getitem__
    try:
        coordinator.endpoint("receiver", {"operation": "find", "property": "lookup_key", "value": "test"})
    except OverlayError as error:
        assert revoked and error.code == "EXPORT_DENIED", error.code
    else:
        raise AssertionError("A revoked intermediary grant released a chained read")


def check_legacy_policy_import(root):
    Coordinator = runpy.run_path(str(HERE / "overlay-coordinator.py"), run_name="fixture")["Coordinator"]
    state = root / "migrated-policy.db"
    with sqlite3.connect(state) as db:
        db.execute("CREATE TABLE endpoint_overlay (profile TEXT PRIMARY KEY, revision TEXT NOT NULL, subject TEXT)")
        db.execute("INSERT INTO endpoint_overlay VALUES ('sol', 'original-revision', 'sol-owner')")
    sol_port, puppis_port = ports(2)
    coordinator = Coordinator({
        "primaries": {"sol": {"graph_id": "sol-graph", "namespace": "sol_n2_", "port": sol_port,
                              "key_file": key(root, "migration-sol.key")},
                      "puppis": {"graph_id": "puppis-graph", "namespace": "puppis_", "port": puppis_port,
                                 "key_file": key(root, "migration-puppis.key")}},
        "gateways": [],
        "policy_file": str(state),
        "upstreams": {"sol": ["puppis"]},
    })
    try:
        assert coordinator.policy_for("sol") == ("original-revision", {"puppis": "sol-owner"})
        result = coordinator.administer("sol", "sol-owner", {"operation": "set_enabled", "enabled": False,
                              "expected_revision": "original-revision", "peer": "puppis"})
        assert result["status"] == "ok" and not result["enabled"], result
        row = coordinator.policy.execute("SELECT revision, subject FROM endpoint_overlay WHERE profile='sol'").fetchone()
        assert row == (result["revision"], None), row
    finally:
        coordinator.policy.close()
        coordinator.lock.close()

def run_chained(root, classpath, hbase_port=None):
    check_release_fence()
    check_legacy_policy_import(root)
    assigned = ports(9)
    coordinator_port = assigned[-1]
    with ExitStack() as cleanup:
        issuer = Issuer(root, cleanup)
        def primary(i, name):
            return Primary(root, classpath, name, name + "_", assigned[2*i], assigned[2*i+1],
                           coordinator_port, issuer, hbase_port, multiple_recipients=True)

        receiver, middle, sibling, origin = (primary(i, name) for i, name in enumerate(
            ("receiver", "middle", "sibling", "origin")))
        peers = (receiver, middle, sibling, origin)
        with ThreadPoolExecutor() as pool:
            futures = {p.side: pool.submit(p.seed, (p.side + "-evidence",)) for p in peers}
            data = {side: result.result() for side, result in futures.items()}

        def source(p):
            return data[p.side][1][p.side + "-evidence"]

        def concept(p):
            return data[p.side][2][p.side + "-evidence"]

        def exact(p):
            return data[p.side][0][p.side + "-evidence"]

        receiver.export_peers()
        middle.export_peers((receiver, True, False))
        sibling.export_peers((receiver, True, False))
        origin.export_peers((middle, True, False), (sibling, True, False))
        config = {
            "port": coordinator_port, "policy_file": str(root / "topology.db"),
            "primaries": {p.side: {"graph_id": p.side + "-graph", "namespace": p.namespace,
                                   "port": p.primary_port, "key_file": p.primary_key} for p in peers},
            "gateways": [{"profile": p.side, "subjects": [p.subject], "key_file": p.gateway_key} for p in peers],
            "upstreams": {"receiver": ["middle", "sibling"], "middle": ["origin"], "sibling": ["origin"]},
        }
        Coordinator = runpy.run_path(str(HERE / "overlay-coordinator.py"), run_name="fixture")["Coordinator"]
        try:
            Coordinator({**config, "upstreams": {**config["upstreams"], "origin": ["receiver"]}})
        except ValueError as error:
            assert "cycle" in str(error), error
        else:
            raise AssertionError("A three-hop cycle was accepted")

        coord_config = root / "coordinator.json"
        coord_config.write_text(json.dumps(config))
        coordinator = subprocess.Popen([sys.executable, str(HERE / "overlay-coordinator.py"), str(coord_config)])
        cleanup.callback(stop, coordinator)
        for p in peers:
            cleanup.callback(p.stop)
        with ThreadPoolExecutor() as pool:
            list(pool.map(Primary.start, peers))
        admin = {p.side: HttpMcp(p, issuer, "/admin/mcp") for p in peers}
        normal = {p.side: HttpMcp(p, issuer, "/mcp") for p in peers}
        relevant = HttpMcp(receiver, issuer, "/mcp", receiver.subject + "-ordinary")
        review = HttpMcp(receiver, issuer, "/management/mcp")

        def state(p):
            return admin[p.side].tool("n2_overlay", {"operation": "get_state"})

        def enable(p, peer, enabled=True, revision=None, failure=False):
            return admin[p.side].tool("n2_overlay", {"operation": "set_enabled", "enabled": enabled,
                "peer": peer.side, "expected_revision": revision or state(p)["revision"]}, failure=failure)

        def collect(client, tool, request):
            page = client.tool(tool, request)
            results = list(page["records"])
            while page.get("next_cursor"):
                page = client.tool(tool, {"cursor": page["next_cursor"]})
                results.extend(page["records"])
            assert page["results_complete"], page
            return results

        def matches(client, anchor):
            records = collect(client, "get_source_results",
                              {"search_tree": {"concept_id": concept(anchor)}, "antonym_search": False})
            assert len(records) == len({r["source_id"] for r in records}), records
            return {r["source_id"]: r["text"] for r in records}

        def can_find(client, p):
            records = collect(client, "lookup_search_terms",
                              {"terms": [{"ref": "find", "term": p.side + "-evidence", "language": "en"}]})
            return concept(p) in json.dumps(records)

        assert enable(middle, origin)["enabled"]
        assert enable(sibling, origin)["enabled"]
        old_revision = state(receiver)["revision"]
        assert enable(receiver, middle)["enabled"]
        assert enable(receiver, sibling, revision=old_revision, failure=True)["code"] == "GRAPH_CHANGED"
        assert enable(receiver, sibling)["enabled"]
        assert [x["enabled"] for x in state(receiver)["upstreams"]] == [True, True]
        assert can_find(relevant, middle) and can_find(relevant, sibling)
        assert can_find(normal["middle"], origin)
        assert not can_find(relevant, origin), "A direct export implied permission to forward it"

        # Both paths now authorize forwarding. Reach the same origin only once.
        origin.export_peers((middle, True, True), (sibling, True, True))
        assert matches(relevant, origin) == {source(origin): exact(origin)}
        assert all(can_find(relevant, p) for p in peers)

        # A middle-owned edge may point at an upstream concept. Its witness is
        # usable from downstream while both endpoints are authorized there.
        middle_link = {"operation_id": "middle-origin-link", "endpoints": [concept(middle), concept(origin)],
                       "evidence": [source(middle), source(origin)]}
        edge = normal["middle"].tool("assert_concept_synonym", middle_link)
        assert edge["synonym_id"].startswith(middle.namespace), edge
        expected = {source(middle): exact(middle), source(origin): exact(origin)}
        assert matches(relevant, middle) == matches(relevant, origin) == expected
        paths = collect(relevant, "get_source_concept_paths",
                        {"concept_nodes": [{"ref": "middle", "id": concept(middle)}]})
        assert edge["synonym_id"] in json.dumps(paths), paths

        # A receiving installation can write an edge between two foreign
        # endpoints. Neither of their own graphs acquires that edge.
        local_intent = {"operation_id": "two-remote-endpoints", "endpoints": [concept(middle), concept(sibling)],
                        "evidence": [source(middle), source(sibling)]}
        local = relevant.tool("assert_concept_synonym", local_intent)
        assert local["status"] == "complete" and local["synonym_id"].startswith(receiver.namespace), local
        assert matches(relevant, sibling) == {source(sibling): exact(sibling), source(middle): exact(middle)}
        assert matches(normal["sibling"], sibling) == {source(sibling): exact(sibling)}

        def pending():
            records = []
            page = review.tool("list_semantic_maintenance_work", {})
            while True:
                records.extend(page["records"])
                if not page["cursor"]:
                    return records
                page = review.tool("list_semantic_maintenance_work", {"cursor": page["cursor"]})

        rows = pending()
        assert sorted(r["source_id"] for r in rows) == sorted(source(p) for p in peers), rows
        selected = next(r for r in rows if r["source_id"] == source(origin))
        detail = review.tool("inspect_semantic_maintenance_source", {
            "source_id": source(origin), "expected_review_revision": selected["review_revision"]})
        assert detail["records"] and detail["review_status"] == "pending", detail
        receipt = review.tool("review_source_concepts", {
            "operation_id": "chain-origin-review", "source_id": source(origin),
            "expected_review_revision": selected["review_revision"], "outcome": "reviewed_no_assertions",
            "assertions": []})
        assert receipt["status"] == "complete", receipt
        assert source(origin) not in {r["source_id"] for r in pending()}

        # Distinct peers can be disabled separately. The remaining path still
        # carries the origin, and the disabled peer's local data is hidden.
        assert enable(receiver, middle, False)["enabled"]
        assert matches(relevant, origin) == {source(origin): exact(origin)}
        assert not can_find(relevant, middle)
        assert enable(receiver, middle)["enabled"]
        origin.export_peers((middle, False, False), (sibling, True, True))
        denied = relevant.tool("get_source_results", {
            "search_tree": {"concept_id": concept(sibling)}}, failure=True)
        assert denied.get("code") in {"GRAPH_CHANGED", "GRAPH_UNAVAILABLE"}, denied
        assert enable(middle, origin, False)["enabled"] is False
        # The middle-owned edge is still visible where both its endpoints are
        # independently reachable, now using the sibling path to the origin.
        assert matches(relevant, origin) == expected

        # An old locally stored witness cannot attach to an identically
        # addressed endpoint after that upstream's reset generation changes.
        assert matches(relevant, sibling) == {source(sibling): exact(sibling), source(middle): exact(middle)}
        sibling.marker.write_text(json.dumps({"reset_id": str(uuid4())}))
        assert matches(relevant, sibling) == {source(sibling): exact(sibling)}
        assert matches(relevant, origin) == expected

        stop(coordinator)
        replacement = subprocess.Popen([sys.executable, str(HERE / "overlay-coordinator.py"), str(coord_config)])
        cleanup.callback(stop, replacement)
        for _ in range(100):
            try:
                if state(receiver)["enabled"]:
                    break
            except (AssertionError, KeyError, URLError):
                time.sleep(0.05)
        else:
            raise AssertionError("The multi-peer policy did not survive coordinator restart")
        assert matches(relevant, origin) == expected
    return {"primaries": 4, "checks": ["multi-peer controls and CAS", "cycle validation", "per-hop authorization",
            "consented transitive recall and diamond deduplication", "cross-origin relationships",
            "independent review feeds", "peer revocation, reset and coordinator restart"]}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("classpath")
    parser.add_argument("--hbase-port", type=int)
    parser.add_argument("--chained", action="store_true", help="exercise a four-primary overlay topology")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="n2-overlay-acceptance-") as directory:
        acceptance = run_chained if args.chained else run
        print(json.dumps(acceptance(Path(directory), args.classpath, args.hbase_port)))


if __name__ == "__main__":
    main()
