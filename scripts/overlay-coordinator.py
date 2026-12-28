#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
# Copyright (c) 2026 Robyn Kirkman
"""Loopback-only N2 overlay coordinator. The primary processes own all primary reads."""
import argparse
from collections import deque
import fcntl
import hashlib
import hmac
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import socket
import threading
import json
import os
from pathlib import Path
import re
import secrets
import sqlite3
from urllib.error import URLError
from urllib.request import Request, build_opener, ProxyHandler


PRIMARY_PATH = "/n2-overlay/v1/primary"
COORDINATOR_PATH = "/n2-overlay/v1/coordinator"
KEY = re.compile(r"[A-Za-z0-9_-]{43,128}")
QUALIFIED = re.compile(r"([A-Za-z_][A-Za-z0-9_]{0,127})([a-f0-9]{64})")
HTTP = build_opener(ProxyHandler({}))


class OverlayError(Exception):
    def __init__(self, code, effects="none"):
        self.code = code
        self.effects = effects


def require(condition, code="INVALID_REQUEST"):
    if not condition:
        raise OverlayError(code)


def encode(value):
    return json.dumps(value, separators=(",", ":"), ensure_ascii=False, sort_keys=True).encode()


def digest(value):
    return hashlib.sha256(encode(value)).hexdigest()


def fields(value, required, optional=()):
    require(isinstance(value, dict) and set(required) <= value.keys()
            and value.keys() <= set(required) | set(optional))


def key_file(path):
    value = Path(path).read_text().strip()
    if not KEY.fullmatch(value):
        raise ValueError("Invalid overlay service key")
    return value


def chunks(values, size=128):
    values = sorted(set(values))
    for i in range(0, len(values), size):
        yield values[i:i + size]


class Primary:
    def __init__(self, settings):
        self.graph = settings["graph_id"]
        self.namespace = settings["namespace"]
        self.port = int(settings["port"])
        if not 0 < self.port < 65536:
            raise ValueError("Invalid primary port")
        self.key = key_file(settings["key_file"])

    def read(self, recipient, subject, request, *, forwarded=False, generations=None):
        envelope = {"recipient_graph": recipient.graph, "recipient_namespace": recipient.namespace,
                    "principal": subject, "request": request, "endpoint": True}
        if forwarded:
            envelope["forwarded"] = True
        if generations is not None:
            envelope["endpoint_generations"] = generations
        body = encode(envelope)
        query = Request(f"http://127.0.0.1:{self.port}{PRIMARY_PATH}", data=body,
                        headers={"Authorization": f"Bearer {self.key}", "Content-Type": "application/json"})
        try:
            with HTTP.open(query) as result:
                response = json.load(result)
        except (URLError, TimeoutError, ValueError, OSError) as exc:
            raise OverlayError("PRIMARY_UNAVAILABLE") from exc
        if response.get("status") != "ok":
            code = response.get("code")
            raise OverlayError(code if code in {"EXPORT_DENIED", "FORWARDING_DENIED", "GRAPH_CHANGED", "RESULT_TOO_LARGE",
                                                "PRIMARY_UNAVAILABLE", "GRAPH_BUSY", "WORK_LIMIT", "DEPTH_LIMIT"} else "PRIMARY_READ_FAILED")
        require(response.get("graph_id") == self.graph and response.get("namespace") == self.namespace,
                "PRIMARY_IDENTITY_MISMATCH")
        boundary = {key: response[key] for key in ("graph_id", "generation", "instance", "revision", "export_revision")}
        return boundary, response["records"]


class AssertionStore:
    """Each side has its own SQLite file. An assertion is also its operation receipt."""

    def __init__(self, path, author, identities):
        self.author = author
        store_identity = digest([author, identities])
        self.lock = path.with_suffix(path.suffix + ".lock").open("a")
        fcntl.flock(self.lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        self.db = sqlite3.connect(path, check_same_thread=False)
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA synchronous=FULL")
        self.db.execute("PRAGMA busy_timeout=1000")
        self.db.executescript("""
            CREATE TABLE IF NOT EXISTS identity(author TEXT PRIMARY KEY);
            CREATE TABLE IF NOT EXISTS assertions(
              id TEXT PRIMARY KEY, receipt_key TEXT UNIQUE NOT NULL, intent TEXT NOT NULL,
              sol_id TEXT NOT NULL, puppis_id TEXT NOT NULL, body TEXT NOT NULL);
            CREATE INDEX IF NOT EXISTS by_sol ON assertions(sol_id);
            CREATE INDEX IF NOT EXISTS by_puppis ON assertions(puppis_id);
        """)
        with self.db:
            if not self.db.execute("SELECT author FROM identity").fetchone():
                self.db.execute("INSERT INTO identity VALUES (?)", (store_identity,))
        if self.db.execute("SELECT author FROM identity").fetchall() != [(store_identity,)]:
            raise ValueError("Overlay store does not match its configured author")

    def revision(self):
        return self.db.execute("SELECT COALESCE(MAX(rowid), 0) FROM assertions").fetchone()[0]

    def adjacent(self, ids, column):
        for batch in chunks(ids):
            placeholders = ",".join("?" for _ in batch)
            # Column is selected by the coordinator from its two fixed indexes.
            query = f"SELECT body FROM assertions WHERE {column} IN ({placeholders})"
            for (body,) in self.db.execute(query, batch):
                yield json.loads(body)


class Coordinator:
    def __init__(self, config):
        self.primaries = {name: Primary(settings) for name, settings in config["primaries"].items()}
        self.namespaces = {p.namespace: name for name, p in self.primaries.items()}
        if (not self.primaries or len(self.namespaces) != len(self.primaries)
                or any(len({getattr(p, key) for p in self.primaries.values()}) != len(self.primaries)
                       for key in ("graph", "port", "key"))):
            raise ValueError("Independent primary identities, namespaces, listeners and keys are required")
        self.legacy = "upstreams" not in config
        if self.legacy and set(self.primaries) != {"sol", "puppis"}:
            raise ValueError("Specify upstreams for a topology other than the original Sol and Puppis pair")
        self.upstreams = self.topology(config.get("upstreams", {"sol": ["puppis"]}))
        self.gateways = {}
        primary_keys = {p.key for p in self.primaries.values()}
        for gateway in config["gateways"]:
            profile = gateway["profile"]
            if profile not in self.primaries or not gateway["subjects"]:
                raise ValueError("Gateway requires a profile and an explicit subject list")
            key = key_file(gateway["key_file"])
            if key in self.gateways or key in primary_keys:
                raise ValueError("Each overlay service key must be independent")
            self.gateways[key] = profile, set(gateway["subjects"])
        self.state_lock = threading.Lock()
        if self.legacy:
            dbs = {side: Path(config["overlays"][side]).resolve() for side in self.primaries}
            if len(set(dbs.values())) != 2 or (all(p.exists() for p in dbs.values())
                                             and os.path.samefile(*dbs.values())):
                raise ValueError("Independent overlay database files are required")
            identities = {side: (p.graph, p.namespace) for side, p in self.primaries.items()}
            self.stores = {side: AssertionStore(path, self.primaries[side].graph, identities)
                           for side, path in dbs.items()}
            self.policy = self.stores["sol"].db
        else:
            path = Path(config.get("policy_file") or config["overlays"]["sol"]).resolve()
            self.lock = path.with_suffix(path.suffix + ".lock").open("a")
            fcntl.flock(self.lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            self.policy = sqlite3.connect(path, check_same_thread=False)
            self.policy.execute("PRAGMA journal_mode=WAL")
            self.policy.execute("PRAGMA synchronous=FULL")
        with self.policy:
            self.policy.execute("""CREATE TABLE IF NOT EXISTS endpoint_overlay (
                profile TEXT PRIMARY KEY, revision TEXT NOT NULL, subject TEXT)""")
            self.policy.execute("""CREATE TABLE IF NOT EXISTS endpoint_overlay_topology (
                profile TEXT PRIMARY KEY, revision TEXT NOT NULL, subjects TEXT NOT NULL)""")

    def topology(self, upstreams):
        if not isinstance(upstreams, dict) or upstreams.keys() - self.primaries.keys():
            raise ValueError("Each overlay receiver must be a configured primary")
        topology = {}
        for receiver in self.primaries:
            peers = upstreams.get(receiver, [])
            if (not isinstance(peers, list) or not all(isinstance(p, str) and p in self.primaries for p in peers)
                    or len(set(peers)) != len(peers)):
                raise ValueError("Each overlay requires a list of distinct configured upstream peers")
            topology[receiver] = tuple(sorted(peers))
        # Check the entire configured topology, including disabled links.
        incoming = dict.fromkeys(topology, 0)
        for peers in topology.values():
            for peer in peers:
                incoming[peer] += 1
        remaining = deque(p for p, count in incoming.items() if count == 0)
        visited = 0
        while remaining:
            visited += 1
            for peer in topology[remaining.popleft()]:
                incoming[peer] -= 1
                if incoming[peer] == 0:
                    remaining.append(peer)
        if visited != len(topology):
            raise ValueError("Overlay topology contains a cycle")
        return topology

    def authenticate(self, authorization, subject):
        if isinstance(authorization, str) and isinstance(subject, str):
            for key, (profile, allowed) in self.gateways.items():
                if hmac.compare_digest(authorization.encode(), f"Bearer {key}".encode()) and subject in allowed:
                    return profile
        raise OverlayError("AUTHORIZATION_DENIED")

    def owner(self, element):
        match = QUALIFIED.fullmatch(element) if isinstance(element, str) else None
        return self.namespaces.get(match[1]) if match else None

    def policy_for(self, profile):
        if not self.legacy:
            row = self.policy.execute(
                "SELECT revision, subjects FROM endpoint_overlay_topology WHERE profile=?", (profile,)).fetchone()
            if row:
                subjects = json.loads(row[1])
                return row[0], {p: s for p, s in subjects.items() if p in self.upstreams[profile]}
        row = self.policy.execute(
            "SELECT revision, subject FROM endpoint_overlay WHERE profile=?", (profile,)).fetchone()
        if row and profile == "sol" and "puppis" in self.upstreams[profile]:
            revision, subject = row
            return revision, {"puppis": subject} if subject else {}
        return "initial", {}

    def administer(self, profile, subject, request):
        require(isinstance(request, dict))
        operation = request.get("operation")
        with self.state_lock:
            before = self.policy_for(profile)
        revision, subjects = before
        if operation == "get_state":
            fields(request, ("operation",))
        elif operation == "set_enabled":
            fields(request, ("operation", "enabled", "expected_revision"), ("peer",))
            enabled = request["enabled"]
            require(isinstance(enabled, bool))
            require(request["expected_revision"] == revision, "GRAPH_CHANGED")
            peers = self.upstreams[profile]
            if "peer" in request:
                require(request["peer"] in peers, "EXPORT_DENIED")
                peers = (request["peer"],)
            require(peers or not enabled, "EXPORT_DENIED")
            updated = dict(subjects)
            for peer in peers:
                if enabled:
                    self.primaries[peer].read(self.primaries[profile], subject, {"operation": "boundary"})
                    # Preserve the enabler of an existing link on a no-op.
                    updated.setdefault(peer, subject)
                else:
                    updated.pop(peer, None)
            with self.state_lock:
                require(self.policy_for(profile) == before, "GRAPH_CHANGED")
                if updated != subjects:
                    revision = secrets.token_hex(16)
                    with self.policy:
                        if self.legacy:
                            self.policy.execute("INSERT OR REPLACE INTO endpoint_overlay VALUES (?, ?, ?)",
                                                (profile, revision, updated.get("puppis")))
                        else:
                            self.policy.execute("INSERT OR REPLACE INTO endpoint_overlay_topology VALUES (?, ?, ?)",
                                                (profile, revision, encode(updated).decode()))
                            if profile == "sol" and "puppis" in self.primaries:
                                # A binary rollback must see the last decision about
                                # the link the former coordinator knows how to serve.
                                self.policy.execute("INSERT OR REPLACE INTO endpoint_overlay VALUES (?, ?, ?)",
                                                    (profile, revision, updated.get("puppis")))
                    subjects = updated
        else:
            raise OverlayError("INVALID_REQUEST")
        return {"status": "ok", "enabled": bool(subjects), "revision": revision,
                "upstreams": [{"peer": peer, "namespace": self.primaries[peer].namespace,
                               "enabled": peer in subjects} for peer in self.upstreams[profile]]}

    def closure(self, profile, policies):
        origins, grants, caps = {}, [], {}
        visited = {profile}
        pending = deque([profile])
        while pending:
            receiver = pending.popleft()
            revision, enabled = policies[receiver]
            for peer, subject in sorted(enabled.items()):
                forwarded = receiver != profile
                try:
                    boundary, records = self.primaries[peer].read(self.primaries[receiver], subject,
                                                                  {"operation": "boundary"}, forwarded=forwarded)
                except OverlayError as e:
                    if forwarded and e.code == "FORWARDING_DENIED":
                        continue  # This origin granted direct access only.
                    raise
                grants.append([receiver, peer, revision, boundary["export_revision"]])
                if peer not in origins:
                    origins[peer] = (receiver, subject, forwarded, boundary)
                    caps[peer] = records
                else:
                    first = origins[peer][3]
                    require(all(first[k] == boundary[k] for k in ("generation", "graph_id", "instance")),
                            "GRAPH_CHANGED")
                if peer not in visited:
                    visited.add(peer)
                    pending.append(peer)
        return origins, sorted(grants), caps, visited

    def verify_grants(self, profile, policies, origins, grants, caps):
        # A chained read enters multiple independent stores. Recheck the hop
        # grants at release, including intermediary peers that supplied no rows.
        for receiver, peer, _, export_revision in grants:
            subject = policies[receiver][1][peer]
            selection = ("authorization" if any(row.get("scope_recheck") is True for row in caps[peer])
                         else "boundary")
            boundary, _ = self.primaries[peer].read(self.primaries[receiver], subject,
                                                     {"operation": selection}, forwarded=receiver != profile)
            expected = origins[peer][3]
            require(boundary["export_revision"] == export_revision
                    and all(boundary[k] == expected[k] for k in ("graph_id", "instance", "generation")),
                    "GRAPH_CHANGED")

    def endpoint(self, profile, request, recipient_generation=None):
        require(isinstance(request, dict))
        operation = request.get("operation")
        require(operation in {"boundary", "node", "edge", "edges", "find", "roots", "review_changes", "review_tree"})
        with self.state_lock:
            policies = {name: self.policy_for(name) for name in self.primaries}
        revision, enabled = policies[profile]
        if not enabled:
            require(operation == "boundary", "GRAPH_CHANGED")
            return {"status": "ok", "supported": bool(self.upstreams[profile]), "enabled": False,
                    "revision": revision}
        if self.legacy:
            return self.legacy_endpoint(profile, request, policies[profile])
        origins, grants, caps, visited = self.closure(profile, policies)
        generations = {self.primaries[p].namespace: path[3]["generation"] for p, path in origins.items()}
        visible = dict(generations)
        if recipient_generation is not None:
            require(isinstance(recipient_generation, str) and recipient_generation != "")
            visible[self.primaries[profile].namespace] = recipient_generation
        cross_edges = all(any(r.get("fenced_edge_exports") is True for r in caps[p]) for p in origins)

        def read(peer, selection):
            receiver, subject, forwarded, original = origins[peer]
            edge_view = visible if cross_edges and operation in {"edge", "edges"} else None
            boundary, rows = self.primaries[peer].read(self.primaries[receiver], subject, selection,
                                                       forwarded=forwarded, generations=edge_view)
            require(all(boundary[k] == original[k] for k in original if k != "revision"), "GRAPH_CHANGED")
            origins[peer] = receiver, subject, forwarded, boundary
            return rows

        if operation == "boundary":
            fields(request, ("operation",))
            records = [{capability: all(any(r.get(capability) is True for r in rows) for rows in caps.values())
                        for capability in ("boolean_recall_paging", "outgoing_recall_paging", "concept_only_paging")}]
        elif operation in {"node", "edge", "review_tree", "review_changes"}:
            peer = (self.namespaces.get(request.get("namespace")) if operation == "review_changes"
                    else self.owner(request.get("id")))
            require(peer in origins, "INVALID_REQUEST")
            selection = {k: v for k, v in request.items() if k != "namespace"} if operation == "review_changes" else request
            records = read(peer, selection)
        elif operation == "find":
            records = [r for peer in sorted(origins) for r in read(peer, request)]
        elif operation == "roots":
            fields(request, ("operation", "after", "limit"))
            limit = request["limit"]
            require(type(limit) is int and 0 < limit <= 512 and isinstance(request["after"], str))
            found = {}
            for peer in sorted(origins):
                last = request["after"]
                for row in read(peer, request):
                    k = row["id"]
                    require(self.owner(k) == peer and k > last, "GRAPH_CHANGED")
                    found[k] = row
                    last = k
            records = [found[k] for k in sorted(found)[:limit]]
        else:
            require(self.owner(request.get("id")) in origins or self.owner(request.get("id")) == profile)
            peers = sorted(origins) if cross_edges else [self.owner(request["id"])]
            if "after" in request:
                pages = [read(peer, request)[0] for peer in peers if peer in origins]
                records = [merge_edges(pages, request["after"], request["limit"])]
            else:
                edges = {r["id"]: r for peer in peers if peer in origins for r in read(peer, request)}
                records = [edges[k] for k in sorted(edges)]
        if operation != "boundary":
            self.verify_grants(profile, policies, origins, grants, caps)
        with self.state_lock:
            require(all(self.policy_for(p) == policies[p] for p in visited), "GRAPH_CHANGED")
        policy = digest([revision, grants, sorted(generations.items()),
                         sorted((self.primaries[p].graph, self.primaries[p].namespace) for p in origins)])
        view_revision = digest([policy, sorted((p, path[3]) for p, path in origins.items())])
        if profile == "sol" and set(origins) == {"puppis"} and len(grants) == 1:
            # Opting the original link into explicit topology preserves the
            # policy coordinates in already admitted writes and cursors.
            boundary = origins["puppis"][3]
            policy = digest([revision, boundary["graph_id"], boundary["generation"], boundary["export_revision"]])
            view_revision = digest([revision, boundary])
        return {"status": "ok", "enabled": True, "origins": generations, "cross_edges": cross_edges,
                "policy_version": policy, "revision": view_revision, "records": records}

    def legacy_endpoint(self, profile, request, before):
        revision, enabled = before
        subject = enabled["puppis"]
        primary = self.primaries["puppis"]
        request = {k: v for k, v in request.items() if k != "namespace"} if request.get("operation") == "review_changes" else request
        boundary, rows = primary.read(self.primaries[profile], subject, request)
        with self.state_lock:
            require(self.policy_for(profile) == before, "GRAPH_CHANGED")
        # Preserve the original lease and wire fields across a mixed-version rollout.
        return {"status": "ok", "enabled": True, "namespace": primary.namespace, "generation": boundary["generation"],
                "policy_version": digest([revision, boundary["graph_id"], boundary["generation"], boundary["export_revision"]]),
                "revision": digest([revision, boundary]), "records": rows}


def merge_edges(pages, after, limit):
    require(isinstance(after, str) and type(limit) is int and limit > 0)
    for page in pages:
        keys = [r["id"] for r in page["edges"]]
        frontier = page.get("after")
        require(keys == sorted(set(keys)) and all(k > after for k in keys)
                and (frontier is None or frontier > after and all(k <= frontier for k in keys)), "GRAPH_CHANGED")
    frontier = min((p["after"] for p in pages if p.get("after") is not None), default=None)
    result = {r["id"]: r for p in pages for r in p["edges"] if frontier is None or r["id"] <= frontier}
    ids = sorted(result)
    if len(ids) > limit:
        ids = ids[:limit]
        frontier = ids[-1]
    return {"edges": [result[k] for k in ids], "after": frontier}


class Handler(BaseHTTPRequestHandler):
    def do_POST(self):
        try:
            auth = self.headers.get("Authorization", "")
            require(any(hmac.compare_digest(auth.encode(), f"Bearer {key}".encode())
                        for key in self.server.coordinator.gateways), "AUTHORIZATION_DENIED")
            require(self.path == COORDINATOR_PATH)
            count = int(self.headers["Content-Length"])
            require(count > 0)
            envelope = json.loads(self.rfile.read(count))
            coordinator = self.server.coordinator
            if "graph_view" in envelope:
                fields(envelope, ("graph_view",), ("recipient_generation",))
                profile = next(profile for key, (profile, _) in coordinator.gateways.items()
                               if hmac.compare_digest(auth.encode(), f"Bearer {key}".encode()))
                body = coordinator.endpoint(profile, envelope["graph_view"], envelope.get("recipient_generation"))
            else:
                fields(envelope, ("principal", "session", "request"))
                session = envelope["session"]
                require(isinstance(session, str) and 1 <= len(session) <= 256, "SESSION_REQUIRED")
                subject = envelope["principal"]
                profile = coordinator.authenticate(auth, subject)
                body = coordinator.administer(profile, subject, envelope["request"])

        except OverlayError as exc:
            body = {"status": "error", "code": exc.code, "effects": exc.effects}
        except (TypeError, ValueError, KeyError, RecursionError):
            body = {"status": "error", "code": "INVALID_REQUEST", "effects": "none"}
        except sqlite3.Error:
            body = {"status": "error", "code": "OVERLAY_STORE_UNAVAILABLE", "effects": "none"}
        data = encode(body)
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Connection", "close")
        self.end_headers()
        try:
            self.wfile.write(data)
        except (BrokenPipeError, ConnectionResetError):
            pass  # A committed assertion is recovered by its original operation ID.

    def log_message(self, *_args):
        pass


class CoordinatorServer(ThreadingHTTPServer):
    # The exporting Java primary serves four reads at a time. Queue bursts at
    # the listener and bound active handlers, including their HTTP/SQLite work.
    request_queue_size = socket.SOMAXCONN

    def __init__(self, address, handler):
        super().__init__(address, handler)
        self.slots = threading.BoundedSemaphore(4)

    def process_request(self, request, client_address):
        self.slots.acquire()
        try:
            super().process_request(request, client_address)
        except BaseException:
            self.slots.release()
            raise

    def process_request_thread(self, request, client_address):
        try:
            super().process_request_thread(request, client_address)
        finally:
            self.slots.release()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("config", type=Path)
    args = parser.parse_args()
    os.umask(0o077)
    config = json.loads(args.config.read_text())
    with CoordinatorServer(("127.0.0.1", int(config["port"])), Handler) as server:
        server.coordinator = Coordinator(config)
        server.serve_forever()


if __name__ == "__main__":
    main()
