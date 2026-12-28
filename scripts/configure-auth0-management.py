#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
# Copyright (c) 2026 Robyn Kirkman
"""Configure one existing N2 Auth0 API; snapshots contain private provider data.

The execute-subject list must come from the current server admission configuration.
The admin-subject list is an explicit administrator decision, never an email lookup.
This script does not broaden server admission or change other APIs, Actions, or clients.
"""
import argparse
import json
import os
from pathlib import Path
import subprocess
from urllib.parse import quote


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cli", default="auth0")
    parser.add_argument("--resource", required=True)
    parser.add_argument("--execute-subject", action="append", required=True)
    parser.add_argument("--admin-subject", action="append", required=True)
    parser.add_argument("--snapshot-directory", type=Path, required=True)
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args()
    if not set(args.admin_subject) <= set(args.execute_subject):
        parser.error("Administrators must already be admitted execute subjects")
    os.umask(0o077)
    directory = args.snapshot_directory
    directory.mkdir(parents=True, exist_ok=False)

    def api(method, route, data=None, query=()):
        command = [args.cli, "api", method, route]
        if data is not None:
            command += ["--data", json.dumps(data)]
        for item in query:
            command += ["-q", item]
        result = subprocess.run(command, capture_output=True, text=True)
        if result.returncode:
            raise RuntimeError(
                f'Auth0 {method} {route.split("/")[0]} failed; inspect CLI authentication/permissions'
            )
        return json.loads(result.stdout) if result.stdout.strip() else None

    def all_rows(route):
        rows = []
        for page in range(100):
            batch = api("get", route, query=(f"page={page}", "per_page=100"))
            if not isinstance(batch, list):
                raise RuntimeError("Unexpected paginated provider response")
            rows.extend(batch)
            if len(batch) < 100:
                return rows
        raise RuntimeError("Provider listing incomplete; no mutation attempted")

    resources = all_rows("resource-servers")
    grants = all_rows("client-grants")
    matching = [r for r in resources if r["identifier"] == args.resource]
    if len(matching) != 1:
        raise RuntimeError("Exactly one existing target resource required")
    resource = matching[0]
    target_grants = [g for g in grants if g["audience"] == args.resource]
    if not target_grants or any(g.get("subject_type") != "user" for g in target_grants):
        raise RuntimeError("Review target application grants before changing policy")
    users = {}
    for subject in args.execute_subject:
        users[subject] = all_rows("users/" + quote(subject, safe="") + "/permissions")
    before = {
        "resources": resources,
        "grants": grants,
        "users": users,
        "execute_subjects": args.execute_subject,
        "admin_subjects": args.admin_subject,
        "target": args.resource,
    }
    (directory / "before.json").write_text(json.dumps(before, indent=2))
    scopes = list(resource.get("scopes", []))
    if not any(s["value"] == "graph:execute" for s in scopes):
        raise RuntimeError("Target graph:execute scope is missing")
    if not any(s["value"] == "graph:manage" for s in scopes):
        scopes.append(
            {
                "value": "graph:manage",
                "description": "Administratively inspect and manage the configured graph",
            }
        )
    plan = {
        "resource_id": resource["id"],
        "scopes": scopes,
        "enforce_policies": True,
        "grants": [
            {"id": g["id"], "scope": sorted(set(g["scope"]) | {"graph:manage"})}
            for g in target_grants
        ],
    }
    (directory / "plan.json").write_text(json.dumps(plan, indent=2))
    if not args.apply:
        print("Prepared scoped Auth0 plan and rollback snapshot; no changes applied.")
        return
    # Install user permissions BEFORE enabling RBAC, preserving execute admission.
    api("patch", "resource-servers/" + resource["id"], {"scopes": scopes})
    for subject in args.execute_subject:
        names = ["graph:execute"] + (
            ["graph:manage"] if subject in args.admin_subject else []
        )
        api(
            "post",
            "users/" + quote(subject, safe="") + "/permissions",
            {
                "permissions": [
                    {"resource_server_identifier": args.resource, "permission_name": n}
                    for n in names
                ]
            },
        )
    api("patch", "resource-servers/" + resource["id"], {"enforce_policies": True})
    for grant in plan["grants"]:
        api("patch", "client-grants/" + grant["id"], {"scope": grant["scope"]})
    after_resources, after_grants = all_rows("resource-servers"), all_rows(
        "client-grants"
    )
    after_users = {
        s: all_rows("users/" + quote(s, safe="") + "/permissions") for s in users
    }
    after = {"resources": after_resources, "grants": after_grants, "users": after_users}
    (directory / "after.json").write_text(json.dumps(after, indent=2))
    expected_resources = [
        (
            dict(r, scopes=scopes, enforce_policies=True)
            if r["id"] == resource["id"]
            else r
        )
        for r in resources
    ]
    # Provider can materialize default fields on a patch; assert all pre-existing fields,
    # allowing only the intended scope and RBAC values to change.
    for old, new in zip(
        sorted(expected_resources, key=lambda r: r["id"]),
        sorted(after_resources, key=lambda r: r["id"]),
    ):
        if old["id"] != new["id"] or any(new.get(k) != v for k, v in old.items()):
            raise RuntimeError(
                "Resource preserved-state verification failed; reconcile before any retry"
            )
    desired = {g["id"]: g["scope"] for g in plan["grants"]}
    for old in grants:
        new = next(g for g in after_grants if g["id"] == old["id"])
        for key, value in old.items():
            if new.get(key) != (
                desired[old["id"]] if key == "scope" and old["id"] in desired else value
            ):
                raise RuntimeError("Grant preserved-state verification failed")
    if len(resources) != len(after_resources) or len(grants) != len(after_grants):
        raise RuntimeError("Unexpected resource or grant membership change")
    for subject, permissions in after_users.items():
        names = {
            p["permission_name"]
            for p in permissions
            if p["resource_server_identifier"] == args.resource
        }
        if "graph:execute" not in names or ("graph:manage" in names) != (
            subject in args.admin_subject
        ):
            raise RuntimeError("User entitlement verification failed")
    receipt = {
        "resource_id": resource["id"],
        "rbac_enforced": True,
        "admin_subject_count": len(args.admin_subject),
        "execute_subject_count": len(args.execute_subject),
        "changed_user_grant_count": len(target_grants),
        "unrelated_resources_and_grants_preserved": True,
    }
    (directory / "receipt.json").write_text(json.dumps(receipt, indent=2))
    print(json.dumps(receipt))


if __name__ == "__main__":
    main()
