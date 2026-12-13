#!/usr/bin/env python3
"""Declarative, idempotent Apache Ranger initializer for Lakehouse .

Reads infrastructure/ranger/ranger_config.json and .env, then synchronizes:
  1. Ranger users (non-admin accounts matching Trino users + policy reader)
  2. Ranger services (lakehouse_tag and lakehouse_trino)
  3. Job roles & Functional roles (with automatic function <- job role nesting)
  4. Security Zones (Bronze, Silver, Gold with zone admins + tagService binding)
  5. Trino Resource Policies (Access + Row-Level Filters across Unzoned & Zones)
  6. Service Tags (simulated external tag sync via importservicetags) & Tag Masking Policies

Usage:
  python scripts/init_ranger.py
  python scripts/init_ranger.py --prune
  python scripts/init_ranger.py --dry-run
"""

from __future__ import annotations

import argparse
import base64
import json
import os
import sys
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_CONFIG_PATH = REPO_ROOT / "infrastructure" / "ranger" / "ranger_config.json"
DEFAULT_ENV_PATH = REPO_ROOT / ".env"

# Legacy policy names from initial setup that conflict with new role/tag-based policies
LEGACY_POLICY_PREFIXES = ("airflow_", "analyst_")


def load_dotenv(path: Path) -> dict[str, str]:
    values: dict[str, str] = {}
    if not path.exists():
        return values
    for raw_line in path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, val = line.split("=", 1)
        values[key.strip()] = val.strip()
    return values


class RangerClient:
    def __init__(self, base_url: str, username: str, password: str, dry_run: bool = False) -> None:
        self.base_url = base_url.rstrip("/")
        self.dry_run = dry_run
        token = base64.b64encode(f"{username}:{password}".encode("utf-8")).decode("ascii")
        self._headers = {
            "Authorization": f"Basic {token}",
            "Accept": "application/json",
        }

    def request(
        self,
        method: str,
        path: str,
        body: Any = None,
        allow_404: bool = False,
    ) -> Any:
        url = f"{self.base_url}{path}"
        if self.dry_run and method != "GET":
            print(f"  [DRY-RUN] {method} {path}")
            return body
        headers = dict(self._headers)
        data = None
        if body is not None:
            headers["Content-Type"] = "application/json"
            data = json.dumps(body).encode("utf-8")
        req = urllib.request.Request(url, data=data, headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=20) as resp:
                raw = resp.read().decode("utf-8").strip()
                if not raw:
                    return None
                try:
                    return json.loads(raw)
                except json.JSONDecodeError:
                    return raw
        except urllib.error.HTTPError as exc:
            err_body = exc.read().decode("utf-8", errors="replace")
            if allow_404 and exc.code == 404:
                return None
            raise RuntimeError(f"Ranger API {method} {path} failed (HTTP {exc.code}): {err_body}") from exc


def ensure_users(client: RangerClient, users_cfg: list[dict[str, Any]], env: dict[str, str]) -> None:
    print("\n=== 1. Syncing Ranger Users ===")
    existing = client.request("GET", "/service/xusers/users?pageSize=200")
    by_name = {u["name"]: u for u in existing.get("vXUsers", [])}

    # Default strong password meeting Ranger 2.9 complexity rules (used only for newly created Ranger UI users)
    fallback_pw = env.get("RANGER_DEFAULT_USER_PASSWORD") or env.get("RANGER_DB_PASSWORD", "RangerUser123!")

    for u in users_cfg:
        name = u["name"]
        if name in by_name:
            print(f"  [OK] User '{name}' already exists (id={by_name[name]['id']})")
            continue
        pw_env = u.get("password_env")
        password = env.get(pw_env) if pw_env else fallback_pw
        if not password:
            raise RuntimeError(f"Missing password env '{pw_env}' for Ranger user '{name}'.")
        payload = {
            "name": name,
            "firstName": u.get("firstName", name),
            "lastName": u.get("lastName", ""),
            "description": u.get("description", ""),
            "password": password,
            "userRoleList": ["ROLE_USER"],
            "status": 1,
            "isVisible": 1,
        }
        created = client.request("POST", "/service/xusers/secure/users", payload)
        uid = created.get("id") if isinstance(created, dict) else "?"
        print(f"  [CREATED] User '{name}' (id={uid})")


def ensure_services(client: RangerClient, cfg: dict[str, Any], env: dict[str, str]) -> None:
    print("\n=== 2. Syncing Ranger Services (Tag + Trino) ===")
    reader_user = env.get("RANGER_POLICY_USER", "trino_policy_reader")

    # 2a. Tag service
    tag_cfg = cfg["services"]["tag_service"]
    tag_name = tag_cfg["name"]
    tag_admins_csv = ",".join(tag_cfg.get("service_admins", []))
    tag_svc = client.request("GET", f"/service/public/v2/api/service/name/{tag_name}", allow_404=True)
    if tag_svc is None:
        tag_payload = {
            "type": "tag",
            "name": tag_name,
            "displayName": tag_cfg.get("displayName", tag_name),
            "description": tag_cfg.get("description", ""),
            "isEnabled": True,
            "configs": {
                "policy.download.auth.users": reader_user,
                "tag.download.auth.users": reader_user,
                "service.admin.users": tag_admins_csv,
                "ranger.plugin.audit.filters": "[ {'accessResult': 'DENIED', 'isAudited': true} ]",
            },
        }
        created = client.request("POST", "/service/public/v2/api/service", tag_payload)
        print(f"  [CREATED] Tag service '{tag_name}' (id={created.get('id') if isinstance(created, dict) else '?'})")
    else:
        tag_svc["displayName"] = tag_cfg.get("displayName", tag_name)
        tag_svc["description"] = tag_cfg.get("description", "")
        tag_svc.setdefault("configs", {})["policy.download.auth.users"] = reader_user
        tag_svc["configs"]["tag.download.auth.users"] = reader_user
        if tag_admins_csv:
            tag_svc["configs"]["service.admin.users"] = tag_admins_csv
        client.request("PUT", f"/service/public/v2/api/service/{tag_svc['id']}", tag_svc)
        print(f"  [UPDATED] Tag service '{tag_name}' (id={tag_svc['id']}, serviceAdmins='{tag_admins_csv}')")

    # 2b. Trino service
    trino_cfg = cfg["services"]["trino_service"]
    trino_name = trino_cfg["name"]
    trino_svc = client.request("GET", f"/service/public/v2/api/service/name/{trino_name}", allow_404=True)
    superusers_csv = ",".join(trino_cfg.get("superusers", []))
    service_admins_csv = ",".join(trino_cfg.get("service_admins", []))

    if trino_svc is None:
        trino_payload = {
            "type": "trino",
            "name": trino_name,
            "displayName": trino_cfg.get("displayName", trino_name),
            "description": trino_cfg.get("description", ""),
            "tagService": tag_name,
            "isEnabled": True,
            "configs": {
                "username": trino_cfg.get("jdbc_username", "platform_admin"),
                "password": env.get("TRINO_PLATFORM_ADMIN_PASSWORD", "changeme"),
                "jdbc.driverClassName": trino_cfg.get("jdbc_driver", "io.trino.jdbc.TrinoDriver"),
                "jdbc.url": trino_cfg.get("jdbc_url_base", "jdbc:trino://trino:8443?SSL=true"),
                "ranger.plugin.super.users": superusers_csv,
                "service.admin.users": service_admins_csv,
                "policy.download.auth.users": reader_user,
                "tag.download.auth.users": reader_user,
                "ranger.plugin.audit.filters": trino_cfg["audit_filters"],
            },
        }
        created = client.request("POST", "/service/public/v2/api/service", trino_payload)
        print(f"  [CREATED] Trino service '{trino_name}' (id={created.get('id') if isinstance(created, dict) else '?'})")
    else:
        trino_svc["displayName"] = trino_cfg.get("displayName", trino_name)
        trino_svc["description"] = trino_cfg.get("description", "")
        trino_svc["tagService"] = tag_name
        configs = trino_svc.setdefault("configs", {})
        configs["username"] = trino_cfg.get("jdbc_username", "platform_admin")
        configs["jdbc.driverClassName"] = trino_cfg.get("jdbc_driver", "io.trino.jdbc.TrinoDriver")
        # Preserve existing JDBC URL (e.g. with SSLTrustStorePath/Password) if already configured, just strip whitespace
        existing_jdbc = (configs.get("jdbc.url") or "").strip()
        configs["jdbc.url"] = existing_jdbc or trino_cfg.get("jdbc_url_base", "jdbc:trino://trino:8443?SSL=true")
        configs["ranger.plugin.super.users"] = superusers_csv
        configs["service.admin.users"] = service_admins_csv
        configs["policy.download.auth.users"] = reader_user
        configs["tag.download.auth.users"] = reader_user
        configs["ranger.plugin.audit.filters"] = trino_cfg["audit_filters"]
        client.request("PUT", f"/service/public/v2/api/service/{trino_svc['id']}", trino_svc)
        print(
            f"  [UPDATED] Trino service '{trino_name}' (id={trino_svc['id']}, "
            f"superusers='{superusers_csv}', serviceAdmins='{service_admins_csv}', tagService='{tag_name}')"
        )


def ensure_roles(client: RangerClient, cfg: dict[str, Any], prune: bool = False) -> None:
    print("\n=== 3. Syncing Job Roles & Functional Roles (Nested RBAC) ===")
    existing_list = client.request("GET", "/service/public/v2/api/roles") or []
    existing_by_name = {r["name"]: r for r in existing_list}

    # Build reverse mapping: function_role -> list of job_roles that inherit it.
    # In Ranger, if job_role is listed in fn_role.roles, every member of job_role
    # automatically inherits policies bound to fn_role.
    fn_members: dict[str, list[str]] = {fn["name"]: [] for fn in cfg["function_roles"]}
    for job in cfg["job_roles"]:
        for fn_name in job.get("functions", []):
            if fn_name not in fn_members:
                raise ValueError(f"Job role '{job['name']}' references unknown function role '{fn_name}'.")
            fn_members[fn_name].append(job["name"])

    # Pass 1: Ensure all Job Roles exist with their users
    for job in cfg["job_roles"]:
        name = job["name"]
        users_members = [{"name": u, "isAdmin": False} for u in job.get("users", [])]
        if name not in existing_by_name:
            payload = {
                "name": name,
                "description": job.get("description", ""),
                "users": users_members,
                "groups": [],
                "roles": [],
            }
            created = client.request("POST", "/service/public/v2/api/roles", payload)
            existing_by_name[name] = created or payload
            print(f"  [CREATED] Job role '{name}' (users={job.get('users', [])})")
        else:
            role_obj = existing_by_name[name]
            role_obj["description"] = job.get("description", "")
            role_obj["users"] = users_members
            role_obj["roles"] = []
            updated = client.request("PUT", f"/service/public/v2/api/roles/{role_obj['id']}", role_obj)
            existing_by_name[name] = updated or role_obj
            print(f"  [UPDATED] Job role '{name}' (users={job.get('users', [])})")

    # Pass 2: Ensure all Functional Roles exist and contain their member Job Roles
    for fn in cfg["function_roles"]:
        name = fn["name"]
        role_members = [{"name": jname, "isAdmin": False} for jname in sorted(set(fn_members[name]))]
        if name not in existing_by_name:
            payload = {
                "name": name,
                "description": fn.get("description", ""),
                "users": [],
                "groups": [],
                "roles": role_members,
            }
            created = client.request("POST", "/service/public/v2/api/roles", payload)
            existing_by_name[name] = created or payload
            print(f"  [CREATED] Function role '{name}' <- {[r['name'] for r in role_members]}")
        else:
            role_obj = existing_by_name[name]
            role_obj["description"] = fn.get("description", "")
            role_obj["users"] = []
            role_obj["roles"] = role_members
            updated = client.request("PUT", f"/service/public/v2/api/roles/{role_obj['id']}", role_obj)
            existing_by_name[name] = updated or role_obj
            print(f"  [UPDATED] Function role '{name}' <- {[r['name'] for r in role_members]}")

    # Pass 3: Optionally prune unmanaged roles (safe after Pass 2 removes references from fn_* roles)
    if prune:
        managed_roles = {j["name"] for j in cfg["job_roles"]} | {f["name"] for f in cfg["function_roles"]}
        for rname, robj in list(existing_by_name.items()):
            if rname not in managed_roles:
                client.request("DELETE", f"/service/public/v2/api/roles/{robj['id']}")
                print(f"  [PRUNED] Role '{rname}' (id={robj['id']})")


def ensure_security_zones(client: RangerClient, cfg: dict[str, Any]) -> None:
    print("\n=== 4. Syncing Security Zones (Bronze, Silver, Gold) ===")
    trino_svc = cfg["services"]["trino_service"]["name"]
    tag_svc = cfg["services"]["tag_service"]["name"]
    existing_zones = client.request("GET", "/service/public/v2/api/zones") or []
    by_name = {z["name"]: z for z in existing_zones}

    for z in cfg["security_zones"]:
        zname = z["name"]
        payload = {
            "name": zname,
            "description": z.get("description", ""),
            "adminUsers": z.get("adminUsers", ["admin"]),
            "adminUserGroups": [],
            "adminRoles": z.get("adminRoles", []),
            "auditUsers": z.get("auditUsers", ["admin"]),
            "auditUserGroups": [],
            "auditRoles": z.get("auditRoles", []),
            "tagServices": [tag_svc],
            "services": {
                trino_svc: {
                    "resources": [
                        {
                            "catalog": ["iceberg"],
                            "schema": z["trino_schemas"],
                        }
                    ]
                }
            },
        }
        if zname not in by_name:
            created = client.request("POST", "/service/public/v2/api/zones", payload)
            zid = created.get("id") if isinstance(created, dict) else "?"
            print(f"  [CREATED] Zone '{zname}' (id={zid}, schemas={z['trino_schemas']}, adminRoles={z['adminRoles']})")
        else:
            existing = by_name[zname]
            payload["id"] = existing["id"]
            payload["guid"] = existing.get("guid")
            client.request("PUT", f"/service/public/v2/api/zones/{existing['id']}", payload)
            print(f"  [UPDATED] Zone '{zname}' (id={existing['id']}, schemas={z['trino_schemas']}, adminRoles={z['adminRoles']})")


def _build_resources_map(raw_res: dict[str, list[str]]) -> dict[str, dict[str, Any]]:
    return {
        k: {"values": v, "isExcludes": False, "isRecursive": False}
        for k, v in raw_res.items()
    }


def _upsert_policy(
    client: RangerClient,
    existing_by_key: dict[tuple[str, str], dict[str, Any]],
    payload: dict[str, Any],
) -> None:
    key = (payload.get("zoneName") or "", payload["name"])
    zone_label = payload.get("zoneName") or "Unzoned"
    if key in existing_by_key:
        existing = existing_by_key[key]
        payload["id"] = existing["id"]
        payload["guid"] = existing.get("guid")
        client.request("PUT", f"/service/public/v2/api/policy/{existing['id']}", payload)
        print(f"  [UPDATED] [{zone_label}] {payload['name']} (id={existing['id']})")
    else:
        created = client.request("POST", "/service/public/v2/api/policy", payload)
        pid = created.get("id") if isinstance(created, dict) else "?"
        print(f"  [CREATED] [{zone_label}] {payload['name']} (id={pid})")


def _fetch_all_policies_for_service(
    client: RangerClient, service_name: str, zone_names: list[str]
) -> list[dict[str, Any]]:
    seen: dict[int, dict[str, Any]] = {}
    # Unzoned policies
    for p in client.request("GET", f"/service/public/v2/api/service/{service_name}/policy") or []:
        seen[p["id"]] = p
    # Zoned policies
    for zn in zone_names:
        if not zn:
            continue
        q = urllib.parse.urlencode({"zoneName": zn})
        for p in client.request("GET", f"/service/public/v2/api/service/{service_name}/policy?{q}") or []:
            seen[p["id"]] = p
    return list(seen.values())


def ensure_trino_policies(client: RangerClient, cfg: dict[str, Any], prune: bool) -> None:
    print("\n=== 5. Syncing Trino Resource Policies (Access + Row-Level Filters) ===")
    trino_svc = cfg["services"]["trino_service"]["name"]
    zone_names = [z["name"] for z in cfg["security_zones"]]
    existing = _fetch_all_policies_for_service(client, trino_svc, zone_names)
    existing_by_key = {(p.get("zoneName") or "", p["name"]): p for p in existing}

    managed_keys = {(p.get("zoneName") or "", p["name"]) for p in cfg["trino_policies"]}

    # Prune unmanaged policies (default auto-generated "all - *" policies & legacy user-bound policies)
    # FIRST so they don't collide on resource signatures and the UI stays spotless.
    if prune:
        pruned_count = 0
        for (zn, pname), pol in list(existing_by_key.items()):
            if (zn, pname) in managed_keys:
                continue
            client.request("DELETE", f"/service/public/v2/api/policy/{pol['id']}")
            del existing_by_key[(zn, pname)]
            pruned_count += 1
        print(f"  [PRUNED] Removed {pruned_count} unmanaged/default Trino policy(ies)")

    for p in cfg["trino_policies"]:
        zone_name = p.get("zoneName", "")
        payload: dict[str, Any] = {
            "service": trino_svc,
            "name": p["name"],
            "description": p.get("description", ""),
            "isEnabled": True,
            "isAuditEnabled": True,
            "policyType": p["policyType"],
            "policyPriority": 0,
            "resources": _build_resources_map(p["resources"]),
        }
        if zone_name:
            payload["zoneName"] = zone_name

        if p["policyType"] == 0:
            payload["policyItems"] = [
                {
                    "roles": item.get("roles", []),
                    "users": item.get("users", []),
                    "groups": item.get("groups", []),
                    "accesses": [{"type": a, "isAllowed": True} for a in item["accesses"]],
                    "delegateAdmin": item.get("delegateAdmin", False),
                }
                for item in p.get("policyItems", [])
            ]
        elif p["policyType"] == 2:
            payload["rowFilterPolicyItems"] = [
                {
                    "roles": item.get("roles", []),
                    "users": item.get("users", []),
                    "groups": item.get("groups", []),
                    "accesses": [{"type": a, "isAllowed": True} for a in item["accesses"]],
                    "rowFilterInfo": {"filterExpr": item["filterExpr"]},
                    "delegateAdmin": False,
                }
                for item in p.get("rowFilterPolicyItems", [])
            ]

        # When --prune is not used, merge into default "all - queryid" if present to avoid resource collision
        if zone_name == "" and p["name"] == "fn_trino_access_queryid" and ("", "all - queryid") in existing_by_key:
            default_q = existing_by_key[("", "all - queryid")]
            default_q["policyItems"] = [
                {
                    "roles": ["fn_trino_access"],
                    "accesses": [{"type": "execute", "isAllowed": True}],
                    "delegateAdmin": False,
                }
            ]
            client.request("PUT", f"/service/public/v2/api/policy/{default_q['id']}", default_q)
            print(f"  [UPDATED] [Unzoned] all - queryid (id={default_q['id']}, merged fn_trino_access)")
            continue

        _upsert_policy(client, existing_by_key, payload)


def sync_service_tags_and_policies(client: RangerClient, cfg: dict[str, Any]) -> None:
    print("\n=== 6. Syncing Service Tags (Simulated TagSync) & Tag Masking Policies ===")
    trino_svc = cfg["services"]["trino_service"]["name"]
    tag_svc = cfg["services"]["tag_service"]["name"]
    tags_cfg = cfg["tags"]

    # 6a. Push tag definitions & column-to-tag bindings via Ranger's importservicetags API
    tag_defs: dict[str, Any] = {}
    tags_map: dict[str, Any] = {}
    tag_id_by_name: dict[str, int] = {}
    for idx, tdef in enumerate(tags_cfg["definitions"], start=1):
        tag_id_by_name[tdef["name"]] = idx
        tag_defs[str(idx)] = {
            "id": idx,
            "name": tdef["name"],
            "source": "lakehouse-iac",
            "attributeDefs": [],
        }
        tags_map[str(idx)] = {
            "id": idx,
            "type": tdef["name"],
            "owner": 0,
            "attributes": {},
        }

    service_resources: list[dict[str, Any]] = []
    resource_to_tag_ids: dict[str, list[int]] = {}
    for idx, col_bind in enumerate(tags_cfg["tagged_columns"], start=1):
        service_resources.append(
            {
                "id": idx,
                "serviceName": trino_svc,
                "resourceElements": {
                    "catalog": {"values": [col_bind["catalog"]]},
                    "schema": {"values": [col_bind["schema"]]},
                    "table": {"values": [col_bind["table"]]},
                    "column": {"values": [col_bind["column"]]},
                },
            }
        )
        resource_to_tag_ids[str(idx)] = [tag_id_by_name[col_bind["tag"]]]

    service_tags_payload = {
        "op": "add_or_update",
        "serviceName": trino_svc,
        "tagDefinitions": tag_defs,
        "tags": tags_map,
        "serviceResources": service_resources,
        "resourceToTagIds": resource_to_tag_ids,
    }
    client.request("PUT", "/service/tags/importservicetags", service_tags_payload)
    print(
        f"  [SYNCED] Imported {len(tag_defs)} tag definition(s) and "
        f"{len(service_resources)} tagged column(s) into '{trino_svc}'"
    )

    # 6b. Upsert Tag Masking policies in Unzoned + Silver + Gold zones
    zones = tags_cfg.get("apply_in_zones", ["", "Silver", "Gold"])
    existing = _fetch_all_policies_for_service(client, tag_svc, [z for z in zones if z])
    existing_by_key = {(p.get("zoneName") or "", p["name"]): p for p in existing}

    for zname in zones:
        for tdef in tags_cfg["definitions"]:
            pname = f"mask_{tdef['name'].lower()}"
            payload: dict[str, Any] = {
                "service": tag_svc,
                "name": pname,
                "description": tdef.get("description", ""),
                "isEnabled": True,
                "isAuditEnabled": True,
                "policyType": 1,
                "policyPriority": 0,
                "resources": {
                    "tag": {"values": [tdef["name"]], "isExcludes": False, "isRecursive": False}
                },
                "dataMaskPolicyItems": [
                    {
                        "roles": tags_cfg["mask_roles"],
                        "accesses": [{"type": "trino:select", "isAllowed": True}],
                        "dataMaskInfo": {"dataMaskType": tdef["maskType"]},
                        "delegateAdmin": False,
                    }
                ],
            }
            if zname:
                payload["zoneName"] = zname
            _upsert_policy(client, existing_by_key, payload)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Idempotent Apache Ranger IaC initializer")
    parser.add_argument("--config", type=Path, default=DEFAULT_CONFIG_PATH, help="Path to ranger_config.json")
    parser.add_argument("--env-file", type=Path, default=DEFAULT_ENV_PATH, help="Path to .env file")
    parser.add_argument("--ranger-url", default="http://127.0.0.1:6080", help="Ranger Admin base URL")
    parser.add_argument("--prune", action="store_true", help="Delete legacy airflow_*/analyst_* user-bound policies")
    parser.add_argument("--dry-run", action="store_true", help="Print actions without mutating Ranger")
    args = parser.parse_args(argv)

    env = dict(os.environ)
    env.update(load_dotenv(args.env_file))

    admin_password = env.get("RANGER_DB_PASSWORD")
    if not admin_password:
        print("ERROR: RANGER_DB_PASSWORD not found in environment or .env", file=sys.stderr)
        return 1

    cfg = json.loads(args.config.read_text(encoding="utf-8"))
    client = RangerClient(args.ranger_url, "admin", admin_password, dry_run=args.dry_run)

    ensure_users(client, cfg["users"], env)
    ensure_services(client, cfg, env)
    ensure_roles(client, cfg, prune=args.prune)
    ensure_security_zones(client, cfg)
    ensure_trino_policies(client, cfg, prune=args.prune)
    sync_service_tags_and_policies(client, cfg)

    print("\nRanger initialization completed successfully.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
