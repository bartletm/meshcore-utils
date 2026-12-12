"""Provision the MeshCore data source, dashboards, and alert rules in Grafana."""

import argparse
import base64
import json
import os
import stat
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

from psycopg.conninfo import conninfo_to_dict

from alerts import FOLDER, FOLDER_UID
from build import ROOT, SOURCE


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


class API:
    def __init__(self, base, authorization):
        self.base = base.rstrip("/")
        url = urllib.parse.urlsplit(self.base)
        if url.scheme not in ("http", "https") or not url.hostname or url.username or url.fragment or url.query:
            raise ValueError("invalid Grafana URL")
        self.headers = {"Authorization": authorization, "X-Grafana-Org-Id": "1"}
        self.client = urllib.request.build_opener(urllib.request.ProxyHandler({}), NoRedirect())

    def request(self, method, path, data=None, missing_ok=False, secret=False):
        headers = dict(self.headers)
        body = None
        if data is not None:
            headers["Content-Type"] = "application/json"
            body = json.dumps(data).encode()
        request = urllib.request.Request(self.base + path, body, headers, method=method)
        try:
            with self.client.open(request, timeout=20) as response:
                raw = response.read()
                return json.loads(raw) if raw else None
        except urllib.error.HTTPError as failure:
            if failure.code == 404 and missing_ok:
                return None
            detail = ""
            if not secret:
                try:
                    response = json.loads(failure.read(4096))
                    detail = str(response.get("message", ""))[:300]
                except (ValueError, AttributeError):
                    pass
            raise RuntimeError(f"Grafana {method} {path} returned {failure.code} {detail}") from None


def bootstrap(url, credential_file, token_file):
    if token_file.exists():
        return
    values = {}
    for line in credential_file.read_text().splitlines():
        key, separator, value = line.partition(":")
        if separator:
            values[key.strip().lower()] = value.strip().strip("`")
    basic = base64.b64encode(f'{values["username"]}:{values["password"]}'.encode()).decode()
    api = API(url, "Basic " + basic)
    name = "meshcore-provisioning"
    entries = api.request("GET", "/api/serviceaccounts/search?query=" + name)["serviceAccounts"]
    service = next((item for item in entries if item["name"] == name), None)
    if service is None:
        service = api.request("POST", "/api/serviceaccounts", {"name": name, "role": "Admin", "isDisabled": False})
    route = f'/api/serviceaccounts/{service["id"]}/tokens'
    response = api.request("POST", route, {"name": f"meshcore-provisioning-{os.urandom(5).hex()}",
                                             "secondsToLive": 30 * 86400}, secret=True)
    token_file.write_text(response["key"] + "\n")


def provision(api, connection, postgres_version):
    uid = SOURCE["uid"]
    path = f"/api/datasources/uid/{uid}"
    model = {
        "name": "MeshCore TimescaleDB", "type": "postgres", "uid": uid, "access": "proxy",
        "url": f'{connection["host"]}:{connection.get("port", 5432)}', "user": connection["user"],
        "jsonData": {"database": connection["dbname"], "sslmode": connection.get("sslmode", "verify-full"),
                     "postgresVersion": postgres_version, "timescaledb": True, "maxOpenConns": 10,
                     "maxIdleConns": 2, "connMaxLifetime": 900},
        "secureJsonData": {"password": connection["password"]},
    }
    if api.request("GET", path, missing_ok=True) is None:
        api.request("POST", "/api/datasources", model, secret=True)
    else:
        api.request("PUT", path, model, secret=True)
    health = api.request("GET", path + "/health")
    if health.get("status", "").lower() != "ok":
        raise RuntimeError("Grafana data source failed its health check")
    print("Data source healthy", flush=True)
    if api.request("GET", f"/api/folders/{FOLDER_UID}", missing_ok=True) is None:
        api.request("POST", "/api/folders", {"uid": FOLDER_UID, "title": FOLDER})
    for file in sorted((ROOT / "dashboards").glob("*.json")):
        model = json.loads(file.read_text())
        result = api.request("POST", "/api/dashboards/db", {"dashboard": model, "folderUid": FOLDER_UID, "overwrite": True})
        print(api.base + result["url"], flush=True)
    group = json.loads((ROOT/"meshcore-alerts.json").read_text())["groups"][0]
    rule_group = {
        "folderUid": FOLDER_UID, "title": group["name"], "interval": 60,
        "rules": [dict(rule, orgID=1, folderUID=FOLDER_UID, ruleGroup=group["name"])
                  for rule in group["rules"]],
    }
    api.request("PUT", f"/api/v1/provisioning/folder/{FOLDER_UID}/rule-groups/{group['name']}", rule_group)
    readback = api.request("GET", f"/api/v1/provisioning/folder/{FOLDER_UID}/rule-groups/{group['name']}")
    print(f'{len(readback["rules"])} alert rules provisioned', flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", required=True)
    parser.add_argument("--token-file", type=Path, required=True)
    parser.add_argument("--database-file", type=Path, required=True)
    parser.add_argument("--bootstrap-credentials", type=Path)
    parser.add_argument("--postgres-version", type=int, default=1600)
    args = parser.parse_args()
    os.umask(0o077)
    if args.bootstrap_credentials:
        bootstrap(args.url, args.bootstrap_credentials, args.token_file)
    if stat.S_IMODE(args.token_file.stat().st_mode) & 0o077:
        raise ValueError("Grafana token file must be private")
    api = API(args.url, "Bearer " + args.token_file.read_text().strip())
    provision(api, conninfo_to_dict(args.database_file.read_text().strip()), args.postgres_version)


if __name__ == "__main__":
    main()
