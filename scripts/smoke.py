#!/usr/bin/env python3
"""Exercise the public HTTP data and control planes with synthetic bytes."""

import argparse
from hashlib import sha256
from http.client import HTTPConnection
import json
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
from time import monotonic, sleep


def call(connection, verb, path, token, data=None, headers=None):
    request_headers = {"Authorization": f"Bearer budgetcable-demo-{token}"}
    request_headers.update(headers or {})
    if isinstance(data, dict):
        data = json.dumps(data).encode()
        request_headers["Content-Type"] = "application/json"
    connection.request(verb, path, data, request_headers)
    response = connection.getresponse()
    content = response.read()
    if response.getheader("Content-Type", "").startswith("application/json") and content:
        content = json.loads(content)
    return response.status, dict(response.getheaders()), content


def wait_ready(path, process):
    expiry = monotonic() + 10
    while monotonic() < expiry and process.poll() is None:
        if path.exists():
            return json.loads(path.read_text())
        sleep(0.02)
    raise AssertionError("the service did not announce its two listeners")


def run(data, admin, pid):
    left = bytes(range(256)) * 17
    right = b"Bc_DATA" * 141
    for content in (left, right):
        digest = sha256(content).hexdigest()
        route = "/v1/alpha/objects/" + digest
        assert call(data, "PUT", route, "alpha", content)[0] == 201
        assert call(data, "PUT", route, "alpha", content)[0] == 200
        assert call(data, "HEAD", route, "bravo")[0] == 401
    draft = {
        "name": "sample",
        "segments": [
            {"object": sha256(left).hexdigest(), "offset": 3, "length": 863},
            {"object": sha256(right).hexdigest(), "offset": 21, "length": 403},
        ],
    }
    status, _, manifest = call(data, "POST", "/v1/alpha/plans", "alpha", draft)
    assert status == 201 and manifest["size"] == 1266
    assert call(data, "POST", "/v1/alpha/plans", "alpha", draft)[0] == 200
    export = "/v1/alpha/exports/sample"
    status, headers, actual = call(data, "GET", export, "alpha")
    want = left[3:866] + right[21:424]
    assert status == 200 and actual == want
    session = headers["X-Export-Session"]
    tag = headers["Etag"]
    status, _, receipt = call(data, "GET", f"/v1/alpha/sessions/{session}", "alpha")
    assert status == 200 and receipt["identity"] == manifest["identity"]
    if receipt["state"] != "complete":
        expiry = monotonic() + 3
        while receipt["state"] == "streaming" and monotonic() < expiry:
            sleep(0.02)
            _, _, receipt = call(data, "GET", f"/v1/alpha/sessions/{session}", "alpha")
    assert receipt["state"] == "complete" and receipt["written_bytes"] == len(want)
    assert call(data, "GET", f"/v1/bravo/sessions/{session}", "bravo")[0] == 404
    status, headers, partial = call(data, "GET", export, "alpha",
                                   headers={"Range": "bytes=861-866", "If-Range": tag})
    assert status == 206 and headers["Content-Range"] == "bytes 861-866/1266"
    assert partial == want[861:867]
    assert call(data, "HEAD", export, "alpha", headers={"Range": "bytes=-4"})[0] == 206
    assert call(data, "GET", export, "alpha", headers={"If-None-Match": tag})[0] == 304
    assert call(data, "GET", export, "alpha", headers={"Range": "bytes=9999-"})[0] == 416
    status, _, verified = call(data, "POST", "/v1/alpha/plans/sample/verify", "alpha",
                                {"mode": "sha256"}, {"If-Match": tag})
    assert status == 200 and verified["complete"] and verified["healthy"]
    assert verified["checked_bytes"] == len(left) + len(right)

    address = "/admin/v1/policy"
    _, _, before = call(admin, "GET", address, "admin")
    cfg = before["config"]
    cfg["transfer"]["window_chunks"] = 2
    cas = {"If-Match": f'"{before["revision"]}"'}
    status, _, preview = call(admin, "POST", address + "/preview", "admin", cfg, cas)
    assert status == 200 and preview["changed"] == ["transfer"]
    assert call(admin, "GET", address, "admin")[2]["revision"] == before["revision"]
    status, _, changed = call(admin, "PUT", address, "admin", cfg, cas)
    assert status == 200 and changed["revision"] == before["revision"] + 1
    assert call(admin, "PUT", address, "admin", cfg, cas)[0] == 412
    assert call(data, "GET", export, "alpha")[1]["X-Policy-Revision"] == str(changed["revision"])
    status, _, restored = call(admin, "POST", address + "/restore", "admin",
                                {"revision": before["revision"]},
                                {"If-Match": f'"{changed["revision"]}"'})
    assert status == 200 and restored["restored_from"] == before["revision"]
    _, _, sample = call(admin, "GET", "/admin/v1/resources", "admin")
    assert sample["process"]["pid"] == pid and sample["generation"] >= 1
    _, _, status_view = call(admin, "GET", "/admin/v1/status", "admin")
    assert status_view["pid"] == pid and status_view["admission"]["revision"] == restored["revision"]
    return {"pid": pid, "revision": restored["revision"], "length": len(want),
            "digest": sha256(want).hexdigest(), "result": "public smoke passed"}


def start(binary, root, ready_path):
    process = subprocess.Popen([str(binary.resolve()), "-demo", "-root", str(root),
                                "-data", "127.0.0.1:0", "-admin", "127.0.0.1:0",
                                "-ready-file", str(ready_path)])
    info = wait_ready(ready_path, process)
    return process, info


def stop(process):
    data = admin = None
    if process.poll() is None:
        process.terminate()
        try:
            process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()


def restart_policy(binary, root, expected_export):
    """Apply a policy, restart, then prove the acknowledged revision survived.

    The first run publishes a new revision by changing window_chunks. After the
    restart the current revision must still be that revision, the pre-update
    revision must stay stale, retained history must remain explainable, and
    published artifacts must still be readable under the restored policy.
    """
    store = Path(root) / "store"
    ready = Path(root) / "ready.json"
    ready.unlink(missing_ok=True)
    process, info = start(binary, store, ready)
    data = HTTPConnection(info["data"], timeout=4)
    admin = HTTPConnection(info["admin"], timeout=4)
    try:
        _, _, before = call(admin, "GET", "/admin/v1/policy", "admin")
        cfg = before["config"]
        cfg["transfer"]["window_chunks"] = 2
        status, _, accepted = call(admin, "PUT", "/admin/v1/policy", "admin", cfg,
                                   {"If-Match": f'"{before["revision"]}"'})
        assert status == 200 and accepted["revision"] == before["revision"] + 1
        stale_guard = f'"{before["revision"]}"'
        current_guard = f'"{accepted["revision"]}"'
    finally:
        data.close()
        admin.close()
        stop(process)

    ready.unlink(missing_ok=True)
    process, info = start(binary, store, ready)
    data = HTTPConnection(info["data"], timeout=4)
    admin = HTTPConnection(info["admin"], timeout=4)
    try:
        status, headers, after = call(admin, "GET", "/admin/v1/policy", "admin")
        assert status == 200
        assert after["revision"] == accepted["revision"], (after["revision"], accepted["revision"])
        assert after["config"]["transfer"]["window_chunks"] == 2
        assert headers["Etag"] == current_guard
        status, _, history = call(admin, "GET", "/admin/v1/policy/history", "admin")
        assert status == 200
        revisions = [row["revision"] for row in history]
        assert revisions[:2] == [accepted["revision"], before["revision"]], revisions
        status, _, _ = call(admin, "PUT", "/admin/v1/policy", "admin", cfg, {"If-Match": stale_guard})
        assert status == 412, "pre-update credential became valid after restart"
        status, _, old = call(admin, "GET", "/admin/v1/policy/history/" + str(before["revision"]), "admin")
        assert status == 200 and old["revision"] == before["revision"]
        status, headers, payload = call(data, "GET", "/v1/alpha/exports/sample", "alpha")
        assert status == 200 and headers["X-Policy-Revision"] == str(accepted["revision"])
        assert payload == expected_export
        return {"revision": accepted["revision"], "history": len(history),
                "result": "restart retained acknowledged policy"}
    finally:
        data.close()
        admin.close()
        stop(process)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary", required=True, type=Path)
    args = parser.parse_args()
    with TemporaryDirectory(prefix="budgetcable-smoke-") as root:
        ready = Path(root) / "ready.json"
        expected_export = None
        with subprocess.Popen([str(args.binary.resolve()), "-demo", "-root", str(Path(root) / "store"),
                               "-data", "127.0.0.1:0", "-admin", "127.0.0.1:0",
                               "-ready-file", str(ready)]) as process:
            try:
                info = wait_ready(ready, process)
                data = HTTPConnection(info["data"], timeout=4)
                admin = HTTPConnection(info["admin"], timeout=4)
                try:
                    result = run(data, admin, process.pid)
                    left = bytes(range(256)) * 17
                    right = b"Bc_DATA" * 141
                    expected_export = left[3:866] + right[21:424]
                    print(json.dumps(result), flush=True)
                finally:
                    data.close()
                    admin.close()
            finally:
                if process.poll() is None:
                    process.terminate()
                    try:
                        process.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        process.kill()
                        process.wait()
        print(json.dumps(restart_policy(args.binary, root, expected_export)), flush=True)


if __name__ == "__main__":
    main()
