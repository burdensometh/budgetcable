#!/usr/bin/env python3
"""Exercise the public HTTP data and control planes with synthetic bytes."""

import argparse
from hashlib import sha256
from http.client import HTTPConnection
import json
from pathlib import Path
import subprocess
import threading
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

    exercise_completion_stream(data, admin)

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


def drain_completions(conn, tenant, token, path, limit):
    """Read the whole completion stream in small pages using after/next."""
    cursor = 0
    pages, seen = [], []
    while True:
        status, _, body = call(conn, "GET", f"{path}?after={cursor}&limit={limit}", token)
        assert status == 200, body
        pages.append(body)
        entries = body["entries"]
        if not entries:
            assert body.get("next", 0) == 0
            break
        orders = [e["order"] for e in entries]
        assert orders == sorted(orders), "completion pages must stay finish-ordered"
        seen.extend(entries)
        assert body["next"] == entries[-1]["order"]
        cursor = body["next"]
    return pages, seen


def set_transfer_window(admin, chunk_bytes, window_chunks):
    """Temporarily shrink the transfer window so a large transfer cannot drain
    before a later, smaller one starts."""
    status, _, policy_view = call(admin, "GET", "/admin/v1/policy", "admin")
    assert status == 200
    cfg, revision = policy_view["config"], policy_view["revision"]
    cfg["transfer"]["chunk_bytes"] = chunk_bytes
    cfg["transfer"]["window_chunks"] = window_chunks
    guard = {"If-Match": f'"{revision}"'}
    status, _, changed = call(admin, "PUT", "/admin/v1/policy", "admin", cfg, guard)
    assert status == 200
    return changed["revision"]


def exercise_completion_stream(data, admin):
    original_revision = set_transfer_window(admin, 4096, 1)
    try:
        # A large object backs two range exports: the slow, large download
        # starts first while a short download started second finishes first.
        payload = bytes((i * 7 + 3) % 256 for i in range(8 * 1024 * 1024))
        digest = sha256(payload).hexdigest()
        route = "/v1/alpha/objects/" + digest
        assert call(data, "PUT", route, "alpha", payload)[0] == 201
        draft = {
            "name": "cable-long",
            "segments": [{"object": digest, "offset": 0, "length": len(payload)}],
        }
        status, _, long_plan = call(data, "POST", "/v1/alpha/plans", "alpha", draft)
        assert status == 201
        short_draft = {
            "name": "cable-short",
            "segments": [{"object": digest, "offset": 0, "length": 4096}],
        }
        assert call(data, "POST", "/v1/alpha/plans", "alpha", short_draft)[0] == 201

        outcomes = {}

        def slow_download():
            conn = HTTPConnection(data.host, data.port, timeout=15)
            try:
                status, headers, body = call(conn, "GET", "/v1/alpha/exports/cable-long", "alpha")
                assert status == 200 and len(body) == len(payload)
                outcomes["slow"] = headers["X-Export-Session"]
            finally:
                conn.close()

        worker = threading.Thread(target=slow_download)
        worker.start()
        # Small head start while the throttled window keeps the long transfer
        # running. The short request uses its own connection: HTTP/1.1 pipelines
        # nothing here, so sharing the main connection would queue it behind.
        sleep(0.02)
        short_conn = HTTPConnection(data.host, data.port, timeout=15)
        try:
            status, headers, short_bytes = call(short_conn, "GET",
                                                "/v1/alpha/exports/cable-short", "alpha")
        finally:
            short_conn.close()
        assert status == 200 and short_bytes == payload[:4096]
        short_session = headers["X-Export-Session"]
        worker.join()
        slow_session = outcomes["slow"]
        assert short_session != slow_session
    finally:
        # Restore the original transfer policy even if an assertion failed.
        status, _, current = call(admin, "GET", "/admin/v1/policy", "admin")
        assert status == 200
        status, _, restored = call(admin, "POST", "/admin/v1/policy/restore", "admin",
                                   {"revision": original_revision},
                                   {"If-Match": f'"{current["revision"]}"'})
        assert status == 200
        status, _, after = call(admin, "GET", "/admin/v1/policy", "admin")
        assert status == 200
        assert after["config"]["transfer"] == restored["config"]["transfer"]

    _, stream = drain_completions(data, "alpha", "alpha", "/v1/alpha/completions", 1)
    by_id = {entry["session"]["id"]: entry for entry in stream}
    assert short_session in by_id and slow_session in by_id, stream
    # The later-started short download finished first, so its completion order is lower.
    assert by_id[short_session]["order"] < by_id[slow_session]["order"]
    for entry in stream:
        assert entry["session"]["state"] in (
            "complete", "rejected", "canceled", "source_error", "destination_error")
        assert entry["session"]["completion_order"] == entry["order"]

    # Retrying any previously seen cursor returns the identical page.
    first_cursor = stream[0]["order"] - 1
    status, _, again = call(data, "GET", f"/v1/alpha/completions?after={first_cursor}&limit=1", "alpha")
    assert status == 200 and again["entries"][0]["order"] == stream[0]["order"]
    status, _, retry = call(data, "GET", f"/v1/alpha/completions?after={first_cursor}&limit=1", "alpha")
    assert status == 200 and retry == again

    # A future cursor is an empty wait, not an error or a gap.
    status, _, waiting = call(data, "GET", "/v1/alpha/completions?after=999999", "alpha")
    assert status == 200 and waiting["entries"] == [] and waiting.get("gap") is None

    # Non-terminal states are rejected; the completion stream is terminal only.
    assert call(data, "GET", "/v1/alpha/completions?state=streaming", "alpha")[0] == 400

    # Tenants read only their own completion records.
    status, _, bravo = call(data, "GET", "/v1/alpha/completions", "bravo")
    assert status == 401
    status, _, bravo_own = call(data, "GET", "/v1/bravo/completions", "bravo")
    assert status == 200 and all(
        entry["session"]["tenant"] == "bravo" for entry in bravo_own["entries"])

    # The ordinary session list and single-session detail stay available and unchanged.
    status, _, listed = call(data, "GET", "/v1/alpha/sessions?limit=500", "alpha")
    assert status == 200
    list_ids = {entry["id"] for entry in listed["entries"]}
    assert short_session in list_ids and slow_session in list_ids
    status, _, detail = call(data, "GET", f"/v1/alpha/sessions/{slow_session}", "alpha")
    assert status == 200 and detail["id"] == slow_session and detail["state"] == "complete"
    assert call(data, "GET", f"/v1/bravo/sessions/{slow_session}", "bravo")[0] == 404
    assert long_plan["identity"]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary", required=True, type=Path)
    args = parser.parse_args()
    with TemporaryDirectory(prefix="budgetcable-smoke-") as root:
        ready = Path(root) / "ready.json"
        with subprocess.Popen([str(args.binary.resolve()), "-demo", "-root", str(Path(root) / "store"),
                               "-data", "127.0.0.1:0", "-admin", "127.0.0.1:0",
                               "-ready-file", str(ready)]) as process:
            try:
                info = wait_ready(ready, process)
                data = HTTPConnection(info["data"], timeout=4)
                admin = HTTPConnection(info["admin"], timeout=4)
                try:
                    print(json.dumps(run(data, admin, process.pid)), flush=True)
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


if __name__ == "__main__":
    main()
