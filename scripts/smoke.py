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

    # Replace the export under the same name within one wall-clock second. An
    # old client that only retained the date and a downloaded prefix must be
    # steered to the complete new entity instead of a spliced tail or a 304.
    old_date = headers["Last-Modified"]
    replacement_bytes = b"REPLACED-" + right
    replacement_digest = sha256(replacement_bytes).hexdigest()
    assert call(data, "PUT", "/v1/alpha/objects/" + replacement_digest, "alpha",
                replacement_bytes)[0] == 201
    assert call(data, "DELETE", "/v1/alpha/plans/sample", "alpha",
                headers={"If-Match": tag})[0] == 204
    replacement_draft = {
        "name": "sample",
        "segments": [{"object": replacement_digest, "offset": 0, "length": len(replacement_bytes)}],
    }
    status, headers2, replacement_manifest = call(data, "POST", "/v1/alpha/plans", "alpha",
                                                   replacement_draft)
    assert status == 201 and replacement_manifest["identity"] != manifest["identity"]
    new_tag = headers2["Etag"]
    assert new_tag != tag

    status, headers3, fetched = call(data, "GET", export, "alpha")
    assert status == 200 and fetched == replacement_bytes and headers3["Etag"] == new_tag
    assert headers3["Last-Modified"] != old_date

    # Date-only range resume against the removed version returns the full file.
    status, headers3, spliced = call(data, "GET", export, "alpha",
                                     headers={"Range": "bytes=4-", "If-Range": old_date})
    assert status == 200 and spliced == replacement_bytes
    assert "Content-Range" not in headers3

    # A current ETag in If-Range still resumes precisely on the new file.
    status, headers3, tail = call(data, "GET", export, "alpha",
                                  headers={"Range": "bytes=9-", "If-Range": new_tag})
    assert status == 206 and tail == replacement_bytes[9:]
    assert headers3["Content-Range"] == f"bytes 9-{len(replacement_bytes) - 1}/{len(replacement_bytes)}"

    # The stale cached copy must be refetched, not treated as current.
    assert call(data, "GET", export, "alpha",
                headers={"If-Modified-Since": old_date})[0] == 200
    assert call(data, "GET", export, "alpha",
                headers={"If-None-Match": new_tag})[0] == 304
    assert call(data, "GET", export, "alpha",
                headers={"If-Unmodified-Since": old_date})[0] == 412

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
