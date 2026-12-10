#!/usr/bin/env python3
"""End-to-end checks for digest-keyed resumable object uploads.

Covers the guarantees from the ex06 task:

* a partial upload survives a hard server restart and reports the committed
  byte offset ("how many bytes the same upload retained");
* the client resumes exactly at that offset and the assembled digest matches;
* the partial upload is invisible to the object API and to plan publication
  until the complete digest matches (so it can never enter an export);
* a wrong offset or a wrong final digest is rejected and leaves the retained
  progress intact;
* successful completion and retries publish exactly one object and repeated
  completion is idempotent;
* the legacy whole-file PUT path keeps working.

The script drives the public HTTP API of a real BudgetCable instance on
loopback and inspects the data directory for the single-object invariant.
"""

import argparse
import json
import socket
import struct
import subprocess
import sys
from hashlib import sha256
from http.client import HTTPConnection
from pathlib import Path
from tempfile import TemporaryDirectory
from time import monotonic, sleep

DATA_TOKEN = "budgetcable-demo-alpha"
OTHER_TOKEN = "budgetcable-demo-bravo"
ADMIN_TOKEN = "budgetcable-demo-admin"


def deterministic_bytes(n, seed):
    out = bytearray(n)
    x = seed & 0xFFFFFFFF
    for i in range(n):
        x = (x * 1664525 + 1013904223) & 0xFFFFFFFF
        out[i] = (x >> 16) & 0xFF
    return bytes(out)


def digest_of(data):
    return sha256(data).hexdigest()


def split_address(address):
    host, port = address.rsplit(":", 1)
    return host, int(port)


def wait_ready(path, process):
    expiry = monotonic() + 15
    while monotonic() < expiry and process.poll() is None:
        if path.exists():
            return json.loads(path.read_text())
        sleep(0.02)
    raise AssertionError("the service did not announce its listeners")


class Server:
    def __init__(self, process, log_handle, info):
        self.process = process
        self.log_handle = log_handle
        self.info = info

    @classmethod
    def start(cls, binary, root, ready_path, log_path):
        ready_path.parent.mkdir(parents=True, exist_ok=True)
        if ready_path.exists():
            ready_path.unlink()
        log_handle = open(log_path, "wb")
        process = subprocess.Popen(
            [
                str(binary.resolve()), "-demo",
                "-root", str(root),
                "-data", "127.0.0.1:0",
                "-admin", "127.0.0.1:0",
                "-ready-file", str(ready_path),
            ],
            stdout=log_handle,
            stderr=subprocess.STDOUT,
        )
        try:
            info = wait_ready(ready_path, process)
        except Exception:
            process.kill()
            process.wait(timeout=10)
            log_handle.close()
            raise
        return cls(process, log_handle, info)

    def crash(self):
        """Hard kill: no graceful shutdown, as in a machine/service restart."""
        if self.process.poll() is None:
            self.process.kill()
            self.process.wait(timeout=10)
        self.log_handle.close()

    def stop(self):
        if self.process.poll() is None:
            self.process.terminate()
            try:
                self.process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait(timeout=5)
        self.log_handle.close()


def call(address, verb, path, token=DATA_TOKEN, data=None, headers=None, timeout=15):
    host, port = split_address(address)
    conn = HTTPConnection(host, port, timeout=timeout)
    try:
        request_headers = {"Authorization": f"Bearer {token}"}
        if headers:
            request_headers.update(headers)
        if isinstance(data, (dict, list)):
            data = json.dumps(data).encode()
            request_headers.setdefault("Content-Type", "application/json")
        conn.request(verb, path, data, request_headers)
        response = conn.getresponse()
        body = response.read()
        head = {k.lower(): v for k, v in response.getheaders()}
        parsed = None
        if response.getheader("Content-Type", "").startswith("application/json") and body:
            parsed = json.loads(body)
        return response.status, head, body, parsed
    finally:
        conn.close()


def expect(condition, message):
    if not condition:
        raise AssertionError(message)


def put_range(address, path, payload, start, total, token=DATA_TOKEN, extra_headers=None):
    end = start + len(payload) - 1
    headers = {"Content-Range": f"bytes {start}-{end}/{total}"}
    if extra_headers:
        headers.update(extra_headers)
    return call(address, "PUT", path, token=token, data=payload, headers=headers)


def send_torn_chunk(address, path, start, end_inclusive, total, partial):
    """Open a raw socket, send a declared chunk header plus only `partial`
    body bytes, then abort the connection with RST (a broken upload)."""
    host, port = split_address(address)
    sock = socket.create_connection((host, port), timeout=10)
    try:
        declared = end_inclusive - start + 1
        wire = (
            f"PUT {path} HTTP/1.1\r\n"
            f"Host: {host}:{port}\r\n"
            f"Authorization: Bearer {DATA_TOKEN}\r\n"
            f"Content-Type: application/octet-stream\r\n"
            f"Content-Range: bytes {start}-{end_inclusive}/{total}\r\n"
            f"Content-Length: {declared}\r\n"
            f"Connection: close\r\n\r\n"
        ).encode()
        sock.sendall(wire)
        sock.sendall(partial)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
    finally:
        sock.close()


def wait_session_complete(address, session, expected_bytes):
    expiry = monotonic() + 8
    receipt = None
    while monotonic() < expiry:
        status, _, _, receipt = call(address, "GET", f"/v1/alpha/sessions/{session}")
        if status == 200 and receipt and receipt.get("state") == "complete":
            expect(receipt.get("written_bytes") == expected_bytes,
                   f"session written_bytes {receipt.get('written_bytes')} != {expected_bytes}")
            return receipt
        sleep(0.02)
    raise AssertionError(f"export session did not complete: {receipt}")


def publish_export(address, name, digest, content):
    draft = {
        "name": name,
        "segments": [{"object": digest, "offset": 0, "length": len(content)}],
    }
    status, headers, _, manifest = call(address, "POST", "/v1/alpha/plans", data=draft)
    expect(status in (201, 200), f"publish plan {name}: {status} {manifest}")
    tag = headers.get("etag")
    expect(bool(tag), "plan response missing ETag")
    status, headers, body, _ = call(address, "GET", f"/v1/alpha/exports/{name}")
    expect(status == 200, f"export {name} GET status {status}")
    expect(body == content, f"export {name} bytes differ (got {len(body)}, want {len(content)})")
    session = headers.get("x-export-session")
    expect(bool(session), "export response missing X-Export-Session")
    wait_session_complete(address, session, len(content))
    return manifest


def admin_alpha_row(admin_address):
    status, _, _, inventory = call(
        admin_address, "GET", "/admin/v1/storage?tenant=alpha&limit=1024",
        token=ADMIN_TOKEN)
    expect(status == 200, f"admin storage status {status}")
    for row in inventory.get("tenants", []):
        if row.get("tenant") == "alpha":
            return row
    raise AssertionError(f"alpha missing from inventory: {inventory}")


def count_named_files(root, name):
    return sum(1 for path in root.rglob(name) if path.is_file())


def run(binary):
    with TemporaryDirectory(prefix="bc-resume-smoke-") as td:
        work = Path(td)
        store = work / "store"
        server1 = Server.start(binary, store, work / "ready1.json", work / "server1.log")
        server2 = None
        try:
            data1 = server1.info["data"]
            admin1 = server1.info["admin"]

            # --- 0. Legacy whole-file PUT is unchanged and idempotent. ------
            legacy = deterministic_bytes(4096, 101)
            d_legacy = digest_of(legacy)
            status, headers, _, body = call(
                data1, "PUT", f"/v1/alpha/objects/{d_legacy}", data=legacy)
            expect(status == 201 and body.get("created") is True,
                   f"legacy PUT first: {status} {body}")
            status, _, _, body = call(
                data1, "PUT", f"/v1/alpha/objects/{d_legacy}", data=legacy)
            expect(status == 200 and not body.get("created"),
                   f"legacy PUT retry: {status} {body}")
            status, headers, _, _ = call(data1, "HEAD", f"/v1/alpha/objects/{d_legacy}")
            expect(status == 200 and headers.get("content-length") == str(len(legacy)),
                   f"legacy HEAD: {status} {headers}")
            expect(headers.get("etag") == f'"{d_legacy}"', "legacy HEAD ETag")

            # --- 1. Core scenario: partial upload, torn chunk, hard restart.
            content = deterministic_bytes(260_000, 20261210)
            digest = digest_of(content)
            total = len(content)
            upload_path = f"/v1/alpha/uploads/{digest}"
            object_path = f"/v1/alpha/objects/{digest}"

            status, headers, _, st = put_range(
                data1, upload_path, content[:90_000], 0, total)
            expect(status == 200, f"first chunk: {status} {st}")
            expect(st["received"] == 90_000 and st["complete"] is False,
                   f"first chunk status: {st}")
            expect(headers.get("x-upload-offset") == "90000", "X-Upload-Offset header")

            # A second chunk is cut after 7777 of its 100000 declared bytes.
            torn_start, torn_end = 90_000, 179_999
            send_torn_chunk(
                data1, upload_path, torn_start, torn_end, total,
                content[torn_start:torn_start + 7_777])
            sleep(0.4)

            # Service restarts (SIGKILL, same data directory).
            server1.crash()
            server1 = None
            server2 = Server.start(binary, store, work / "ready2.json", work / "server2.log")
            data = server2.info["data"]
            admin = server2.info["admin"]

            # The retained offset survives restart; the torn tail is gone.
            status, headers, _, st = call(data, "GET", upload_path)
            expect(status == 200, f"resume status after restart: {status} {st}")
            expect(st["received"] == 90_000,
                   f"retained offset after restart is {st.get('received')}, want 90000")
            expect(st["offset"] == 90_000 and st["bytes_received"] == 90_000,
                   "offset alias fields must agree")
            expect(headers.get("x-upload-offset") == "90000", "status header offset")
            expect(headers.get("x-upload-complete") == "false", "complete flag header")

            status, headers, _, _ = call(data, "HEAD", upload_path)
            expect(status == 200 and headers.get("x-upload-offset") == "90000",
                   f"HEAD resume status: {status} {headers}")

            # Before the digest matches, the object and plans referencing it
            # must not exist / be publishable.
            status, _, _, _ = call(data, "HEAD", object_path)
            expect(status == 404, f"partial object HEAD must be 404, got {status}")
            status, _, _, plan_err = call(
                data, "POST", "/v1/alpha/plans",
                data={"name": "resume-core",
                      "segments": [{"object": digest, "offset": 0, "length": total}]})
            expect(status == 404, f"plan for partial object must be 404, got {status} {plan_err}")

            # Tenant isolation on the resume endpoint.
            status, _, _, _ = call(data, "GET", upload_path, token=OTHER_TOKEN)
            expect(status == 401, f"cross-tenant resume read must be 401, got {status}")

            # Admin storage sees the retained staging but not the unpublished object.
            row = admin_alpha_row(admin)
            expect(row["object_files"] == 1,
                   f"before completion alpha object_files={row['object_files']} want 1")
            expect(row["upload_files"] == 1 and row["upload_bytes"] == 90_000,
                   f"staging inventory row: {row}")

            # Resume from the reported offset in fixed chunks.
            pos = st["received"]
            while pos < total:
                chunk = content[pos:pos + 32_768]
                status, _, _, nxt = put_range(data, upload_path, chunk, pos, total)
                expect(status in (200, 201), f"resume chunk at {pos}: {status} {nxt}")
                expect(nxt["received"] == pos + len(chunk),
                       f"server offset {nxt.get('received')} != {pos + len(chunk)}")
                pos = nxt["received"]
                if pos == total:
                    expect(status == 201 and nxt["complete"] is True and nxt["created"] is True,
                           f"final chunk must publish a new object: {status} {nxt}")
                    expect(nxt["digest"] == digest, "final digest echo")
            expect(pos == total, "resume loop did not reach total")

            status, headers, _, _ = call(data, "HEAD", object_path)
            expect(status == 200 and headers.get("content-length") == str(total),
                   f"completed object HEAD: {status} {headers}")
            expect(headers.get("etag") == f'"{digest}"', "completed object ETag")

            obj_file = store / "alpha" / "objects" / digest
            expect(obj_file.is_file(), f"object file missing: {obj_file}")
            expect(digest_of(obj_file.read_bytes()) == digest, "published file digest mismatch")
            expect(not (store / "alpha" / "uploads" / f"{digest}.part").exists(),
                   "staging part must be removed after publish")
            expect(not (store / "alpha" / "uploads" / f"{digest}.state.json").exists(),
                   "staging state must be removed after publish")
            expect(count_named_files(store / "alpha", digest) == 1,
                   "exactly one file named by the digest may exist")

            # Retries after success converge on the single object.
            status, _, _, body = call(data, "PUT", object_path, data=content)
            expect(status == 200 and not body.get("created"),
                   f"whole-file retry after resume: {status} {body}")
            tail = content[total - 6160:]
            status, _, _, body = put_range(
                data, upload_path, tail, total - len(tail), total)
            expect(status == 200 and body.get("complete") is True and not body.get("created"),
                   f"final-chunk retry: {status} {body}")
            status, _, _, body = call(data, "POST", f"{upload_path}/complete")
            expect(status == 200 and body.get("complete") is True,
                   f"complete retry: {status} {body}")
            status, _, _, body = call(
                data, "POST", "/v1/alpha/uploads",
                data={"digest": digest, "size": total})
            expect(status == 200 and body.get("complete") is True,
                   f"begin after completion: {status} {body}")
            expect(count_named_files(store / "alpha", digest) == 1,
                   "retries must not create a second object")

            publish_export(data, "resume-core", digest, content)

            # --- 2. Wrong offset must not corrupt retained progress. --------
            bad = deterministic_bytes(60_000, 77)
            d_bad = digest_of(bad)
            n_bad = len(bad)
            bad_path = f"/v1/alpha/uploads/{d_bad}"
            bad_object = f"/v1/alpha/objects/{d_bad}"

            status, _, _, begun = call(
                data, "POST", "/v1/alpha/uploads",
                data={"digest": d_bad, "size": n_bad})
            expect(status == 201 and begun["received"] == 0, f"begin bad-offset: {status} {begun}")

            # Offset/total via query parameters on the object route.
            status, _, _, st2 = call(
                data, "PUT", f"{bad_object}?offset=0&size={n_bad}", data=bad[:25_000],
                headers={"Content-Type": "application/octet-stream"})
            expect(status == 200 and st2["received"] == 25_000,
                   f"query-offset chunk: {status} {st2}")

            status, _, _, st2 = call(data, "GET", f"{bad_object}?resume=1")
            expect(status == 200 and st2["received"] == 25_000,
                   f"object-route resume alias: {status} {st2}")

            status, headers, _, err = put_range(
                data, bad_path, bad[12_345:13_345], 12_345, n_bad)
            expect(status == 409, f"wrong offset must be 409, got {status} {err}")
            expect(err.get("code") == "offset_mismatch", f"wrong-offset code: {err}")
            expect(err.get("received") == 25_000, f"error must carry retained offset: {err}")
            expect(headers.get("x-upload-offset") == "25000", "error response offset header")

            status, _, _, err = call(
                data, "PUT", f"{bad_object}?offset=999&size={n_bad}", data=b"x" * 10)
            expect(status == 409 and err.get("code") == "offset_mismatch",
                   f"object-route wrong offset: {status} {err}")

            status, _, _, st2 = call(data, "GET", bad_path)
            expect(status == 200 and st2["received"] == 25_000,
                   f"progress changed after bad offsets: {st2}")

            pos = 25_000
            while pos < n_bad:
                chunk = bad[pos:pos + 16_384]
                status, _, _, nxt = put_range(data, bad_path, chunk, pos, n_bad)
                expect(status in (200, 201), f"bad-offset recovery chunk at {pos}: {status} {nxt}")
                pos = nxt["received"]
            expect(pos == n_bad and status == 201 and nxt["created"] is True,
                   f"resume after offset errors must complete: {status} {nxt}")
            publish_export(data, "resume-wrong-offset", d_bad, bad)

            # --- 3. Wrong digest rejects publication but keeps the bytes. ----
            wrong_content = deterministic_bytes(30_000, 99)
            d_wrong = digest_of(b"not-the-uploaded-content")
            d_good = digest_of(wrong_content)
            n_wrong = len(wrong_content)
            wrong_path = f"/v1/alpha/uploads/{d_wrong}"

            status, headers, _, err = put_range(
                data, wrong_path, wrong_content, 0, n_wrong)
            expect(status == 400 and err.get("code") == "digest_mismatch",
                   f"wrong digest must be 400 digest_mismatch, got {status} {err}")
            expect(err.get("received") == n_wrong, f"digest error must retain bytes: {err}")
            expect(headers.get("x-upload-complete") == "false", "failed digest completion flag")

            status, _, _, st3 = call(data, "GET", wrong_path)
            expect(status == 200 and st3["received"] == n_wrong and st3["complete"] is False,
                   f"progress after digest failure: {status} {st3}")
            status, _, _, _ = call(data, "HEAD", f"/v1/alpha/objects/{d_wrong}")
            expect(status == 404, "wrong digest must not publish an object")
            expect((store / "alpha" / "uploads" / f"{d_wrong}.part").is_file(),
                   "wrong-digest part must be retained")
            expect((store / "alpha" / "uploads" / f"{d_wrong}.state.json").is_file(),
                   "wrong-digest state must be retained")
            expect(not (store / "alpha" / "objects" / d_wrong).exists(),
                   "wrong-digest object path must not exist")

            # The same content under its correct digest completes via the
            # Content-Range form on the original object route.
            status, _, _, good = put_range(
                data, f"/v1/alpha/objects/{d_good}", wrong_content, 0, n_wrong)
            expect(status == 201 and good.get("created") is True and good.get("digest") == d_good,
                   f"correct-digest object-route upload: {status} {good}")
            publish_export(data, "resume-bad-digest", d_good, wrong_content)

            status, _, _, _ = call(data, "DELETE", wrong_path)
            expect(status == 204, f"abort wrong upload: {status}")
            status, _, _, _ = call(data, "GET", wrong_path)
            expect(status == 404, "aborted upload must report unknown")
            expect(not (store / "alpha" / "uploads" / f"{d_wrong}.part").exists(),
                   "abort must remove staging part")
            expect((store / "alpha" / "objects" / d_good).is_file(),
                   "abort of one key must not touch the completed object")

            # --- 4. Admin inventory: exactly the four published objects. ----
            row = admin_alpha_row(admin)
            expect(row["object_files"] == 4,
                   f"alpha object_files={row['object_files']} want 4 (one per successful upload)")
            expect(row["upload_files"] == 0,
                   f"all staging drained, upload_files={row['upload_files']}")

            summary = {
                "result": "resume smoke passed",
                "objects": ["legacy", digest, d_bad, d_good],
                "restart_verified": True,
            }
            return summary
        finally:
            if server2 is not None:
                server2.stop()
            if server1 is not None:
                server1.stop()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary", required=True, type=Path)
    args = parser.parse_args()
    try:
        result = run(args.binary)
    except Exception as exc:  # noqa: BLE001 - report any assertion/IO failure
        print(f"RESUME SMOKE FAILED: {type(exc).__name__}: {exc}", file=sys.stderr)
        raise
    print(json.dumps(result), flush=True)


if __name__ == "__main__":
    main()
