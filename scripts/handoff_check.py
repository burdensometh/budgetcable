#!/usr/bin/env python3
"""Regression check for the queued-download plan handoff (task 143-budgetcable-ex02).

Runs a real BudgetCable instance on loopback with a one-session tenant policy
and verifies:
  1. A slow GET holds the tenant's single admission session while streaming v1.
  2. A second GET for the same plan enters the admission queue.
  3. The v1 plan is deleted (If-Match) and a same-name v2 is published.
  4. The slow v1 reader drains: the first connection finishes the old bytes.
  5. The queued request is granted and receives a clear invalidation result
     (409 plan_superseded), never old or new bytes.
  6. A fresh GET after republish gets the new identity and bytes.
  7. Delete-without-republish invalidates the waiter with 410 plan_deleted and
     a later download gets 404.

Usage: python3 -B scripts/handoff_check.py --binary bin/budgetcable
"""

import argparse
import json
import threading
import time
from hashlib import sha256
from http.client import HTTPConnection
from pathlib import Path
import subprocess
import sys
import tempfile

ADMIN_TOKEN = "budgetcable-demo-admin"
TENANT = "alpha"
TENANT_TOKEN = "budgetcable-demo-alpha"


def log(msg):
    print(f"[handoff] {msg}", flush=True)


def req(host, port, verb, path, token, data=None, headers=None, timeout=10):
    conn = HTTPConnection(host, port, timeout=timeout)
    try:
        h = {"Authorization": f"Bearer {token}"}
        h.update(headers or {})
        body = None
        if data is not None:
            if isinstance(data, (dict, list)):
                body = json.dumps(data).encode()
                h["Content-Type"] = "application/json"
            else:
                body = data
        conn.request(verb, path, body, h)
        resp = conn.getresponse()
        raw = resp.read()
        hdrs = dict(resp.getheaders())
        parsed = None
        if hdrs.get("Content-Type", "").startswith("application/json") and raw:
            parsed = json.loads(raw)
        return resp.status, hdrs, parsed, raw
    finally:
        conn.close()


def hget(headers, name):
    target = name.lower()
    for key, value in headers.items():
        if key.lower() == target:
            return value
    return None


def wait_ready(path, proc):
    expiry = time.monotonic() + 15
    while time.monotonic() < expiry and proc.poll() is None:
        if path.exists():
            return json.loads(path.read_text())
        time.sleep(0.02)
    raise AssertionError("service did not announce listeners")


def admission_tenant(host, admin_port):
    status, _, view, _ = req(host, admin_port, "GET", "/admin/v1/admission", ADMIN_TOKEN)
    assert status == 200, f"admission status {status}"
    for t in view.get("tenants", []):
        if t["tenant"] == TENANT:
            return t["usage"]
    return {"sessions": 0, "queued": 0, "reserved_bytes": 0}


def wait_usage(host, admin_port, key, want, timeout=8.0):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        last = admission_tenant(host, admin_port)
        if last.get(key, 0) >= want:
            return last
        time.sleep(0.01)
    raise AssertionError(f"timed out waiting for alpha {key}>={want}; last={last}")


def wait_usage_zero(host, admin_port, timeout=8.0):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        last = admission_tenant(host, admin_port)
        if last.get("sessions", 0) == 0 and last.get("queued", 0) == 0:
            return last
        time.sleep(0.01)
    raise AssertionError(f"admission did not drain: {last}")


def waiting_sessions(host, admin_port):
    status, _, view, _ = req(
        host, admin_port, "GET", f"/admin/v1/sessions?tenant={TENANT}&state=waiting&limit=50",
        ADMIN_TOKEN)
    assert status == 200, status
    return view["entries"]


def session_receipt(host, data_port, sid):
    status, _, view, _ = req(host, data_port, "GET", f"/v1/{TENANT}/sessions/{sid}", TENANT_TOKEN)
    return status, view


def wait_session(host, data_port, sid, state, timeout=5.0):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        status, view = session_receipt(host, data_port, sid)
        last = (status, view)
        if status == 200 and isinstance(view, dict) and view.get("state") == state:
            return view
        time.sleep(0.02)
    raise AssertionError(f"session {sid} never reached {state}: {last}")


def upload_object(host, data_port, content):
    digest = sha256(content).hexdigest()
    status, _, body, _ = req(
        host, data_port, "PUT", f"/v1/{TENANT}/objects/{digest}", TENANT_TOKEN,
        data=content, headers={"Content-Type": "application/octet-stream"}, timeout=30)
    assert status in (200, 201), (status, body)
    return digest


def publish(host, data_port, name, digest, length):
    draft = {"name": name, "segments": [{"object": digest, "offset": 0, "length": length}]}
    status, headers, body, _ = req(
        host, data_port, "POST", f"/v1/{TENANT}/plans", TENANT_TOKEN, data=draft)
    assert status in (200, 201), (status, body)
    return status, headers, body


class Holder(threading.Thread):
    """Owns one GET connection, reads the first chunk, then parks until released."""

    def __init__(self, host, port, path):
        super().__init__(daemon=True)
        self.host, self.port, self.path = host, port, path
        self.release = threading.Event()
        self.box = {}
        self._ready = threading.Event()

    def run(self):
        conn = HTTPConnection(self.host, self.port, timeout=30)
        try:
            conn.request("GET", self.path, headers={"Authorization": f"Bearer {TENANT_TOKEN}"})
            resp = conn.getresponse()
            self.box["status"] = resp.status
            self.box["headers"] = dict(resp.getheaders())
            self.box["session"] = resp.getheader("X-Export-Session")
            self.box["etag"] = resp.getheader("ETag")
            first = resp.read(4096) or b""
            self.box["first"] = first
            self._ready.set()
            if not self.release.wait(timeout=30):
                self.box["error"] = "holder release timeout"
                return
            rest = resp.read()
            self.box["body"] = first + (rest or b"")
        except Exception as exc:  # noqa: BLE001
            self.box["error"] = repr(exc)
        finally:
            conn.close()
            self.box["done"] = True

    def wait_headers(self, timeout=10):
        assert self._ready.wait(timeout), "holder never got response headers"


class QueuedGetter(threading.Thread):
    def __init__(self, host, port, path):
        super().__init__(daemon=True)
        self.host, self.port, self.path = host, port, path
        self.box = {}

    def run(self):
        try:
            status, headers, parsed, raw = req(
                self.host, self.port, "GET", self.path, TENANT_TOKEN, timeout=30)
            self.box.update(status=status, headers=headers, json=parsed, raw=raw)
        except Exception as exc:  # noqa: BLE001
            self.box["error"] = repr(exc)
        self.box["done"] = True


def expect_queued_waiting_session(host, admin_port, name, old_identity, holder_sid):
    waiting = [s for s in waiting_sessions(host, admin_port)
               if s["id"] != holder_sid and s["plan"] == name]
    assert len(waiting) == 1, f"expected one waiting session for {name}, got {waiting}"
    assert waiting[0]["identity"] == old_identity, waiting[0]
    return waiting[0]["id"]


def run_replace_phase(host, dp, ap):
    log("PHASE 1: delete + same-name republish while request is queued")
    old = (b"OLD-VERSION-BYTES-" + bytes((i % 251 for i in range(200))) * 20000)  # ~4MB
    old_digest = upload_object(host, dp, old)
    name = "handoff-replace"
    st, _, old_manifest = publish(host, dp, name, old_digest, len(old))
    assert st == 201, st
    old_identity = old_manifest["identity"]
    old_etag = f'"{old_identity}"'
    export = f"/v1/{TENANT}/exports/{name}"

    holder = Holder(host, dp, export)
    holder.start()
    holder.wait_headers()
    assert holder.box["status"] == 200, holder.box
    assert holder.box["etag"] == old_etag, holder.box["etag"]
    holder_sid = holder.box["session"]
    log(f"old transfer streaming: session={holder_sid} etag={old_etag[:24]}…")

    wait_usage(host, ap, "sessions", 1)

    queued = QueuedGetter(host, dp, export)
    queued.start()
    usage = wait_usage(host, ap, "queued", 1)
    log(f"second request queued: usage={usage}")

    queued_sid = expect_queued_waiting_session(host, ap, name, old_identity, holder_sid)
    log(f"queued session recorded as waiting: {queued_sid}")

    status, _, _, raw = req(host, dp, "DELETE", f"/v1/{TENANT}/plans/{name}", TENANT_TOKEN,
                            headers={"If-Match": old_etag})
    assert status == 204, (status, raw)
    log("old plan deleted")

    new = b"NEW-VERSION-BYTES-" + sha256(b"new-content").digest() * 4000  # ~128KB
    new_digest = upload_object(host, dp, new)
    assert new_digest != old_digest
    st, new_headers, new_manifest = publish(host, dp, name, new_digest, len(new))
    assert st == 201, (st, new_manifest)
    new_identity = new_manifest["identity"]
    new_etag = f'"{new_identity}"'
    assert new_identity != old_identity
    assert hget(new_headers, "ETag") == new_etag
    log(f"new plan published: identity={new_identity[:16]}…")

    holder.release.set()
    holder.join(timeout=30)
    assert not holder.is_alive(), "holder did not finish"
    assert "error" not in holder.box, holder.box.get("error")
    assert holder.box.get("body") == old, (
        f"old connection delivered {len(holder.box.get('body', b''))} bytes, expected {len(old)}")
    log(f"old connection completed with all {len(old)} old bytes")

    hreceipt = wait_session(host, dp, holder_sid, "complete")
    assert hreceipt["identity"] == old_identity and hreceipt["written_bytes"] == len(old)
    log(f"old session receipt complete identity=old reason={hreceipt.get('reason')!r}")

    queued.join(timeout=30)
    assert not queued.is_alive(), "queued getter did not return"
    assert "error" not in queued.box, queued.box.get("error")
    qstatus = queued.box["status"]
    qjson = queued.box.get("json") or {}
    qraw = queued.box.get("raw") or b""
    qetag = hget(queued.box["headers"], "ETag")
    log(f"queued result: status={qstatus} code={qjson.get('code')!r} etag={qetag!r} "
        f"body={qraw[:100]!r}")

    # The handoff barrier must reject the stale waiter with the contract this
    # script pins; it must never deliver old or new artifact bytes.
    assert qstatus == 409, f"queued download must be superseded with 409, got {qstatus}"
    assert qjson.get("code") == "plan_superseded", qjson
    assert qraw != old and qraw != new, "invalidation response must not carry artifact bytes"
    assert qetag is None, f"stale old ETag leaked onto invalidation response: {qetag}"

    qs_receipt = wait_session(host, dp, queued_sid, "rejected")
    log(f"queued session receipt: reason={qs_receipt.get('reason')!r}")
    assert qs_receipt.get("reason") == "plan_superseded", qs_receipt
    assert qs_receipt["identity"] == old_identity, "session must stay bound to old identity"

    status, headers, _, raw = req(host, dp, "GET", export, TENANT_TOKEN, timeout=30)
    assert status == 200, status
    assert hget(headers, "ETag") == new_etag, headers
    assert raw == new, f"new download returned {len(raw)} bytes, expected {len(new)}"
    new_sid = headers.get("X-Export-Session")
    nreceipt = wait_session(host, dp, new_sid, "complete")
    assert nreceipt["identity"] == new_identity
    log(f"fresh download got new identity and {len(new)} bytes; session {new_sid} complete")

    wait_usage_zero(host, ap)
    return {"phase": "replace", "queued_status": qstatus, "queued_code": qjson.get("code"),
            "queued_reason": qs_receipt.get("reason")}


def run_delete_only_phase(host, dp, ap):
    log("PHASE 2: plan deleted while queued, no republish")
    old = b"DELETE-ME-" + bytes((i * 7 + 1) % 256 for i in range(400)) * 4000  # ~1.6MB
    old_digest = upload_object(host, dp, old)
    name = "handoff-deleted"
    st, _, old_manifest = publish(host, dp, name, old_digest, len(old))
    assert st == 201
    old_etag = f'"{old_manifest["identity"]}"'
    export = f"/v1/{TENANT}/exports/{name}"

    holder = Holder(host, dp, export)
    holder.start()
    holder.wait_headers()
    assert holder.box["status"] == 200
    holder_sid = holder.box["session"]
    wait_usage(host, ap, "sessions", 1)

    queued = QueuedGetter(host, dp, export)
    queued.start()
    wait_usage(host, ap, "queued", 1)
    queued_sid = expect_queued_waiting_session(host, ap, name, old_manifest["identity"], holder_sid)

    status, _, _, raw = req(host, dp, "DELETE", f"/v1/{TENANT}/plans/{name}", TENANT_TOKEN,
                            headers={"If-Match": old_etag})
    assert status == 204, (status, raw)
    log("plan deleted (no republish)")

    holder.release.set()
    holder.join(timeout=30)
    assert not holder.is_alive() and "error" not in holder.box, holder.box
    assert holder.box.get("body") == old

    queued.join(timeout=30)
    assert not queued.is_alive() and "error" not in queued.box, queued.box
    qstatus, qjson = queued.box["status"], queued.box.get("json") or {}
    log(f"deleted-only queued result: status={qstatus} code={qjson.get('code')!r}")
    assert qstatus == 410 and qjson.get("code") == "plan_deleted", (qstatus, qjson)

    qs_receipt = wait_session(host, dp, queued_sid, "rejected")
    assert qs_receipt.get("reason") == "plan_deleted", qs_receipt

    status, _, _, _ = req(host, dp, "GET", export, TENANT_TOKEN)
    assert status == 404, f"deleted plan must remain absent for new downloads, got {status}"
    log("new download after plain deletion gets 404")
    wait_usage_zero(host, ap)
    return {"phase": "delete-only", "queued_status": qstatus, "queued_code": qjson.get("code"),
            "queued_reason": qs_receipt.get("reason")}


POLICY = {
    "global": {"sessions": 4, "bytes": 67108864, "queued": 16},
    "default_tenant": {"sessions": 1, "bytes": 1048576, "queued": 8},
    "tenants": {},
    "transfer": {"chunk_bytes": 4096, "window_chunks": 1, "flush_bytes": 4096,
                 "write_timeout_ms": 30000},
    "wait_timeout_ms": 20000,
}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary", required=True, type=Path)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="bc-handoff-") as root:
        root = Path(root)
        policy_path = root / "policy.json"
        policy_path.write_text(json.dumps(POLICY))
        ready = root / "ready.json"
        proc = subprocess.Popen([
            str(args.binary.resolve()), "-demo", "-root", str(root / "store"),
            "-data", "127.0.0.1:0", "-admin", "127.0.0.1:0",
            "-ready-file", str(ready), "-policy", str(policy_path),
            "-socket-send", "16384",
        ], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        failed = None
        try:
            info = wait_ready(ready, proc)
            dh, dp = info["data"].rsplit(":", 1)
            ah, ap = info["admin"].rsplit(":", 1)
            host = dh.strip("[]")
            dp, ap = int(dp), int(ap)
            log(f"server data={info['data']} admin={info['admin']} pid={info['pid']}")
            results = [run_replace_phase(host, dp, ap),
                       run_delete_only_phase(host, dp, ap)]
            print(json.dumps({"result": "HANDOFF SCENARIO PASSED", "phases": results}, indent=2))
        except Exception as exc:  # noqa: BLE001
            failed = repr(exc)
            print(f"SCENARIO FAILED: {failed}", file=sys.stderr, flush=True)
        finally:
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=8)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait()
            if failed:
                try:
                    tail = proc.stdout.read()[-4000:] if proc.stdout else ""
                except Exception:  # noqa: BLE001
                    tail = ""
                print("--- server log tail ---", file=sys.stderr)
                print(tail, file=sys.stderr)
                sys.exit(1)


if __name__ == "__main__":
    main()
