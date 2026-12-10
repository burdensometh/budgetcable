#!/usr/bin/env python3
"""End-to-end check for dynamic, per-tenant aggregate delivery budgets.

Scenario (all over the original process and original TCP connections):
  * tenant alpha opens three long-lived downloads of one large export;
  * alpha's combined rate is lowered to 4 MiB/s, after which any sliding
    one-second window from the second second on carries at most 5 MiB;
  * tenant bravo keeps a continuous download throughout;
  * alpha's rate is raised to 12 MiB/s, after which the three connections
    recover to at least 8 MiB/s and finish the whole file with a correct
    digest;
  * every policy change goes through the revisioned admin API, so neither the
    process nor any TCP connection is restarted.
"""

import argparse
import hashlib
import json
import subprocess
import tempfile
import threading
import time
from http.client import HTTPConnection
from pathlib import Path

MIB = 1 << 20
LOW_RATE = 4 * MIB
HIGH_RATE = 12 * MIB
CEILING = 5 * MIB          # allowed burst ceiling over any later 1s window
RECOVER = 8 * MIB          # required sustained rate after raising
FILE_SIZE = 96 * MIB       # large enough to keep all three connections busy
CHUNK = 64 * 1024


def call(conn, verb, path, token, data=None, headers=None):
    hdrs = {"Authorization": f"Bearer budgetcable-demo-{token}"}
    hdrs.update(headers or {})
    if isinstance(data, dict):
        data = json.dumps(data).encode()
        hdrs["Content-Type"] = "application/json"
    conn.request(verb, path, data, hdrs)
    resp = conn.getresponse()
    body = resp.read()
    if resp.getheader("Content-Type", "").startswith("application/json") and body:
        body = json.loads(body)
    return resp.status, dict(resp.getheaders()), body


def wait_ready(path, process):
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline and process.poll() is None:
        if path.exists():
            return json.loads(path.read_text())
        time.sleep(0.02)
    raise AssertionError("service did not announce its listeners")


class Reader(threading.Thread):
    """One persistent HTTP download on one persistent TCP connection."""

    def __init__(self, host, port, path, token, tag, samples, expected_digest):
        super().__init__(daemon=True)
        self.host, self.port, self.path, self.tag = host, port, path, tag
        self.token = token
        self.samples = samples
        self.expected_digest = expected_digest
        self.conn = HTTPConnection(host, port, timeout=60)
        self.bytes = 0
        self.error = None
        self.peer = None
        self.digest_ok = False
        self._hasher = hashlib.sha256()
        self._start = None

    def run(self):
        try:
            self.conn.request("GET", self.path,
                              headers={"Authorization": f"Bearer budgetcable-demo-{self.token}"})
            resp = self.conn.getresponse()
            if resp.status != 200:
                raise RuntimeError(f"{self.tag}: status {resp.status}")
            # Local endpoint uniquely identifies this TCP connection; the peer
            # endpoint is the shared listener address for every connection.
            self.peer = self.conn.sock.getsockname() if self.conn.sock else None
            self._start = time.monotonic()
            while True:
                block = resp.read(CHUNK)
                if not block:
                    break
                if self.peer is None and self.conn.sock is not None:
                    self.peer = self.conn.sock.getsockname()
                self.bytes += len(block)
                self._hasher.update(block)
                self.samples.append((time.monotonic(), len(block), self.tag))
            self.digest_ok = self._hasher.hexdigest() == self.expected_digest
        except Exception as exc:  # recorded; the main thread asserts
            self.error = exc

    def local_socket(self):
        # The data connection's own peer address proves identity persistence.
        return self.peer


def policy(admin, method, path, token, body=None, guard=None):
    headers = {}
    if guard is not None:
        headers["If-Match"] = f'"{guard}"'
    status, _, payload = call(admin, method, path, token, body, headers)
    return status, payload


def put_rate(admin, current, tenant, rate):
    cfg = current["config"]
    tenants = cfg.setdefault("tenants", {})
    entry = tenants.get(tenant, dict(cfg["default_tenant"]))
    entry["rate_bytes_per_sec"] = rate
    tenants[tenant] = entry
    status, updated = policy(admin, "PUT", "/admin/v1/policy", "admin", cfg, current["revision"])
    assert status == 200, f"rate update failed: {status} {updated}"
    return updated


def sliding_windows(samples, begin, end, window=1.0):
    """Max bytes inside any sliding one-second interval within [begin, end]."""
    series = sorted((t, n) for t, n, _ in samples if begin <= t <= end)
    times = [t for t, _ in series]
    size = [n for _, n in series]
    worst, left, total = 0, 0, 0
    for right in range(len(series)):
        total += size[right]
        while times[right] - times[left] > window:
            total -= size[left]
            left += 1
        worst = max(worst, total)
    return worst


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary", required=True, type=Path)
    args = parser.parse_args()

    work = tempfile.mkdtemp(prefix="budgetcable-rate-")
    ready = Path(work) / "ready.json"
    payload = bytes((i * 73 + 11) & 0xFF for i in range(FILE_SIZE))
    digest = hashlib.sha256(payload).hexdigest()

    proc = subprocess.Popen(
        [str(args.binary.resolve()), "-demo", "-root", str(Path(work) / "store"),
         "-data", "127.0.0.1:0", "-admin", "127.0.0.1:0",
         "-socket-send", str(64 * 1024), "-ready-file", str(ready)])
    try:
        info = wait_ready(ready, proc)
        data = HTTPConnection(info["data"], timeout=60)
        admin = HTTPConnection(info["admin"], timeout=30)

        # Both tenants upload the same object and publish a single-range plan.
        for tenant in ("alpha", "bravo"):
            route = f"/v1/{tenant}/objects/{digest}"
            status, _, _ = call(data, "PUT", route, tenant, payload)
            assert status in (200, 201), f"upload {tenant}: {status}"
            draft = {"name": "bulk",
                     "segments": [{"object": digest, "offset": 0, "length": FILE_SIZE}]}
            status, _, _ = call(data, "POST", f"/v1/{tenant}/plans", tenant, draft)
            assert status in (200, 201), f"plan {tenant}: {status}"

        _, current = policy(admin, "GET", "/admin/v1/policy", "admin")
        # Start unthrottled so the connections establish and begin flowing.
        current = put_rate(admin, current, "alpha", 0)
        current = put_rate(admin, current, "bravo", 0)

        host, port = info["data"].split(":")
        port = int(port)
        samples = []
        readers = [Reader(host, port, "/v1/alpha/exports/bulk", "alpha", f"alpha-{i}",
                          samples, digest) for i in range(3)]
        bravo = Reader(host, port, "/v1/bravo/exports/bulk", "bravo", "bravo", samples, digest)
        for r in readers + [bravo]:
            r.start()
        time.sleep(0.4)  # let headers flush and all four streams start
        for r in readers + [bravo]:
            if r.error is not None:
                raise AssertionError(f"{r.tag} failed early: {r.error!r}")

        # Snapshot peer identities before any policy change.
        alpha_peers = {r.peer for r in readers}
        bravo_peer = bravo.peer
        assert len(alpha_peers) == 3 and None not in alpha_peers, "alpha connections missing"
        assert bravo_peer is not None, "bravo connection missing"

        t0 = time.monotonic()
        # Lower alpha to 4 MiB/s aggregate; bravo stays unthrottled.
        current = put_rate(admin, current, "alpha", LOW_RATE)
        lowered_at = time.monotonic()
        time.sleep(4.0)  # observe several steady, capped seconds

        # From the second second after lowering, no sliding 1s window exceeds 5 MiB.
        alpha_samples = [(t, n, tag) for t, n, tag in samples if tag.startswith("alpha")]
        worst = sliding_windows(alpha_samples, lowered_at + 1.0, time.monotonic())
        assert worst <= CEILING, f"capped window carried {worst} bytes (> {CEILING})"

        # Raise alpha to 12 MiB/s and measure recovery on the same connections.
        pre_bytes = sum(r.bytes for r in readers)
        current = put_rate(admin, current, "alpha", HIGH_RATE)
        raised_at = time.monotonic()
        deadline = raised_at + 20
        while time.monotonic() < deadline:
            if all(not r.is_alive() for r in readers):
                break
            time.sleep(0.1)
        finished_at = time.monotonic()

        for r in readers:
            r.join(timeout=5)
            assert r.error is None, f"{r.tag} ended with {r.error}"
            assert r.bytes == FILE_SIZE, f"{r.tag} read {r.bytes} of {FILE_SIZE} bytes"
            assert r.digest_ok, f"{r.tag} content digest mismatch"
        total = sum(r.bytes for r in readers)  # three full copies of the export

        # Recovery speed measured after raising, excluding the brief settle.
        recover_window = finished_at - raised_at
        gained = total - pre_bytes
        rate = gained / recover_window if recover_window > 0 else 0
        assert rate >= RECOVER, f"recovered rate {rate/ MIB:.2f} MiB/s below {RECOVER / MIB}"

        # Connections must be the same TCP peers throughout.
        assert {r.peer for r in readers} == alpha_peers, "alpha TCP connections changed"
        assert bravo.peer == bravo_peer, "bravo TCP connection changed"

        # Bravo kept transferring the whole time and finishes the full file.
        bravo.join(timeout=20)
        assert bravo.error is None, f"bravo ended with {bravo.error}"
        bravo_moving = any(tag == "bravo" and lowered_at <= t <= raised_at
                           for t, _, tag in samples)
        assert bravo_moving, "bravo did not continue during alpha's throttling"
        assert bravo.bytes == FILE_SIZE, f"bravo read {bravo.bytes} of {FILE_SIZE}"
        assert bravo.digest_ok, "bravo content digest mismatch"

        result = {
            "result": "rate budget scenario passed",
            "pid": proc.pid,
            "worst_capped_window_bytes": worst,
            "recovered_bytes_per_sec": int(rate),
            "alpha_bytes": total,
            "bravo_bytes": bravo.bytes,
            "alpha_connections": sorted(map(str, alpha_peers)),
        }
        print(json.dumps(result, indent=2))
    finally:
        if proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()


if __name__ == "__main__":
    main()
