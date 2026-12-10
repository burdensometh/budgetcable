# BudgetCable

BudgetCable publishes immutable exports made of byte ranges from tenant-owned files. A caller uploads objects by SHA-256, publishes the ordered ranges as a plan, then downloads the assembled bytes over HTTP. The service reads files directly and keeps a bounded per-transfer prefetch window. A separate listener manages transfer policies and provides session, admission and Linux resource observations.

## Run on Linux

```sh
CGO_ENABLED=0 GOTOOLCHAIN=local GOPROXY=off go build -trimpath -o bin/budgetcable ./cmd/budgetcable
./bin/budgetcable -demo -root var -data 127.0.0.1:8090 -admin 127.0.0.1:8091
```

Use Go 1.24 or newer. The server writes one JSON line with its PID, instance and bound addresses. Use port 0 for separate ephemeral listeners. Demo mode serves synthetic users `alpha`, `bravo` and `fast` on loopback, with bearer tokens `budgetcable-demo-alpha`, `budgetcable-demo-bravo` and `budgetcable-demo-fast`. The management demo token is `budgetcable-demo-admin`. Outside demo mode provide a private JSON credentials file with distinct `admin` and `tenants` tokens, using the shape `{"admin":"…","tenants":{"alpha":"…"}}`. Listener addresses outside loopback require PEM TLS certificate and key. Use an application-owned data directory. One BudgetCable process can write it at a time.

```sh
sh scripts/verify.sh
```

The verification entry builds and tests in a temporary directory, then uses an actual service instance on loopback. It needs Python 3 in addition to Go.

## Artifact API

Send the tenant bearer token with each request. These endpoints use the data listener.

| Method and path | Result |
|---|---|
| PUT /v1/{tenant}/objects/{digest} | Publishes bytes after checking the supplied digest. A matching re-upload is idempotent. A `Content-Range` (or offset header/query) makes the same request a resumable chunk append. |
| HEAD /v1/{tenant}/objects/{digest} | Reports file length and digest label for a published object. With `?resume=1` (or `X-Resume: 1`) on an unfinished upload it reports the retained offset instead. |
| GET /v1/{tenant}/objects/{digest} | Returns the published object metadata. With `?resume=1` it returns the resumable upload status. |
| POST /v1/{tenant}/uploads | Declares a digest-keyed resumable upload: `{"digest":"<sha256>","size":<total bytes>}` (also accepts `length`/`total`/`bytes` and `sha256` aliases). Returns the retained offset; idempotent for the same declaration. |
| GET, HEAD /v1/{tenant}/uploads/{digest} | Reports `received`/`offset` retained bytes, declared `size` and `complete`. Unknown uploads return 404; treat that as offset 0. Response headers `Upload-Offset`, `X-Upload-Offset`, `X-Upload-Received`, `X-Upload-Total` and `X-Upload-Complete` carry the same values. |
| PUT /v1/{tenant}/uploads/{digest} | Appends one chunk. Use `Content-Range: bytes <start>-<end>/<total>` (inclusive end), or `Upload-Offset`/`X-Upload-Offset` plus `?offset=` with `size`/`total`/`length`. The chunk must start exactly at the reported offset; the final chunk verifies the SHA-256 and atomically publishes the object. |
| POST /v1/{tenant}/uploads/{digest}/complete | Verifies the fully retained upload and publishes the object (used to finish after a lost final response). |
| DELETE /v1/{tenant}/uploads/{digest} | Discards the retained staging bytes and state. A published object is never touched. |
| GET, HEAD /v1/{tenant}/objects/{digest}/upload and /resume | Aliases of the upload status resource. `PUT`/`POST` on the same paths append a chunk. |
| POST /v1/{tenant}/plans | Publishes a tenant plan. The same name and draft return the existing plan. A different draft under that name conflicts. |
| GET /v1/{tenant}/plans | Lists plans in name order. Use `after` and `limit` for paging. |
| GET /v1/{tenant}/plans/{name} | Returns the frozen manifest. |
| DELETE /v1/{tenant}/plans/{name} | Removes the manifest when the quoted label in `If-Match` agrees. Objects are independently retained. |
| POST /v1/{tenant}/plans/{name}/verify | Verifies referenced files in `metadata` or `sha256` mode. Accepts optional `byte_budget` and `object_limit` for bounded checks. |
| GET, HEAD /v1/{tenant}/exports/{name} | Returns the export or its headers. Supports a single bytes range and HTTP validators. An unsupported range unit falls back to the full entity. |
| GET /v1/{tenant}/sessions | Lists retained sessions under the tenant with optional `state`, `after`, and `limit`. |
| GET /v1/{tenant}/sessions/{id} | Returns the selected session and terminal reason when available. |

For a plan, supply a name and a nonempty `segments` array. Each entry contains the file digest `object`, zero-based `offset` and positive `length`. The network export concatenates these spans in submission order. Plan ETags identify the tenant, name, media type and exact ordered ranges. ETags of uploaded objects identify content digests. The optional `media_type` defaults to binary. A two-range example uses `[{"object":"<sha256>","offset":0,"length":12},{"object":"<sha256>","offset":24,"length":8}]`.

## Resumable object uploads

Large objects can be uploaded as a sequence of contiguous chunks keyed by the tenant and the **complete** content SHA-256. The retained prefix is durable under the application data directory (`<root>/<tenant>/uploads/<digest>.part` plus an atomic `<digest>.state.json` commit record), so a broken connection or a service restart does not lose the committed bytes. Startup cleanup removes only orphaned state-write temp files; committed resume state is never deleted.

Recommended flow:

1. Compute the whole file's SHA-256 `D` and length `N`. Optionally declare the session with `POST /v1/{tenant}/uploads` body `{"digest":D,"size":N}` (returns `201` for a new session or `200` with the current offset).
2. Ask for the resume point with `GET /v1/{tenant}/uploads/{D}`. The JSON `received` (also `offset`/`bytes_received`/`uploaded`, and the `X-Upload-Offset` header) is the number of committed bytes. A `404 upload_not_found` means zero bytes are retained.
3. Send the remaining bytes in chunks. Each chunk is a `PUT /v1/{tenant}/uploads/{D}` with `Content-Range: bytes <start>-<end>/<N>` where `<start>` equals the reported offset and `<end>` is inclusive. The server appends only at that exact offset, fsyncs the chunk and atomically advances the committed offset. Any other offset is rejected with `409 offset_mismatch` and the true retained offset in the error body and `X-Upload-Offset`; no byte is written. Malformed ranges or conflicting totals are `400`/`409`.
4. The chunk that reaches `N` makes the server hash the complete prefix. A digest mismatch returns `400 digest_mismatch`; the staged bytes and state are retained (so the failure never corrupts prior progress), but no object is published. On a match the part is atomically renamed to `objects/<D>` and the response is `201` with the `Object` receipt (`digest`, `size`, `created:true`) and `ETag`/`Location` headers. A repeated final chunk, `POST .../complete`, or a plain whole-file `PUT /v1/{tenant}/objects/{D}` after success is idempotent and returns the existing object (`200`, `created:false`); retries never create a second object file.

The same chunk protocol is available directly on `PUT /v1/{tenant}/objects/{D}` when the request carries `Content-Range`, or `Upload-Offset`/`X-Upload-Offset` with `?offset=` and a total (`size`/`total`/`length` query or `Upload-Length`/`X-Upload-Total` header). Progress aliases are `GET|HEAD /v1/{tenant}/objects/{D}/upload`, `/resume`, and `GET /v1/{tenant}/objects/{D}?resume=1`; `HEAD /v1/{tenant}/objects/{D}?resume=1` reports the offset of an unfinished upload.

Invariants enforced by the store:

- Before the complete digest matches, `objects/<D>` does not exist: `HEAD`/`GET` object metadata return 404 and `POST /v1/{tenant}/plans` referencing the digest fails with `404`, so the partial bytes can never be published in a plan or served by an export.
- A chunk is committed only after its full body is read and fsynced; a chunk cut by a disconnect leaves an uncommitted tail that is truncated during recovery, so the reported offset always names a durable contiguous prefix.
- Wrong offsets and wrong digests never mutate committed progress; concurrent chunks for one digest are serialized by a per-key lock and the process holds the exclusive data-directory lock.
- `DELETE /v1/{tenant}/uploads/{D}` discards staging only; published objects and existing plans/exports remain usable.

`scripts/resume_smoke.py` exercises this flow against a real instance, including a hard kill and restart with the same data directory and a torn chunk.

Every admitted GET returns an `X-Export-Session` and `X-Policy-Revision`. A successful receipt represents the service writing the complete response to the connection. Client confirmation comes from reading all declared bytes and checking their digest. If a source or destination fails partway, the server closes the affected response and retains a failure result.

## Online controls and observation

The management listener uses the management token. Receive the current policy and the quoted revision from `GET /admin/v1/policy`. Submit a full config to `PUT /admin/v1/policy` with that revision in `If-Match`. A successful update returns a new revision. Preview uses the same config and guard on `POST /admin/v1/policy/preview`. Restore accepts `{"revision":1}` on `POST /admin/v1/policy/restore` with the current revision guard. History and audit are under `/admin/v1/policy/history` and `/admin/v1/policy/audit`.

Configuration keys are `global`, `default_tenant`, `tenants`, `transfer` and `wait_timeout_ms`. Each limit has `sessions`, `bytes` and `queued`. A tenant can also be temporarily `paused`. Transfer configuration uses `chunk_bytes`, `window_chunks`, `flush_bytes` and `write_timeout_ms`. A startup file supplied with `-policy` uses the same shape as the config in the policy response. The process keeps current policy and a bounded revision history in memory.

| Management path | Data |
|---|---|
| /admin/v1/status | PID, server instance, admission, sessions, connections and upload utilization. |
| /admin/v1/admission | Current slots, reserved payload bytes, queue and grant totals by tenant or globally. |
| /admin/v1/sessions | Cross-tenant session listing with optional tenant and state filters. |
| /admin/v1/connections | Actual data TCP address pairs and state, with instance-scoped IDs. |
| /admin/v1/resources | Last sample from Go runtime, procfs and cgroup v2 when readable. |
| /admin/v1/resources/history | Recent samples by generation. |
| /admin/v1/resources/interval | Counter and gauge differences from `first` through `last` sample. |
| /admin/v1/storage | Bounded scans of configured tenants' persisted objects and plans. |

Reserved payload bytes describe admitted application work. Kernel socket buffers, filesystem cache, metadata and the Go runtime contribute separately to process and cgroup usage. Resource samples report unavailable files explicitly. For Linux container measurements use a bounded cgroup v2 with a readable unified mount. Keep the service in the same cgroup across a measurement and compare complete byte delivery alongside read-only process and cgroup counters.
