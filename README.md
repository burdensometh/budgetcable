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
| PUT /v1/{tenant}/objects/{digest} | Publishes bytes after checking the supplied digest. A matching re-upload is idempotent. |
| HEAD /v1/{tenant}/objects/{digest} | Reports file length and digest label. |
| POST /v1/{tenant}/plans | Publishes a tenant plan. The same name and draft return the existing plan. A different draft under that name conflicts. |
| GET /v1/{tenant}/plans | Lists plans in name order. Use `after` and `limit` for paging. |
| GET /v1/{tenant}/plans/{name} | Returns the frozen manifest. |
| DELETE /v1/{tenant}/plans/{name} | Removes the manifest when the quoted label in `If-Match` agrees. Objects are independently retained. |
| POST /v1/{tenant}/plans/{name}/verify | Verifies referenced files in `metadata` or `sha256` mode. Accepts optional `byte_budget` and `object_limit` for bounded checks. |
| GET, HEAD /v1/{tenant}/exports/{name} | Returns the export or its headers. Supports a single bytes range and HTTP validators. An unsupported range unit falls back to the full entity. |
| GET /v1/{tenant}/sessions | Lists retained sessions under the tenant with optional `state`, `after`, and `limit`. |
| GET /v1/{tenant}/sessions/{id} | Returns the selected session and terminal reason when available. |

For a plan, supply a name and a nonempty `segments` array. Each entry contains the file digest `object`, zero-based `offset` and positive `length`. The network export concatenates these spans in submission order. Plan ETags identify the tenant, name, media type and exact ordered ranges. ETags of uploaded objects identify content digests. The optional `media_type` defaults to binary. A two-range example uses `[{"object":"<sha256>","offset":0,"length":12},{"object":"<sha256>","offset":24,"length":8}]`.

Every admitted GET returns an `X-Export-Session` and `X-Policy-Revision`. A successful receipt represents the service writing the complete response to the connection. Client confirmation comes from reading all declared bytes and checking their digest. If a source or destination fails partway, the server closes the affected response and retains a failure result.

A download that enters the admission queue is bound to the plan identity resolved when its request arrived. At the queue-to-delivery handoff, after a slot is granted and before response bytes are committed, the service re-checks that identity. If the plan was deleted while the request waited, the queued GET receives `410 Gone` with code `plan_deleted`; if it was deleted and republished under the same name with different ordered ranges (a new identity), the queued GET receives `409 Conflict` with code `plan_superseded`. In both cases the session is retained in state `rejected` with the matching terminal reason and remains bound to the old identity, and the response carries no stale plan ETag. The waiter never streams the old snapshot and never silently switches to the new one; the client must issue a fresh GET. A transfer whose first bytes have already started is pinned to its resolved manifest and open objects, so a delete or same-name republish does not interrupt it and the original connection can finish the old artifact. A GET initiated after the mutation resolves the current plan and receives the new ETag and bytes. `scripts/handoff_check.py` exercises this handoff against a live instance with a one-session policy.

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
