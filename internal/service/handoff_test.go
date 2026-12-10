package service

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"log/slog"
	"net"
	"net/http"
	"path/filepath"
	"testing"
	"time"

	"budgetcable/internal/admission"
	"budgetcable/internal/observe"
	"budgetcable/internal/plan"
	"budgetcable/internal/policy"
)

// These tests pin the queue->delivery handoff contract for task 143-budgetcable-ex02:
// a download parked in the admission queue across a plan delete/republish must
// be invalidated explicitly, while the transfer that already started keeps
// serving the pinned old artifact and a later download gets the new identity.

const handoffAlphaToken = "budgetcable-demo-alpha"

type handoffEnv struct {
	t      *testing.T
	svc    *Service
	base   string
	server *http.Server
	ln     net.Listener
}

// handoffSendBufferListener caps the TCP send buffer on accepted data
// connections, mirroring the production listener's -socket-send behavior so a
// parked reader applies backpressure and the in-flight transfer keeps its slot.
type handoffSendBufferListener struct {
	net.Listener
}

func (l *handoffSendBufferListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	if tcp, ok := conn.(*net.TCPConn); ok {
		_ = tcp.SetWriteBuffer(16384)
	}
	return conn, nil
}

func newHandoffEnv(t *testing.T) *handoffEnv {
	t.Helper()
	cfg := policy.Default()
	cfg.Global = policy.Limits{Sessions: 4, Bytes: 64 << 20, Queued: 16}
	// One tenant slot so the second download deterministically queues.
	cfg.DefaultTenant = policy.Tenant{Limits: policy.Limits{Sessions: 1, Bytes: 1 << 20, Queued: 8}}
	cfg.Transfer = policy.Transfer{
		ChunkBytes: 4096, WindowChunks: 1, FlushBytes: 4096, WriteTimeoutMS: 10000,
	}
	cfg.WaitTimeoutMS = 10000

	store, err := plan.Open(filepath.Join(t.TempDir(), "store"), 64<<20)
	if err != nil {
		t.Fatal(err)
	}
	manager, err := policy.New(cfg, 8)
	if err != nil {
		t.Fatal(err)
	}
	registry, err := observe.NewRegistry(128, 128)
	if err != nil {
		t.Fatal(err)
	}
	sampler, err := observe.NewSampler(100*time.Millisecond, 8)
	if err != nil {
		t.Fatal(err)
	}
	svc, err := New(Config{
		Store: store, Manager: manager, Registry: registry, Sampler: sampler,
		Credentials: DemoCredentials(), Uploads: 4,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ln = &handoffSendBufferListener{Listener: ln}
	server := &http.Server{Handler: svc.Data()}
	go func() { _ = server.Serve(ln) }()
	env := &handoffEnv{
		t: t, svc: svc, base: "http://" + ln.Addr().String(), server: server, ln: ln,
	}
	t.Cleanup(func() {
		_ = server.Close()
		_ = ln.Close()
	})
	return env
}

func (e *handoffEnv) url(path string) string { return e.base + path }

func handoffDo(t *testing.T, method, url, token string, body []byte, headers map[string]string) (*http.Response, []byte) {
	t.Helper()
	var reader io.Reader
	if body != nil {
		reader = bytes.NewReader(body)
	}
	req, err := http.NewRequest(method, url, reader)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	for key, value := range headers {
		req.Header.Set(key, value)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, url, err)
	}
	raw, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil {
		t.Fatal(err)
	}
	return resp, raw
}

func (e *handoffEnv) upload(t *testing.T, content []byte) string {
	t.Helper()
	sum := sha256.Sum256(content)
	digest := hex.EncodeToString(sum[:])
	resp, raw := handoffDo(t, http.MethodPut, e.url("/v1/alpha/objects/"+digest), handoffAlphaToken,
		content, map[string]string{"Content-Type": "application/octet-stream"})
	if resp.StatusCode != http.StatusCreated && resp.StatusCode != http.StatusOK {
		t.Fatalf("upload object: status=%d body=%s", resp.StatusCode, raw)
	}
	return digest
}

func (e *handoffEnv) publish(t *testing.T, name, digest string, length int64) plan.Manifest {
	t.Helper()
	draft := map[string]any{
		"name": name,
		"segments": []map[string]any{
			{"object": digest, "offset": 0, "length": length},
		},
	}
	body, err := json.Marshal(draft)
	if err != nil {
		t.Fatal(err)
	}
	resp, raw := handoffDo(t, http.MethodPost, e.url("/v1/alpha/plans"), handoffAlphaToken, body,
		map[string]string{"Content-Type": "application/json"})
	if resp.StatusCode != http.StatusCreated && resp.StatusCode != http.StatusOK {
		t.Fatalf("publish plan: status=%d body=%s", resp.StatusCode, raw)
	}
	var manifest plan.Manifest
	if err := json.Unmarshal(raw, &manifest); err != nil {
		t.Fatalf("decode manifest: %v body=%s", err, raw)
	}
	return manifest
}

func (e *handoffEnv) alphaUsage() admission.Usage {
	status := e.svc.gate.Status()
	for _, tenant := range status.Tenants {
		if tenant.Tenant == "alpha" {
			return tenant.Usage
		}
	}
	return admission.Usage{}
}

func (e *handoffEnv) waitUsage(key string, want int, timeout time.Duration) {
	e.t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		usage := e.alphaUsage()
		switch key {
		case "sessions":
			if usage.Sessions >= want {
				return
			}
		case "queued":
			if usage.Queued >= want {
				return
			}
		}
		time.Sleep(2 * time.Millisecond)
	}
	e.t.Fatalf("timed out waiting for alpha %s>=%d, usage=%+v", key, want, e.alphaUsage())
}

func (e *handoffEnv) waitSession(id string, want observe.State) observe.Session {
	e.t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	var last observe.Session
	for time.Now().Before(deadline) {
		session, err := e.svc.registry.Get("alpha", id)
		if err == nil {
			last = session
			if session.State == want {
				return session
			}
		}
		time.Sleep(2 * time.Millisecond)
	}
	e.t.Fatalf("session %s did not reach %s (last=%+v)", id, want, last)
	return observe.Session{}
}

func (e *handoffEnv) waitingFor(planName, excludeID string) observe.Session {
	e.t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		page, err := e.svc.registry.List(observe.Filter{
			Tenant: "alpha", State: observe.Waiting, Limit: 50,
		})
		if err == nil {
			for _, session := range page.Entries {
				if session.Plan == planName && session.ID != excludeID {
					return session
				}
			}
		}
		time.Sleep(2 * time.Millisecond)
	}
	e.t.Fatalf("no waiting session for plan %q", planName)
	return observe.Session{}
}

func (e *handoffEnv) waitAdmissionDrained() {
	e.t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		usage := e.alphaUsage()
		if usage.Sessions == 0 && usage.Queued == 0 {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	e.t.Fatalf("admission usage did not drain: %+v", e.alphaUsage())
}

// waitHolderPartiallyStreaming asserts the parked old connection is still
// mid-transfer: it has written some bytes but not the whole artifact, which
// proves its admission lease is still held and backpressure is in effect.
func (e *handoffEnv) waitHolderPartiallyStreaming(id string, total int64) {
	e.t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	var last observe.Session
	for time.Now().Before(deadline) {
		session, err := e.svc.registry.Get("alpha", id)
		if err == nil {
			last = session
			if session.State == observe.Streaming && session.Written > 0 && session.Written < total {
				return
			}
		}
		time.Sleep(2 * time.Millisecond)
	}
	e.t.Fatalf("holder %s never stayed partially streaming (last=%+v total=%d)", id, last, total)
}

type handoffHolderResult struct {
	status int
	etag   string
	body   []byte
	err    error
}

type handoffHolder struct {
	sessionCh chan string
	ready     chan struct{}
	release   chan struct{}
	done      chan handoffHolderResult
}

// startHandoffHolder issues a GET, reads the first block so the server has
// started streaming and holds the tenant slot, then parks until release.
func startHandoffHolder(e *handoffEnv, path string, firstBytes int) *handoffHolder {
	h := &handoffHolder{
		sessionCh: make(chan string, 1),
		ready:     make(chan struct{}),
		release:   make(chan struct{}),
		done:      make(chan handoffHolderResult, 1),
	}
	go func() {
		req, err := http.NewRequest(http.MethodGet, e.url(path), nil)
		if err != nil {
			h.done <- handoffHolderResult{err: err}
			close(h.ready)
			return
		}
		req.Header.Set("Authorization", "Bearer "+handoffAlphaToken)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			h.done <- handoffHolderResult{err: err}
			close(h.ready)
			return
		}
		defer resp.Body.Close()
		h.sessionCh <- resp.Header.Get("X-Export-Session")
		first := make([]byte, firstBytes)
		n, err := io.ReadFull(resp.Body, first)
		if err != nil {
			h.done <- handoffHolderResult{status: resp.StatusCode, etag: resp.Header.Get("ETag"), err: err}
			close(h.ready)
			return
		}
		close(h.ready)
		<-h.release
		rest, err := io.ReadAll(resp.Body)
		if err != nil {
			h.done <- handoffHolderResult{status: resp.StatusCode, etag: resp.Header.Get("ETag"), err: err}
			return
		}
		h.done <- handoffHolderResult{
			status: resp.StatusCode,
			etag:   resp.Header.Get("ETag"),
			body:   append(append([]byte(nil), first[:n]...), rest...),
		}
	}()
	return h
}

func (h *handoffHolder) waitReady(t *testing.T) string {
	t.Helper()
	select {
	case result := <-h.done:
		t.Fatalf("holder failed before streaming: %v", result.err)
	case <-h.ready:
	}
	select {
	case id := <-h.sessionCh:
		return id
	default:
		return ""
	}
}

func (h *handoffHolder) waitDone(t *testing.T) handoffHolderResult {
	t.Helper()
	select {
	case result := <-h.done:
		return result
	case <-time.After(15 * time.Second):
		t.Fatal("holder did not finish after release")
		return handoffHolderResult{}
	}
}

type handoffGetResult struct {
	status int
	etag   string
	code   string
	raw    []byte
	err    error
}

func startHandoffGet(e *handoffEnv, path string) <-chan handoffGetResult {
	ch := make(chan handoffGetResult, 1)
	go func() {
		req, err := http.NewRequest(http.MethodGet, e.url(path), nil)
		if err != nil {
			ch <- handoffGetResult{err: err}
			return
		}
		req.Header.Set("Authorization", "Bearer "+handoffAlphaToken)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			ch <- handoffGetResult{err: err}
			return
		}
		defer resp.Body.Close()
		raw, err := io.ReadAll(resp.Body)
		if err != nil {
			ch <- handoffGetResult{err: err}
			return
		}
		result := handoffGetResult{status: resp.StatusCode, etag: resp.Header.Get("ETag"), raw: raw}
		var body ErrorBody
		if json.Unmarshal(raw, &body) == nil {
			result.code = body.Code
		}
		ch <- result
	}()
	return ch
}

// TestHandoffQueuedReplace143 is the core regression: a queued download across
// delete + same-name republish is rejected at the handoff, the streaming old
// connection finishes old bytes, and a new download receives new identity.
func TestHandoffQueuedReplace143(t *testing.T) {
	e := newHandoffEnv(t)

	// Several MiB so the parked, tiny-buffer client applies backpressure and
	// the old transfer is still streaming (and holding the sole slot) when the
	// plan is mutated.
	old := bytes.Repeat([]byte("OLD-HANDOFF-ARTIFACT-"), 200000)
	oldDigest := e.upload(t, old)
	const name = "handoff-replace-143"
	oldManifest := e.publish(t, name, oldDigest, int64(len(old)))
	oldETag := oldManifest.ETag()

	holder := startHandoffHolder(e, "/v1/alpha/exports/"+name, 4096)
	holderSID := holder.waitReady(t)
	if holderSID == "" {
		t.Fatal("holder did not receive an export session id")
	}
	e.waitUsage("sessions", 1, 5*time.Second)
	e.waitHolderPartiallyStreaming(holderSID, int64(len(old)))

	queued := startHandoffGet(e, "/v1/alpha/exports/"+name)
	e.waitUsage("queued", 1, 5*time.Second)
	queuedSession := e.waitingFor(name, holderSID)
	if queuedSession.Identity != oldManifest.Identity {
		t.Fatalf("queued session bound identity %q, want old %q", queuedSession.Identity, oldManifest.Identity)
	}

	// Delete the original plan with its quoted identity guard.
	resp, raw := handoffDo(t, http.MethodDelete, e.url("/v1/alpha/plans/"+name), handoffAlphaToken,
		nil, map[string]string{"If-Match": oldETag})
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("delete plan: status=%d body=%s", resp.StatusCode, raw)
	}

	// Publish new content under the same name.
	newContent := bytes.Repeat([]byte("NEW-HANDOFF-CONTENT-"), 4000)
	newDigest := e.upload(t, newContent)
	newManifest := e.publish(t, name, newDigest, int64(len(newContent)))
	if newManifest.Identity == oldManifest.Identity {
		t.Fatal("republished plan must have a new identity")
	}
	newETag := newManifest.ETag()

	// The already-started old connection drains and must read the old artifact.
	close(holder.release)
	holderResult := holder.waitDone(t)
	if holderResult.err != nil {
		t.Fatalf("old holder transfer error: %v", holderResult.err)
	}
	if holderResult.status != http.StatusOK || holderResult.etag != oldETag {
		t.Fatalf("old holder status/etag=%d %q, want 200 %q", holderResult.status, holderResult.etag, oldETag)
	}
	if !bytes.Equal(holderResult.body, old) {
		t.Fatalf("old holder delivered %d bytes, want %d identical old bytes", len(holderResult.body), len(old))
	}
	holderReceipt := e.waitSession(holderSID, observe.Complete)
	if holderReceipt.Identity != oldManifest.Identity || holderReceipt.Written != int64(len(old)) {
		t.Fatalf("old holder receipt not complete on old identity: %+v", holderReceipt)
	}

	// The queued request wins the slot and must get a clear invalidation.
	select {
	case result := <-queued:
		if result.err != nil {
			t.Fatalf("queued request transport error: %v", result.err)
		}
		if result.status != http.StatusConflict {
			t.Fatalf("queued status=%d, want 409; body=%s", result.status, result.raw)
		}
		if result.code != "plan_superseded" {
			t.Fatalf("queued error code=%q, want plan_superseded; body=%s", result.code, result.raw)
		}
		if result.etag != "" {
			t.Fatalf("invalidation response leaked stale ETag %q", result.etag)
		}
		if bytes.Equal(result.raw, old) || bytes.Equal(result.raw, newContent) {
			t.Fatal("invalidation response must not carry either artifact's bytes")
		}
	case <-time.After(15 * time.Second):
		t.Fatal("queued request never resolved after the slot was released")
	}
	queuedReceipt := e.waitSession(queuedSession.ID, observe.Rejected)
	if queuedReceipt.Reason != "plan_superseded" {
		t.Fatalf("queued session reason=%q, want plan_superseded", queuedReceipt.Reason)
	}
	if queuedReceipt.Identity != oldManifest.Identity {
		t.Fatalf("queued session identity changed to %q", queuedReceipt.Identity)
	}

	// A download initiated after the handoff gets the new identity and bytes.
	resp, raw = handoffDo(t, http.MethodGet, e.url("/v1/alpha/exports/"+name), handoffAlphaToken, nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("fresh download status=%d body=%s", resp.StatusCode, raw)
	}
	if resp.Header.Get("ETag") != newETag {
		t.Fatalf("fresh download ETag=%q, want %q", resp.Header.Get("ETag"), newETag)
	}
	if !bytes.Equal(raw, newContent) {
		t.Fatalf("fresh download returned %d bytes, want %d new bytes", len(raw), len(newContent))
	}
	newSID := resp.Header.Get("X-Export-Session")
	if newSID == "" {
		t.Fatal("fresh download missing X-Export-Session")
	}
	newReceipt := e.waitSession(newSID, observe.Complete)
	if newReceipt.Identity != newManifest.Identity {
		t.Fatalf("fresh receipt identity=%q, want %q", newReceipt.Identity, newManifest.Identity)
	}

	e.waitAdmissionDrained()
}

// TestHandoffQueuedDelete143 covers deletion without a same-name replacement:
// the waiter is invalidated with Gone and a subsequent download is 404.
func TestHandoffQueuedDelete143(t *testing.T) {
	e := newHandoffEnv(t)

	old := bytes.Repeat([]byte("OLD-DELETE-HANDOFF-"), 20000)
	oldDigest := e.upload(t, old)
	const name = "handoff-deleted-143"
	oldManifest := e.publish(t, name, oldDigest, int64(len(old)))
	oldETag := oldManifest.ETag()

	holder := startHandoffHolder(e, "/v1/alpha/exports/"+name, 4096)
	holderSID := holder.waitReady(t)
	e.waitUsage("sessions", 1, 5*time.Second)

	queued := startHandoffGet(e, "/v1/alpha/exports/"+name)
	e.waitUsage("queued", 1, 5*time.Second)
	queuedSession := e.waitingFor(name, holderSID)

	resp, raw := handoffDo(t, http.MethodDelete, e.url("/v1/alpha/plans/"+name), handoffAlphaToken,
		nil, map[string]string{"If-Match": oldETag})
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("delete plan: status=%d body=%s", resp.StatusCode, raw)
	}

	close(holder.release)
	holderResult := holder.waitDone(t)
	if holderResult.err != nil || !bytes.Equal(holderResult.body, old) {
		t.Fatalf("old holder after deletion: err=%v bytes=%d want %d", holderResult.err, len(holderResult.body), len(old))
	}
	e.waitSession(holderSID, observe.Complete)

	select {
	case result := <-queued:
		if result.err != nil {
			t.Fatalf("queued request transport error: %v", result.err)
		}
		if result.status != http.StatusGone || result.code != "plan_deleted" {
			t.Fatalf("queued delete result status=%d code=%q body=%s", result.status, result.code, result.raw)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("queued request never resolved")
	}
	receipt := e.waitSession(queuedSession.ID, observe.Rejected)
	if receipt.Reason != "plan_deleted" {
		t.Fatalf("queued delete reason=%q, want plan_deleted", receipt.Reason)
	}

	resp, raw = handoffDo(t, http.MethodGet, e.url("/v1/alpha/exports/"+name), handoffAlphaToken, nil, nil)
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("download after deletion status=%d, want 404 body=%s", resp.StatusCode, raw)
	}
	var body ErrorBody
	if err := json.Unmarshal(raw, &body); err != nil || body.Code != "not_found" {
		t.Fatalf("post-delete error body=%s (decode %v)", raw, err)
	}

	e.waitAdmissionDrained()
}

// TestHandoffGateLeaseBarrier143 occupies the tenant's sole session slot with
// a directly-held gate lease, so the download is deterministically queued
// across the delete+republish mutation. Releasing the lease is the exact
// handoff moment; the queued request must be invalidated then.
func TestHandoffGateLeaseBarrier143(t *testing.T) {
	e := newHandoffEnv(t)

	oldContent := []byte("gate-lease-old-artifact-bytes")
	oldDigest := e.upload(t, oldContent)
	const name = "handoff-lease-barrier-143"
	oldManifest := e.publish(t, name, oldDigest, int64(len(oldContent)))
	oldETag := oldManifest.ETag()

	slot, err := e.svc.gate.Acquire(context.Background(), admission.Request{
		Tenant: "alpha", Size: 4096,
	})
	if err != nil {
		t.Fatalf("occupy slot: %v", err)
	}
	t.Cleanup(slot.Release)
	e.waitUsage("sessions", 1, 5*time.Second)

	queued := startHandoffGet(e, "/v1/alpha/exports/"+name)
	e.waitUsage("queued", 1, 5*time.Second)
	queuedSession := e.waitingFor(name, "")
	if queuedSession.Identity != oldManifest.Identity {
		t.Fatalf("queued identity %q want %q", queuedSession.Identity, oldManifest.Identity)
	}

	resp, raw := handoffDo(t, http.MethodDelete, e.url("/v1/alpha/plans/"+name), handoffAlphaToken,
		nil, map[string]string{"If-Match": oldETag})
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("delete: status=%d body=%s", resp.StatusCode, raw)
	}
	newContent := []byte("gate-lease-new-artifact-bytes-DIFFERENT")
	newDigest := e.upload(t, newContent)
	newManifest := e.publish(t, name, newDigest, int64(len(newContent)))
	if newManifest.Identity == oldManifest.Identity {
		t.Fatal("new identity expected")
	}

	// Free the slot: the gate hands it to the queued download at the barrier.
	slot.Release()

	select {
	case result := <-queued:
		if result.err != nil {
			t.Fatalf("queued transport: %v", result.err)
		}
		if result.status != http.StatusConflict || result.code != "plan_superseded" {
			t.Fatalf("queued result status=%d code=%q body=%s", result.status, result.code, result.raw)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("queued download never resolved after slot release")
	}
	receipt := e.waitSession(queuedSession.ID, observe.Rejected)
	if receipt.Reason != "plan_superseded" || receipt.Identity != oldManifest.Identity {
		t.Fatalf("queued receipt=%+v", receipt)
	}

	resp, raw = handoffDo(t, http.MethodGet, e.url("/v1/alpha/exports/"+name), handoffAlphaToken, nil, nil)
	if resp.StatusCode != http.StatusOK || resp.Header.Get("ETag") != newManifest.ETag() ||
		!bytes.Equal(raw, newContent) {
		t.Fatalf("fresh download status=%d etag=%q body=%q", resp.StatusCode, resp.Header.Get("ETag"), raw)
	}
	e.waitAdmissionDrained()
}
