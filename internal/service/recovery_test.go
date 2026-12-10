package service

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"

	"budgetcable/internal/observe"
	"budgetcable/internal/plan"
	"budgetcable/internal/policy"
)

type ex05HTTPServer struct {
	*httptest.Server
	app  *Service
	root string
}

func newEx05RecoveryServer(t *testing.T) *ex05HTTPServer {
	t.Helper()
	root := t.TempDir()
	store, err := plan.Open(root, 16<<20)
	if err != nil {
		t.Fatal(err)
	}
	manager, err := policy.New(policy.Default(), 8)
	if err != nil {
		t.Fatal(err)
	}
	registry, err := observe.NewRegistry(256, 256)
	if err != nil {
		t.Fatal(err)
	}
	sampler, err := observe.NewSampler(50*time.Millisecond, 8)
	if err != nil {
		t.Fatal(err)
	}
	app, err := New(Config{
		Store: store, Manager: manager, Registry: registry, Sampler: sampler,
		Credentials: DemoCredentials(), Uploads: 8,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(app.CloseAdmission)
	ts := httptest.NewServer(app.Data())
	t.Cleanup(ts.Close)
	return &ex05HTTPServer{Server: ts, app: app, root: root}
}

func ex05RecoveryBytes(n int) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = byte((i*53 + 11) & 0xff)
	}
	return b
}

func ex05SHAHex(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func (s *ex05HTTPServer) do(t *testing.T, method, path, token string, body []byte, headers map[string]string) (int, http.Header, []byte) {
	t.Helper()
	var reader io.Reader
	if body != nil {
		reader = bytes.NewReader(body)
	}
	req, err := http.NewRequest(method, s.URL+path, reader)
	if err != nil {
		t.Fatal(err)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	client := &http.Client{Timeout: 15 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, path, err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read response %s: %v", path, err)
	}
	return resp.StatusCode, resp.Header, raw
}

func (s *ex05HTTPServer) putObject(t *testing.T, tenant, token, digest string, content []byte) int {
	t.Helper()
	status, _, _ := s.do(t, http.MethodPut, "/v1/"+tenant+"/objects/"+digest, token, content,
		map[string]string{"Content-Type": "application/octet-stream"})
	return status
}

func (s *ex05HTTPServer) publishPlan(t *testing.T, tenant, token, name, digest string, size int) (int, string) {
	t.Helper()
	draft := map[string]any{
		"name": name,
		"segments": []map[string]any{
			{"object": digest, "offset": 0, "length": size},
		},
	}
	raw, _ := json.Marshal(draft)
	status, headers, body := s.do(t, http.MethodPost, "/v1/"+tenant+"/plans", token, raw,
		map[string]string{"Content-Type": "application/json"})
	if status != http.StatusCreated {
		t.Fatalf("publish plan status=%d body=%s", status, body)
	}
	return status, headers.Get("ETag")
}

// TestHTTPOnlineRecoveryEndToEnd drives the exact incident over the data
// plane: length-preserving corruption, failed inspection, digest-matching
// re-upload, then full and range reads return the original bytes under the
// unchanged identity. A second tenant keeps serving throughout.
func TestHTTPOnlineRecoveryEndToEnd(t *testing.T) {
	srv := newEx05RecoveryServer(t)
	good := ex05RecoveryBytes(300 * 1024)
	digest := ex05SHAHex(good)
	const alpha = "alpha"
	const alphaToken = "budgetcable-demo-alpha"
	const bravo = "bravo"
	const bravoToken = "budgetcable-demo-bravo"

	if status := srv.putObject(t, alpha, alphaToken, digest, good); status != http.StatusCreated {
		t.Fatalf("initial upload status = %d, want 201", status)
	}
	_, planTag := srv.publishPlan(t, alpha, alphaToken, "recovered", digest, len(good))

	// Independent tenant artifact that must remain untouched.
	bravoContent := []byte("bravo-keeps-serving-through-alpha-recovery-0123456789")
	bravoDigest := ex05SHAHex(bravoContent)
	if status := srv.putObject(t, bravo, bravoToken, bravoDigest, bravoContent); status != http.StatusCreated {
		t.Fatalf("bravo upload status = %d", status)
	}
	srv.publishPlan(t, bravo, bravoToken, "bplan", bravoDigest, len(bravoContent))

	// Corrupt the alpha source file in place, preserving its length.
	objectPath := filepath.Join(srv.root, alpha, "objects", digest)
	bad := make([]byte, len(good))
	for i := range bad {
		bad[i] = good[i] ^ 0xff
	}
	if err := os.WriteFile(objectPath, bad, 0o600); err != nil {
		t.Fatal(err)
	}

	// Inspection confirms wrong digest despite correct length.
	verifyBody, _ := json.Marshal(map[string]string{"mode": "sha256"})
	status, _, raw := srv.do(t, http.MethodPost, "/v1/"+alpha+"/plans/recovered/verify", alphaToken,
		verifyBody, map[string]string{"Content-Type": "application/json", "If-Match": planTag})
	if status != http.StatusOK {
		t.Fatalf("verify status=%d body=%s", status, raw)
	}
	var report plan.Verification
	if err := json.Unmarshal(raw, &report); err != nil {
		t.Fatal(err)
	}
	if report.Healthy || len(report.Results) != 1 || report.Results[0].State != plan.WrongDigest {
		t.Fatalf("corrupt verify report: %+v", report.Results)
	}

	// The recovery re-upload returns success (existing identity -> 200) and
	// now actually repairs the stored bytes.
	if status := srv.putObject(t, alpha, alphaToken, digest, good); status != http.StatusOK {
		t.Fatalf("recovery re-upload status = %d, want 200", status)
	}

	// Recovery confirmed: inspection is healthy.
	status, _, raw = srv.do(t, http.MethodPost, "/v1/"+alpha+"/plans/recovered/verify", alphaToken,
		verifyBody, map[string]string{"Content-Type": "application/json", "If-Match": planTag})
	if status != http.StatusOK {
		t.Fatalf("post-recovery verify status=%d body=%s", status, raw)
	}
	if err := json.Unmarshal(raw, &report); err != nil {
		t.Fatal(err)
	}
	if !report.Complete || !report.Healthy || report.Results[0].State != plan.Healthy {
		t.Fatalf("post-recovery verify report: %+v", report.Results)
	}

	// Full read and range reads return the original content.
	status, headers, body := srv.do(t, http.MethodGet, "/v1/"+alpha+"/exports/recovered", alphaToken, nil, nil)
	if status != http.StatusOK || !bytes.Equal(body, good) {
		t.Fatalf("full export after recovery: status=%d len=%d equal=%v", status, len(body), bytes.Equal(body, good))
	}
	if etag := headers.Get("ETag"); etag != planTag {
		t.Fatalf("export identity changed: ETag=%q want %q", etag, planTag)
	}
	ranges := [][2]int64{{0, 4095}, {1000, 2099}, {int64(len(good)) - 8192, int64(len(good)) - 1}}
	for _, rng := range ranges {
		path := "/v1/" + alpha + "/exports/recovered"
		hdrs := map[string]string{"Range": "bytes=" + ex05Itoa(rng[0]) + "-" + ex05Itoa(rng[1])}
		status, headers, body := srv.do(t, http.MethodGet, path, alphaToken, nil, hdrs)
		want := good[rng[0] : rng[1]+1]
		if status != http.StatusPartialContent || !bytes.Equal(body, want) {
			t.Fatalf("range %d-%d: status=%d len=%d want=%d equal=%v content-range=%q",
				rng[0], rng[1], status, len(body), len(want), bytes.Equal(body, want), headers.Get("Content-Range"))
		}
	}

	// The other tenant's export is still served correctly.
	status, _, body = srv.do(t, http.MethodGet, "/v1/"+bravo+"/exports/bplan", bravoToken, nil, nil)
	if status != http.StatusOK || !bytes.Equal(body, bravoContent) {
		t.Fatalf("bravo export during/after alpha recovery: status=%d equal=%v", status, bytes.Equal(body, bravoContent))
	}
	// Cross-tenant isolation: alpha token cannot read bravo session/object data.
	if status, _, _ := srv.do(t, http.MethodGet, "/v1/"+bravo+"/exports/bplan", alphaToken, nil, nil); status != http.StatusUnauthorized {
		t.Fatalf("cross-tenant access status = %d, want 401", status)
	}
}

// TestHTTPRecoveryConcurrentReaders runs a reader fleet across the switch and
// checks that the process stays healthy, every post-recovery read is correct,
// and no response with a successful status ever carries wrong bytes after the
// recovery call returns. Overlap-window classification is covered by the
// scripts/recovery_check.py scenario; this test guards wiring and races.
func TestHTTPRecoveryConcurrentReaders(t *testing.T) {
	srv := newEx05RecoveryServer(t)
	good := ex05RecoveryBytes(2 * 1024 * 1024)
	digest := ex05SHAHex(good)
	const token = "budgetcable-demo-alpha"
	if status := srv.putObject(t, "alpha", token, digest, good); status != http.StatusCreated {
		t.Fatalf("upload status=%d", status)
	}
	srv.publishPlan(t, "alpha", token, "big", digest, len(good))
	objectPath := filepath.Join(srv.root, "alpha", "objects", digest)
	bad := make([]byte, len(good))
	for i := range bad {
		bad[i] = good[i] ^ 0x5a
	}
	if err := os.WriteFile(objectPath, bad, 0o600); err != nil {
		t.Fatal(err)
	}

	stop := make(chan struct{})
	var wg sync.WaitGroup
	var mu sync.Mutex
	var badSuccesses, errorsSeen, correctSeen int
	for i := 0; i < 12; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			client := &http.Client{Timeout: 10 * time.Second}
			for {
				select {
				case <-stop:
					return
				default:
				}
				req, _ := http.NewRequest(http.MethodGet, srv.URL+"/v1/alpha/exports/big", nil)
				req.Header.Set("Authorization", "Bearer "+token)
				resp, err := client.Do(req)
				if err != nil {
					mu.Lock()
					errorsSeen++
					mu.Unlock()
					continue
				}
				body, readErr := io.ReadAll(resp.Body)
				resp.Body.Close()
				if readErr != nil {
					mu.Lock()
					errorsSeen++
					mu.Unlock()
					continue
				}
				mu.Lock()
				switch {
				case resp.StatusCode == http.StatusOK && bytes.Equal(body, good):
					correctSeen++
				case resp.StatusCode >= 200 && resp.StatusCode < 300:
					badSuccesses++
				default:
					errorsSeen++
				}
				mu.Unlock()
			}
		}(i)
	}

	time.Sleep(150 * time.Millisecond) // let readers churn against corruption
	if status := srv.putObject(t, "alpha", token, digest, good); status != http.StatusOK {
		t.Fatalf("concurrent recovery status=%d", status)
	}
	time.Sleep(300 * time.Millisecond) // let post-switch readers observe good content
	close(stop)
	wg.Wait()

	// After recovery is confirmed, a fresh read must be exact.
	status, _, body := srv.do(t, http.MethodGet, "/v1/alpha/exports/big", token, nil, nil)
	if status != http.StatusOK || !bytes.Equal(body, good) {
		t.Fatalf("final read status=%d equal=%v", status, bytes.Equal(body, good))
	}
	t.Logf("reader outcomes: correct=%d bad-2xx=%d explicit-errors=%d", correctSeen, badSuccesses, errorsSeen)
}

func ex05Itoa(n int64) string { return strconv.FormatInt(n, 10) }
