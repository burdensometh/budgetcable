package service

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"budgetcable/internal/cursor"
	"budgetcable/internal/observe"
	"budgetcable/internal/plan"
	"budgetcable/internal/policy"
)

func newCompletionService(t *testing.T) *Service {
	t.Helper()
	store, err := plan.Open(t.TempDir(), 1024)
	if err != nil {
		t.Fatal(err)
	}
	manager, err := policy.New(policy.Default(), 8)
	if err != nil {
		t.Fatal(err)
	}
	registry, err := observe.NewRegistry(16, 16)
	if err != nil {
		t.Fatal(err)
	}
	sampler, err := observe.NewSampler(time.Minute, 4)
	if err != nil {
		t.Fatal(err)
	}
	app, err := New(Config{
		Store: store, Manager: manager, Registry: registry, Sampler: sampler,
		Credentials: DemoCredentials(), Uploads: 2,
	})
	if err != nil {
		t.Fatal(err)
	}
	return app
}

func finishOne(t *testing.T, app *Service, tenant string, state observe.State) string {
	t.Helper()
	r := app.registry
	h, err := r.Begin(observe.Request{
		Tenant: tenant, Plan: "sample", Identity: "id-" + tenant,
		Range: cursor.Span{Start: 0, End: 4},
	})
	if err != nil {
		t.Fatal(err)
	}
	h.Grant(1, 4)
	if state == observe.Complete {
		h.Read(4, cursor.Stats{Bytes: 4})
		h.Write(4, 4)
	}
	h.Finish(state, "test")
	return h.ID()
}

func doCompletions(t *testing.T, app *Service, target, token string) (int, observe.Completions) {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, target, nil)
	req.Header.Set("Authorization", "Bearer "+token)
	rec := httptest.NewRecorder()
	app.Data().ServeHTTP(rec, req)
	var body observe.Completions
	if rec.Code == http.StatusOK {
		if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
			t.Fatalf("decode %s: %v body=%s", target, err, rec.Body.String())
		}
	}
	return rec.Code, body
}

func TestTenantCompletionEndpointIsIsolatedAndResumable(t *testing.T) {
	app := newCompletionService(t)
	first := finishOne(t, app, "bravo", observe.Complete)
	second := finishOne(t, app, "alpha", observe.Complete)
	finishOne(t, app, "alpha", observe.Rejected)

	status, body := doCompletions(t, app, "/v1/alpha/completions?limit=1", "budgetcable-demo-alpha")
	if status != http.StatusOK {
		t.Fatalf("status = %d", status)
	}
	if len(body.Entries) != 1 || body.Entries[0].Session.ID != second || body.Next != 2 {
		t.Fatalf("first alpha page should hold only order 2: %+v", body)
	}
	if body.Latest != 3 || body.Oldest != 1 || body.HistoryDrops != 0 || body.Gap != nil {
		t.Fatalf("unexpected stream metadata: %+v", body)
	}

	// Resume from the returned cursor; the rejected finish still belongs to alpha.
	status, page := doCompletions(t, app, "/v1/alpha/completions?after=2&limit=10", "budgetcable-demo-alpha")
	if status != http.StatusOK || len(page.Entries) != 1 ||
		page.Entries[0].Order != 3 || page.Entries[0].Session.State != observe.Rejected {
		t.Fatalf("resume page wrong: status=%d %+v", status, page)
	}

	// Bravo only ever sees its own single record, never alpha's.
	status, bravo := doCompletions(t, app, "/v1/bravo/completions", "budgetcable-demo-bravo")
	if status != http.StatusOK || len(bravo.Entries) != 1 || bravo.Entries[0].Session.ID != first {
		t.Fatalf("bravo isolation broken: status=%d %+v", status, bravo)
	}

	// A state filter narrows the terminal stream and rejects non-terminal states.
	if status, filtered := doCompletions(t, app, "/v1/alpha/completions?state=complete",
		"budgetcable-demo-alpha"); status != http.StatusOK || len(filtered.Entries) != 1 {
		t.Fatalf("complete filter wrong: status=%d %+v", status, filtered)
	}
	req := httptest.NewRequest(http.MethodGet, "/v1/alpha/completions?state=streaming", nil)
	req.Header.Set("Authorization", "Bearer budgetcable-demo-alpha")
	rec := httptest.NewRecorder()
	app.Data().ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("streaming state must be rejected, got %d", rec.Code)
	}

	// Cross-tenant token on the path is unauthorized; missing token likewise.
	req = httptest.NewRequest(http.MethodGet, "/v1/alpha/completions", nil)
	req.Header.Set("Authorization", "Bearer budgetcable-demo-bravo")
	rec = httptest.NewRecorder()
	app.Data().ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("cross-tenant access should be 401, got %d", rec.Code)
	}
}

func TestAdminCompletionEndpointFiltersByTenant(t *testing.T) {
	app := newCompletionService(t)
	finishOne(t, app, "alpha", observe.Complete)
	finishOne(t, app, "bravo", observe.Complete)

	req := httptest.NewRequest(http.MethodGet, "/admin/v1/completions?tenant=alpha", nil)
	req.Header.Set("Authorization", "Bearer "+DemoCredentials().Admin)
	rec := httptest.NewRecorder()
	app.Admin().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("admin status = %d body=%s", rec.Code, rec.Body.String())
	}
	var body observe.Completions
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if len(body.Entries) != 1 || body.Entries[0].Session.Tenant != "alpha" {
		t.Fatalf("admin tenant filter wrong: %+v", body.Entries)
	}

	// Without the management token the admin ledger is closed.
	req = httptest.NewRequest(http.MethodGet, "/admin/v1/completions", nil)
	req.Header.Set("Authorization", "Bearer budgetcable-demo-alpha")
	rec = httptest.NewRecorder()
	app.Admin().ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("admin endpoint must reject tenant tokens, got %d", rec.Code)
	}
}
