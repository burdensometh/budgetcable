package policy

import (
	"errors"
	"strings"
	"testing"
)

func TestRevisionAndSnapshot(t *testing.T) {
	cfg := Default()
	cfg.Tenants = map[string]Tenant{"a": cfg.DefaultTenant}
	m, err := New(cfg, 2)
	if err != nil {
		t.Fatal(err)
	}
	current, changed := m.Watch()
	delete(current.Config.Tenants, "a")
	preview, err := m.Preview(1, current.Config)
	if err != nil || len(preview.Changed) != 1 || m.Current().Revision != 1 {
		t.Fatalf("preview %+v %v", preview, err)
	}
	next, err := m.Apply(1, current.Config)
	if err != nil || next.Revision != 2 {
		t.Fatalf("apply %+v %v", next, err)
	}
	select {
	case <-changed:
	default:
		t.Fatal("watch was not notified")
	}
	if _, err := m.Apply(1, current.Config); !errors.Is(err, ErrStale) {
		t.Fatalf("stale: %v", err)
	}
	restored, err := m.Restore(2, 1)
	if err != nil || restored.Revision != 3 || len(restored.Config.Tenants) != 1 {
		t.Fatalf("restore %+v %v", restored, err)
	}
	if _, err := m.Lookup(1); !errors.Is(err, ErrUnknown) {
		t.Fatalf("eviction: %v", err)
	}
}

func TestMalformedPolicy(t *testing.T) {
	for _, raw := range []string{`{"global":{"sessions":1,"sessions":2}}`, `{} {}`, `{"unknown":1}`} {
		if _, err := Decode(strings.NewReader(raw)); !errors.Is(err, ErrInvalid) {
			t.Fatalf("accepted %s: %v", raw, err)
		}
	}
}
