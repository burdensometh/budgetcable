package plan

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"testing"
)

func TestCheckHandoffLifecycle(t *testing.T) {
	s, digest := fixture(t)
	ctx := context.Background()

	v1 := Draft{Name: "handoff", Segments: []Segment{{Object: digest, Offset: 0, Length: 4}}}
	m1, added, err := s.Publish(ctx, "a", v1)
	if err != nil || !added {
		t.Fatalf("publish v1: %+v added=%v err=%v", m1, added, err)
	}

	status, current, err := s.CheckHandoff("a", "handoff", m1.Identity)
	if err != nil || status != HandoffValid || current.Identity != m1.Identity {
		t.Fatalf("initial handoff: status=%v current=%+v err=%v", status, current, err)
	}

	// A bound identity that is not the published one is reported as superseded.
	other := sha256.Sum256([]byte("a different bound snapshot"))
	if status, _, err := s.CheckHandoff("a", "handoff", hex.EncodeToString(other[:])); err != nil ||
		status != HandoffSuperseded {
		t.Fatalf("stale identity: status=%v err=%v", status, err)
	}

	if err := s.Delete("a", "handoff", m1.ETag()); err != nil {
		t.Fatalf("delete v1: %v", err)
	}
	status, current, err = s.CheckHandoff("a", "handoff", m1.Identity)
	if err != nil || status != HandoffRemoved || current.Identity != "" {
		t.Fatalf("after delete: status=%v current=%+v err=%v", status, current, err)
	}

	// Same-name republish with different ranges -> a new identity.
	v2 := Draft{Name: "handoff", Segments: []Segment{{Object: digest, Offset: 1, Length: 5}}}
	m2, added, err := s.Publish(ctx, "a", v2)
	if err != nil || !added {
		t.Fatalf("publish v2: %+v added=%v err=%v", m2, added, err)
	}
	if m2.Identity == m1.Identity {
		t.Fatal("republish with different segments reused the identity")
	}
	status, current, err = s.CheckHandoff("a", "handoff", m1.Identity)
	if err != nil || status != HandoffSuperseded || current.Identity != m2.Identity {
		t.Fatalf("after republish: status=%v current=%+v err=%v", status, current, err)
	}
	if status, _, err := s.CheckHandoff("a", "handoff", m2.Identity); err != nil || status != HandoffValid {
		t.Fatalf("new identity handoff: status=%v err=%v", status, err)
	}

	// Deleting and republishing the identical draft keeps the content identity,
	// so a waiter bound to it is still valid and may serve its pinned bytes.
	if err := s.Delete("a", "handoff", m2.ETag()); err != nil {
		t.Fatalf("delete v2: %v", err)
	}
	m1Again, added, err := s.Publish(ctx, "a", v1)
	if err != nil || !added {
		t.Fatalf("republish identical v1: %+v added=%v err=%v", m1Again, added, err)
	}
	if m1Again.Identity != m1.Identity {
		t.Fatal("identical draft must derive the same identity")
	}
	if status, _, err := s.CheckHandoff("a", "handoff", m1.Identity); err != nil || status != HandoffValid {
		t.Fatalf("identical republish handoff: status=%v err=%v", status, err)
	}
}

func TestCheckHandoffRejectsBadArguments(t *testing.T) {
	s, _ := fixture(t)
	if _, _, err := s.CheckHandoff("a", "handoff", "not-a-digest"); !errors.Is(err, ErrInvalid) {
		t.Fatalf("bad identity: %v", err)
	}
	if _, _, err := s.CheckHandoff("bad name", "handoff", ""); !errors.Is(err, ErrInvalid) {
		t.Fatalf("bad arguments: %v", err)
	}
}
