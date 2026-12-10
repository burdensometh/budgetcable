package plan

import "errors"

// HandoffStatus reports whether the exact plan identity a download bound to
// before entering the admission queue is still the plan published under its
// name when the request wins a transfer slot.
type HandoffStatus int

const (
	// HandoffValid means the same identity is still published under the name,
	// so the queued snapshot is still the current artifact.
	HandoffValid HandoffStatus = iota
	// HandoffRemoved means the manifest was deleted and no replacement exists.
	HandoffRemoved
	// HandoffSuperseded means the name now points at a different identity
	// (the original plan was deleted and a new plan published with the same
	// name). The waiting request must not serve either snapshot silently.
	HandoffSuperseded
)

// CheckHandoff re-reads the named manifest at the delivery handoff, after a
// queued download has acquired an admission lease and before any response
// bytes are written. The identity is the content-derived ETag of the
// manifest the handler resolved before queueing.
//
// A missing manifest is reported as HandoffRemoved rather than an error so
// the service can return a definitive invalidation result. A corrupt or
// unreadable manifest is returned as an error.
func (s *Store) CheckHandoff(tenant, name, identity string) (HandoffStatus, Manifest, error) {
	if !ValidName(tenant) || !ValidName(name) || !ValidDigest(identity) {
		return HandoffValid, Manifest{}, ErrInvalid
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	current, err := readManifest(s.path(tenant, name), tenant, name)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return HandoffRemoved, Manifest{}, nil
		}
		return HandoffValid, Manifest{}, err
	}
	if current.Identity == identity {
		return HandoffValid, current, nil
	}
	return HandoffSuperseded, current, nil
}
