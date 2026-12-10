package service

import (
	"errors"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"budgetcable/internal/admission"
	"budgetcable/internal/observe"
	"budgetcable/internal/plan"
	"budgetcable/internal/policy"
)

type statusView struct {
	Instance    string           `json:"instance"`
	PID         int              `json:"pid"`
	Started     time.Time        `json:"started"`
	ObservedAt  time.Time        `json:"observed_at"`
	Admission   admission.Status `json:"admission"`
	Sessions    observe.Summary  `json:"sessions"`
	Connections connectionTotals `json:"connections"`
	Uploads     int              `json:"uploads"`
	UploadLimit int              `json:"upload_limit"`
}

func (s *Service) status(w http.ResponseWriter, r *http.Request) {
	adj := s.gate.Status()
	summary := s.registry.Summary()
	conns, _ := s.activity.snapshot(false)
	writeJSON(w, http.StatusOK, statusView{
		Instance: s.registry.RunID(), PID: os.Getpid(), Started: s.starting, ObservedAt: time.Now().UTC(),
		Admission: adj, Sessions: summary, Connections: conns, Uploads: len(s.uploads), UploadLimit: cap(s.uploads),
	})
}

func (s *Service) admission(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, s.gate.Status())
}

func (s *Service) connectionView(w http.ResponseWriter, r *http.Request) {
	counts, rows := s.activity.snapshot(true)
	writeJSON(w, http.StatusOK, struct {
		Totals  connectionTotals `json:"totals"`
		Entries []connection     `json:"entries"`
	}{counts, rows})
}

func (s *Service) resources(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, s.sampler.Latest())
}

func (s *Service) resourceHistory(w http.ResponseWriter, r *http.Request) {
	cap := s.sampler.Capacity()
	n, err := intParam(r, "limit", min(cap, 30), 1, cap)
	if err != nil {
		problem(w, http.StatusBadRequest, "limit", err.Error())
		return
	}
	after, err := cursorParam(r, "after")
	if err != nil {
		problem(w, http.StatusBadRequest, "after", err.Error())
		return
	}
	list, err := s.sampler.History(after, n)
	if err != nil {
		problem(w, http.StatusBadRequest, "resources", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, list)
}

func (s *Service) tenantSessions(w http.ResponseWriter, r *http.Request, tenant string) {
	s.listSessions(w, r, tenant)
}

func (s *Service) adminSessions(w http.ResponseWriter, r *http.Request) {
	tenant := r.URL.Query().Get("tenant")
	if tenant != "" && !plan.ValidName(tenant) {
		problem(w, http.StatusBadRequest, "tenant", "invalid tenant parameter")
		return
	}
	s.listSessions(w, r, tenant)
}

func (s *Service) listSessions(w http.ResponseWriter, r *http.Request, tenant string) {
	limit, err := intParam(r, "limit", 50, 1, 500)
	if err != nil {
		problem(w, http.StatusBadRequest, "limit", err.Error())
		return
	}
	after, err := cursorParam(r, "after")
	if err != nil {
		problem(w, http.StatusBadRequest, "after", err.Error())
		return
	}
	state, err := observe.MatchState(r.URL.Query().Get("state"))
	if err != nil {
		problem(w, http.StatusBadRequest, "state", err.Error())
		return
	}
	result, err := s.registry.List(observe.Filter{Tenant: tenant, State: state, After: after, Limit: limit})
	if err != nil {
		problem(w, http.StatusBadRequest, "sessions", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, result)
}

func (s *Service) tenantSession(w http.ResponseWriter, r *http.Request, tenant string) {
	s.session(w, r, tenant)
}

func (s *Service) adminSession(w http.ResponseWriter, r *http.Request) {
	s.session(w, r, "")
}

func (s *Service) tenantCompletions(w http.ResponseWriter, r *http.Request, tenant string) {
	s.listCompletions(w, r, tenant)
}

func (s *Service) adminCompletions(w http.ResponseWriter, r *http.Request) {
	tenant := r.URL.Query().Get("tenant")
	if tenant != "" && !plan.ValidName(tenant) {
		problem(w, http.StatusBadRequest, "tenant", "invalid tenant parameter")
		return
	}
	s.listCompletions(w, r, tenant)
}

func (s *Service) listCompletions(w http.ResponseWriter, r *http.Request, tenant string) {
	limit, err := intParam(r, "limit", 50, 1, 500)
	if err != nil {
		problem(w, http.StatusBadRequest, "limit", err.Error())
		return
	}
	after, err := cursorParam(r, "after")
	if err != nil {
		problem(w, http.StatusBadRequest, "after", err.Error())
		return
	}
	state, err := observe.MatchState(r.URL.Query().Get("state"))
	if err != nil {
		problem(w, http.StatusBadRequest, "state", err.Error())
		return
	}
	if state == observe.Waiting || state == observe.Streaming {
		problem(w, http.StatusBadRequest, "state", "completions only contain terminal sessions")
		return
	}
	result, err := s.registry.Completions(observe.CompletionFilter{
		Tenant: tenant, State: state, After: after, Limit: limit,
	})
	if err != nil {
		problem(w, http.StatusBadRequest, "completions", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, result)
}

func (s *Service) session(w http.ResponseWriter, r *http.Request, tenant string) {
	receipt, err := s.registry.Get(tenant, r.PathValue("id"))
	if err != nil {
		problem(w, http.StatusNotFound, "unknown_session", "session is absent or expired")
		return
	}
	writeJSON(w, http.StatusOK, receipt)
}

func setRevision(w http.ResponseWriter, snapshot policy.Snapshot) {
	label := strconv.FormatUint(snapshot.Revision, 10)
	w.Header().Set("X-Policy-Revision", label)
	w.Header().Set("ETag", strconv.Quote(label))
}

func (s *Service) getPolicy(w http.ResponseWriter, r *http.Request) {
	current := s.manager.Current()
	setRevision(w, current)
	writeJSON(w, http.StatusOK, current)
}

func (s *Service) policyHistory(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, s.manager.History())
}

func (s *Service) policyRevision(w http.ResponseWriter, r *http.Request) {
	n, err := strconv.ParseUint(r.PathValue("revision"), 10, 64)
	if err != nil || n == 0 {
		problem(w, http.StatusBadRequest, "revision", "invalid policy revision")
		return
	}
	snapshot, err := s.manager.Lookup(n)
	if err != nil {
		s.policyError(w, err)
		return
	}
	setRevision(w, snapshot)
	writeJSON(w, http.StatusOK, snapshot)
}

func currentGuard(w http.ResponseWriter, r *http.Request) (uint64, bool) {
	vals := r.Header.Values("If-Match")
	if len(vals) == 0 {
		problem(w, http.StatusPreconditionRequired, "revision_required", "supply the quoted policy revision")
		return 0, false
	}
	if len(vals) != 1 || len(vals[0]) < 3 || !strings.HasPrefix(vals[0], "\"") || !strings.HasSuffix(vals[0], "\"") {
		problem(w, http.StatusBadRequest, "bad_revision", "expected one quoted policy revision")
		return 0, false
	}
	digits := vals[0][1 : len(vals[0])-1]
	value, err := strconv.ParseUint(digits, 10, 64)
	if err != nil || value == 0 || strconv.FormatUint(value, 10) != digits {
		problem(w, http.StatusBadRequest, "bad_revision", "expected a positive policy revision")
		return 0, false
	}
	return value, true
}

func (s *Service) decodeChange(w http.ResponseWriter, r *http.Request) (uint64, policy.Config, error) {
	expected, ok := currentGuard(w, r)
	if !ok {
		return 0, policy.Config{}, errors.New("missing guard")
	}
	defer r.Body.Close()
	config, err := policy.Decode(r.Body)
	if err != nil {
		s.policyError(w, err)
		return 0, policy.Config{}, err
	}
	return expected, config, nil
}

func (s *Service) previewPolicy(w http.ResponseWriter, r *http.Request) {
	expected, cfg, err := s.decodeChange(w, r)
	if err != nil {
		return
	}
	preview, err := s.manager.Preview(expected, cfg)
	if err != nil {
		s.policyError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, preview)
}

func (s *Service) putPolicy(w http.ResponseWriter, r *http.Request) {
	expected, cfg, err := s.decodeChange(w, r)
	if err != nil {
		return
	}
	s.audits.mutation.Lock()
	defer s.audits.mutation.Unlock()
	snapshot, err := s.manager.Apply(expected, cfg)
	if err != nil {
		s.policyError(w, err)
		return
	}
	s.gate.Reevaluate()
	s.recordControl(w, r, "apply", snapshot)
	setRevision(w, snapshot)
	writeJSON(w, http.StatusOK, snapshot)
}

func (s *Service) restorePolicy(w http.ResponseWriter, r *http.Request) {
	expected, ok := currentGuard(w, r)
	if !ok {
		return
	}
	defer r.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(r.Body, 4097))
	if err != nil || len(raw) > 4096 {
		problem(w, http.StatusBadRequest, "restore", "invalid restore request")
		return
	}
	from, err := policy.DecodeRestore(raw)
	if err != nil {
		s.policyError(w, err)
		return
	}
	s.audits.mutation.Lock()
	defer s.audits.mutation.Unlock()
	snapshot, err := s.manager.Restore(expected, from)
	if err != nil {
		s.policyError(w, err)
		return
	}
	s.gate.Reevaluate()
	s.recordControl(w, r, "restore", snapshot)
	setRevision(w, snapshot)
	writeJSON(w, http.StatusOK, snapshot)
}

func (s *Service) policyError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, policy.ErrStale):
		setRevision(w, s.manager.Current())
		problem(w, http.StatusPreconditionFailed, "revision_changed", "read the latest policy revision")
	case errors.Is(err, policy.ErrUnknown):
		problem(w, http.StatusNotFound, "revision_missing", "policy revision is outside retained history")
	case errors.Is(err, policy.ErrInvalid):
		problem(w, http.StatusBadRequest, "policy", err.Error())
	default:
		problem(w, http.StatusServiceUnavailable, "policy_error", "policy operation failed")
	}
}

type auditEntry struct {
	policy.Entry
	Operation string          `json:"operation"`
	Request   string          `json:"request_id"`
	Peer      string          `json:"peer"`
	Usage     admission.Usage `json:"usage_after"`
	OverLimit bool            `json:"over_limit_after"`
}

type auditLedger struct {
	mutation sync.Mutex
	mu       sync.RWMutex
	entries  []auditEntry
	size     int
	next     int
}

func newAuditLedger(size int) *auditLedger {
	return &auditLedger{entries: make([]auditEntry, size)}
}

func (l *auditLedger) append(entry auditEntry) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.entries[l.next] = entry
	l.next = (l.next + 1) % len(l.entries)
	l.size = min(l.size+1, len(l.entries))
}

func (l *auditLedger) list(after uint64, limit int) []auditEntry {
	l.mu.RLock()
	defer l.mu.RUnlock()
	entries := make([]auditEntry, 0, min(limit, l.size))
	first := (l.next - l.size + len(l.entries)) % len(l.entries)
	for i := 0; i < l.size && len(entries) < limit; i++ {
		v := l.entries[(first+i)%len(l.entries)]
		if v.Revision > after {
			entries = append(entries, v)
		}
	}
	return entries
}

func (s *Service) recordControl(w http.ResponseWriter, r *http.Request, operation string, snap policy.Snapshot) {
	status := s.gate.Status()
	s.audits.append(auditEntry{
		Entry: snap.Entry(), Operation: operation, Request: w.Header().Get("X-Request-Id"),
		Peer: r.RemoteAddr, Usage: status.Total, OverLimit: status.OverLimit,
	})
}

func (s *Service) policyAudit(w http.ResponseWriter, r *http.Request) {
	cursor, err := cursorParam(r, "after")
	if err != nil {
		problem(w, http.StatusBadRequest, "after", err.Error())
		return
	}
	n, err := intParam(r, "limit", 32, 1, len(s.audits.entries))
	if err != nil {
		problem(w, http.StatusBadRequest, "limit", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, s.audits.list(cursor, n))
}
