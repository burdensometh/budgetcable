package service

import (
	"context"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"strconv"
	"time"

	"budgetcable/internal/admission"
	"budgetcable/internal/cursor"
	"budgetcable/internal/observe"
	"budgetcable/internal/plan"
)

func (s *Service) putObject(w http.ResponseWriter, r *http.Request, tenant string) {
	digest := r.PathValue("digest")
	if !plan.ValidDigest(digest) {
		problem(w, http.StatusBadRequest, "digest", "expected a lower-case SHA-256 digest")
		return
	}
	select {
	case s.uploads <- struct{}{}:
		defer func() { <-s.uploads }()
	default:
		w.Header().Set("Retry-After", "1")
		problem(w, http.StatusTooManyRequests, "uploads_full", "upload concurrency is exhausted")
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, s.store.MaxUpload()+1)
	defer r.Body.Close()
	object, err := s.store.PutObject(r.Context(), tenant, digest, r.Body, r.ContentLength)
	if err != nil {
		s.storageError(w, r, err)
		return
	}
	status := http.StatusOK
	if object.Created {
		status = http.StatusCreated
	}
	w.Header().Set("Location", "/v1/"+tenant+"/objects/"+object.Digest)
	w.Header().Set("ETag", fmt.Sprintf("%q", object.Digest))
	writeJSON(w, status, object)
}

func (s *Service) headObject(w http.ResponseWriter, r *http.Request, tenant string) {
	object, err := s.store.StatObject(tenant, r.PathValue("digest"))
	if err != nil {
		s.storageError(w, r, err)
		return
	}
	w.Header().Set("ETag", fmt.Sprintf("%q", object.Digest))
	w.Header().Set("Content-Length", strconv.FormatInt(object.Size, 10))
	w.WriteHeader(http.StatusOK)
}

func (s *Service) listPlans(w http.ResponseWriter, r *http.Request, tenant string) {
	limit, err := intParam(r, "limit", 50, 1, plan.MaxIndexPage)
	if err != nil {
		problem(w, http.StatusBadRequest, "limit", err.Error())
		return
	}
	after := r.URL.Query().Get("after")
	page, err := s.store.List(tenant, after, limit)
	if err != nil {
		s.storageError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, page)
}

func (s *Service) publish(w http.ResponseWriter, r *http.Request, tenant string) {
	var d plan.Draft
	if err := parseBody(w, r, plan.MaxManifestBytes, &d); err != nil {
		problem(w, http.StatusBadRequest, "draft", "expected one export draft")
		return
	}
	stored, added, err := s.store.Publish(r.Context(), tenant, d)
	if err != nil {
		s.storageError(w, r, err)
		return
	}
	status := http.StatusOK
	if added {
		status = http.StatusCreated
	}
	w.Header().Set("ETag", stored.ETag())
	w.Header().Set("Location", "/v1/"+tenant+"/plans/"+stored.Name)
	writeJSON(w, status, stored)
}

func (s *Service) getPlan(w http.ResponseWriter, r *http.Request, tenant string) {
	manifest, err := s.store.Get(tenant, r.PathValue("name"))
	if err != nil {
		s.storageError(w, r, err)
		return
	}
	w.Header().Set("ETag", manifest.ETag())
	writeJSON(w, http.StatusOK, manifest)
}

func (s *Service) deletePlan(w http.ResponseWriter, r *http.Request, tenant string) {
	guard := r.Header.Get("If-Match")
	if guard == "" {
		problem(w, http.StatusPreconditionRequired, "if_match", "supply the quoted plan identity")
		return
	}
	if err := s.store.Delete(tenant, r.PathValue("name"), guard); err != nil {
		s.storageError(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func artifactHeaders(w http.ResponseWriter, m plan.Manifest) {
	h := w.Header()
	h.Set("ETag", m.ETag())
	h.Set("Last-Modified", m.PublishedAt.Format(http.TimeFormat))
	h.Set("Accept-Ranges", "bytes")
}

func (s *Service) download(w http.ResponseWriter, r *http.Request, tenant string) {
	m, err := s.store.Get(tenant, r.PathValue("name"))
	if err != nil {
		s.storageError(w, r, err)
		return
	}
	d := cursor.Decide(r.Header, cursor.Entity{ETag: m.ETag(), Modified: m.PublishedAt, Length: m.Size})
	artifactHeaders(w, m)
	switch d.Status {
	case http.StatusNotModified:
		w.WriteHeader(http.StatusNotModified)
		return
	case http.StatusPreconditionFailed:
		problem(w, d.Status, "precondition", "artifact validator did not match")
		return
	case http.StatusBadRequest:
		problem(w, d.Status, "invalid_selection", d.Detail.Error())
		return
	case http.StatusRequestedRangeNotSatisfiable:
		w.Header().Set("Content-Range", cursor.MissingRange(m.Size))
		problem(w, d.Status, "range_unavailable", d.Detail.Error())
		return
	}
	target := newTarget(w, m, d)
	if r.Method == http.MethodHead {
		_ = target.Start()
		return
	}

	handle, err := s.registry.Begin(observe.Request{
		Tenant: tenant, Plan: m.Name, Identity: m.Identity,
		Connection: connectionID(r), Range: d.Span,
	})
	if err != nil {
		problem(w, http.StatusServiceUnavailable, "sessions_full", "session registry at capacity")
		return
	}
	w.Header().Set("X-Export-Session", handle.ID())
	lease, err := s.gate.Acquire(r.Context(), admission.Request{Tenant: tenant, Size: d.Span.Length()})
	if err != nil {
		s.admissionFailure(w, handle, err)
		return
	}
	defer lease.Release()
	grant := lease.Grant()
	// Every admitted GET carries the policy revision it was granted under,
	// including a request that is rejected at the plan handoff below.
	w.Header().Set("X-Policy-Revision", strconv.FormatUint(grant.Revision, 10))

	// Handoff barrier: manifest m was resolved before this request entered the
	// admission queue. While it waited for a slot the plan may have been
	// deleted, or deleted and republished under the same name with new content.
	// Re-check the bound identity now, before committing any response bytes.
	// A stale waiter receives a definitive invalidation result instead of
	// streaming the old snapshot or silently switching to the new one; once
	// delivery starts below, the pinned manifest and opened objects keep the
	// original connection on the old artifact.
	handoff, current, err := s.store.CheckHandoff(tenant, m.Name, m.Identity)
	if err != nil {
		handle.Finish(observe.SourceError, "handoff_check")
		s.storageError(w, r, err)
		return
	}
	if handoff != plan.HandoffValid {
		s.handoffInvalidated(w, r, handle, m, handoff, current)
		return
	}
	handle.Grant(grant.Revision, grant.Reservation)

	view, err := cursor.BuildView(m, d.Span)
	if err != nil {
		handle.Finish(observe.SourceError, "invalid_view")
		s.storageError(w, r, err)
		return
	}
	reader, err := cursor.Open(view, s.open)
	if err != nil {
		handle.Finish(observe.SourceError, "open_cursor")
		s.storageError(w, r, err)
		return
	}
	result := s.engine.Send(r.Context(), reader, target, grant, handle)
	handle.Finish(result.State, result.Reason)
	if result.Err == nil {
		return
	}
	if result.State != observe.Canceled {
		s.logger.Warn("transfer ended early", "session", handle.ID(), "reason", result.Reason,
			"written", result.Written, "error", result.Err)
	}
	if result.Started {
		panic(http.ErrAbortHandler)
	}
	problem(w, http.StatusServiceUnavailable, "transfer_failed", "could not start artifact delivery")
}

func (s *Service) admissionFailure(w http.ResponseWriter, h observe.Handle, err error) {
	code, status := "admission_failed", http.StatusServiceUnavailable
	state := observe.Rejected
	switch {
	case errors.Is(err, admission.ErrPaused):
		code, status = "tenant_paused", http.StatusLocked
	case errors.Is(err, admission.ErrStopped):
		code = "draining"
	case errors.Is(err, admission.ErrQueueFull):
		code, status = "queue_full", http.StatusTooManyRequests
		w.Header().Set("Retry-After", "1")
	case errors.Is(err, admission.ErrTimeout):
		code = "admission_timeout"
		w.Header().Set("Retry-After", "1")
	case errors.Is(err, context.Canceled):
		code, status = "canceled", http.StatusRequestTimeout
		state = observe.Canceled
	}
	h.Finish(state, code)
	problem(w, status, code, "export could not enter active delivery")
}

// handoffInvalidated answers a download that waited in the admission queue
// and whose bound plan identity no longer matches the plan at the handoff
// boundary. The session stays bound to the identity resolved before queueing
// and terminates as rejected with a stable reason; the client gets a clear
// 4xx and must issue a fresh download for the current plan.
func (s *Service) handoffInvalidated(w http.ResponseWriter, r *http.Request, handle observe.Handle, bound plan.Manifest, state plan.HandoffStatus, current plan.Manifest) {
	// The staged ETag/Last-Modified describe the superseded snapshot and
	// must not ride along on the invalidation receipt.
	headers := w.Header()
	headers.Del("ETag")
	headers.Del("Last-Modified")

	reason, code, message, status := "", "", "", http.StatusConflict
	switch state {
	case plan.HandoffRemoved:
		reason, code = "plan_deleted", "plan_deleted"
		status = http.StatusGone
		message = "the plan was deleted while this download waited for a transfer slot; request the export again"
	case plan.HandoffSuperseded:
		reason, code = "plan_superseded", "plan_superseded"
		message = "the plan was deleted and republished with different content while this download waited; request the current export again"
	default:
		reason, code = "plan_handoff_stale", "plan_handoff_stale"
		message = "the plan changed while this download waited for a transfer slot; request the current export again"
	}
	s.logger.Warn("queued download invalidated at plan handoff",
		"request", w.Header().Get("X-Request-Id"),
		"session", handle.ID(),
		"tenant", bound.Tenant,
		"plan", bound.Name,
		"bound_identity", bound.Identity,
		"current_identity", current.Identity,
		"state", reason,
	)
	handle.Finish(observe.Rejected, reason)
	problem(w, status, code, message)
}

type httpTarget struct {
	w        http.ResponseWriter
	ctrl     *http.ResponseController
	manifest plan.Manifest
	decision cursor.Decision
}

func newTarget(w http.ResponseWriter, m plan.Manifest, d cursor.Decision) *httpTarget {
	return &httpTarget{w: w, ctrl: http.NewResponseController(w), manifest: m, decision: d}
}

func (t *httpTarget) Start() error {
	d, m := t.decision, t.manifest
	header := t.w.Header()
	header.Set("Content-Type", m.MediaType)
	header.Set("Content-Disposition", mime.FormatMediaType("attachment", map[string]string{"filename": m.Name}))
	header.Set("Content-Length", strconv.FormatInt(d.Span.Length(), 10))
	if d.Partial {
		header.Set("Content-Range", d.Span.ContentRange(m.Size))
	}
	t.w.WriteHeader(d.Status)
	return nil
}

func (t *httpTarget) Deadline(at time.Time) error {
	err := t.ctrl.SetWriteDeadline(at)
	if errors.Is(err, http.ErrNotSupported) {
		return nil
	}
	return err
}

func (t *httpTarget) Flush() error {
	return t.ctrl.Flush()
}

func (t *httpTarget) Write(b []byte) (int, error) {
	return t.w.Write(b)
}

var _ io.Writer = (*httpTarget)(nil)
