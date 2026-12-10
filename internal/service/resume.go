package service

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"

	"budgetcable/internal/plan"
)

// resumeSpec is the parsed position of one resumable chunk request.
type resumeSpec struct {
	start    int64
	chunkLen int64 // exact body length when known; 0 means read to EOF
	total    int64 // declared complete length; 0 means not supplied
}

// resumeIndicated reports whether an object-PUT request uses the resumable
// protocol rather than the legacy whole-file upload.
func resumeIndicated(r *http.Request) bool {
	return r.Header.Get("Content-Range") != "" ||
		r.Header.Get("Upload-Offset") != "" ||
		r.Header.Get("X-Upload-Offset") != "" ||
		r.Header.Get("X-Resume-Offset") != "" ||
		r.URL.Query().Get("offset") != "" ||
		r.URL.Query().Get("start") != "" ||
		r.URL.Query().Get("resume") == "1"
}

func firstHeaderOrQuery(r *http.Request, headers []string, queries []string) string {
	for _, h := range headers {
		if v := strings.TrimSpace(r.Header.Get(h)); v != "" {
			return v
		}
	}
	for _, q := range queries {
		if v := strings.TrimSpace(r.URL.Query().Get(q)); v != "" {
			return v
		}
	}
	return ""
}

func parseDecimal(s string) (int64, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return 0, plan.ErrUploadRange
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return 0, plan.ErrUploadRange
		}
	}
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return 0, plan.ErrUploadRange
	}
	return n, nil
}

// parseContentRange parses a request Content-Range of the form
// "bytes <first>-<last>/<total>" with an inclusive last byte.
func parseContentRange(raw string) (start, endExclusive, total int64, err error) {
	raw = strings.TrimSpace(raw)
	unit, rest, ok := strings.Cut(raw, " ")
	if !ok || !strings.EqualFold(strings.TrimSpace(unit), "bytes") {
		return 0, 0, 0, plan.ErrUploadRange
	}
	rangePart, totalPart, ok := strings.Cut(strings.TrimSpace(rest), "/")
	if !ok {
		return 0, 0, 0, plan.ErrUploadRange
	}
	first, last, ok := strings.Cut(strings.TrimSpace(rangePart), "-")
	if !ok || first == "" || last == "" {
		return 0, 0, 0, plan.ErrUploadRange
	}
	start, err = parseDecimal(first)
	if err != nil {
		return 0, 0, 0, err
	}
	inclusive, err := parseDecimal(last)
	if err != nil {
		return 0, 0, 0, err
	}
	if inclusive < start {
		return 0, 0, 0, plan.ErrUploadRange
	}
	total, err = parseDecimal(totalPart)
	if err != nil {
		return 0, 0, 0, err
	}
	if total <= 0 || start >= total || inclusive >= total {
		return 0, 0, 0, plan.ErrUploadRange
	}
	return start, inclusive + 1, total, nil
}

// parseResumeSpec accepts the Content-Range convention and the offset/total
// header and query conventions used by common resumable clients.
func parseResumeSpec(r *http.Request) (resumeSpec, error) {
	var spec resumeSpec
	if cr := strings.TrimSpace(r.Header.Get("Content-Range")); cr != "" {
		start, end, total, err := parseContentRange(cr)
		if err != nil {
			return spec, err
		}
		spec.start = start
		spec.chunkLen = end - start
		spec.total = total
	}
	if off := firstHeaderOrQuery(r,
		[]string{"Upload-Offset", "X-Upload-Offset", "X-Resume-Offset"},
		[]string{"offset", "start"}); off != "" {
		n, err := parseDecimal(off)
		if err != nil {
			return spec, err
		}
		if spec.chunkLen == 0 {
			spec.start = n
		} else if n != spec.start {
			// Explicit offset disagrees with the range's first byte.
			return spec, plan.ErrUploadRange
		}
	}
	if totalRaw := firstHeaderOrQuery(r,
		[]string{"Upload-Length", "X-Upload-Total", "X-Resume-Total", "X-Content-Total"},
		[]string{"total", "size", "length"}); totalRaw != "" {
		n, err := parseDecimal(totalRaw)
		if err != nil {
			return spec, err
		}
		if spec.total != 0 && spec.total != n {
			return spec, plan.ErrUploadTotal
		}
		spec.total = n
	}
	if spec.chunkLen == 0 && r.ContentLength > 0 {
		spec.chunkLen = r.ContentLength
		if spec.total > 0 && spec.start+spec.chunkLen > spec.total {
			return spec, plan.ErrUploadRange
		}
	}
	return spec, nil
}

func setResumeHeaders(h http.Header, st plan.UploadStatus) {
	offset := strconv.FormatInt(st.Received, 10)
	h.Set("Upload-Offset", offset)
	h.Set("X-Upload-Offset", offset)
	h.Set("X-Upload-Received", offset)
	h.Set("X-Upload-Total", strconv.FormatInt(st.Size, 10))
	if st.Complete {
		h.Set("X-Upload-Complete", "true")
	} else {
		h.Set("X-Upload-Complete", "false")
	}
}

type resumeErrorBody struct {
	Code     string `json:"code"`
	Message  string `json:"message"`
	Request  string `json:"request_id,omitempty"`
	Digest   string `json:"digest,omitempty"`
	Received int64  `json:"received,omitempty"`
	Size     int64  `json:"size,omitempty"`
	Complete bool   `json:"complete,omitempty"`
}

func (s *Service) writeResumeError(w http.ResponseWriter, r *http.Request, st plan.UploadStatus, err error) {
	status, code := http.StatusBadRequest, "invalid_upload"
	switch {
	case errors.Is(err, plan.ErrOffsetMismatch):
		status, code = http.StatusConflict, "offset_mismatch"
	case errors.Is(err, plan.ErrUploadTotal):
		status, code = http.StatusConflict, "total_mismatch"
	case errors.Is(err, plan.ErrDigestMismatch):
		status, code = http.StatusBadRequest, "digest_mismatch"
	case errors.Is(err, plan.ErrUploadIncomplete):
		status, code = http.StatusConflict, "upload_incomplete"
	case errors.Is(err, plan.ErrUploadRange), errors.Is(err, plan.ErrInvalid):
		status, code = http.StatusBadRequest, "invalid_range"
	case errors.Is(err, plan.ErrSize):
		status, code = http.StatusRequestEntityTooLarge, "size"
	case errors.Is(err, context.Canceled):
		status, code = http.StatusRequestTimeout, "canceled"
	default:
		s.logger.Error("resumable upload failed", "request", w.Header().Get("X-Request-Id"),
			"digest", st.Digest, "error", err)
		status, code = http.StatusInternalServerError, "storage"
	}
	setResumeHeaders(w.Header(), st)
	body := resumeErrorBody{
		Code: code, Message: err.Error(), Request: w.Header().Get("X-Request-Id"),
		Digest: st.Digest, Received: st.Received, Size: st.Size, Complete: st.Complete,
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

func writeUploadStatusResponse(w http.ResponseWriter, r *http.Request, st plan.UploadStatus) {
	setResumeHeaders(w.Header(), st)
	raw, err := json.Marshal(st)
	if err != nil {
		problem(w, http.StatusInternalServerError, "storage", "could not encode upload status")
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Content-Length", strconv.Itoa(len(raw)))
	w.WriteHeader(http.StatusOK)
	if r.Method != http.MethodHead {
		_, _ = w.Write(raw)
	}
}

func (s *Service) writeUploadResult(w http.ResponseWriter, r *http.Request, tenant string, st plan.UploadStatus, err error) {
	if err != nil {
		s.writeResumeError(w, r, st, err)
		return
	}
	setResumeHeaders(w.Header(), st)
	status := http.StatusOK
	if st.Complete {
		if st.Created {
			status = http.StatusCreated
		}
		w.Header().Set("ETag", strconv.Quote(st.Digest))
		w.Header().Set("Location", "/v1/"+tenant+"/objects/"+st.Digest)
	}
	writeJSON(w, status, st)
}

// acquireUploadSlot bounds concurrent chunk writes with the same semaphore as
// whole-file uploads.
func (s *Service) acquireUploadSlot(w http.ResponseWriter) bool {
	select {
	case s.uploads <- struct{}{}:
		return true
	default:
		w.Header().Set("Retry-After", "1")
		problem(w, http.StatusTooManyRequests, "uploads_full", "upload concurrency is exhausted")
		return false
	}
}

// serveResumeChunk handles PUTs that append a chunk to a digest-keyed upload.
// It is shared by the canonical /uploads/{digest} route and the range-aware
// /objects/{digest} route.
func (s *Service) serveResumeChunk(w http.ResponseWriter, r *http.Request, tenant, digest string) {
	if !s.acquireUploadSlot(w) {
		return
	}
	defer func() { <-s.uploads }()

	spec, err := parseResumeSpec(r)
	if err != nil {
		s.writeResumeError(w, r, plan.UploadStatus{Tenant: tenant, Digest: digest}, err)
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, s.store.MaxUpload()+1)
	defer r.Body.Close()

	st, err := s.store.AppendUpload(r.Context(), tenant, digest, plan.AppendOptions{
		Start: spec.start, ChunkLen: spec.chunkLen, Total: spec.total,
	}, r.Body)
	s.writeUploadResult(w, r, tenant, st, err)
}

func (s *Service) uploadChunk(w http.ResponseWriter, r *http.Request, tenant string) {
	digest := r.PathValue("digest")
	if !plan.ValidDigest(digest) {
		problem(w, http.StatusBadRequest, "digest", "expected a lower-case SHA-256 digest")
		return
	}
	s.serveResumeChunk(w, r, tenant, digest)
}

func (s *Service) uploadStatus(w http.ResponseWriter, r *http.Request, tenant string) {
	digest := r.PathValue("digest")
	if !plan.ValidDigest(digest) {
		problem(w, http.StatusBadRequest, "digest", "expected a lower-case SHA-256 digest")
		return
	}
	st, err := s.store.UploadStatus(r.Context(), tenant, digest)
	if errors.Is(err, plan.ErrUploadUnknown) {
		problem(w, http.StatusNotFound, "upload_not_found", "no retained bytes for this upload; resume from offset 0")
		return
	}
	if err != nil {
		s.storageError(w, r, err)
		return
	}
	writeUploadStatusResponse(w, r, st)
}

type beginUploadForm struct {
	Digest string `json:"digest"`
	SHA256 string `json:"sha256"`
	Size   *int64 `json:"size"`
	Length *int64 `json:"length"`
	Total  *int64 `json:"total"`
	Bytes  *int64 `json:"bytes"`
}

// decodeBeginForm accepts the documented declaration fields and common aliases
// without rejecting unknown fields so alternate client conventions work.
func decodeBeginForm(r *http.Request) (beginUploadForm, error) {
	var form beginUploadForm
	if r.Body == nil || r.ContentLength == 0 {
		return form, nil
	}
	raw, err := io.ReadAll(io.LimitReader(r.Body, 16<<10))
	if err != nil {
		return form, err
	}
	if len(strings.TrimSpace(string(raw))) == 0 {
		return form, nil
	}
	if err := json.Unmarshal(raw, &form); err != nil {
		return form, err
	}
	return form, nil
}

func (s *Service) beginUpload(w http.ResponseWriter, r *http.Request, tenant string) {
	form, err := decodeBeginForm(r)
	if err != nil {
		problem(w, http.StatusBadRequest, "upload", "expected one upload declaration JSON object")
		return
	}
	defer r.Body.Close()
	digest := strings.TrimSpace(firstNonEmpty(form.Digest, form.SHA256,
		r.URL.Query().Get("digest"), r.Header.Get("X-Upload-Digest")))
	if !plan.ValidDigest(digest) {
		problem(w, http.StatusBadRequest, "digest", "expected a lower-case SHA-256 digest")
		return
	}
	var total int64
	for _, p := range []*int64{form.Size, form.Length, form.Total, form.Bytes} {
		if p != nil {
			total = *p
			break
		}
	}
	if total == 0 {
		if raw := strings.TrimSpace(r.Header.Get("Upload-Length")); raw != "" {
			n, err := parseDecimal(raw)
			if err != nil {
				problem(w, http.StatusBadRequest, "size", "Upload-Length must be a non-negative integer")
				return
			}
			total = n
		}
	}
	if total == 0 {
		if q := strings.TrimSpace(r.URL.Query().Get("size")); q != "" {
			n, err := parseDecimal(q)
			if err != nil {
				problem(w, http.StatusBadRequest, "size", "size must be a non-negative integer")
				return
			}
			total = n
		}
	}
	st, created, err := s.store.BeginUpload(r.Context(), tenant, digest, total)
	if err != nil {
		s.storageError(w, r, err)
		return
	}
	setResumeHeaders(w.Header(), st)
	w.Header().Set("Location", "/v1/"+tenant+"/uploads/"+digest)
	status := http.StatusOK
	if created {
		status = http.StatusCreated
	}
	writeJSON(w, status, st)
}

func (s *Service) completeUpload(w http.ResponseWriter, r *http.Request, tenant string) {
	digest := r.PathValue("digest")
	if !plan.ValidDigest(digest) {
		problem(w, http.StatusBadRequest, "digest", "expected a lower-case SHA-256 digest")
		return
	}
	st, err := s.store.CompleteUpload(r.Context(), tenant, digest)
	s.writeUploadResult(w, r, tenant, st, err)
}

func (s *Service) abortUpload(w http.ResponseWriter, r *http.Request, tenant string) {
	digest := r.PathValue("digest")
	if !plan.ValidDigest(digest) {
		problem(w, http.StatusBadRequest, "digest", "expected a lower-case SHA-256 digest")
		return
	}
	if err := s.store.AbortUpload(tenant, digest); err != nil {
		s.storageError(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// getObject serves object metadata and resume progress (?resume=1) on the
// object path; the HEAD handler keeps its documented length/ETag contract.
func (s *Service) getObject(w http.ResponseWriter, r *http.Request, tenant string) {
	digest := r.PathValue("digest")
	if !plan.ValidDigest(digest) {
		problem(w, http.StatusBadRequest, "digest", "expected a lower-case SHA-256 digest")
		return
	}
	if r.URL.Query().Get("resume") == "1" || r.URL.Query().Get("progress") == "1" || r.URL.Query().Get("upload") == "1" {
		s.uploadStatus(w, r, tenant)
		return
	}
	object, err := s.store.StatObject(tenant, digest)
	if err != nil {
		s.storageError(w, r, err)
		return
	}
	w.Header().Set("ETag", strconv.Quote(object.Digest))
	writeJSON(w, http.StatusOK, object)
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if strings.TrimSpace(v) != "" {
			return v
		}
	}
	return ""
}
