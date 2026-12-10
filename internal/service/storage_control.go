package service

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"time"

	"budgetcable/internal/plan"
)

const (
	verifyDefaultBytes = int64(64 << 20)
	verifyMaxBytes     = int64(2 << 30)
	inventoryBudget    = 65536
)

type verifyForm struct {
	Mode        string `json:"mode"`
	ByteBudget  *int64 `json:"byte_budget,omitempty"`
	ObjectLimit int    `json:"object_limit,omitempty"`
	Progress    string `json:"progress,omitempty"`
}

func (v verifyForm) options() (plan.VerifyOptions, error) {
	budget := verifyDefaultBytes
	if v.ByteBudget != nil {
		budget = *v.ByteBudget
	}
	if budget < 0 || budget > verifyMaxBytes {
		return plan.VerifyOptions{}, errors.New("byte_budget outside supported range")
	}
	limit := v.ObjectLimit
	if limit == 0 {
		limit = 128
	}
	if limit < 1 || limit > plan.MaxSegments {
		return plan.VerifyOptions{}, errors.New("object_limit outside supported range")
	}
	if v.Progress != "" && !plan.ValidProgressID(v.Progress) {
		return plan.VerifyOptions{}, errors.New("progress must be a lowercase token")
	}
	switch v.Mode {
	case "", "metadata":
		return plan.VerifyOptions{ObjectLimit: limit, Progress: v.Progress}, nil
	case "sha256":
		return plan.VerifyOptions{Digest: true, ByteBudget: budget, ObjectLimit: limit, Progress: v.Progress}, nil
	default:
		return plan.VerifyOptions{}, errors.New("mode must be metadata or sha256")
	}
}

func (s *Service) verifyPlan(w http.ResponseWriter, r *http.Request, tenant string) {
	name := r.PathValue("name")
	if !plan.ValidName(name) {
		problem(w, http.StatusBadRequest, "plan", "invalid plan name")
		return
	}
	var request verifyForm
	if err := parseBody(w, r, 8<<10, &request); err != nil {
		problem(w, http.StatusBadRequest, "verification", "expected one verification request")
		return
	}
	opts, err := request.options()
	if err != nil {
		problem(w, http.StatusBadRequest, "verification", err.Error())
		return
	}
	if !s.acquireInspection(w) {
		return
	}
	defer s.releaseInspection()
	ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
	defer cancel()
	v, err := s.store.Verify(ctx, tenant, name, r.Header.Get("If-Match"), opts)
	if err != nil {
		s.inspectionError(w, r, err)
		return
	}
	w.Header().Set("ETag", strconv.Quote(v.Identity))
	w.Header().Set("X-Verify-Progress", v.Progress)
	writeJSON(w, http.StatusOK, v)
}

func (s *Service) storageInventory(w http.ResponseWriter, r *http.Request) {
	tenant := r.URL.Query().Get("tenant")
	names := make([]string, 0, len(s.creds.Tenants))
	if tenant == "" {
		for name := range s.creds.Tenants {
			names = append(names, name)
		}
	} else if _, ok := s.creds.Tenants[tenant]; ok {
		names = append(names, tenant)
	} else {
		problem(w, http.StatusNotFound, "tenant", "tenant is not configured")
		return
	}
	cap := inventoryBudget / max(1, len(names))
	limit, err := intParam(r, "limit", min(1024, cap), 1, cap)
	if err != nil {
		problem(w, http.StatusBadRequest, "limit", err.Error())
		return
	}
	if !s.acquireInspection(w) {
		return
	}
	defer s.releaseInspection()
	ctx, cancel := context.WithTimeout(r.Context(), 4*time.Second)
	defer cancel()
	inventory, err := s.store.Inventory(ctx, names, limit)
	if err != nil {
		s.inspectionError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, inventory)
}

func (s *Service) acquireInspection(w http.ResponseWriter) bool {
	select {
	case s.inspections <- struct{}{}:
		return true
	default:
		w.Header().Set("Retry-After", "1")
		problem(w, http.StatusTooManyRequests, "inspection_busy", "storage inspection workers are occupied")
		return false
	}
}

func (s *Service) releaseInspection() {
	<-s.inspections
}

func (s *Service) inspectionError(w http.ResponseWriter, r *http.Request, err error) {
	if errors.Is(err, context.DeadlineExceeded) {
		problem(w, http.StatusGatewayTimeout, "inspection_deadline", "inspection timed out")
		return
	}
	if errors.Is(err, plan.ErrProgressConflict) {
		problem(w, http.StatusConflict, "progress_conflict",
			"progress checkpoint belongs to another plan version; start a new verification")
		return
	}
	if errors.Is(err, plan.ErrProgressInvalid) {
		problem(w, http.StatusBadRequest, "progress_invalid", "progress checkpoint is unusable")
		return
	}
	s.storageError(w, r, err)
}
