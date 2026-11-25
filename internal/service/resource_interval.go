package service

import (
	"errors"
	"net/http"

	"budgetcable/internal/observe"
)

func (s *Service) resourceInterval(w http.ResponseWriter, r *http.Request) {
	first, err := cursorParam(r, "first")
	if err != nil {
		problem(w, http.StatusBadRequest, "first", err.Error())
		return
	}
	last, err := cursorParam(r, "last")
	if err != nil {
		problem(w, http.StatusBadRequest, "last", err.Error())
		return
	}
	interval, err := s.sampler.Interval(first, last)
	switch {
	case errors.Is(err, observe.ErrSampleGone):
		problem(w, http.StatusGone, "sample_evicted", err.Error())
	case errors.Is(err, observe.ErrSampleOrder):
		problem(w, http.StatusBadRequest, "sample_order", err.Error())
	case errors.Is(err, observe.ErrSampleBoundary):
		problem(w, http.StatusConflict, "sample_boundary", err.Error())
	case err != nil:
		problem(w, http.StatusInternalServerError, "resource_interval", "resource interval failed")
	default:
		writeJSON(w, http.StatusOK, interval)
	}
}
