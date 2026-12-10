package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"budgetcable/internal/admission"
	"budgetcable/internal/cursor"
	"budgetcable/internal/observe"
	"budgetcable/internal/plan"
	"budgetcable/internal/policy"
	"budgetcable/internal/stream"
)

type Config struct {
	Store       *plan.Store
	Manager     *policy.Manager
	Registry    *observe.Registry
	Sampler     *observe.Sampler
	Credentials Credentials
	Uploads     int
	Logger      *slog.Logger
}

type Service struct {
	store       *plan.Store
	manager     *policy.Manager
	gate        *admission.Gate
	registry    *observe.Registry
	sampler     *observe.Sampler
	engine      *stream.Engine
	open        cursor.Opener
	creds       Credentials
	uploads     chan struct{}
	inspections chan struct{}
	audits      *auditLedger
	activity    *connections
	logger      *slog.Logger
	requestSeq  atomic.Uint64
	starting    time.Time
	accepting   atomic.Bool
}

func New(cfg Config) (*Service, error) {
	if cfg.Store == nil || cfg.Manager == nil || cfg.Registry == nil || cfg.Sampler == nil || cfg.Uploads < 1 || cfg.Uploads > 1024 {
		return nil, errors.New("incomplete service configuration")
	}
	if err := cfg.Credentials.Validate(); err != nil {
		return nil, err
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	s := &Service{
		store:       cfg.Store,
		manager:     cfg.Manager,
		gate:        admission.New(cfg.Manager),
		registry:    cfg.Registry,
		sampler:     cfg.Sampler,
		engine:      stream.New(),
		open:        cursor.UseStore(cfg.Store),
		creds:       cfg.Credentials.clone(),
		uploads:     make(chan struct{}, cfg.Uploads),
		audits:      newAuditLedger(256),
		activity:    newConnections(cfg.Registry.RunID()),
		logger:      cfg.Logger,
		inspections: make(chan struct{}, 2),
		starting:    time.Now().UTC(),
	}
	s.accepting.Store(true)
	return s, nil
}

func (s *Service) CloseAdmission() {
	if s.accepting.Swap(false) {
		s.gate.Close()
	}
}

func (s *Service) Data() http.Handler {
	m := http.NewServeMux()
	m.HandleFunc("GET /healthz", s.dataHealth)
	m.HandleFunc("PUT /v1/{tenant}/objects/{digest}", s.withTenant(s.putObject))
	m.HandleFunc("HEAD /v1/{tenant}/objects/{digest}", s.withTenant(s.headObject))
	m.HandleFunc("GET /v1/{tenant}/objects/{digest}", s.withTenant(s.getObject))
	m.HandleFunc("GET /v1/{tenant}/objects/{digest}/upload", s.withTenant(s.uploadStatus))
	m.HandleFunc("HEAD /v1/{tenant}/objects/{digest}/upload", s.withTenant(s.uploadStatus))
	m.HandleFunc("PUT /v1/{tenant}/objects/{digest}/upload", s.withTenant(s.uploadChunk))
	m.HandleFunc("POST /v1/{tenant}/objects/{digest}/upload", s.withTenant(s.uploadChunk))
	m.HandleFunc("GET /v1/{tenant}/objects/{digest}/resume", s.withTenant(s.uploadStatus))
	m.HandleFunc("HEAD /v1/{tenant}/objects/{digest}/resume", s.withTenant(s.uploadStatus))
	m.HandleFunc("PUT /v1/{tenant}/objects/{digest}/resume", s.withTenant(s.uploadChunk))
	m.HandleFunc("POST /v1/{tenant}/objects/{digest}/resume", s.withTenant(s.uploadChunk))
	m.HandleFunc("POST /v1/{tenant}/uploads", s.withTenant(s.beginUpload))
	m.HandleFunc("GET /v1/{tenant}/uploads/{digest}", s.withTenant(s.uploadStatus))
	m.HandleFunc("HEAD /v1/{tenant}/uploads/{digest}", s.withTenant(s.uploadStatus))
	m.HandleFunc("GET /v1/{tenant}/uploads/{digest}/status", s.withTenant(s.uploadStatus))
	m.HandleFunc("HEAD /v1/{tenant}/uploads/{digest}/status", s.withTenant(s.uploadStatus))
	m.HandleFunc("PUT /v1/{tenant}/uploads/{digest}", s.withTenant(s.uploadChunk))
	m.HandleFunc("POST /v1/{tenant}/uploads/{digest}", s.withTenant(s.uploadChunk))
	m.HandleFunc("PATCH /v1/{tenant}/uploads/{digest}", s.withTenant(s.uploadChunk))
	m.HandleFunc("PUT /v1/{tenant}/uploads/{digest}/chunk", s.withTenant(s.uploadChunk))
	m.HandleFunc("POST /v1/{tenant}/uploads/{digest}/chunk", s.withTenant(s.uploadChunk))
	m.HandleFunc("DELETE /v1/{tenant}/uploads/{digest}", s.withTenant(s.abortUpload))
	m.HandleFunc("POST /v1/{tenant}/uploads/{digest}/complete", s.withTenant(s.completeUpload))
	m.HandleFunc("GET /v1/{tenant}/plans", s.withTenant(s.listPlans))
	m.HandleFunc("POST /v1/{tenant}/plans", s.withTenant(s.publish))
	m.HandleFunc("GET /v1/{tenant}/plans/{name}", s.withTenant(s.getPlan))
	m.HandleFunc("POST /v1/{tenant}/plans/{name}/verify", s.withTenant(s.verifyPlan))
	m.HandleFunc("DELETE /v1/{tenant}/plans/{name}", s.withTenant(s.deletePlan))
	m.HandleFunc("GET /v1/{tenant}/exports/{name}", s.withTenant(s.download))
	m.HandleFunc("GET /v1/{tenant}/sessions", s.withTenant(s.tenantSessions))
	m.HandleFunc("GET /v1/{tenant}/sessions/{id}", s.withTenant(s.tenantSession))
	return s.withRequest(m)
}

func (s *Service) Admin() http.Handler {
	m := http.NewServeMux()
	m.HandleFunc("GET /healthz", s.dataHealth)
	m.HandleFunc("GET /admin/v1/status", s.status)
	m.HandleFunc("GET /admin/v1/storage", s.storageInventory)
	m.HandleFunc("GET /admin/v1/admission", s.admission)
	m.HandleFunc("GET /admin/v1/connections", s.connectionView)
	m.HandleFunc("GET /admin/v1/resources", s.resources)
	m.HandleFunc("GET /admin/v1/resources/history", s.resourceHistory)
	m.HandleFunc("GET /admin/v1/resources/interval", s.resourceInterval)
	m.HandleFunc("GET /admin/v1/sessions", s.adminSessions)
	m.HandleFunc("GET /admin/v1/sessions/{id}", s.adminSession)
	m.HandleFunc("GET /admin/v1/policy", s.getPolicy)
	m.HandleFunc("PUT /admin/v1/policy", s.putPolicy)
	m.HandleFunc("POST /admin/v1/policy/preview", s.previewPolicy)
	m.HandleFunc("POST /admin/v1/policy/restore", s.restorePolicy)
	m.HandleFunc("GET /admin/v1/policy/history", s.policyHistory)
	m.HandleFunc("GET /admin/v1/policy/history/{revision}", s.policyRevision)
	m.HandleFunc("GET /admin/v1/policy/audit", s.policyAudit)
	return s.withRequest(s.withAdmin(m))
}

func (s *Service) ConfigureServer(server *http.Server, admin bool) {
	if admin {
		server.Handler = s.Admin()
		return
	}
	server.Handler = s.Data()
	server.ConnContext = func(ctx context.Context, c net.Conn) context.Context {
		return context.WithValue(ctx, connectionContextKey{}, s.activity.open(c))
	}
	server.ConnState = s.activity.change
}

type connectionContextKey struct{}

func connectionID(r *http.Request) string {
	id, _ := r.Context().Value(connectionContextKey{}).(string)
	return id
}

func (s *Service) withRequest(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Request-Id", s.registry.RunID()+"-"+strconv.FormatUint(s.requestSeq.Add(1), 36))
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Cache-Control", "no-store")
		next.ServeHTTP(w, r)
	})
}

func (s *Service) withTenant(next func(http.ResponseWriter, *http.Request, string)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		tenant := r.PathValue("tenant")
		if !plan.ValidName(tenant) || !s.creds.authorizeTenant(tenant, bearer(r)) {
			deny(w)
			return
		}
		next(w, r, tenant)
	}
}

func (s *Service) withAdmin(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/healthz" && !secureEqual(s.creds.Admin, bearer(r)) {
			deny(w)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func bearer(r *http.Request) string {
	values := r.Header.Values("Authorization")
	if len(values) != 1 {
		return ""
	}
	scheme, value, ok := strings.Cut(values[0], " ")
	if !ok || !strings.EqualFold(scheme, "Bearer") || strings.ContainsAny(value, " \r\n\t") {
		return ""
	}
	return value
}

func deny(w http.ResponseWriter) {
	w.Header().Set("WWW-Authenticate", `Bearer realm="budgetcable"`)
	problem(w, http.StatusUnauthorized, "unauthorized", "a valid bearer token is required")
}

type ErrorBody struct {
	Code    string `json:"code"`
	Message string `json:"message"`
	Request string `json:"request_id,omitempty"`
}

func problem(w http.ResponseWriter, status int, code, msg string) {
	writeJSON(w, status, ErrorBody{Code: code, Message: msg, Request: w.Header().Get("X-Request-Id")})
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

func parseBody(w http.ResponseWriter, r *http.Request, limit int64, out any) error {
	r.Body = http.MaxBytesReader(w, r.Body, limit)
	defer r.Body.Close()
	d := json.NewDecoder(r.Body)
	d.DisallowUnknownFields()
	if err := d.Decode(out); err != nil {
		return err
	}
	var trailing any
	if err := d.Decode(&trailing); err != io.EOF {
		return errors.New("expected a single JSON object")
	}
	return nil
}

func intParam(r *http.Request, key string, defaultValue, minV, maxV int) (int, error) {
	v := r.URL.Query()[key]
	if len(v) == 0 {
		return defaultValue, nil
	}
	if len(v) != 1 {
		return 0, fmt.Errorf("%s appears more than once", key)
	}
	n, err := strconv.Atoi(v[0])
	if err != nil || n < minV || n > maxV {
		return 0, fmt.Errorf("%s must be between %d and %d", key, minV, maxV)
	}
	return n, nil
}

func cursorParam(r *http.Request, key string) (uint64, error) {
	v := r.URL.Query()[key]
	if len(v) == 0 {
		return 0, nil
	}
	if len(v) != 1 {
		return 0, fmt.Errorf("%s appears more than once", key)
	}
	n, err := strconv.ParseUint(v[0], 10, 64)
	if err != nil {
		return 0, fmt.Errorf("%s must be an unsigned integer", key)
	}
	return n, nil
}

func (s *Service) storageError(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, plan.ErrInvalid):
		problem(w, http.StatusBadRequest, "invalid_request", err.Error())
	case errors.Is(err, plan.ErrNotFound):
		problem(w, http.StatusNotFound, "not_found", "record unavailable")
	case errors.Is(err, plan.ErrConflict):
		problem(w, http.StatusConflict, "conflict", "plan identity changed or name already in use")
	case errors.Is(err, plan.ErrSize):
		problem(w, http.StatusRequestEntityTooLarge, "size", "record exceeds its size or declared length")
	case errors.Is(err, context.Canceled):
		problem(w, http.StatusRequestTimeout, "canceled", "request context ended")
	default:
		s.logger.Error("storage error", "request", w.Header().Get("X-Request-Id"), "method", r.Method, "error", err)
		problem(w, http.StatusInternalServerError, "storage", "storage operation failed")
	}
}

func (s *Service) dataHealth(w http.ResponseWriter, r *http.Request) {
	active := s.accepting.Load()
	status := http.StatusOK
	if !active {
		status = http.StatusServiceUnavailable
	}
	writeJSON(w, status, struct {
		PID       int    `json:"pid"`
		Instance  string `json:"instance"`
		Accepting bool   `json:"accepting"`
	}{os.Getpid(), s.registry.RunID(), active})
}
