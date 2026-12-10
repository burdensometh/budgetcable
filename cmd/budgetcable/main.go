package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"syscall"
	"time"

	"budgetcable/internal/observe"
	"budgetcable/internal/plan"
	"budgetcable/internal/policy"
	"budgetcable/internal/service"
)

type options struct {
	data             string
	admin            string
	root             string
	policy           string
	credentials      string
	demo             bool
	ready            string
	cert             string
	key              string
	maxUpload        int64
	uploads          int
	dataConnections  int
	adminConnections int
	socketSend       int
	active           int
	receipts         int
	policyHistory    int
	sampleHistory    int
	sampleEvery      time.Duration
	shutdown         time.Duration
	output           string
}

func parseOptions(args []string, errOut io.Writer) (options, error) {
	var o options
	flags := flag.NewFlagSet("budgetcable", flag.ContinueOnError)
	flags.SetOutput(errOut)
	flags.StringVar(&o.data, "data", "127.0.0.1:8090", "artifact TCP address")
	flags.StringVar(&o.admin, "admin", "127.0.0.1:8091", "management TCP address")
	flags.StringVar(&o.root, "root", "var", "private artifact directory")
	flags.StringVar(&o.policy, "policy", "", "startup policy JSON")
	flags.StringVar(&o.credentials, "credentials", "", "file with admin and tenant bearer tokens")
	flags.BoolVar(&o.demo, "demo", false, "allow documented synthetic credentials on loopback")
	flags.StringVar(&o.ready, "ready-file", "", "write bound listener and process details to this file")
	flags.StringVar(&o.cert, "tls-cert", "", "optional PEM TLS certificate for both listeners")
	flags.StringVar(&o.key, "tls-key", "", "optional PEM TLS key")
	flags.Int64Var(&o.maxUpload, "max-upload", 128*policy.MiB, "maximum bytes in one uploaded object")
	flags.IntVar(&o.uploads, "uploads", 8, "maximum concurrent uploads")
	flags.IntVar(&o.dataConnections, "data-connections", 4096, "maximum open data connections")
	flags.IntVar(&o.adminConnections, "admin-connections", 128, "maximum open management connections")
	flags.IntVar(&o.socketSend, "socket-send", 128*policy.KiB, "requested TCP send buffer bytes on data connections")
	flags.IntVar(&o.active, "active-records", 4096, "maximum in-progress session records")
	flags.IntVar(&o.receipts, "receipt-history", 2048, "maximum completed session records")
	flags.IntVar(&o.policyHistory, "policy-history", 32, "maximum retained policy revisions")
	flags.IntVar(&o.sampleHistory, "sample-history", 120, "maximum retained resource samples")
	flags.DurationVar(&o.sampleEvery, "sample-every", 250*time.Millisecond, "kernel statistics sample period")
	flags.DurationVar(&o.shutdown, "shutdown", 12*time.Second, "maximum graceful shutdown wait")
	flags.StringVar(&o.output, "log-format", "json", "log format, json or text")
	if err := flags.Parse(args); err != nil {
		return o, err
	}
	if flags.NArg() != 0 {
		return o, errors.New("unexpected positional arguments")
	}
	return o, o.validate()
}

func loopback(address string) bool {
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		return false
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

func (o options) validate() error {
	addresses := []string{o.data, o.admin}
	for _, a := range addresses {
		_, port, err := net.SplitHostPort(a)
		if err != nil {
			return fmt.Errorf("invalid listener %q: %w", a, err)
		}
		if _, err := strconv.ParseUint(port, 10, 16); err != nil {
			return fmt.Errorf("listener requires a numeric TCP port: %s", a)
		}
	}
	if o.demo == (o.credentials != "") {
		return errors.New("choose demo mode or a credentials file")
	}
	if (o.cert == "") != (o.key == "") {
		return errors.New("TLS requires both certificate and key")
	}
	local := loopback(o.data) && loopback(o.admin)
	if o.demo && !local {
		return errors.New("demo mode requires loopback listeners")
	}
	if !local && o.cert == "" {
		return errors.New("non-loopback listeners require TLS")
	}
	if o.root == "" || o.uploads < 1 || o.socketSend < 4096 || o.socketSend > 8*policy.MiB {
		return errors.New("invalid storage, upload or socket limits")
	}
	if o.dataConnections < 1 || o.dataConnections > 16000 || o.adminConnections < 1 || o.adminConnections > 2048 {
		return errors.New("connection limit out of range")
	}
	if o.shutdown < time.Second || o.shutdown > time.Minute {
		return errors.New("shutdown must take between 1s and 1m")
	}
	if o.output != "json" && o.output != "text" {
		return errors.New("unknown log format")
	}
	return nil
}

func makeLogger(format string, out io.Writer) *slog.Logger {
	if format == "text" {
		return slog.New(slog.NewTextHandler(out, nil))
	}
	return slog.New(slog.NewJSONHandler(out, nil))
}

type readyState struct {
	PID      int    `json:"pid"`
	Instance string `json:"instance"`
	Data     string `json:"data"`
	Admin    string `json:"admin"`
	Scheme   string `json:"scheme"`
}

func announce(path string, state readyState, out io.Writer) error {
	if path != "" {
		f, err := os.CreateTemp(filepath.Dir(path), ".ready-")
		if err != nil {
			return err
		}
		defer os.Remove(f.Name())
		if err := json.NewEncoder(f).Encode(state); err != nil {
			f.Close()
			return err
		}
		if err := f.Close(); err != nil {
			return err
		}
		if err := os.Rename(f.Name(), path); err != nil {
			return err
		}
	}
	return json.NewEncoder(out).Encode(state)
}

// openPolicy loads the durable policy state from the data directory when
// present and otherwise bootstraps it from the startup configuration. The
// returned manager writes every committed revision through to disk.
func openPolicy(root string, startup policy.Config, capacity int, log *slog.Logger) (*policy.Manager, error) {
	state, err := policy.OpenState(root)
	if err != nil {
		return nil, fmt.Errorf("policy state: %w", err)
	}
	history, found, err := state.Load()
	if err != nil {
		return nil, fmt.Errorf("policy state: %w", err)
	}
	var manager *policy.Manager
	if found {
		manager, err = policy.NewFromHistory(history, capacity)
		if err != nil {
			return nil, fmt.Errorf("policy state: %w", err)
		}
		log.Info("restored policy state", "revision", manager.Current().Revision)
	} else {
		manager, err = policy.New(startup, capacity)
		if err != nil {
			return nil, err
		}
		log.Info("initializing policy state", "revision", manager.Current().Revision)
	}
	manager.SetPersist(state.Save)
	// Write the current snapshot immediately so a restart that happens before
	// any update still resumes at the same accepted revision.
	if err := state.Save(manager.Snapshots()); err != nil {
		return nil, fmt.Errorf("policy state: %w", err)
	}
	return manager, nil
}

func run(ctx context.Context, o options, out io.Writer, log *slog.Logger) error {
	cfg := policy.Default()
	var err error
	if o.policy != "" {
		cfg, err = policy.ReadFile(o.policy)
		if err != nil {
			return fmt.Errorf("startup policy: %w", err)
		}
	}
	credentials := service.DemoCredentials()
	if !o.demo {
		credentials, err = service.ReadCredentials(o.credentials)
		if err != nil {
			return fmt.Errorf("startup credentials: %w", err)
		}
	}
	store, err := plan.Open(o.root, o.maxUpload)
	if err != nil {
		return err
	}
	unlock, err := plan.LockDirectory(o.root)
	if err != nil {
		return err
	}
	defer unlock()
	cleanup, err := store.CleanTemporary(ctx)
	if err != nil {
		return err
	}
	if cleanup.Files > 0 {
		log.Info("removed interrupted temporary writes", "files", cleanup.Files, "bytes", cleanup.Bytes)
	}
	manager, err := openPolicy(store.Root(), cfg, o.policyHistory, log)
	if err != nil {
		return err
	}
	registry, err := observe.NewRegistry(o.active, o.receipts)
	if err != nil {
		return err
	}
	sampler, err := observe.NewSampler(o.sampleEvery, o.sampleHistory)
	if err != nil {
		return err
	}
	app, err := service.New(service.Config{
		Store: store, Manager: manager, Registry: registry, Sampler: sampler,
		Logger: log, Uploads: o.uploads, Credentials: credentials,
	})
	if err != nil {
		return err
	}
	scheme := "http"
	if o.cert != "" {
		scheme = "https"
	}
	data, err := openServer(o.data, o.dataConnections, o.socketSend, app, false, o)
	if err != nil {
		return fmt.Errorf("data listener: %w", err)
	}
	defer data.listener.Close()
	admin, err := openServer(o.admin, o.adminConnections, 0, app, true, o)
	if err != nil {
		return fmt.Errorf("management listener: %w", err)
	}
	defer admin.listener.Close()

	sampleContext, stopSampling := context.WithCancel(ctx)
	defer stopSampling()
	sampler.Sample()
	go sampler.Run(sampleContext)
	results := make(chan error, 2)
	go func() { results <- data.serve() }()
	go func() { results <- admin.serve() }()
	state := readyState{
		PID: os.Getpid(), Instance: registry.RunID(), Scheme: scheme,
		Data: data.listener.Addr().String(), Admin: admin.listener.Addr().String(),
	}
	if err := announce(o.ready, state, out); err != nil {
		data.server.Close()
		admin.server.Close()
		return err
	}
	select {
	case <-ctx.Done():
	case err = <-results:
	}
	app.CloseAdmission()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), o.shutdown)
	defer cancel()
	dataErr := data.shutdown(shutdownCtx)
	adminErr := admin.shutdown(shutdownCtx)
	return errors.Join(err, dataErr, adminErr)
}

func main() {
	o, err := parseOptions(os.Args[1:], os.Stderr)
	if errors.Is(err, flag.ErrHelp) {
		return
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	log := makeLogger(o.output, os.Stderr)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, o, os.Stdout, log); err != nil {
		log.Error("service stopped", "error", err)
		os.Exit(1)
	}
}
