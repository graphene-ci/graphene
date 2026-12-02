package server

import (
	"context"
	"net"
	"os"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/gopherex/xlog"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/log/global"
	"go.opentelemetry.io/otel/trace"
	coltracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/testsuite"
	"google.golang.org/grpc"

	"github.com/graphene-ci/graphene/internal/config"
	"github.com/graphene-ci/graphene/internal/logging"
	"github.com/graphene-ci/graphene/internal/temporalclient"
)

// spanDoor stands where the server's telemetry door stands: it keeps the
// names of the spans that reach it.
type spanDoor struct {
	coltracepb.UnimplementedTraceServiceServer
	mu    sync.Mutex
	names []string
}

func (d *spanDoor) Export(_ context.Context, req *coltracepb.ExportTraceServiceRequest) (*coltracepb.ExportTraceServiceResponse, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, rs := range req.GetResourceSpans() {
		for _, ss := range rs.GetScopeSpans() {
			for _, s := range ss.GetSpans() {
				d.names = append(d.names, s.GetName())
			}
		}
	}
	return &coltracepb.ExportTraceServiceResponse{}, nil
}

func (d *spanDoor) spanNames() []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	return slices.Clone(d.names)
}

// Against a real dev server, opt-in (GRAPHENE_TEMPORAL_IT=1, TEMPORAL_CLI):
// the server's client carries the trace into the workflows it starts only
// when it was dialed AFTER the server's own telemetry was wired. Dialect
// first, as the server once did, and a start exports no span at all.
func TestServerClientCarriesTheTrace(t *testing.T) {
	if ok, err := strconv.ParseBool(os.Getenv("GRAPHENE_TEMPORAL_IT")); err != nil || !ok {
		t.Skip("set GRAPHENE_TEMPORAL_IT=1 and TEMPORAL_CLI to run against a dev server")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	restoreGlobals(t)

	door := &spanDoor{}
	gs := grpc.NewServer()
	coltracepb.RegisterTraceServiceServer(gs, door)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = gs.Serve(ln) }()
	defer gs.Stop()

	srv, err := testsuite.StartDevServer(ctx, testsuite.DevServerOptions{
		ExistingPath:  os.Getenv("TEMPORAL_CLI"),
		ClientOptions: &client.Options{},
		LogLevel:      "error",
	})
	if err != nil {
		t.Fatalf("start dev server: %v", err)
	}
	defer func() { _ = srv.Stop() }()

	// The server listens on the door's address: its own telemetry goes
	// to itself there, and a traces backend is what makes it wired.
	cfg := config.Config{TemporalHostPort: srv.FrontendHostPort(), Listen: ln.Addr().String(), OtelTraces: "http://backend/insert/opentelemetry/v1/traces"}
	log := xlog.New(xlog.NopCore{})
	detached := trace.ContextWithSpanContext(ctx, trace.SpanContext{})

	early, err := temporalclient.Dial(cfg.TemporalHostPort, cfg.TemporalNamespace, logging.Temporal(log))
	if err != nil {
		t.Fatal(err)
	}
	defer early.Close()
	if _, err := early.ExecuteWorkflow(detached, client.StartWorkflowOptions{TaskQueue: "server-tracing-it", ID: "early-run"}, "early"); err != nil {
		t.Fatal(err)
	}

	shutdown, err := wireOwnTelemetry(ctx, cfg)
	if err != nil {
		t.Fatalf("wire telemetry: %v", err)
	}
	late, err := temporalclient.Dial(cfg.TemporalHostPort, cfg.TemporalNamespace, logging.Temporal(log))
	if err != nil {
		t.Fatal(err)
	}
	defer late.Close()
	if _, err := late.ExecuteWorkflow(detached, client.StartWorkflowOptions{TaskQueue: "server-tracing-it", ID: "late-run"}, "late"); err != nil {
		t.Fatal(err)
	}
	flushCtx, flushCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer flushCancel()
	_ = shutdown(flushCtx)

	names := door.spanNames()
	if slices.Contains(names, "StartWorkflow:early") {
		t.Fatalf("a client dialed before the telemetry was wired traced a start: %v", names)
	}
	if !slices.Contains(names, "StartWorkflow:late") {
		t.Fatalf("a client dialed after the telemetry was wired exported %v, want StartWorkflow:late", names)
	}
}

// restoreGlobals puts the process's telemetry providers back once the
// test has replaced them.
func restoreGlobals(t *testing.T) {
	t.Helper()
	tracer, propagator := otel.GetTracerProvider(), otel.GetTextMapPropagator()
	meter, logger := otel.GetMeterProvider(), global.GetLoggerProvider()
	t.Cleanup(func() {
		otel.SetTracerProvider(tracer)
		otel.SetMeterProvider(meter)
		global.SetLoggerProvider(logger)
		otel.SetTextMapPropagator(propagator)
	})
}
