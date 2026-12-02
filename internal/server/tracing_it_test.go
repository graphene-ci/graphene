package server

import (
	"bytes"
	"context"
	"net"
	"os"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/gopherex/xlog"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/log/global"
	coltracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	temporalotel "go.temporal.io/sdk/contrib/opentelemetry"
	"go.temporal.io/sdk/interceptor"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/grpc"

	"github.com/graphene-ci/graphene/internal/config"
	"github.com/graphene-ci/graphene/internal/logging"
	"github.com/graphene-ci/graphene/internal/temporalclient"
)

// spanDoor stands where the server's telemetry door stands: it keeps the
// spans that reach it.
type spanDoor struct {
	coltracepb.UnimplementedTraceServiceServer
	mu    sync.Mutex
	spans []*tracepb.Span
}

func (d *spanDoor) Export(_ context.Context, req *coltracepb.ExportTraceServiceRequest) (*coltracepb.ExportTraceServiceResponse, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, rs := range req.GetResourceSpans() {
		for _, ss := range rs.GetScopeSpans() {
			d.spans = append(d.spans, ss.GetSpans()...)
		}
	}
	return &coltracepb.ExportTraceServiceResponse{}, nil
}

// named returns the spans with that name.
func (d *spanDoor) named(name string) []*tracepb.Span {
	d.mu.Lock()
	defer d.mu.Unlock()
	var out []*tracepb.Span
	for _, s := range d.spans {
		if s.GetName() == name {
			out = append(out, s)
		}
	}
	return out
}

const tracingQueue = "server-tracing-it"

// outerWorkflow runs the activity a schedule's start runs in.
func outerWorkflow(ctx workflow.Context) error {
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: time.Minute})
	return workflow.ExecuteActivity(ctx, "starter").Get(ctx, nil)
}

// Against a real dev server, opt-in (GRAPHENE_TEMPORAL_IT=1, TEMPORAL_CLI):
// the server's client carries the trace into the workflows it starts, and
// only a client dialed AFTER the server's own telemetry was wired exports
// anything. Inside an activity the start continues the activity's trace,
// and a detached start — the way a schedule starts a run — begins its own.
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
	dial := func() client.Client {
		c, err := temporalclient.Dial(cfg.TemporalHostPort, cfg.TemporalNamespace, logging.Temporal(xlog.New(xlog.NopCore{})))
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	start := func(c client.Client, ctx context.Context, id string) error {
		_, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{TaskQueue: tracingQueue, ID: id}, id)
		return err
	}

	// Dialed first, as the server once did: a start exports no span.
	early := dial()
	defer early.Close()
	if err := start(early, ctx, "early"); err != nil {
		t.Fatal(err)
	}

	shutdown, err := wireOwnTelemetry(ctx, cfg)
	if err != nil {
		t.Fatalf("wire telemetry: %v", err)
	}
	late := dial()
	defer late.Close()

	// The server worker, with the same tracing: an activity's context is
	// what a schedule's start runs in.
	tracing, err := temporalotel.NewTracingInterceptor(temporalotel.TracerOptions{})
	if err != nil {
		t.Fatal(err)
	}
	w := worker.New(late, tracingQueue, worker.Options{Interceptors: []interceptor.WorkerInterceptor{tracing}})
	w.RegisterWorkflow(outerWorkflow)
	w.RegisterActivityWithOptions(func(ctx context.Context) error {
		if err := start(late, ctx, "attached"); err != nil {
			return err
		}
		// The way a schedule starts a run: cut loose from the activity.
		rooted, release := temporalclient.Detached(ctx)
		defer release()
		return start(late, rooted, "loose")
	}, activity.RegisterOptions{Name: "starter"})
	if err := w.Start(); err != nil {
		t.Fatal(err)
	}
	defer w.Stop()
	if run, err := late.ExecuteWorkflow(ctx, client.StartWorkflowOptions{TaskQueue: tracingQueue, ID: "outer"}, outerWorkflow); err != nil {
		t.Fatal(err)
	} else if err := run.Get(ctx, nil); err != nil {
		t.Fatal(err)
	}

	flushCtx, flushCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer flushCancel()
	_ = shutdown(flushCtx)

	if len(door.named("StartWorkflow:early")) != 0 {
		t.Fatal("a client dialed before the telemetry was wired traced a start")
	}
	for _, name := range []string{"RunActivity:starter", "StartWorkflow:attached", "StartWorkflow:loose"} {
		if len(door.named(name)) == 0 {
			t.Fatalf("%s never reached the door; got %v", name, doorNames(door))
		}
	}
	activity := door.named("RunActivity:starter")[0]
	if attached := door.named("StartWorkflow:attached")[0]; !bytes.Equal(attached.GetParentSpanId(), activity.GetSpanId()) {
		t.Fatalf("a start on the activity's context has parent %x, want the activity %x", attached.GetParentSpanId(), activity.GetSpanId())
	}
	if loose := door.named("StartWorkflow:loose")[0]; len(loose.GetParentSpanId()) != 0 {
		t.Fatalf("a detached start has parent %x, want a trace of its own", loose.GetParentSpanId())
	}
}

// doorNames lists what reached the door, for a failure message.
func doorNames(d *spanDoor) []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	var out []string
	for _, s := range d.spans {
		out = append(out, s.GetName())
	}
	return out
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
