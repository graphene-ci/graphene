package server

import (
	"bytes"
	"context"
	"net"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/gopherex/xlog"
	coltracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/testsuite"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"

	"github.com/graphene-ci/graphene/internal/config"
	managementv1 "github.com/graphene-ci/graphene/pkg/proto/management/v1"
	"github.com/graphene-ci/graphene/pkg/proto/management/v1/managementv1connect"
)

// itVictoriaTraces is the traces backend the opt-in test runs.
const itVictoriaTraces = "victoriametrics/victoria-traces:v0.13.0"

// Against the whole server, a dev Temporal and VictoriaTraces in docker,
// opt-in (GRAPHENE_TRACES_IT=1, TEMPORAL_CLI): a span whose correlation
// rides only on its resource — what a workload container sends through
// the machine's intake — is found in its run's trace. VictoriaTraces
// matches tags against span attributes, and resource attributes only
// under a prefix of its own; the door puts the correlation on the span.
func TestAWorkloadSpanIsFoundInItsRunsTrace(t *testing.T) {
	if os.Getenv("GRAPHENE_TRACES_IT") == "" {
		t.Skip("set GRAPHENE_TRACES_IT=1 (docker, TEMPORAL_CLI) to run against VictoriaTraces")
	}
	const run, admin = "run-token", "admin-token"
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()

	image := itVictoriaTraces
	if v := os.Getenv("GRAPHENE_TRACES_IT_IMAGE"); v != "" {
		image = v
	}
	out, err := exec.CommandContext(ctx, "docker", "run", "-d", "--rm", "-p", "127.0.0.1:0:10428", image).Output() //nolint:gosec // the test drives the docker CLI with its own image
	if err != nil {
		t.Fatalf("docker run %s: %v", image, err)
	}
	container := strings.TrimSpace(string(out))
	t.Cleanup(func() { _ = exec.Command("docker", "stop", container).Run() })          //nolint:gosec,noctx // stops the container this test started, after ctx is done
	out, err = exec.CommandContext(ctx, "docker", "port", container, "10428").Output() //nolint:gosec // the container id is docker's own answer
	if err != nil {
		t.Fatalf("docker port: %v", err)
	}
	traces := "http://" + strings.TrimSpace(strings.SplitN(string(out), "\n", 2)[0])

	srv, err := testsuite.StartDevServer(ctx, testsuite.DevServerOptions{
		ExistingPath:  os.Getenv("TEMPORAL_CLI"),
		ClientOptions: &client.Options{},
		LogLevel:      "error",
	})
	if err != nil {
		t.Fatalf("start dev server: %v", err)
	}
	defer func() { _ = srv.Stop() }()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	door := ln.Addr().String()
	_ = ln.Close()
	cfg := config.Config{
		Listen: door, External: door,
		TemporalHostPort: srv.FrontendHostPort(), TemporalNamespace: "default",
		Tokens: []config.Token{
			{Token: run, Role: "run", Namespace: "default"},
			{Token: admin, Role: "admin", Namespace: "*"},
		},
		BlobDir:        t.TempDir(),
		AgentHeartbeat: time.Second, SweepSeconds: 30, ReapSeconds: 30, BurialSeconds: 300,
		OtelTraces:  traces + "/insert/opentelemetry/v1/traces",
		QueryTraces: traces + "/select/jaeger",
	}
	serverCtx, stopServer := context.WithCancel(ctx)
	served := make(chan error, 1)
	go func() { served <- Run(serverCtx, cfg, xlog.New(xlog.NopCore{})) }()
	defer func() {
		stopServer()
		<-served
	}()

	// The span as a workload's SDK sends it after the intake stamped it:
	// the run on the resource, nothing on the span.
	conn, err := grpc.NewClient(door, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	kv := func(k, v string) *commonpb.KeyValue {
		return &commonpb.KeyValue{Key: k, Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: v}}}
	}
	now := time.Now()
	req := &coltracepb.ExportTraceServiceRequest{ResourceSpans: []*tracepb.ResourceSpans{{
		Resource: &resourcepb.Resource{Attributes: []*commonpb.KeyValue{
			kv("service.name", "trino"), kv("graphene.run", "r-trace"), kv("graphene.role", "workload"),
		}},
		ScopeSpans: []*tracepb.ScopeSpans{{Spans: []*tracepb.Span{{
			TraceId: bytes.Repeat([]byte{7}, 16), SpanId: bytes.Repeat([]byte{9}, 8), Name: "query",
			StartTimeUnixNano: uint64(now.Add(-time.Second).UnixNano()), EndTimeUnixNano: uint64(now.UnixNano()),
		}}}},
	}}}
	exportCtx := metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+run)
	awaitTrue(ctx, t, "the door takes the span", func() bool {
		_, err := coltracepb.NewTraceServiceClient(conn).Export(exportCtx, req)
		return err == nil
	})

	observe := managementv1connect.NewObserveAPIClient(&http.Client{Transport: bearer{token: admin}}, "http://"+door)
	awaitTrue(ctx, t, "the workload's span in its run's trace", func() bool {
		call := connect.NewRequest(&managementv1.TraceRequest{Ref: "run/r-trace", Query: "service=trino"})
		call.Header().Set("X-Graphene-Namespace", "default")
		stream, err := observe.Trace(ctx, call)
		if err != nil {
			return false
		}
		defer func() { _ = stream.Close() }()
		for stream.Receive() {
			if snap := stream.Msg().GetSnapshot(); bytes.Contains(snap, []byte(`"query"`)) {
				return true
			}
		}
		return false
	})
}

// bearer authenticates every request with one token.
type bearer struct{ token string }

func (b bearer) RoundTrip(r *http.Request) (*http.Response, error) {
	r = r.Clone(r.Context())
	r.Header.Set("Authorization", "Bearer "+b.token)
	return http.DefaultTransport.RoundTrip(r)
}
