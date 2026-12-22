package services

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gopherex/xlog"
	collogspb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	coltracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/protobuf/proto"

	"github.com/graphene-ci/graphene/internal/auth"
)

// A backend that stops answering must not hold the exporter's call: the
// payload is queued and the export answered at once; what the queue
// cannot take is dropped and counted.
func TestOTLPForwardDoesNotWaitForTheBackend(t *testing.T) {
	release := make(chan struct{})
	received := make(chan struct{}, forwardQueue+forwardSenders)
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		received <- struct{}{}
		<-release
	}))
	defer backend.Close()
	defer close(release)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	o := &OTLP{Logs: backend.URL, Log: xlog.New(xlog.NopCore{})}
	o.Start(ctx)

	total := forwardQueue + forwardSenders + 10
	start := time.Now()
	for range total {
		o.ForwardLogs(ctx, "default", &collogspb.ExportLogsServiceRequest{})
	}
	if took := time.Since(start); took > 5*time.Second {
		t.Fatalf("exports waited for a stuck backend: %s", took)
	}
	// Every sender holds one payload at the backend, the queue is full,
	// and the rest is shed.
	for range forwardSenders {
		select {
		case <-received:
		case <-time.After(5 * time.Second):
			t.Fatal("senders never reached the backend")
		}
	}
	if got := o.Dropped(); got < 10 {
		t.Fatalf("dropped %d, want at least 10", got)
	}
}

// A span whose correlation rides only on its resource — what a workload
// container's SDK sends through the machine's intake — reaches the
// backend with it on the span too: trace backends search span tags, and
// VictoriaTraces does not match resource attributes by their plain name.
// A span's own value is kept.
func TestOTLPPutsTheCorrelationOnEverySpan(t *testing.T) {
	t.Parallel()
	got := make(chan []byte, 1)
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		got <- raw
	}))
	defer backend.Close()
	o := &OTLP{Traces: backend.URL, Log: xlog.New(xlog.NopCore{})}
	ctx := auth.WithPrincipal(context.Background(), auth.Principal{Role: auth.RoleRun, Namespace: "t-tenant"})
	req := &coltracepb.ExportTraceServiceRequest{ResourceSpans: []*tracepb.ResourceSpans{{
		Resource: &resourcepb.Resource{Attributes: []*commonpb.KeyValue{
			strKV("service.name", "trino"), strKV("graphene.run", "r-1"), strKV("graphene.agent", "engine-1"),
			strKV("graphene.role", "workload"),
		}},
		ScopeSpans: []*tracepb.ScopeSpans{{Spans: []*tracepb.Span{
			{Name: "query"},
			{Name: "own", Attributes: []*commonpb.KeyValue{strKV("graphene.agent", "own"), strKV("graphene.namespace", "t-other")}},
		}}},
	}, {
		// No resource at all: the namespace is the token's all the same.
		ScopeSpans: []*tracepb.ScopeSpans{{Spans: []*tracepb.Span{{Name: "bare"}}}},
	}}}
	if _, err := o.Export(ctx, req); err != nil {
		t.Fatal(err)
	}
	var sent coltracepb.ExportTraceServiceRequest
	if err := proto.Unmarshal(<-got, &sent); err != nil {
		t.Fatal(err)
	}
	attrs := func(span *tracepb.Span) map[string]string {
		out := map[string]string{}
		for _, kv := range span.GetAttributes() {
			out[kv.GetKey()] = kv.GetValue().GetStringValue()
		}
		return out
	}
	spans := sent.GetResourceSpans()[0].GetScopeSpans()[0].GetSpans()
	for _, c := range []struct {
		span int
		want map[string]string
	}{
		{0, map[string]string{"graphene.run": "r-1", "graphene.agent": "engine-1", "graphene.namespace": "t-tenant"}},
		{1, map[string]string{"graphene.run": "r-1", "graphene.agent": "own", "graphene.namespace": "t-tenant"}},
	} {
		have := attrs(spans[c.span])
		for k, v := range c.want {
			if have[k] != v {
				t.Fatalf("span %q: %s = %q, want %q (all: %v)", spans[c.span].GetName(), k, have[k], v, have)
			}
		}
		if _, ok := have["service.name"]; ok {
			t.Fatalf("span %q got a resource attribute that is not correlation: %v", spans[c.span].GetName(), have)
		}
		if n := countKey(spans[c.span], "graphene.namespace"); n != 1 {
			t.Fatalf("span %q carries graphene.namespace %d times", spans[c.span].GetName(), n)
		}
	}
	bare := sent.GetResourceSpans()[1]
	if got := attrs(bare.GetScopeSpans()[0].GetSpans()[0])["graphene.namespace"]; got != "t-tenant" {
		t.Fatalf("a span without a resource: graphene.namespace = %q, want t-tenant", got)
	}
}

func countKey(span *tracepb.Span, key string) int {
	n := 0
	for _, kv := range span.GetAttributes() {
		if kv.GetKey() == key {
			n++
		}
	}
	return n
}

func strKV(k, v string) *commonpb.KeyValue {
	return &commonpb.KeyValue{Key: k, Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: v}}}
}

// The queue is bounded by bytes as well as by count: large payloads are
// shed before they hold more than the budget.
func TestOTLPQueueIsBoundedByBytes(t *testing.T) {
	release := make(chan struct{})
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { <-release }))
	defer backend.Close()
	defer close(release)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	o := &OTLP{Logs: backend.URL, Log: xlog.New(xlog.NopCore{})}
	o.Start(ctx)

	big := &collogspb.ExportLogsServiceRequest{ResourceLogs: []*logspb.ResourceLogs{{
		ScopeLogs: []*logspb.ScopeLogs{{LogRecords: []*logspb.LogRecord{{
			Body: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: strings.Repeat("x", 1<<20)}},
		}}}},
	}}}
	const sent = forwardBudget>>20 + 64
	for range sent {
		o.ForwardLogs(ctx, "default", big)
	}
	if q := o.queued.Load(); q > forwardBudget {
		t.Fatalf("queue holds %d bytes, budget %d", q, forwardBudget)
	}
	if o.Dropped() < 64-forwardSenders {
		t.Fatalf("dropped %d of %d payloads past the budget", o.Dropped(), sent)
	}
}
