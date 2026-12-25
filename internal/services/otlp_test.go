package services

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gopherex/xlog"
	collogspb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	colmetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	coltracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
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
			strKV("graphene.role", "workload"), strKV("graphene.label.role", "db"),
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
		{0, map[string]string{"graphene.run": "r-1", "graphene.agent": "engine-1", "graphene.label.role": "db", "graphene.namespace": "t-tenant"}},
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

// The copy onto spans is bounded: one large attribute over many small
// spans, in one batch or spread over several, does not multiply a request
// into gigabytes, and a thousand labels are not all carried.
func TestOTLPSpanCopyIsBounded(t *testing.T) {
	t.Parallel()
	ctx := auth.WithPrincipal(context.Background(), auth.Principal{Role: auth.RoleRun, Namespace: "t-tenant"})
	o := &OTLP{Log: xlog.New(xlog.NopCore{})}
	batch := func(spans int, attrs ...*commonpb.KeyValue) *tracepb.ResourceSpans {
		ss := &tracepb.ScopeSpans{}
		for range spans {
			ss.Spans = append(ss.Spans, &tracepb.Span{Name: "s"})
		}
		return &tracepb.ResourceSpans{Resource: &resourcepb.Resource{Attributes: attrs}, ScopeSpans: []*tracepb.ScopeSpans{ss}}
	}
	large := strKV("graphene.run", strings.Repeat("x", 32<<10))
	req := &coltracepb.ExportTraceServiceRequest{}
	for range 50 {
		req.ResourceSpans = append(req.ResourceSpans, batch(500, large))
	}
	before := proto.Size(req)
	if _, err := o.Export(ctx, req); err != nil {
		t.Fatal(err)
	}
	if grown := proto.Size(req) - before; grown > spanCopyBudget+(2<<20) {
		t.Fatalf("the request grew by %d bytes, budget %d", grown, spanCopyBudget)
	}
	if got := countKey(req.GetResourceSpans()[0].GetScopeSpans()[0].GetSpans()[0], "graphene.run"); got != 1 {
		t.Fatal("a batch within the budget lost its correlation")
	}

	var many []*commonpb.KeyValue
	for i := range 1000 {
		many = append(many, strKV("graphene.label.k"+strconv.Itoa(i), "v"))
	}
	rs := batch(1, append(many, strKV("graphene.run", "r-1"))...)
	if _, err := o.Export(ctx, &coltracepb.ExportTraceServiceRequest{ResourceSpans: []*tracepb.ResourceSpans{rs}}); err != nil {
		t.Fatal(err)
	}
	span := rs.GetScopeSpans()[0].GetSpans()[0]
	if n := len(span.GetAttributes()); n > maxSpanLabels+len(spanCorrelation) || countKey(span, "graphene.run") != 1 {
		t.Fatalf("a span carries %d attributes, the run %d times", n, countKey(span, "graphene.run"))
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

// A payload cannot put a signal into another tenant's view: a namespace
// it names anywhere — twice on the resource, on a log record, a data
// point of any kind, a span, a scope, in the spelling a normalizing store
// gives it — is dropped, and the token's is the one namespace left.
func TestOTLPKeepsOnlyTheDoorsNamespace(t *testing.T) {
	t.Parallel()
	foreign := func() []*commonpb.KeyValue {
		return []*commonpb.KeyValue{strKV("graphene.namespace", "victim"), strKV("graphene_namespace", "victim"),
			strKV("graphene-namespace", "victim"), strKV("keep", "me")}
	}
	resource := func() *resourcepb.Resource {
		return &resourcepb.Resource{Attributes: append(foreign(), strKV("graphene.namespace", "victim2"))}
	}
	scope := func() *commonpb.InstrumentationScope { return &commonpb.InstrumentationScope{Attributes: foreign()} }
	ctx := auth.WithPrincipal(context.Background(), auth.Principal{Role: auth.RoleRun, Namespace: "t-tenant"})
	o := &OTLP{Log: xlog.New(xlog.NopCore{})}

	// check walks every attribute list of a batch: the resource names the
	// token's namespace exactly once, nothing else names one, the rest stays.
	check := func(t *testing.T, res *resourcepb.Resource, lists ...[]*commonpb.KeyValue) {
		t.Helper()
		var names []string
		for _, kv := range res.GetAttributes() {
			if namespaceKey(kv.GetKey()) {
				names = append(names, kv.GetKey()+"="+kv.GetValue().GetStringValue())
			}
		}
		if len(names) != 1 || names[0] != "graphene.namespace=t-tenant" {
			t.Fatalf("resource names %v, want only graphene.namespace=t-tenant", names)
		}
		for i, list := range lists {
			kept := false
			for _, kv := range list {
				if namespaceKey(kv.GetKey()) && kv.GetValue().GetStringValue() != "t-tenant" {
					t.Fatalf("list %d still names %s=%s", i, kv.GetKey(), kv.GetValue().GetStringValue())
				}
				kept = kept || kv.GetKey() == "keep"
			}
			if !kept {
				t.Fatalf("list %d lost an attribute that is not a namespace", i)
			}
		}
	}

	t.Run("logs", func(t *testing.T) {
		t.Parallel()
		rec := &logspb.LogRecord{Attributes: foreign()}
		rl := &logspb.ResourceLogs{Resource: resource(), ScopeLogs: []*logspb.ScopeLogs{{Scope: scope(), LogRecords: []*logspb.LogRecord{rec}}}}
		if _, err := o.OTLPLogs().Export(ctx, &collogspb.ExportLogsServiceRequest{ResourceLogs: []*logspb.ResourceLogs{rl}}); err != nil {
			t.Fatal(err)
		}
		check(t, rl.GetResource(), rl.GetScopeLogs()[0].GetScope().GetAttributes(), rec.GetAttributes())
	})
	t.Run("server's own logs", func(t *testing.T) {
		t.Parallel()
		rec := &logspb.LogRecord{Attributes: foreign()}
		rl := &logspb.ResourceLogs{Resource: resource(), ScopeLogs: []*logspb.ScopeLogs{{Scope: scope(), LogRecords: []*logspb.LogRecord{rec}}}}
		o.ForwardLogs(context.Background(), "t-tenant", &collogspb.ExportLogsServiceRequest{ResourceLogs: []*logspb.ResourceLogs{rl}})
		check(t, rl.GetResource(), rl.GetScopeLogs()[0].GetScope().GetAttributes(), rec.GetAttributes())
	})
	t.Run("metrics", func(t *testing.T) {
		t.Parallel()
		gauge := &metricspb.NumberDataPoint{Attributes: foreign()}
		sum := &metricspb.NumberDataPoint{Attributes: foreign()}
		hist := &metricspb.HistogramDataPoint{Attributes: foreign()}
		exp := &metricspb.ExponentialHistogramDataPoint{Attributes: foreign()}
		summary := &metricspb.SummaryDataPoint{Attributes: foreign()}
		rm := &metricspb.ResourceMetrics{Resource: resource(), ScopeMetrics: []*metricspb.ScopeMetrics{{Scope: scope(), Metrics: []*metricspb.Metric{
			{Name: "g", Data: &metricspb.Metric_Gauge{Gauge: &metricspb.Gauge{DataPoints: []*metricspb.NumberDataPoint{gauge}}}},
			{Name: "s", Data: &metricspb.Metric_Sum{Sum: &metricspb.Sum{DataPoints: []*metricspb.NumberDataPoint{sum}}}},
			{Name: "h", Data: &metricspb.Metric_Histogram{Histogram: &metricspb.Histogram{DataPoints: []*metricspb.HistogramDataPoint{hist}}}},
			{Name: "e", Data: &metricspb.Metric_ExponentialHistogram{ExponentialHistogram: &metricspb.ExponentialHistogram{DataPoints: []*metricspb.ExponentialHistogramDataPoint{exp}}}},
			{Name: "q", Data: &metricspb.Metric_Summary{Summary: &metricspb.Summary{DataPoints: []*metricspb.SummaryDataPoint{summary}}}},
		}}}}
		if _, err := o.OTLPMetrics().Export(ctx, &colmetricspb.ExportMetricsServiceRequest{ResourceMetrics: []*metricspb.ResourceMetrics{rm}}); err != nil {
			t.Fatal(err)
		}
		check(t, rm.GetResource(), rm.GetScopeMetrics()[0].GetScope().GetAttributes(),
			gauge.GetAttributes(), sum.GetAttributes(), hist.GetAttributes(), exp.GetAttributes(), summary.GetAttributes())
	})
	t.Run("traces", func(t *testing.T) {
		t.Parallel()
		span := &tracepb.Span{Name: "s", Attributes: foreign()}
		rs := &tracepb.ResourceSpans{Resource: resource(), ScopeSpans: []*tracepb.ScopeSpans{{Scope: scope(), Spans: []*tracepb.Span{span}}}}
		if _, err := o.Export(ctx, &coltracepb.ExportTraceServiceRequest{ResourceSpans: []*tracepb.ResourceSpans{rs}}); err != nil {
			t.Fatal(err)
		}
		check(t, rs.GetResource(), rs.GetScopeSpans()[0].GetScope().GetAttributes(), span.GetAttributes())
	})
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
