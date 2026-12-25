package services

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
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

	"github.com/graphene-ci/pipeline/pkg/wire"

	"github.com/graphene-ci/graphene/internal/auth"
	"github.com/graphene-ci/graphene/internal/live"
)

// OTLP is the telemetry half of the door: workers and agents export
// traces, logs, and metrics with the STANDARD OTLP gRPC protocol to
// the same address they already dial, authenticated by the same token.
// The server stamps the caller's namespace onto every resource (a
// client cannot lie about it) and forwards each signal to its backend
// over OTLP/HTTP — the backends speak OTLP themselves, so the server
// IS the collector. A signal without a backend is accepted and
// dropped: telemetry must never fail a run.
type OTLP struct {
	coltracepb.UnimplementedTraceServiceServer
	collogspb.UnimplementedLogsServiceServer
	colmetricspb.UnimplementedMetricsServiceServer

	// Hub fans every accepted signal out to live follow streams; the
	// forward to storage and the live fan-out are independent halves —
	// a dead backend does not kill live tails, a slow tail does not
	// block the forward.
	Hub *live.Hub

	// Per-signal OTLP/HTTP ingest URLs (e.g. the Victoria stack:
	// http://victoriatraces:10428/insert/opentelemetry/v1/traces).
	// Empty drops that signal.
	Traces  string
	Logs    string
	Metrics string
	Log     *xlog.Logger

	client  *http.Client
	queue   chan shipment
	queued  atomic.Int64 // bytes waiting in queue
	dropped atomic.Int64

	mu        sync.Mutex
	warned    map[string]bool
	droppedAt time.Time
}

// The forward to storage runs BEHIND the door, not inside the caller's
// RPC: an export is answered once its payload is queued, and senders
// drain the queue. A backend that slows down then costs queued
// payloads — counted and said — instead of holding every exporter's
// call until its deadline, which is what turned one slow backend into
// "DeadlineExceeded" on every agent at once.
const (
	// forwardQueue bounds payloads waiting for a sender.
	forwardQueue = 4096
	// forwardBudget bounds the bytes they hold: the count alone would let
	// payloads at the door's message limit (4 MiB) pile up to 16 GiB.
	forwardBudget = 256 << 20
	// forwardSenders posts to the backends in parallel.
	forwardSenders = 16
	// forwardTimeout bounds one post.
	forwardTimeout = 10 * time.Second
)

// shipment is one payload on its way to a backend.
type shipment struct {
	signal, url string
	raw         []byte
}

// Start opens the queue and its senders; they live until ctx ends.
// Without Start the forward is synchronous — the shape tests use.
func (o *OTLP) Start(ctx context.Context) {
	o.queue = make(chan shipment, forwardQueue)
	for range forwardSenders {
		go func() {
			for {
				select {
				case <-ctx.Done():
					return
				case sh := <-o.queue:
					o.queued.Add(-int64(len(sh.raw)))
					o.post(ctx, sh)
				}
			}
		}()
	}
}

// Dropped is the number of payloads shed because the queue was full.
func (o *OTLP) Dropped() int64 { return o.dropped.Load() }

// forward hands one OTLP protobuf payload to its backend.
func (o *OTLP) forward(ctx context.Context, signal, url string, msg proto.Message) {
	if url == "" {
		o.warnOnce(signal)
		return
	}
	raw, err := proto.Marshal(msg)
	if err != nil {
		o.Log.Error("telemetry marshal", xlog.String("signal", signal), xlog.Err(err))
		return
	}
	sh := shipment{signal: signal, url: url, raw: raw}
	if o.queue == nil {
		o.post(ctx, sh)
		return
	}
	size := int64(len(raw))
	if o.queued.Add(size) > forwardBudget {
		o.queued.Add(-size)
		o.dropped.Add(1)
		o.warnDropped()
		return
	}
	select {
	case o.queue <- sh:
	default:
		o.queued.Add(-size)
		o.dropped.Add(1)
		o.warnDropped()
	}
}

// post sends one payload; the caller's cancellation does not cut it.
func (o *OTLP) post(ctx context.Context, sh shipment) {
	sendCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), forwardTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(sendCtx, http.MethodPost, sh.url, bytes.NewReader(sh.raw))
	if err != nil {
		o.Log.Error("telemetry request", xlog.String("signal", sh.signal), xlog.Err(err))
		return
	}
	req.Header.Set("Content-Type", "application/x-protobuf")
	resp, err := o.httpClient().Do(req)
	if err != nil {
		o.Log.Warn("telemetry backend unreachable", xlog.String("signal", sh.signal), xlog.Err(err))
		return
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode >= 300 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		o.Log.Warn("telemetry backend refused",
			xlog.String("signal", sh.signal),
			xlog.String("status", resp.Status),
			xlog.String("body", string(body)))
		return
	}
	_, _ = io.Copy(io.Discard, resp.Body)
}

// warnDropped says the queue sheds payloads, at most once a minute.
func (o *OTLP) warnDropped() {
	o.mu.Lock()
	now := time.Now()
	say := now.Sub(o.droppedAt) >= time.Minute
	if say {
		o.droppedAt = now
	}
	o.mu.Unlock()
	if say {
		o.Log.Warn("telemetry backends fall behind — payloads dropped",
			xlog.Int64("dropped_total", o.dropped.Load()))
	}
}

func (o *OTLP) httpClient() *http.Client {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.client == nil {
		// Every sender keeps its connection: the default keeps two idle
		// per host, and the rest dial anew on every post.
		transport := http.DefaultTransport.(*http.Transport).Clone()
		transport.MaxIdleConnsPerHost = forwardSenders
		o.client = &http.Client{Timeout: 15 * time.Second, Transport: transport}
	}
	return o.client
}

func (o *OTLP) warnOnce(signal string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.warned == nil {
		o.warned = map[string]bool{}
	}
	if !o.warned[signal] {
		o.warned[signal] = true
		o.Log.Warn("no backend configured — signal is accepted and dropped", xlog.String("signal", signal))
	}
}

// ForwardLogs is the in-process door for the server's own tailers
// (managed run containers): same namespace stamping, same backend —
// no gRPC round-trip and no token, the caller IS the server.
func (o *OTLP) ForwardLogs(ctx context.Context, namespace string, req *collogspb.ExportLogsServiceRequest) {
	for _, rl := range req.GetResourceLogs() {
		stampLogs(rl, namespace)
	}
	o.forward(ctx, "logs", o.Logs, req)
	o.publish(live.RouteLogs(namespace, req))
}

// publish hands envelopes to the live hub, if one is wired.
func (o *OTLP) publish(envs []live.Envelope) {
	if o.Hub == nil {
		return
	}
	for _, env := range envs {
		o.Hub.Publish(env)
	}
}

// Export forwards traces.
func (o *OTLP) Export(ctx context.Context, req *coltracepb.ExportTraceServiceRequest) (*coltracepb.ExportTraceServiceResponse, error) {
	namespace, err := scope(ctx, auth.RoleRun, auth.RoleAgent, auth.RoleAdmin)
	if err != nil {
		return nil, err
	}
	budget := spanCopyBudget
	for _, rs := range req.GetResourceSpans() {
		stampSpans(rs, namespace, &budget)
	}
	o.forward(ctx, "traces", o.Traces, req)
	o.publish(live.RouteSpans(namespace, req))
	return &coltracepb.ExportTraceServiceResponse{}, nil
}

// otlpLogs carries the logs half (the Export method name collides
// across the three generated services).
type otlpLogs struct{ *OTLP }

// OTLPLogs exposes the logs service.
func (o *OTLP) OTLPLogs() collogspb.LogsServiceServer { return otlpLogs{o} }

func (o otlpLogs) Export(ctx context.Context, req *collogspb.ExportLogsServiceRequest) (*collogspb.ExportLogsServiceResponse, error) {
	namespace, err := scope(ctx, auth.RoleRun, auth.RoleAgent, auth.RoleAdmin)
	if err != nil {
		return nil, err
	}
	for _, rl := range req.GetResourceLogs() {
		stampLogs(rl, namespace)
	}
	o.forward(ctx, "logs", o.Logs, req)
	o.publish(live.RouteLogs(namespace, req))
	return &collogspb.ExportLogsServiceResponse{}, nil
}

type otlpMetrics struct{ *OTLP }

// OTLPMetrics exposes the metrics service.
func (o *OTLP) OTLPMetrics() colmetricspb.MetricsServiceServer { return otlpMetrics{o} }

func (o otlpMetrics) Export(ctx context.Context, req *colmetricspb.ExportMetricsServiceRequest) (*colmetricspb.ExportMetricsServiceResponse, error) {
	namespace, err := scope(ctx, auth.RoleRun, auth.RoleAgent, auth.RoleAdmin)
	if err != nil {
		return nil, err
	}
	for _, rm := range req.GetResourceMetrics() {
		stampMetrics(rm, namespace)
	}
	o.forward(ctx, "metrics", o.Metrics, req)
	o.publish(live.RouteMetrics(namespace, req))
	return &colmetricspb.ExportMetricsServiceResponse{}, nil
}

// Close is kept for the composition root's symmetry.
func (o *OTLP) Close() {}

// The namespace of a signal is the caller's token's, never the
// payload's. A backend stores the resource, scope and record attributes
// of a signal as one flat set of fields or labels, so a namespace named
// anywhere in a payload — on a log record, a data point, a span, in the
// spelling a normalizing store gives it — would put the signal into
// another tenant's view. Every such attribute is dropped and the door's
// one is set on the resource.

// namespaceKey says whether an attribute names the namespace in any
// spelling a store may keep it under: a store that normalizes names
// turns every character outside [a-zA-Z0-9_] into '_'.
func namespaceKey(key string) bool {
	return strings.Map(func(r rune) rune {
		if r == '_' || (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') {
			return r
		}
		return '_'
	}, key) == "graphene_namespace"
}

// dropNamespace removes every attribute that names a namespace.
func dropNamespace(attrs []*commonpb.KeyValue) []*commonpb.KeyValue {
	return slices.DeleteFunc(attrs, func(kv *commonpb.KeyValue) bool { return namespaceKey(kv.GetKey()) })
}

// stampNamespace sets the door's namespace on a resource, the only one it
// carries.
func stampNamespace(res *resourcepb.Resource, namespace string) *resourcepb.Resource {
	if res == nil {
		// A batch without a resource is the caller's all the same.
		res = &resourcepb.Resource{}
	}
	res.Attributes = append(dropNamespace(res.Attributes), &commonpb.KeyValue{
		Key:   "graphene.namespace",
		Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: namespace}},
	})
	return res
}

// stampLogs gives a log batch the door's namespace and no other.
func stampLogs(rl *logspb.ResourceLogs, namespace string) {
	rl.Resource = stampNamespace(rl.GetResource(), namespace)
	for _, sl := range rl.GetScopeLogs() {
		if sl.GetScope() != nil {
			sl.Scope.Attributes = dropNamespace(sl.Scope.Attributes)
		}
		for _, rec := range sl.GetLogRecords() {
			rec.Attributes = dropNamespace(rec.Attributes)
		}
	}
}

// stampMetrics gives a metric batch the door's namespace and no other,
// on every kind of data point.
func stampMetrics(rm *metricspb.ResourceMetrics, namespace string) {
	rm.Resource = stampNamespace(rm.GetResource(), namespace)
	for _, sm := range rm.GetScopeMetrics() {
		if sm.GetScope() != nil {
			sm.Scope.Attributes = dropNamespace(sm.Scope.Attributes)
		}
		for _, m := range sm.GetMetrics() {
			switch data := m.GetData().(type) {
			case *metricspb.Metric_Gauge:
				for _, p := range data.Gauge.GetDataPoints() {
					p.Attributes = dropNamespace(p.Attributes)
				}
			case *metricspb.Metric_Sum:
				for _, p := range data.Sum.GetDataPoints() {
					p.Attributes = dropNamespace(p.Attributes)
				}
			case *metricspb.Metric_Histogram:
				for _, p := range data.Histogram.GetDataPoints() {
					p.Attributes = dropNamespace(p.Attributes)
				}
			case *metricspb.Metric_ExponentialHistogram:
				for _, p := range data.ExponentialHistogram.GetDataPoints() {
					p.Attributes = dropNamespace(p.Attributes)
				}
			case *metricspb.Metric_Summary:
				for _, p := range data.Summary.GetDataPoints() {
					p.Attributes = dropNamespace(p.Attributes)
				}
			}
		}
	}
}

// spanCorrelation are the resource attributes every span of the
// resource also carries, next to the machine's labels.
var spanCorrelation = []string{"graphene.namespace", "graphene.run", "graphene.agent", "graphene.role"}

const (
	// spanCopyBudget bounds the bytes one export grows by when correlation
	// is copied onto its spans: a few hundred bytes a span is thousands of
	// spans' worth, while one large attribute over many small spans would
	// turn a request at the door's message limit into gigabytes.
	spanCopyBudget = 16 << 20
	// maxSpanLabels bounds how many labels of a machine its spans carry.
	maxSpanLabels = 32
)

// spanCorrelationOf is what the resource gives each of its spans: the
// correlation and the machine's labels, or nothing when that copy does not
// fit what is left of the budget — the batch then keeps them on the
// resource alone.
func spanCorrelationOf(rs *tracepb.ResourceSpans, budget *int) []*commonpb.KeyValue {
	var carried []*commonpb.KeyValue
	labels, size := 0, 0
	for _, kv := range rs.GetResource().GetAttributes() {
		if strings.HasPrefix(kv.GetKey(), wire.TelemetryLabelPrefix) {
			if labels++; labels > maxSpanLabels {
				continue
			}
		} else if !slices.Contains(spanCorrelation, kv.GetKey()) {
			continue
		}
		carried = append(carried, kv)
		size += proto.Size(kv)
	}
	spans := 0
	for _, ss := range rs.GetScopeSpans() {
		spans += len(ss.GetSpans())
	}
	// More than one of each is a resource that repeats a key.
	if spans == 0 || len(carried) > len(spanCorrelation)+maxSpanLabels || size > *budget/spans {
		return nil
	}
	*budget -= size * spans
	return carried
}

// stampSpans gives a trace batch the door's namespace and no other, and
// copies the correlation from the resource onto each span that does not
// say it itself. A record's trace is found by span tags, and a backend
// need not match resource attributes by them — VictoriaTraces does not
// under their plain name — so a workload's spans, whose correlation the
// machine's intake puts on the resource only, were stored and never
// found.
func stampSpans(rs *tracepb.ResourceSpans, namespace string, budget *int) {
	rs.Resource = stampNamespace(rs.GetResource(), namespace)
	carried := spanCorrelationOf(rs, budget)
	for _, ss := range rs.GetScopeSpans() {
		if ss.GetScope() != nil {
			ss.Scope.Attributes = dropNamespace(ss.Scope.Attributes)
		}
		for _, span := range ss.GetSpans() {
			span.Attributes = dropNamespace(span.Attributes)
			for _, kv := range carried {
				if !slices.ContainsFunc(span.GetAttributes(), func(own *commonpb.KeyValue) bool { return own.GetKey() == kv.GetKey() }) {
					span.Attributes = append(span.Attributes, kv)
				}
			}
		}
	}
}
