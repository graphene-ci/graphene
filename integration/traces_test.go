package integration

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	collogspb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	coltracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	"google.golang.org/protobuf/proto"
)

// traceCapture stands where the traces backend stands: the server's door
// forwards OTLP/HTTP to it, and it keeps every span's name and trace.
type traceCapture struct {
	*httptest.Server
	mu    sync.Mutex
	trace map[string][][]byte // span name -> the traces its spans are in
	roles map[string]string   // agent -> graphene.label.role on its executor's spans
}

func newTraceCapture(t *testing.T) *traceCapture {
	t.Helper()
	c := &traceCapture{trace: map[string][][]byte{}, roles: map[string]string{}}
	c.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		var req coltracepb.ExportTraceServiceRequest
		if proto.Unmarshal(raw, &req) == nil {
			c.mu.Lock()
			for _, rs := range req.GetResourceSpans() {
				for _, ss := range rs.GetScopeSpans() {
					for _, s := range ss.GetSpans() {
						c.trace[s.GetName()] = append(c.trace[s.GetName()], s.GetTraceId())
						if agent, role := attr(s.GetAttributes(), "graphene.agent"), attr(s.GetAttributes(), "graphene.label.role"); agent != "" && role != "" {
							c.roles[agent] = role
						}
					}
				}
			}
			c.mu.Unlock()
		}
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(c.Close)
	return c
}

// awaitTrace waits until the workflow's start and its run lie in one
// trace: the server started the run, the run worker continued it.
func (c *traceCapture) awaitTrace(t *testing.T, workflow string) {
	t.Helper()
	started, ran := "StartWorkflow:"+workflow, "RunWorkflow:"+workflow
	deadline := time.Now().Add(time.Minute)
	for {
		c.mu.Lock()
		roots, runs := c.trace[started], c.trace[ran]
		c.mu.Unlock()
		for _, run := range runs {
			for _, root := range roots {
				if bytes.Equal(run, root) {
					return
				}
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s and %s never shared a trace: %d start spans, %d run spans", started, ran, len(roots), len(runs))
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// role is the graphene.label.role the agent's executor put on its spans.
func (c *traceCapture) role(agent string) string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.roles[agent]
}

// logCapture stands where the logs backend stands and keeps the
// graphene.label.role each agent's own log came with.
type logCapture struct {
	*httptest.Server
	mu    sync.Mutex
	roles map[string]string
}

func newLogCapture(t *testing.T) *logCapture {
	t.Helper()
	c := &logCapture{roles: map[string]string{}}
	c.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		var req collogspb.ExportLogsServiceRequest
		if proto.Unmarshal(raw, &req) == nil {
			c.mu.Lock()
			for _, rl := range req.GetResourceLogs() {
				attrs := rl.GetResource().GetAttributes()
				if role := attr(attrs, "graphene.label.role"); role != "" && attr(attrs, "graphene.role") == "agent" {
					c.roles[attr(attrs, "graphene.agent")] = role
				}
			}
			c.mu.Unlock()
		}
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(c.Close)
	return c
}

func (c *logCapture) role(agent string) string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.roles[agent]
}

func attr(attrs []*commonpb.KeyValue, key string) string {
	for _, kv := range attrs {
		if kv.GetKey() == key {
			return kv.GetValue().GetStringValue()
		}
	}
	return ""
}
