package integration

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	coltracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	"google.golang.org/protobuf/proto"
)

// traceCapture stands where the traces backend stands: the server's door
// forwards OTLP/HTTP to it, and it keeps every span's name and trace.
type traceCapture struct {
	*httptest.Server
	mu    sync.Mutex
	trace map[string][][]byte // span name -> the traces its spans are in
}

func newTraceCapture(t *testing.T) *traceCapture {
	t.Helper()
	c := &traceCapture{trace: map[string][][]byte{}}
	c.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		var req coltracepb.ExportTraceServiceRequest
		if proto.Unmarshal(raw, &req) == nil {
			c.mu.Lock()
			for _, rs := range req.GetResourceSpans() {
				for _, ss := range rs.GetScopeSpans() {
					for _, s := range ss.GetSpans() {
						c.trace[s.GetName()] = append(c.trace[s.GetName()], s.GetTraceId())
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
