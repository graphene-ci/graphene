// Package temporalclient is the one place the server dials Temporal.
package temporalclient

import (
	"context"
	"fmt"

	"go.temporal.io/sdk/client"
	temporalotel "go.temporal.io/sdk/contrib/opentelemetry"
	"go.temporal.io/sdk/interceptor"
	"go.temporal.io/sdk/log"

	"github.com/graphene-ci/pipeline/pkg/obs"
)

// Dial connects to Temporal on behalf of one namespace. The client carries
// the trace into the workflows it STARTS: a record started from a server
// activity continues that activity's trace, while the describe polls and
// the signals open no span and a parent is never set twice.
//
// Dial only once the server's own telemetry is wired: the tracing
// interceptor binds to the tracer provider present when it is created.
// Every client of the server comes from here — a second dial site is one
// that starts workflows without a trace.
func Dial(hostPort, namespace string, logger log.Logger) (client.Client, error) {
	tracing, err := temporalotel.NewTracingInterceptor(temporalotel.TracerOptions{})
	if err != nil {
		return nil, fmt.Errorf("tracing interceptor: %w", err)
	}
	c, err := client.Dial(client.Options{
		HostPort:     hostPort,
		Namespace:    namespace,
		Logger:       logger,
		Interceptors: []interceptor.ClientInterceptor{obs.TraceStarts(tracing)},
	})
	if err != nil {
		return nil, fmt.Errorf("temporal: %w", err)
	}
	return c, nil
}

// Detached returns a context on which a workflow starts on a trace of its
// own, and a function to release it. The context lives and dies with ctx:
// its deadline is kept and its cancellation reaches it.
//
// An activity's context carries the activity's span twice — as
// OpenTelemetry's current span and in a value the Temporal tracing
// interceptor keeps beside it — so a start made on that context, or on a
// copy holding an empty OpenTelemetry span, continues the activity's
// trace. Only a context carrying neither begins a new one. Everything
// else ctx held is left behind with it: what starts a run on its own
// trace needs nothing of the activity but its lifetime.
func Detached(ctx context.Context) (context.Context, context.CancelFunc) {
	rooted, cancel := context.WithCancel(context.Background())
	if deadline, ok := ctx.Deadline(); ok {
		cancel()
		rooted, cancel = context.WithDeadline(context.Background(), deadline)
	}
	stop := context.AfterFunc(ctx, cancel)
	return rooted, func() {
		stop()
		cancel()
	}
}
