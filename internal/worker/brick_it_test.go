package worker

import (
	"context"
	"fmt"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/gopherex/xlog"
	"github.com/stretchr/testify/require"
	"go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"

	"github.com/graphene-ci/pipeline/pkg/wire"
)

// bricky is a workflow no history of which replays. At every step it
// runs one of two activities by the wall clock's last digit — the way a
// stand that walks its holdings in map order issues one activity where
// the history has another. The type of the next activity is what no
// replay reproduces.
func bricky(ctx workflow.Context) error {
	actx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{ScheduleToCloseTimeout: time.Minute})
	for {
		name := "bricky.heads"
		if time.Now().UnixNano()%2 == 0 {
			name = "bricky.tails"
		}
		if err := workflow.ExecuteActivity(actx, name).Get(ctx, nil); err != nil {
			return err
		}
	}
}

func brickyActivities(w worker.Worker) {
	w.RegisterActivityWithOptions(func(context.Context) error { return nil }, activity.RegisterOptions{Name: "bricky.heads"})
	w.RegisterActivityWithOptions(func(context.Context) error { return nil }, activity.RegisterOptions{Name: "bricky.tails"})
}

// Against a real dev server, opt-in (GRAPHENE_TEMPORAL_IT=1, TEMPORAL_CLI):
// a record whose history cannot be replayed fails every workflow task on
// a queue that is served like any other — the server's own. Its delete
// is carried out anyway: the record is buried a grace later, with the
// reason on it, instead of holding the delete forever. That is how a
// stand on production sat for three months with 521 artifact records
// behind it.
func TestABrickedRecordIsBuriedOnARealServer(t *testing.T) {
	if ok, err := strconv.ParseBool(os.Getenv("GRAPHENE_TEMPORAL_IT")); err != nil || !ok {
		t.Skip("set GRAPHENE_TEMPORAL_IT=1 and TEMPORAL_CLI to run against a dev server")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	srv, err := testsuite.StartDevServer(ctx, testsuite.DevServerOptions{
		ExistingPath:  os.Getenv("TEMPORAL_CLI"),
		ClientOptions: &client.Options{},
		LogLevel:      "error",
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = srv.Stop() }()
	cl := srv.Client()

	// The writer of the history, then another worker: a worker that has
	// never seen the workflow replays it from the start, as a server's
	// does after a restart.
	first := worker.New(cl, wire.ServerQueue, worker.Options{})
	first.RegisterWorkflow(bricky)
	brickyActivities(first)
	require.NoError(t, first.Start())
	if _, err := cl.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "stand/brick", TaskQueue: wire.ServerQueue}, bricky); err != nil {
		t.Fatal(err)
	}
	time.Sleep(2 * time.Second)
	first.Stop()
	second := worker.New(cl, wire.ServerQueue, worker.Options{})
	second.RegisterWorkflow(bricky)
	brickyActivities(second)
	require.NoError(t, second.Start())
	defer second.Stop()

	// The premise, on a real server: the second worker cannot replay the
	// history, and the workflow task fails.
	deadline := time.Now().Add(30 * time.Second)
	for !hasEvent(ctx, cl, "stand/brick", enums.EVENT_TYPE_WORKFLOW_TASK_FAILED) {
		if !time.Now().Before(deadline) {
			t.Logf("DEBUG the workflow task never failed; events: %s", eventTypes(ctx, cl, "stand/brick"))
			t.FailNow()
		}
		time.Sleep(200 * time.Millisecond)
	}

	const grace = 3 * time.Second
	w := &Worker{deps: Deps{Client: cl, Log: xlog.New(xlog.NopCore{})}, burialGrace: grace}
	began := time.Now()
	require.NoError(t, w.DeleteOne(ctx, "stand/brick"))
	t.Logf("MEASURE a bricked record was buried %s after its delete, the grace being %s", time.Since(began).Round(time.Second), grace)
	d, err := cl.DescribeWorkflowExecution(ctx, "stand/brick", "")
	require.NoError(t, err)
	require.Equal(t, enums.WORKFLOW_EXECUTION_STATUS_TERMINATED, d.GetWorkflowExecutionInfo().GetStatus())
	it := cl.GetWorkflowHistory(ctx, "stand/brick", "", false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	var reason string
	for it.HasNext() {
		ev, err := it.Next()
		require.NoError(t, err)
		if ev.GetEventType() == enums.EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED {
			reason = ev.GetWorkflowExecutionTerminatedEventAttributes().GetReason()
		}
	}
	require.Equal(t, "buried: its workflow task kept failing after the delete", reason)
}

// hasEvent reports whether the workflow's history holds an event of the
// kind.
func hasEvent(ctx context.Context, cl client.Client, workflowId string, kind enums.EventType) bool {
	it := cl.GetWorkflowHistory(ctx, workflowId, "", false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	for it.HasNext() {
		ev, err := it.Next()
		if err != nil {
			return false
		}
		if ev.GetEventType() == kind {
			return true
		}
	}
	return false
}

// eventTypes is the workflow's history as a count per event kind, for a
// failure message.
func eventTypes(ctx context.Context, cl client.Client, workflowId string) string {
	it := cl.GetWorkflowHistory(ctx, workflowId, "", false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	counts := map[enums.EventType]int{}
	var last []string
	for it.HasNext() {
		ev, err := it.Next()
		if err != nil {
			break
		}
		counts[ev.GetEventType()]++
		last = append(last, ev.GetEventType().String())
		if len(last) > 12 {
			last = last[1:]
		}
	}
	return fmt.Sprintf("%v; last %v", counts, last)
}
