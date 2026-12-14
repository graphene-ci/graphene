package worker

import (
	"context"
	"fmt"
	"os"
	"strconv"
	"strings"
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

	"github.com/graphene-ci/graphene/internal/standflow"
	"github.com/graphene-ci/pipeline/pkg/wire"
	"github.com/graphene-ci/temporal-entity/pkg/entclient"
	"github.com/graphene-ci/temporal-entity/pkg/entity"
)

// A record is bricked by new code on an old history, as the stand on
// production was: the worker that wrote the history ran one workflow,
// the worker that follows — a server after an upgrade — runs another
// under the same name. The first command of the new code is of another
// kind than the history's first, so the first replay fails, and every
// retry after it fails the same way. (The SDK matches commands by kind:
// two activities of different names replay, a timer where the history
// has an activity does not.)
const brickyName = "bricky"

// brickyWritten is the workflow as the code that wrote the history ran
// it: three steps, then an hour of waiting.
func brickyWritten(ctx workflow.Context) error {
	actx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: 2 * time.Second})
	for range 3 {
		if err := workflow.ExecuteActivity(actx, "bricky.step").Get(ctx, nil); err != nil {
			return err
		}
	}
	return workflow.Sleep(ctx, time.Hour)
}

// brickyReplayed is the same workflow as the code that follows runs it.
func brickyReplayed(ctx workflow.Context) error {
	return workflow.Sleep(ctx, time.Hour)
}

func registerWritten(w worker.Worker) {
	w.RegisterWorkflowWithOptions(brickyWritten, workflow.RegisterOptions{Name: brickyName})
	w.RegisterActivityWithOptions(func(context.Context) error { return nil }, activity.RegisterOptions{Name: "bricky.step"})
}

func registerReplayed(w worker.Worker) {
	w.RegisterWorkflowWithOptions(brickyReplayed, workflow.RegisterOptions{Name: brickyName})
}

// brickedRecord makes a record no worker can serve: a workflow whose
// history the code that follows cannot replay, on its own queue. It
// returns once the history has failed to replay, with only the worker
// that cannot replay it left.
//
// The writer runs the workflow into its hour of waiting, so that it has
// no task left to take, and is stopped; a worker told to stop still
// finishes the polls it has out, so the first signals may be served by
// it. Every signal after that is a task for the worker that follows,
// which replays the history and fails.
func brickedRecord(t *testing.T, ctx context.Context, cl client.Client, workflowId, queue string) {
	t.Helper()
	// Sticky routing is off, or Temporal would keep handing the tasks to
	// the worker that wrote the history.
	options := worker.Options{StickyScheduleToStartTimeout: 0}
	writer := worker.New(cl, queue, options)
	registerWritten(writer)
	require.NoError(t, writer.Start())
	if _, err := cl.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: workflowId, TaskQueue: queue}, brickyName); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(30 * time.Second)
	for historyLength(ctx, cl, workflowId) < 20 {
		if !time.Now().Before(deadline) {
			t.Fatalf("the workflow never reached its wait: %v", tail(ctx, cl, workflowId))
		}
		time.Sleep(100 * time.Millisecond)
	}
	writer.Stop()
	reader := worker.New(cl, queue, options)
	registerReplayed(reader)
	require.NoError(t, reader.Start())
	t.Cleanup(reader.Stop)
	for range 15 {
		if cannotRun(ctx, cl, workflowId) {
			return
		}
		if err := cl.SignalWorkflow(ctx, workflowId, "", "wake", nil); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Second)
	}
	t.Fatalf("the history never failed to replay, the record is not bricked: %v", tail(ctx, cl, workflowId))
}

// historyLength is how many events the workflow's history holds.
func historyLength(ctx context.Context, cl client.Client, workflowId string) int64 {
	d, err := cl.DescribeWorkflowExecution(ctx, workflowId, "")
	if err != nil {
		return 0
	}
	return d.GetWorkflowExecutionInfo().GetHistoryLength()
}

// Against a real dev server, opt-in (GRAPHENE_TEMPORAL_IT=1, TEMPORAL_CLI):
// a record whose history cannot be replayed fails every workflow task on
// a queue that is served like any other — the server's own. Its delete
// is carried out anyway: the record is buried at once, with the reason on
// it, instead of holding the delete forever. That is how a stand on
// production sat for three months with 521 artifact records behind it.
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
	brickedRecord(t, ctx, cl, "stand/brick", wire.ServerQueue)

	// The grace is an hour: the burial does not wait for it.
	const grace = time.Hour
	w := &Worker{deps: Deps{Client: cl, Log: xlog.New(xlog.NopCore{})}, burialGrace: grace}
	began := time.Now()
	require.NoError(t, w.DeleteOne(ctx, "stand/brick"))
	took := time.Since(began)
	t.Logf("MEASURE a bricked record was buried %s after its delete, the grace being %s", took.Round(time.Millisecond), grace)
	require.Less(t, took, 10*time.Second)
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
	require.Equal(t, "buried: its history does not replay under the current code", reason)
}

// The delete through the door asks a stand first whether it is leased,
// and that is a query against the stand. A stand that cannot answer —
// its workflow tasks fail one after another — cannot hold a lease
// either: a lease is a command, and none runs on it. On production the
// stand's delete was refused right here, before any signal was sent.
func TestAStandThatCannotAnswerHoldsNoLease(t *testing.T) {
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
	brickedRecord(t, ctx, cl, "stand/brick", "brick")

	// What the door sees when it asks the stand: no answer — refused
	// while its task is in a failed state, or hanging while a retry is
	// under way.
	stands := entclient.Bind(standflow.New(0), cl, "brick")
	qctx, cancelQuery := context.WithTimeout(ctx, standQueryTimeout)
	defer cancelQuery()
	_, err = stands.Describe(qctx, entity.ResourceID("brick"))
	require.Error(t, err, "the premise: the stand cannot be queried")

	w := &Worker{deps: Deps{Client: cl, Log: xlog.New(xlog.NopCore{})}, standDef: standflow.New(0)}
	stand, leased, err := w.LeasedStandOf(ctx, "stand/brick")
	require.NoError(t, err)
	require.Equal(t, "brick", stand)
	require.False(t, leased)
}

// tail is the last events of the workflow, for a failure message.
func tail(ctx context.Context, cl client.Client, workflowId string) []string {
	it := cl.GetWorkflowHistory(ctx, workflowId, "", false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	var out []string
	for it.HasNext() {
		ev, err := it.Next()
		if err != nil {
			break
		}
		line := fmt.Sprintf("%d %s %s", ev.GetEventId(), strings.TrimPrefix(ev.GetEventType().String(), "EVENT_TYPE_"), ev.GetEventTime().AsTime().Format("15:04:05.000"))
		if a := ev.GetWorkflowTaskStartedEventAttributes(); a != nil {
			line += " by " + a.GetIdentity()
		}
		out = append(out, line)
		if len(out) > 10 {
			out = out[1:]
		}
	}
	return out
}
