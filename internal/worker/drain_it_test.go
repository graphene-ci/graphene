package worker

import (
	"context"
	"errors"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/gopherex/xshutdown"
	"github.com/stretchr/testify/require"
	"go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
)

// lingering is an activity that takes howLong, as a server's does that
// waits on a machine; it says so on began the moment it is in flight,
// and it ends at once when its context ends.
func lingering(howLong time.Duration, began chan<- struct{}) func(context.Context) (string, error) {
	return func(ctx context.Context) (string, error) {
		select {
		case began <- struct{}{}:
		default:
		}
		select {
		case <-time.After(howLong):
			return "done", nil
		case <-ctx.Done():
			return "", ctx.Err()
		}
	}
}

func runsIt(activity func(context.Context) (string, error)) func(workflow.Context) (string, error) {
	return func(ctx workflow.Context) (string, error) {
		actx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{ScheduleToCloseTimeout: time.Hour})
		var out string
		err := workflow.ExecuteActivity(actx, activity).Get(ctx, &out)
		return out, err
	}
}

func devServer(t *testing.T, ctx context.Context) client.Client {
	t.Helper()
	if ok, err := strconv.ParseBool(os.Getenv("GRAPHENE_TEMPORAL_IT")); err != nil || !ok {
		t.Skip("set GRAPHENE_TEMPORAL_IT=1 and TEMPORAL_CLI to run against a dev server")
	}
	srv, err := testsuite.StartDevServer(ctx, testsuite.DevServerOptions{
		ExistingPath:  os.Getenv("TEMPORAL_CLI"),
		ClientOptions: &client.Options{},
		LogLevel:      "error",
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = srv.Stop() })
	return srv.Client()
}

// workerUnderDrain runs a worker with one activity under a stop group,
// the way the server runs its workers, and starts a run of it. It
// returns once the activity is in flight, and the stop of the group is
// the caller's.
func workerUnderDrain(t *testing.T, ctx context.Context, cl client.Client, grace, howLong time.Duration) (client.WorkflowRun, *xshutdown.Manager, func(workflow.Context) (string, error), func(context.Context) (string, error)) {
	t.Helper()
	began := make(chan struct{}, 1)
	activity := lingering(howLong, began)
	// One function value for the workflow: the SDK names a function by
	// its instance, so registering one closure and starting another
	// starts a workflow type nobody serves.
	workflowFn := runsIt(activity)
	// Made the way the server makes its own, stop grace included.
	w := worker.New(cl, "drain", sdkWorkerOptions(nil))
	w.RegisterWorkflow(workflowFn)
	w.RegisterActivity(activity)
	t.Cleanup(w.Stop)
	group := xshutdown.New(context.Background(), xshutdown.WithTimeout(grace))
	group.Go(func(ctx context.Context) { _ = w.Run(interrupted(ctx)) })
	run, err := cl.ExecuteWorkflow(ctx, client.StartWorkflowOptions{TaskQueue: "drain"}, workflowFn)
	require.NoError(t, err)
	t.Cleanup(func() {
		_ = cl.TerminateWorkflow(context.Background(), run.GetID(), run.GetRunID(), "the test is over")
	})
	select {
	case <-began:
	case <-time.After(10 * time.Second):
		t.Fatal("the activity never started")
	}
	return run, group, workflowFn, activity
}

// interrupted ends when the context does: what a worker's Run waits for.
func interrupted(ctx context.Context) <-chan any {
	ch := make(chan any, 1)
	go func() {
		<-ctx.Done()
		ch <- struct{}{}
	}()
	return ch
}

// drain stops the group and returns how long the stop took and its error.
func drain(group *xshutdown.Manager, bound time.Duration) (time.Duration, error) {
	stoppedAt := time.Now()
	stopped := make(chan error, 1)
	go func() { stopped <- group.Stop() }()
	select {
	case err := <-stopped:
		return time.Since(stoppedAt), err
	case <-time.After(bound):
		return 0, errDrainNeverEnded
	}
}

var errDrainNeverEnded = errors.New("the drain never ended")

// Against a real dev server, opt-in (GRAPHENE_TEMPORAL_IT=1, TEMPORAL_CLI):
// the server's stop drains its workers: the worker is made with
// sdkWorkerOptions and run under a shutdown group whose timeout is the
// server's drainGrace (StopGrace and a second), and the group's stop
// waits, bounded, for what the worker has in flight. An activity that is running when the stop begins finishes and
// reports its result; it is not cut, to be run again after the restart.
func TestTheDrainLetsAnActivityFinish(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	cl := devServer(t, ctx)
	run, group, workflowFn, activity := workerUnderDrain(t, ctx, cl, StopGrace+time.Second, 1500*time.Millisecond)

	drained, err := drain(group, StopGrace+time.Second+10*time.Second)
	require.NoError(t, err)
	require.GreaterOrEqual(t, drained, 1200*time.Millisecond, "the drain did not wait for the activity in flight")
	require.Less(t, drained, StopGrace+time.Second, "the drain outstayed its grace")
	t.Logf("MEASURE the drain waited %s for an activity of 1.5 s, the worker's stop grace being %s", drained.Round(100*time.Millisecond), StopGrace)

	// The worker that follows the stop, as a pod follows a pod: the run
	// goes on from what the first reported, and the activity is not run
	// a second time.
	following := worker.New(cl, "drain", sdkWorkerOptions(nil))
	following.RegisterWorkflow(workflowFn)
	following.RegisterActivity(activity)
	require.NoError(t, following.Start())
	t.Cleanup(following.Stop)
	var out string
	require.NoError(t, run.Get(ctx, &out))
	require.Equal(t, "done", out, "the activity finished and reported")
	started := 0
	history := cl.GetWorkflowHistory(ctx, run.GetID(), run.GetRunID(), false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	for history.HasNext() {
		ev, err := history.Next()
		require.NoError(t, err)
		if ev.GetEventType() == enums.EVENT_TYPE_ACTIVITY_TASK_STARTED {
			started++
		}
	}
	require.Equal(t, 1, started, "the activity was started once: it was waited for, not cut and run again")
}

// The drain is bounded: an activity that cannot finish in the worker's
// stop grace is given up on — left to the cut and to a retry after the
// restart — and the stop goes on, within the drain's grace.
func TestTheDrainIsBounded(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	cl := devServer(t, ctx)
	_, group, _, _ := workerUnderDrain(t, ctx, cl, StopGrace+time.Second, time.Hour)

	drained, err := drain(group, StopGrace+time.Second+10*time.Second)
	require.NoError(t, err, "the worker gives up on its own before the drain's grace runs out")
	require.GreaterOrEqual(t, drained, StopGrace-500*time.Millisecond)
	require.Less(t, drained, StopGrace+time.Second, "the drain outstayed its grace")
	t.Logf("MEASURE a drain with an activity that cannot finish ended after %s, the worker's stop grace being %s", drained.Round(100*time.Millisecond), StopGrace)
}
