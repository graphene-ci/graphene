package server

import (
	"context"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
)

func completesAtOnce(workflow.Context) error { return nil }

// Against a real dev server, opt-in (GRAPHENE_TEMPORAL_IT=1, TEMPORAL_CLI):
// Temporal accepts a cancel for a run that is over and answers success.
// That is why Resources.Delete of a run reads the run's status before it
// decides between cancelling it and tearing down what it left behind —
// a delete that trusted the cancel's answer reported a teardown that
// never ran, on production.
func TestCancelOfAClosedRunAnswersSuccess(t *testing.T) {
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
		t.Fatalf("start dev server: %v", err)
	}
	defer func() { _ = srv.Stop() }()
	cl := srv.Client()
	w := worker.New(cl, "closed-run", worker.Options{})
	w.RegisterWorkflow(completesAtOnce)
	if err := w.Start(); err != nil {
		t.Fatal(err)
	}
	defer w.Stop()

	completed, err := cl.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "run/completed", TaskQueue: "closed-run"}, completesAtOnce)
	if err != nil {
		t.Fatal(err)
	}
	require.NoError(t, completed.Get(ctx, nil))
	terminated, err := cl.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "run/terminated", TaskQueue: "closed-run"}, completesAtOnce)
	if err != nil {
		t.Fatal(err)
	}
	if err := cl.TerminateWorkflow(ctx, "run/terminated", terminated.GetRunID(), "Workflow history count exceeds limit."); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"run/completed", "run/terminated"} {
		d, err := cl.DescribeWorkflowExecution(ctx, id, "")
		require.NoError(t, err)
		require.NotEqual(t, "RUNNING", d.GetWorkflowExecutionInfo().GetStatus().String(), id)
		require.NoError(t, cl.CancelWorkflow(ctx, id, ""), "a cancel of a closed run %s is answered with success", id)
	}
}
