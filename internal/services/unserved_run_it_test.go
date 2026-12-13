package services

import (
	"context"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/testsuite"
	temporalworker "go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"

	"github.com/graphene-ci/graphene/internal/worker"
	"github.com/graphene-ci/pipeline/pkg/ref"
	"github.com/graphene-ci/pipeline/pkg/wire"
)

// awaitsCancel ends when the run is cancelled, the way a run that tears
// itself down does.
func awaitsCancel(ctx workflow.Context) error {
	return workflow.Await(ctx, func() bool { return false })
}

// Against a real dev server, opt-in (GRAPHENE_TEMPORAL_IT=1, TEMPORAL_CLI):
// Temporal accepts a cancel for a run nobody serves, and nothing carries
// it out — the run stays running, as one on production did for three
// months. cancelRun ends such a run on the spot; a run its worker serves
// is left to the worker.
func TestCancelOfAnUnservedRunEndsIt(t *testing.T) {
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
	w := temporalworker.New(cl, wire.RunQueue("served"), temporalworker.Options{})
	w.RegisterWorkflow(awaitsCancel)
	if err := w.Start(); err != nil {
		t.Fatal(err)
	}
	defer w.Stop()

	status := func(runId string) enums.WorkflowExecutionStatus {
		d, err := cl.DescribeWorkflowExecution(ctx, "run/"+runId, "")
		require.NoError(t, err)
		return d.GetWorkflowExecutionInfo().GetStatus()
	}
	// A run's queue is named after it, as in production.
	if _, err := cl.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "run/unserved", TaskQueue: wire.RunQueue("unserved")}, awaitsCancel); err != nil {
		t.Fatal(err)
	}
	require.NoError(t, cl.CancelWorkflow(ctx, "run/unserved", ""))
	time.Sleep(2 * time.Second)
	require.Equal(t, enums.WORKFLOW_EXECUTION_STATUS_RUNNING, status("unserved"), "Temporal's cancel needs a workflow task, and nobody takes one")

	ended, err := worker.CancelRun(ctx, cl, "unserved")
	require.NoError(t, err)
	require.True(t, ended)
	require.Equal(t, enums.WORKFLOW_EXECUTION_STATUS_TERMINATED, status("unserved"))

	if _, err := cl.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "run/served", TaskQueue: wire.RunQueue("served")}, awaitsCancel); err != nil {
		t.Fatal(err)
	}
	ended, err = worker.CancelRun(ctx, cl, "served")
	require.NoError(t, err)
	require.False(t, ended, "a served run's worker carries the cancel out")
	deadline := time.Now().Add(10 * time.Second)
	for status("served") == enums.WORKFLOW_EXECUTION_STATUS_RUNNING && time.Now().Before(deadline) {
		time.Sleep(100 * time.Millisecond)
	}
	require.Equal(t, enums.WORKFLOW_EXECUTION_STATUS_CANCELED, status("served"))
}

// A delete of a run nobody serves ends it and takes down what it left,
// on a real server: there is no worker to tear anything down.
func TestDeleteOfAnUnservedRunEndsItAndCascades(t *testing.T) {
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
	if _, err := cl.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "run/unserved", TaskQueue: wire.RunQueue("unserved")}, awaitsCancel); err != nil {
		t.Fatal(err)
	}
	cas := &runCascade{}
	var lines []string
	require.NoError(t, deleteRun(ctx, cl, cas, "unserved", func(line string) { lines = append(lines, line) }))
	require.Equal(t, []ref.OwnerRef{ref.RunOwner("unserved")}, cas.owners)
	require.Contains(t, lines, "the run's leftovers are gone")
	d, err := cl.DescribeWorkflowExecution(ctx, "run/unserved", "")
	require.NoError(t, err)
	require.Equal(t, enums.WORKFLOW_EXECUTION_STATUS_TERMINATED, d.GetWorkflowExecutionInfo().GetStatus())
}
