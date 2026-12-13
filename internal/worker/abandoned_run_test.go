package worker

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/gopherex/xlog"
	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/api/enums/v1"
	"go.temporal.io/api/taskqueue/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
)

// abandonedClient is Temporal as the abandoned-run sweep sees it: the
// runs that are running and the pollers of their queues.
type abandonedClient struct {
	client.Client
	runs    []string
	pollers map[string][]*taskqueue.PollerInfo
	// terminateErrs is Temporal's refusal to bury a run, by run.
	terminateErrs map[string]error
	terminated    []string
}

func (c *abandonedClient) ListWorkflow(_ context.Context, req *workflowservice.ListWorkflowExecutionsRequest) (*workflowservice.ListWorkflowExecutionsResponse, error) {
	const query = "ExecutionStatus = 'Running' AND EntityKind = 'run'"
	if req.Query != query {
		return nil, fmt.Errorf("the sweep asked %q", req.Query)
	}
	out := &workflowservice.ListWorkflowExecutionsResponse{}
	for _, run := range c.runs {
		out.Executions = append(out.Executions, &workflowpb.WorkflowExecutionInfo{
			Execution: &commonpb.WorkflowExecution{WorkflowId: run, RunId: "execution-of-" + run},
		})
	}
	return out, nil
}

func (c *abandonedClient) DescribeTaskQueue(_ context.Context, queue string, _ enums.TaskQueueType) (*workflowservice.DescribeTaskQueueResponse, error) {
	return &workflowservice.DescribeTaskQueueResponse{Pollers: c.pollers[queue]}, nil
}

func (c *abandonedClient) TerminateWorkflow(_ context.Context, workflowID, _ string, reason string, _ ...any) error {
	c.terminated = append(c.terminated, workflowID+" "+reason)
	return c.terminateErrs[workflowID]
}

// A run whose queue no worker polled for the grace is buried, with the
// reason on it; a run its worker serves never is, however long it runs.
func TestSweepBuriesARunNobodyServes(t *testing.T) {
	t.Parallel()
	c := &abandonedClient{
		runs: []string{"run/abandoned", "run/served", "run/idle"},
		pollers: map[string][]*taskqueue.PollerInfo{
			"run/served": {pollerAgo(time.Second)},
			// A worker idle in a long poll: remembered, its last access a while ago.
			"run/idle": {pollerAgo(2 * time.Minute)},
		},
	}
	w := &Worker{deps: Deps{Client: c, Log: xlog.New(xlog.NopCore{})}, runBurial: time.Hour}
	for range 3 {
		w.sweepAbandonedRuns(context.Background())
	}
	require.Empty(t, c.terminated, "a run is given the whole grace before it is buried")

	w.runBurial = time.Nanosecond // the grace is over
	w.sweepAbandonedRuns(context.Background())
	require.Equal(t, []string{"run/abandoned buried: no worker polled run/abandoned for 1ns"}, c.terminated)
	require.NotContains(t, w.unservedRuns, "run/abandoned", "a buried run is not buried twice")
	require.NotContains(t, w.unservedRuns, "run/served", "a served run keeps no clock")
	require.NotContains(t, w.unservedRuns, "run/idle", "a worker inside a long poll serves its queue")
}

// The grace is time without a worker, not time since the sweep first
// looked: a worker that comes resets the clock.
func TestAServedRunIsNeverBuried(t *testing.T) {
	t.Parallel()
	c := &abandonedClient{runs: []string{"run/provisioning"}}
	w := &Worker{deps: Deps{Client: c, Log: xlog.New(xlog.NopCore{})}, runBurial: time.Hour}
	w.sweepAbandonedRuns(context.Background())
	since := w.unservedRuns["run/provisioning"]

	c.pollers = map[string][]*taskqueue.PollerInfo{"run/provisioning": {pollerAgo(time.Second)}}
	w.sweepAbandonedRuns(context.Background())
	require.NotContains(t, w.unservedRuns, "run/provisioning")

	// The worker goes again: the clock starts over rather than from the
	// first time the queue was seen unserved.
	delete(c.pollers, "run/provisioning")
	w.runBurial = time.Nanosecond
	w.sweepAbandonedRuns(context.Background())
	require.Empty(t, c.terminated)
	require.Greater(t, w.unservedRuns["run/provisioning"], since)

	w.sweepAbandonedRuns(context.Background())
	require.Len(t, c.terminated, 1)
}

// A run that closed by itself is forgotten; one whose burial Temporal
// refused keeps its clock and is buried on a later tick.
func TestSweepForgetsAGoneRunAndRetriesARefusedBurial(t *testing.T) {
	t.Parallel()
	c := &abandonedClient{
		runs:          []string{"run/gone", "run/refused"},
		terminateErrs: map[string]error{"run/refused": errors.New("temporal is away")},
	}
	w := &Worker{deps: Deps{Client: c, Log: xlog.New(xlog.NopCore{})}, runBurial: time.Hour}
	w.sweepAbandonedRuns(context.Background())
	require.Len(t, w.unservedRuns, 2, "both are remembered as unserved")

	c.runs, w.runBurial = []string{"run/refused"}, time.Nanosecond
	w.sweepAbandonedRuns(context.Background())
	require.NotContains(t, w.unservedRuns, "run/gone")
	require.Contains(t, w.unservedRuns, "run/refused", "a burial that did not happen keeps its clock")
	require.Equal(t, []string{"run/refused buried: no worker polled run/refused for 1ns"}, c.terminated)

	delete(c.terminateErrs, "run/refused")
	w.sweepAbandonedRuns(context.Background())
	require.Empty(t, w.unservedRuns)
	require.Len(t, c.terminated, 2)
}

// A queue Temporal cannot describe counts as served: nothing is ended
// on an error.
func TestSweepEndsNothingOnDoubt(t *testing.T) {
	t.Parallel()
	c := &describingfails{abandonedClient: abandonedClient{runs: []string{"run/x"}}}
	w := &Worker{deps: Deps{Client: c, Log: xlog.New(xlog.NopCore{})}, runBurial: time.Nanosecond}
	for range 3 {
		w.sweepAbandonedRuns(context.Background())
	}
	require.Empty(t, c.terminated)
	require.Empty(t, w.unservedRuns)
}

type describingfails struct{ abandonedClient }

func (c *describingfails) DescribeTaskQueue(context.Context, string, enums.TaskQueueType) (*workflowservice.DescribeTaskQueueResponse, error) {
	return nil, errors.New("visibility is away")
}
