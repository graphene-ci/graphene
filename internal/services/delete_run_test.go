package services

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/taskqueue/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/graphene-ci/graphene/internal/worker"
	"github.com/graphene-ci/pipeline/pkg/ref"
)

// runClient answers as Temporal does for a run: its status, a cancel
// that succeeds for a closed run too, and the pollers of its queue.
type runClient struct {
	client.Client
	status  enums.WorkflowExecutionStatus
	gone    bool
	cancels int
	// served says a worker polls the run's queue now; stale that one
	// polled it lately enough for Temporal to still remember it; queueErr
	// makes Temporal unable to say.
	served       bool
	stale        bool
	queueErr     error
	terminated   []string
	terminateErr error
}

func (c *runClient) DescribeWorkflowExecution(context.Context, string, string) (*workflowservice.DescribeWorkflowExecutionResponse, error) {
	if c.gone {
		return nil, serviceerror.NewNotFound("no such workflow")
	}
	return &workflowservice.DescribeWorkflowExecutionResponse{WorkflowExecutionInfo: &workflowpb.WorkflowExecutionInfo{Status: c.status}}, nil
}

func (c *runClient) CancelWorkflow(context.Context, string, string) error {
	c.cancels++
	return nil // Temporal's answer for a closed run as well
}

func (c *runClient) DescribeTaskQueue(_ context.Context, queue string, _ enums.TaskQueueType) (*workflowservice.DescribeTaskQueueResponse, error) {
	if c.queueErr != nil {
		return nil, c.queueErr
	}
	if (!c.served && !c.stale) || queue != "run/r-1" {
		return &workflowservice.DescribeTaskQueueResponse{}, nil
	}
	access := time.Now()
	if c.stale {
		access = access.Add(-2 * time.Minute) // an idle worker inside a long poll
	}
	return &workflowservice.DescribeTaskQueueResponse{Pollers: []*taskqueue.PollerInfo{{LastAccessTime: timestamppb.New(access)}}}, nil
}

func (c *runClient) TerminateWorkflow(_ context.Context, workflowID, _ string, reason string, _ ...any) error {
	c.terminated = append(c.terminated, workflowID+" "+reason)
	return c.terminateErr
}

type runCascade struct {
	owners []ref.OwnerRef
	err    error
	// what the teardown was given, read while it ran
	alive    bool
	deadline time.Time
	bounded  bool
}

func (r *runCascade) CascadeDelete(ctx context.Context, owner ref.OwnerRef) error {
	r.owners = append(r.owners, owner)
	r.alive = ctx.Err() == nil
	r.deadline, r.bounded = ctx.Deadline()
	return r.err
}

// A running run is cancelled. A run that is over is not mistaken for
// cancelled: the cancel answers success for it too, so the status is
// what decides, and its leftovers are cascaded.
func TestDeleteRunReadsTheStatusNotTheCancel(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name    string
		status  enums.WorkflowExecutionStatus
		cancel  bool
		cascade bool
	}{
		{name: "running, served by its worker", status: enums.WORKFLOW_EXECUTION_STATUS_RUNNING, cancel: true},
		{name: "terminated by Temporal's history limit", status: enums.WORKFLOW_EXECUTION_STATUS_TERMINATED, cascade: true},
		{name: "failed", status: enums.WORKFLOW_EXECUTION_STATUS_FAILED, cascade: true},
		{name: "completed", status: enums.WORKFLOW_EXECUTION_STATUS_COMPLETED, cascade: true},
		{name: "cancelled earlier", status: enums.WORKFLOW_EXECUTION_STATUS_CANCELED, cascade: true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			cl := &runClient{status: c.status, served: true}
			cas := &runCascade{}
			require.NoError(t, deleteRun(context.Background(), cl, cas, "r-1", func(string) {}))
			if c.cancel != (cl.cancels == 1) || c.cancel == c.cascade {
				t.Fatalf("cancels = %d, cascade = %+v", cl.cancels, cas.owners)
			}
			if c.cascade {
				require.Equal(t, []ref.OwnerRef{ref.RunOwner("r-1")}, cas.owners)
			}
		})
	}
}

func TestDeleteRunRefusals(t *testing.T) {
	t.Parallel()
	require.Equal(t, codes.NotFound, status.Code(deleteRun(context.Background(), &runClient{gone: true}, &runCascade{}, "r-1", func(string) {})))

	cas := &runCascade{err: errors.New("delete docker/x: machine gone")}
	err := deleteRun(context.Background(), &runClient{status: enums.WORKFLOW_EXECUTION_STATUS_TERMINATED}, cas, "r-1", func(string) {})
	require.Equal(t, codes.Internal, status.Code(err))
	require.Contains(t, err.Error(), "machine gone")
}

// A teardown that began is not the caller's to stop: the cascade works
// under a context of its own, bounded by the teardown timeout.
func TestDeleteRunTeardownOutlivesTheCaller(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	cas := &runCascade{}
	require.NoError(t, deleteRun(ctx, &runClient{status: enums.WORKFLOW_EXECUTION_STATUS_TERMINATED}, cas, "r-1", func(string) {}))
	require.True(t, cas.alive, "the teardown inherited the caller's cancellation")
	require.True(t, cas.bounded, "the teardown is bounded")
	require.Less(t, time.Until(cas.deadline), teardownTimeout+time.Minute)
	require.Greater(t, time.Until(cas.deadline), teardownTimeout-time.Minute)
}

// A cancel is carried out by the run's worker, as a task of the run's
// own workflow. A run nobody serves has none: the cancel is accepted
// and would sit forever, so the run is ended on the spot. Nothing is
// ended on doubt: a queue Temporal cannot describe counts as served,
// and so does a worker it still remembers though its last poll was a
// while ago — an idle worker sits in a long poll.
func TestCancelEndsARunNobodyServes(t *testing.T) {
	t.Parallel()
	const reason = "cancelled: no worker served the run to carry the cancel out"
	for _, tc := range []struct {
		name string
		// served says a worker polls the run's queue now; stale that one
		// is remembered though not fresh; queueErr makes Temporal unable
		// to say; terminateErr is Temporal's answer.
		served, stale  bool
		queueErr       error
		terminateErr   error
		ended          bool
		wantTerminated []string
		wantErr        bool
	}{
		{name: "served: the worker carries the cancel out", served: true},
		{name: "a worker inside a long poll is remembered, not fresh: not ended", stale: true},
		{name: "unserved: ended on the spot", ended: true, wantTerminated: []string{"run/r-1 " + reason}},
		{name: "the queue cannot be described: not ended", queueErr: errors.New("visibility is away")},
		{name: "closed between the cancel and the terminate", terminateErr: serviceerror.NewNotFound("already completed"), wantTerminated: []string{"run/r-1 " + reason}},
		{name: "the terminate is refused", terminateErr: serviceerror.NewPermissionDenied("denied", ""), wantTerminated: []string{"run/r-1 " + reason}, wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cl := &runClient{served: tc.served, stale: tc.stale, queueErr: tc.queueErr, terminateErr: tc.terminateErr}
			ended, err := worker.CancelRun(context.Background(), cl, "r-1")
			require.Equal(t, tc.wantErr, err != nil, "the error: %v", err)
			if ended != tc.ended || cl.cancels != 1 {
				t.Fatalf("ended = %v, cancels = %d", ended, cl.cancels)
			}
			require.Equal(t, tc.wantTerminated, cl.terminated)
		})
	}
}

// Deleting a run nobody serves ends it and takes down what it left:
// there is no worker to tear anything down on the run's way out.
func TestDeleteOfARunNobodyServesEndsItAndCascades(t *testing.T) {
	t.Parallel()
	var lines []string
	cl := &runClient{status: enums.WORKFLOW_EXECUTION_STATUS_RUNNING}
	cas := &runCascade{}
	require.NoError(t, deleteRun(context.Background(), cl, cas, "r-1", func(line string) { lines = append(lines, line) }))
	require.Equal(t, 1, cl.cancels)
	require.Len(t, cl.terminated, 1)
	require.Equal(t, []ref.OwnerRef{ref.RunOwner("r-1")}, cas.owners)
	require.Contains(t, lines, "run cancelled: nothing served it, so the server ended it")
	require.Contains(t, lines, "the run's leftovers are gone")
}
