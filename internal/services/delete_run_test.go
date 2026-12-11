package services

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/graphene-ci/pipeline/pkg/ref"
)

// runClient answers as Temporal does for a run: its status, and a
// cancel that succeeds for a closed run too.
type runClient struct {
	client.Client
	status  enums.WorkflowExecutionStatus
	gone    bool
	cancels int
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
		{name: "running", status: enums.WORKFLOW_EXECUTION_STATUS_RUNNING, cancel: true},
		{name: "terminated by Temporal's history limit", status: enums.WORKFLOW_EXECUTION_STATUS_TERMINATED, cascade: true},
		{name: "failed", status: enums.WORKFLOW_EXECUTION_STATUS_FAILED, cascade: true},
		{name: "completed", status: enums.WORKFLOW_EXECUTION_STATUS_COMPLETED, cascade: true},
		{name: "cancelled earlier", status: enums.WORKFLOW_EXECUTION_STATUS_CANCELED, cascade: true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			cl := &runClient{status: c.status}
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
