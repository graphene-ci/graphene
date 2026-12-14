package services

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/graphene-ci/graphene/internal/nsbundle"
)

// unreadableRecord is Temporal for a record that cannot answer a query:
// what it answers to the query and to a plain describe.
type unreadableRecord struct {
	client.Client
	status enums.WorkflowExecutionStatus
	answer error
}

func (c *unreadableRecord) QueryWorkflow(context.Context, string, string, string, ...interface{}) (converter.EncodedValue, error) {
	return nil, c.answer
}

func (c *unreadableRecord) DescribeWorkflowExecution(context.Context, string, string) (*workflowservice.DescribeWorkflowExecutionResponse, error) {
	return &workflowservice.DescribeWorkflowExecutionResponse{WorkflowExecutionInfo: &workflowpb.WorkflowExecutionInfo{Status: c.status}}, nil
}

// A record is read by asking it. One that cannot answer is gone when its
// workflow is over — a buried one is, as a completed one is — and the
// door says so, so that a client waiting for a delete to finish sees it
// finish. A record still running that cannot answer says that instead:
// the failure is its state, not its end.
func TestARecordThatCannotBeAskedIsGoneOnceItsWorkflowIsOver(t *testing.T) {
	t.Parallel()
	inFailedState := serviceerror.NewFailedPrecondition("Unable to query workflow due to Workflow Task in failed state.")
	for _, tc := range []struct {
		name   string
		status enums.WorkflowExecutionStatus
		answer error
		code   codes.Code
	}{
		{name: "buried: its workflow terminated", status: enums.WORKFLOW_EXECUTION_STATUS_TERMINATED, answer: inFailedState, code: codes.NotFound},
		{name: "still running: why it could not answer", status: enums.WORKFLOW_EXECUTION_STATUS_RUNNING, answer: inFailedState, code: codes.FailedPrecondition},
		{name: "the question timed out while the record runs", status: enums.WORKFLOW_EXECUTION_STATUS_RUNNING,
			answer: serviceerror.NewDeadlineExceeded("context deadline exceeded"), code: codes.DeadlineExceeded},
		{name: "completed: the answer Temporal gives, unchanged", status: enums.WORKFLOW_EXECUTION_STATUS_COMPLETED,
			answer: serviceerror.NewNotFound("workflow execution already completed"), code: codes.NotFound},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			b := &nsbundle.Bundle{Client: &unreadableRecord{status: tc.status, answer: tc.answer}}
			_, err := (&Management{}).describe(context.Background(), b, "stand/brick")
			require.Error(t, err)
			// As the client sees it: the Get handler maps the read's error
			// onto a code, and the door passes that code through.
			err = temporalStatus(err, codes.NotFound)
			require.Equal(t, tc.code, status.Code(err), "the error: %v", err)
		})
	}
}
