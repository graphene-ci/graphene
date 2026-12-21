package worker

import (
	"context"
	"errors"
	"testing"

	enums "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"

	"github.com/graphene-ci/pipeline/pkg/id"
)

// holdsClient answers a run's describe and a count of what is left of it.
type holdsClient struct {
	client.Client
	status   enums.WorkflowExecutionStatus
	describe error
	records  int64
	countErr error
	counted  []string
}

func (c *holdsClient) DescribeWorkflowExecution(context.Context, string, string) (*workflowservice.DescribeWorkflowExecutionResponse, error) {
	if c.describe != nil {
		return nil, c.describe
	}
	return &workflowservice.DescribeWorkflowExecutionResponse{
		WorkflowExecutionInfo: &workflowpb.WorkflowExecutionInfo{Status: c.status},
	}, nil
}

func (c *holdsClient) CountWorkflow(_ context.Context, req *workflowservice.CountWorkflowExecutionsRequest) (*workflowservice.CountWorkflowExecutionsResponse, error) {
	c.counted = append(c.counted, req.GetQuery())
	if c.countErr != nil {
		return nil, c.countErr
	}
	return &workflowservice.CountWorkflowExecutionsResponse{Count: c.records}, nil
}

// A run holds while it is open, and after it while anything it made is
// alive: those records are served by its workers, under its token.
func TestRunHolds(t *testing.T) {
	t.Parallel()
	const leftovers = "ExecutionStatus = 'Running' AND (EntityLabels = 'graphene.io/run=r-1' OR TaskQueue = 'run/r-1')"
	for _, c := range []struct {
		name    string
		runId   string
		client  holdsClient
		holds   bool
		counted bool
	}{
		{name: "an open run", runId: "r-1", client: holdsClient{status: enums.WORKFLOW_EXECUTION_STATUS_RUNNING}, holds: true},
		{name: "a closed run with records alive", runId: "r-1", client: holdsClient{status: enums.WORKFLOW_EXECUTION_STATUS_TERMINATED, records: 3}, holds: true, counted: true},
		{name: "a closed run with nothing alive", runId: "r-1", client: holdsClient{status: enums.WORKFLOW_EXECUTION_STATUS_COMPLETED}, counted: true},
		{name: "a purged run with records alive", runId: "r-1", client: holdsClient{describe: serviceerror.NewNotFound("gone"), records: 1}, holds: true, counted: true},
		{name: "a run that cannot be read", runId: "r-1", client: holdsClient{describe: errors.New("unavailable")}},
		{name: "records that cannot be counted", runId: "r-1", client: holdsClient{status: enums.WORKFLOW_EXECUTION_STATUS_COMPLETED, countErr: errors.New("unavailable")}, counted: true},
		{name: "an id that would break the query", runId: "r'-1", client: holdsClient{status: enums.WORKFLOW_EXECUTION_STATUS_RUNNING}},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			cl := c.client
			w := &Worker{deps: Deps{Client: &cl}}
			if got := w.RunHolds(context.Background(), id.RunId(c.runId)); got != c.holds {
				t.Fatalf("holds = %v, want %v", got, c.holds)
			}
			switch {
			case c.counted && (len(cl.counted) != 1 || cl.counted[0] != leftovers):
				t.Fatalf("counted %q, want %q", cl.counted, leftovers)
			case !c.counted && len(cl.counted) != 0:
				t.Fatalf("counted %q, want nothing", cl.counted)
			}
		})
	}
}
