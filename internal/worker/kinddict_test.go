package worker

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/graphene-ci/temporal-entity/pkg/entity"
	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/api/serviceerror"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"

	"github.com/graphene-ci/graphene/internal/kindflow"
)

type retirementClient struct {
	client.Client
	signalError error
	signals     int
	waits       int
}

func (c *retirementClient) SignalWorkflow(_ context.Context, workflowID, runID, signal string, value interface{}) error {
	if workflowID != "kind/test.database" || runID != "" || signal != entity.DeleteSignalName || value != nil {
		return errors.New("unexpected retirement signal")
	}
	c.signals++
	return c.signalError
}
func (c *retirementClient) DescribeWorkflowExecution(context.Context, string, string) (*workflowservice.DescribeWorkflowExecutionResponse, error) {
	c.waits++
	return nil, errors.New("the calling workflow cannot close until its retirement activity returns")
}

// Retirement runs inside the target workflow's reconcile tick. Waiting for
// that workflow to close would wait for the activity's own completion.
func TestRetireKindDoesNotWaitForCallingWorkflow(t *testing.T) {
	denied := serviceerror.NewPermissionDenied("denied", "")
	for _, tc := range []struct {
		name                   string
		signalError, wantError error
	}{
		{name: "signal accepted"},
		{name: "already gone", signalError: serviceerror.NewNotFound("gone")},
		{name: "signal rejected", signalError: denied, wantError: denied},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := &retirementClient{signalError: tc.signalError}
			w := &Worker{deps: Deps{Client: c}}
			err := w.retireKind(context.Background(), "test.database")
			if !errors.Is(err, tc.wantError) {
				t.Fatalf("got %v, want %v", err, tc.wantError)
			}
			if c.signals != 1 || c.waits != 0 {
				t.Fatalf("signals=%d, closure waits=%d", c.signals, c.waits)
			}
		})
	}
}

type dictionaryClient struct {
	transferClient
	kinds []string
}

func (c dictionaryClient) ListWorkflow(context.Context, *workflowservice.ListWorkflowExecutionsRequest) (*workflowservice.ListWorkflowExecutionsResponse, error) {
	var execs []*workflowpb.WorkflowExecutionInfo
	for _, id := range c.kinds {
		execs = append(execs, &workflowpb.WorkflowExecutionInfo{Execution: &commonpb.WorkflowExecution{WorkflowId: id}})
	}
	return &workflowservice.ListWorkflowExecutionsResponse{Executions: execs}, nil
}

func (c dictionaryClient) DescribeWorkflowExecution(context.Context, string, string) (*workflowservice.DescribeWorkflowExecutionResponse, error) {
	return nil, serviceerror.NewNotFound("closed")
}

// The dictionary is audited when what brings kinds changes: the entries
// a pipeline may bring, and never the system's own — they have no
// bringer to lose.
func TestDictionaryAuditReachesBroughtEntries(t *testing.T) {
	var audited []string
	w := &Worker{deps: Deps{Client: dictionaryClient{
		transferClient: transferClient{update: func(_ context.Context, opts client.UpdateWorkflowOptions) (client.WorkflowUpdateHandle, error) {
			audited = append(audited, opts.WorkflowID+" "+opts.UpdateName)
			return transferHandle{}, nil
		}},
		kinds: []string{"kind/docker", "kind/secret", "kind/k8s..v1.ConfigMap"},
	}}, kinds: map[string]*kindEntry{"secret": {}}, kindDef: kindflow.New()}
	if err := w.auditDictionary(context.Background()); err != nil {
		t.Fatal(err)
	}
	want := []string{"kind/docker audit", "kind/k8s..v1.ConfigMap audit"}
	if strings.Join(audited, ",") != strings.Join(want, ",") {
		t.Fatalf("audited %v, want %v", audited, want)
	}
}

// An audit the entry cannot take is an error for the caller to retry —
// except for an entry that went meanwhile: it is audited out of existence.
func TestDictionaryAuditStandsOnAFailure(t *testing.T) {
	c := dictionaryClient{kinds: []string{"kind/docker"}}
	c.update = func(context.Context, client.UpdateWorkflowOptions) (client.WorkflowUpdateHandle, error) {
		return nil, errors.New("temporal is away")
	}
	if err := (&Worker{deps: Deps{Client: c}, kindDef: kindflow.New()}).auditDictionary(context.Background()); err == nil {
		t.Fatal("a failed audit was not reported")
	}
	c.update = func(context.Context, client.UpdateWorkflowOptions) (client.WorkflowUpdateHandle, error) {
		return nil, serviceerror.NewNotFound("retired meanwhile")
	}
	if err := (&Worker{deps: Deps{Client: c}, kindDef: kindflow.New()}).auditDictionary(context.Background()); err != nil {
		t.Fatalf("an entry that went is not a failure: %v", err)
	}
}

// A pipeline going costs the kinds it brought their bringer: the
// dictionary is told to look. Any other record's going does not.
func TestDeletedPipelineIsAuditedOutOfTheDictionary(t *testing.T) {
	var audited []string
	w := &Worker{deps: Deps{Client: dictionaryClient{
		transferClient: transferClient{update: func(_ context.Context, opts client.UpdateWorkflowOptions) (client.WorkflowUpdateHandle, error) {
			audited = append(audited, opts.WorkflowID)
			return transferHandle{}, nil
		}},
		kinds: []string{"kind/docker"},
	}}, kindDef: kindflow.New()}
	if err := w.DeleteOne(context.Background(), "pipeline/stroppy"); err != nil {
		t.Fatal(err)
	}
	if err := w.DeleteOne(context.Background(), "secret/token"); err != nil {
		t.Fatal(err)
	}
	if len(audited) != 1 {
		t.Fatalf("audits %v, want exactly the pipeline's", audited)
	}
}
