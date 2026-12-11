package worker

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"

	"github.com/graphene-ci/pipeline/pkg/wire"
)

// A transfer aimed at a closed record, or malformed, is refused for good;
// transport trouble is retried.
func TestTransferRefusalIsFinal(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		err  error
		code string // "" leaves the error as it was
	}{
		{name: "no error"},
		{name: "the target closed", err: serviceerror.NewNotFound("workflow execution already completed"), code: CodeTransferRefused},
		{name: "the target is gone by precondition", err: serviceerror.NewFailedPrecondition("workflow execution is closed"), code: CodeTransferRefused},
		{name: "a malformed request", err: serviceerror.NewInvalidArgument("bad ref"), code: CodeTransferRefused},
		{name: "a forbidden transition", err: serviceerror.NewPermissionDenied("no", "graphene.io"), code: CodeTransferRefused},
		{name: "an entity's own refusal stays as it is", err: temporal.NewNonRetryableApplicationError("busy", "busy", nil), code: "busy"},
		{name: "another precondition is retried", err: serviceerror.NewFailedPrecondition("workflow task not started")},
		{name: "transport trouble is retried", err: serviceerror.NewUnavailable("temporal restarting")},
		{name: "a timeout is retried", err: serviceerror.NewDeadlineExceeded("slow")},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			got := finalTransferRefusal(c.err, "test.vm/db", "run/owner")
			if c.code == "" {
				require.ErrorIs(t, got, c.err)
				return
			}
			var app *temporal.ApplicationError
			require.True(t, errors.As(got, &app) && app.Type() == c.code && app.NonRetryable(), "err = %v", got)
			require.ErrorIs(t, got, c.err, "the cause travels with the refusal")
		})
	}
}

// The transfer activity hands Temporal's refusal of a closed target on
// as final: no retry would find the target again.
func TestTransferActivityRefusesFinally(t *testing.T) {
	t.Parallel()
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestActivityEnvironment()
	env.SetTestTimeout(5 * time.Second)
	w := &Worker{deps: Deps{Client: transferClient{update: func(context.Context, client.UpdateWorkflowOptions) (client.WorkflowUpdateHandle, error) {
		return nil, serviceerror.NewNotFound("workflow execution already completed")
	}}}}
	env.RegisterActivity(w.transferResource)
	_, err := env.ExecuteActivity(w.transferResource, wire.TransferResourceRequest{Resource: "test.vm/db", NewOwner: "run/owner", From: "run/source"})
	var app *temporal.ApplicationError
	require.True(t, errors.As(err, &app) && app.Type() == CodeTransferRefused && app.NonRetryable(), "err = %v", err)
	// The text carries what a run's failure is read from: the code and
	// the transfer, not only Temporal's cause.
	require.True(t, strings.HasPrefix(app.Error(), "transfer_refused: test.vm/db to run/owner: workflow execution already completed"), app.Error())
}
