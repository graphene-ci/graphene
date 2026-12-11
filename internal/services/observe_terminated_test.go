package services

import (
	"testing"

	"github.com/stretchr/testify/require"
	historypb "go.temporal.io/api/history/v1"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/graphene-ci/graphene/internal/selector"
)

// A run terminated from outside — Temporal's history limit, a person —
// says why: the reason is the only place the cause exists.
func TestTerminatedRunEventCarriesItsReason(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name, reason string
	}{
		{name: "a reason from Temporal", reason: "Workflow history count exceeds limit."},
		{name: "terminated without a reason"},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			ev := translate(&historypb.HistoryEvent{
				EventId: 7, EventTime: timestamppb.Now(),
				Attributes: &historypb.HistoryEvent_WorkflowExecutionTerminatedEventAttributes{
					WorkflowExecutionTerminatedEventAttributes: &historypb.WorkflowExecutionTerminatedEventAttributes{Reason: c.reason},
				},
			}, nil)
			require.Equal(t, "run-terminated", ev.GetKind())
			require.Equal(t, selector.PhaseTerminated, ev.GetStatus())
			require.Equal(t, c.reason, ev.GetError())
		})
	}
}
