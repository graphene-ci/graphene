package services

import (
	"encoding/json"
	"testing"

	"github.com/graphene-ci/temporal-entity/pkg/entdefine"
	"github.com/graphene-ci/temporal-entity/pkg/entity"
	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/sdk/converter"

	managementv1 "github.com/graphene-ci/graphene/pkg/proto/management/v1"
	"github.com/graphene-ci/pipeline/pkg/wire"
)

func visibilityRow(t *testing.T, workflowId string, status enums.WorkflowExecutionStatus, attrs map[string]any) *workflowpb.WorkflowExecutionInfo {
	t.Helper()
	dc := converter.GetDefaultDataConverter()
	fields := map[string]*commonpb.Payload{}
	for k, v := range attrs {
		p, err := dc.ToPayload(v)
		require.NoError(t, err)
		fields[k] = p
	}
	return &workflowpb.WorkflowExecutionInfo{
		Execution:        &commonpb.WorkflowExecution{WorkflowId: workflowId},
		Type:             &commonpb.WorkflowType{Name: "perf-nightly"},
		Status:           status,
		SearchAttributes: &commonpb.SearchAttributes{IndexedFields: fields},
	}
}

// One vocabulary: a run's phase comes out lowercase like every record's,
// and a closed entity workflow is a deleted record whatever its last upsert
// managed to say.
func TestVisibilityRowsSpeakOnePhaseVocabulary(t *testing.T) {
	run := resourceFromVisibility(visibilityRow(t, "run/nightly-1", enums.WORKFLOW_EXECUTION_STATUS_TIMED_OUT, nil))
	require.Equal(t, "timed-out", run.GetPhase())
	require.Equal(t, "perf-nightly", run.GetLabels()["graphene.io/pipeline"])

	live := resourceFromVisibility(visibilityRow(t, "agent/db-1", enums.WORKFLOW_EXECUTION_STATUS_RUNNING,
		map[string]any{entdefine.SearchAttrPhase.GetName(): "ready"}))
	require.Equal(t, "ready", live.GetPhase())

	closed := resourceFromVisibility(visibilityRow(t, "agent/db-1", enums.WORKFLOW_EXECUTION_STATUS_COMPLETED,
		map[string]any{entdefine.SearchAttrPhase.GetName(): "ready"}))
	require.Equal(t, "deleted", closed.GetPhase(), "a closed entity workflow is a deleted record")

	failedDelete := resourceFromVisibility(visibilityRow(t, "agent/db-1", enums.WORKFLOW_EXECUTION_STATUS_FAILED,
		map[string]any{entdefine.SearchAttrPhase.GetName(): "delete-failed"}))
	require.Equal(t, "delete-failed", failedDelete.GetPhase(), "a phase the record itself spelled out stays")
}

// A milestone the pipeline emitted is its own kind of event, named by the
// note, carrying the payload — not the signal envelope.
func TestMilestoneIsANoteEvent(t *testing.T) {
	dc := converter.GetDefaultDataConverter()
	note, err := dc.ToPayloads(map[string]json.RawMessage{
		"name":    json.RawMessage(`"stand.kept"`),
		"payload": json.RawMessage(`{"root":"agent/db-1"}`),
	})
	require.NoError(t, err)
	ev := translate(&historypb.HistoryEvent{
		EventId: 7,
		Attributes: &historypb.HistoryEvent_WorkflowExecutionSignaledEventAttributes{
			WorkflowExecutionSignaledEventAttributes: &historypb.WorkflowExecutionSignaledEventAttributes{
				SignalName: entity.NoteSignalName, Input: note,
			},
		},
	}, nil)
	require.Equal(t, "note", ev.GetKind())
	require.Equal(t, "stand.kept", ev.GetSubject())
	require.JSONEq(t, `{"root":"agent/db-1"}`, string(ev.GetInput()))

	other, err := dc.ToPayloads("x")
	require.NoError(t, err)
	plain := translate(&historypb.HistoryEvent{
		EventId: 8,
		Attributes: &historypb.HistoryEvent_WorkflowExecutionSignaledEventAttributes{
			WorkflowExecutionSignaledEventAttributes: &historypb.WorkflowExecutionSignaledEventAttributes{SignalName: "poke", Input: other},
		},
	}, nil)
	require.Equal(t, "signal-received", plain.GetKind())
	require.Equal(t, "poke", plain.GetSubject())
}

// The selector path and the structural path agree on what "deleted" means.
func TestListQueryDeletedLiftsTheLiveFilter(t *testing.T) {
	q, err := listQuery("", selectorOf("agent", "deleted"))
	require.NoError(t, err)
	require.Equal(t, `EntityKind = 'agent' AND EntityPhase = 'deleted'`, q)
	q, err = listQuery("", selectorOf("agent", "ready"))
	require.NoError(t, err)
	require.Equal(t, `EntityKind = 'agent' AND EntityPhase = 'ready' AND ExecutionStatus = 'Running'`, q)
	q, err = listQuery("", selectorOf("run", "timed-out"))
	require.NoError(t, err)
	require.Equal(t, `EntityKind = 'run' AND ExecutionStatus = 'TimedOut'`, q)
	_, err = listQuery("", selectorOf("run", "Completed"))
	require.ErrorContains(t, err, "not a run phase")
}

func selectorOf(kind, phase string) *managementv1.Selector {
	return &managementv1.Selector{Kind: kind, Phase: phase}
}

// The tree's past is walked within one run: names are reused run after run,
// and among the deleted a name alone would gather every run's leftovers.
func TestSubtreeQueryScopesThePastToOneRun(t *testing.T) {
	require.Equal(t, "EntityOwner = 'agent/db-1' AND (ExecutionStatus = 'Running' OR EntityKind = 'run')",
		subtreeQuery("agent/db-1", false, ""), "live trees need no scope: one live record per name")
	require.Equal(t, "EntityOwner = 'agent/db-1' AND ExecutionStatus != 'ContinuedAsNew' AND EntityLabels IN ('graphene.io/run=nightly-1')",
		subtreeQuery("agent/db-1", true, "nightly-1"))
	require.Equal(t, "EntityOwner = 'stand/perf' AND ExecutionStatus != 'ContinuedAsNew'", subtreeQuery("stand/perf", true, ""),
		"a stand's past has no one run to pin to")
	require.Contains(t, subtreeQuery("", true, "x"), "ExecutionStatus = 'Running'", "the forest's roots are live")
}

// A record's edges ride in visibility: a row carries them, deleted or not.
func TestVisibilityRowCarriesFlows(t *testing.T) {
	row := resourceFromVisibility(visibilityRow(t, "docker/vmagent", enums.WORKFLOW_EXECUTION_STATUS_COMPLETED, map[string]any{
		entdefine.SearchAttrPhase.GetName(): "deleted",
		wire.SearchAttrFlows.GetName():      []string{"agent/db-1|prometheus_pull|9100|node metrics|", "graphene-server|remote_write|||1", "junk"},
	}))
	require.Len(t, row.GetFlows(), 2)
	require.Equal(t, "agent/db-1", row.GetFlows()[0].GetTo())
	require.Equal(t, int32(9100), row.GetFlows()[0].GetPort())
	require.Equal(t, "node metrics", row.GetFlows()[0].GetLabel())
	require.True(t, row.GetFlows()[1].GetVirtual())
	require.Equal(t, "deleted", row.GetPhase())
}

// Edges too many for the attribute ride in the memo, and the row carries
// them all the same.
func TestVisibilityRowCarriesFlowsOfTheMemo(t *testing.T) {
	info := visibilityRow(t, "docker/coordinator", enums.WORKFLOW_EXECUTION_STATUS_COMPLETED, map[string]any{entdefine.SearchAttrPhase.GetName(): "deleted"})
	require.Empty(t, resourceFromVisibility(info).GetFlows())
	payload, err := converter.GetDefaultDataConverter().ToPayload([]string{"docker/segment-1|tcp|6000|interconnect|"})
	require.NoError(t, err)
	info.Memo = &commonpb.Memo{Fields: map[string]*commonpb.Payload{wire.MemoFlows: payload}}
	row := resourceFromVisibility(info)
	require.Len(t, row.GetFlows(), 1)
	require.Equal(t, "docker/segment-1", row.GetFlows()[0].GetTo())
}
