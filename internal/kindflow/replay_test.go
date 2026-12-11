package kindflow

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/worker"
)

// A kind entry lives as long as the installation, and its history is
// replayed by whatever worker serves it next. The fixture is the REAL
// history of an entry as v0.2.54 wrote it — a bring, then three audits
// at the minute tick that version kept — and every later version must
// replay it without a nondeterminism error, or the entry answers
// "Workflow Task in failed state" to every command after the upgrade.
// The tick is an hour now: timers are matched by identity, not by
// duration, and this test is the proof. Recapture the fixture only from
// an older version (GRAPHENE_DUMP_KIND_HISTORY), never from the current
// one: a fixture that already contains today's commands proves nothing.
func TestReplaysKindHistoryWrittenAtTheMinuteTick(t *testing.T) {
	r := worker.NewWorkflowReplayer()
	require.NoError(t, New().Register(r))
	require.NoError(t, r.ReplayWorkflowHistoryFromJSONFile(nil, "testdata/kind-v0.2.54-audit.json"))
}
