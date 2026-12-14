package standflow

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/worker"
)

// Stands are live across server upgrades: a history written by v0.2.37
// (accept, keep, extend, release, a TTL expiry, delete) must replay on the
// current code.
func TestReplayStandV0237(t *testing.T) {
	t.Parallel()
	replayer := worker.NewWorkflowReplayer()
	if err := New(time.Second).Register(replayer); err != nil {
		t.Fatal(err)
	}
	if err := replayer.ReplayWorkflowHistoryFromJSONFile(nil, "testdata/stand-v0.2.37.json"); err != nil {
		t.Fatal(err)
	}
}

// Every recorded history replays, and more than once: a replay runs the
// workflow code again, so a walk of the holdings in map order — random in
// Go — fails all but one of these attempts. The fixtures recorded with
// v0.2.57 hold passes that took several holdings down at once, which is
// what no earlier fixture had and what bricked a stand on production.
func TestReplayStandHistories(t *testing.T) {
	t.Parallel()
	fixtures, err := filepath.Glob("testdata/stand-*.json")
	require.NoError(t, err)
	require.GreaterOrEqual(t, len(fixtures), 4, "the recorded histories must be in the repository")
	for _, path := range fixtures {
		for attempt := 1; attempt <= 5; attempt++ {
			replayer := worker.NewWorkflowReplayer()
			require.NoError(t, New(time.Second).Register(replayer), path)
			require.NoError(t, replayer.ReplayWorkflowHistoryFromJSONFile(nil, path), "%s, replay %d", path, attempt)
		}
	}
}
