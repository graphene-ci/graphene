package worker

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/gopherex/xlog"
	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/serviceerror"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/testsuite"

	"github.com/graphene-ci/graphene/internal/infrastructure/blob"
	"github.com/graphene-ci/graphene/internal/ops"
	"github.com/graphene-ci/graphene/internal/pipelineflow"
	"github.com/graphene-ci/graphene/internal/revisionflow"
	"github.com/graphene-ci/graphene/internal/sourceflow"
	artifactflow "github.com/graphene-ci/pipeline/pkg/flow/artifact"
	"github.com/graphene-ci/pipeline/pkg/id"
	"github.com/graphene-ci/pipeline/pkg/ref"
)

// recordsClient lists artifact records with the bytes each was started
// with, and answers every describe with one error.
type recordsClient struct {
	client.Client
	t         *testing.T
	artifacts map[string]string // record -> location; "" cannot be read
	describe  error
}

func (c *recordsClient) ListWorkflow(context.Context, *workflowservice.ListWorkflowExecutionsRequest) (*workflowservice.ListWorkflowExecutionsResponse, error) {
	out := &workflowservice.ListWorkflowExecutionsResponse{}
	for name := range c.artifacts {
		out.Executions = append(out.Executions, &workflowpb.WorkflowExecutionInfo{Execution: &commonpb.WorkflowExecution{WorkflowId: name}})
	}
	return out, nil
}

func (c *recordsClient) GetWorkflowHistory(_ context.Context, name, _ string, _ bool, _ enums.HistoryEventFilterType) client.HistoryEventIterator {
	if c.artifacts[name] == "" {
		return &historyIterator{err: errors.New("temporal is away")}
	}
	return &historyIterator{events: []*historypb.HistoryEvent{startEvent(c.t, map[string]any{"blob": map[string]string{"location": c.artifacts[name], "digest": "sha256:x"}})}}
}

func (c *recordsClient) QueryWorkflow(context.Context, string, string, string, ...any) (converter.EncodedValue, error) {
	return nil, c.describe
}

func stored(t *testing.T, store blob.Store, locations ...string) {
	t.Helper()
	for _, l := range locations {
		_, err := store.Put(context.Background(), "ns", l, strings.NewReader("x"))
		require.NoError(t, err)
	}
}

func bytesAt(t *testing.T, store blob.Store) []string {
	t.Helper()
	all, err := store.List(context.Background(), "ns", "")
	require.NoError(t, err)
	slices.Sort(all)
	return all
}

// Ten runs wrote one tuning file, and on a server that shared locations
// their artifacts point at one place. The first to go must leave the file
// to the rest; the last takes it along.
func TestSharedBytesOutliveAllButTheLastRecord(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := blob.NewFS(t.TempDir())
	stored(t, store, "blobs/7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e", "artifacts/0707070707070707070707070707070707070707070707070707070707070707/00000000-0000-4000-8000-000000000001")
	artifacts := ops.NewArtifactOps("ns", store)
	c := &recordsClient{t: t, artifacts: map[string]string{"artifact/b": "blobs/7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e", "artifact/c": "artifacts/0707070707070707070707070707070707070707070707070707070707070707/00000000-0000-4000-8000-000000000001"}, describe: serviceerror.NewNotFound("no record")}
	w := &Worker{deps: Deps{Client: c, Namespace: "ns", Blobs: store, ArtifactOps: artifacts, Log: xlog.New(xlog.NopCore{})}}
	shared := ref.BlobRef{Location: "blobs/7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e", Digest: "sha256:tuning"}

	require.NoError(t, artifacts.Delete(ctx, id.ArtifactId("a"), shared))
	removed, err := w.sweepReleased(ctx)
	require.NoError(t, err)
	require.Zero(t, removed)
	require.Contains(t, bytesAt(t, store), "blobs/7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e", "artifact/b still uses them")

	// One record that cannot be read may be the one that uses them.
	delete(c.artifacts, "artifact/b")
	c.artifacts["artifact/unreadable"] = ""
	require.NoError(t, artifacts.Delete(ctx, id.ArtifactId("b"), shared))
	_, err = w.sweepReleased(ctx)
	require.Error(t, err)
	require.Contains(t, bytesAt(t, store), "blobs/7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e7e", "removed on doubt")

	delete(c.artifacts, "artifact/unreadable")
	removed, err = w.sweepReleased(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, removed)
	require.Equal(t, []string{"artifacts/0707070707070707070707070707070707070707070707070707070707070707/00000000-0000-4000-8000-000000000001"}, bytesAt(t, store), "the bytes and their mark are gone, the live upload is not")
}

// The janitor removes what Temporal says has no record, and nothing when
// it only cannot say: an outage during a pass took the sources and the
// revisions of live records.
func TestTheJanitorRemovesNothingOnDoubt(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name string
		err  error
		gone bool
	}{
		{name: "no such record", err: serviceerror.NewNotFound("no record"), gone: true},
		{name: "temporal is away", err: serviceerror.NewUnavailable("connection refused")},
		{name: "no worker answers", err: context.DeadlineExceeded},
		{name: "the history does not replay", err: serviceerror.NewQueryFailed("TMPRL1100")},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			store := blob.NewFS(t.TempDir())
			stored(t, store, "sources/s/tree.tgz", "revisions/p/r/manifest.json", "uploads/p/src.tgz")
			w := &Worker{deps: Deps{Client: &recordsClient{t: t, describe: c.err}, Namespace: "ns", Blobs: store, Log: xlog.New(xlog.NopCore{})},
				gitSourceDef: sourceflow.NewGit(), revisionDef: revisionflow.New(), pipelineDef: pipelineflow.New(0)}
			removed, err := w.SweepOrphanBlobs(context.Background())
			require.NoError(t, err)
			want := 0
			if c.gone {
				want = 3
			}
			require.Equal(t, want, removed)
			require.Len(t, bytesAt(t, store), 3-want)
		})
	}
}

// The finalizer of an upload of its own removes it at once.
func TestAnArtifactRemovesItsOwnUpload(t *testing.T) {
	t.Parallel()
	store := blob.NewFS(t.TempDir())
	mine, theirs := blob.UploadLocation(strings.Repeat("5a", 32)), blob.UploadLocation(strings.Repeat("5a", 32))
	stored(t, store, mine, theirs)
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestActivityEnvironment()
	artifacts := ops.NewArtifactOps("ns", store)
	env.RegisterActivityWithOptions(artifacts.Delete, activity.RegisterOptions{Name: artifactflow.DeleteActivity})
	_, err := env.ExecuteActivity(artifactflow.DeleteActivity, id.ArtifactId("a"), ref.BlobRef{Location: mine, Digest: "sha256:same"})
	require.NoError(t, err)
	require.Equal(t, []string{theirs}, bytesAt(t, store))
}

// A record whose spec names somebody else's bytes takes nothing along.
func TestAnArtifactRemovesNoForeignBytes(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := blob.NewFS(t.TempDir())
	stored(t, store, "sources/s/tree.tgz")
	artifacts := ops.NewArtifactOps("ns", store)
	for _, location := range []string{"sources/s/tree.tgz", "artifacts/x/../../sources/s/tree.tgz", "blobs/../sources/s/tree.tgz"} {
		require.NoError(t, artifacts.Delete(ctx, "a", ref.BlobRef{Location: location, Digest: "sha256:x"}))
		require.NoError(t, artifacts.Discard(ctx, ref.BlobRef{Location: location}))
	}
	require.Equal(t, []string{"sources/s/tree.tgz"}, bytesAt(t, store), "neither removed nor marked")
}
