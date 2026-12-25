package worker

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/gopherex/xlog"
	entity "github.com/graphene-ci/temporal-entity/pkg/entity"
	"github.com/stretchr/testify/require"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"

	"github.com/graphene-ci/graphene/internal/infrastructure/blob"
	"github.com/graphene-ci/graphene/internal/ops"
	artifactflow "github.com/graphene-ci/pipeline/pkg/flow/artifact"
	"github.com/graphene-ci/pipeline/pkg/id"
	"github.com/graphene-ci/pipeline/pkg/pipeline"
	"github.com/graphene-ci/pipeline/pkg/ref"
)

// artifactClient answers as the artifact record would: its stored spec
// and phase, or nothing. It counts the starts it is asked for.
type artifactClient struct {
	client.Client
	phase  entity.Phase
	stored pipeline.ArtifactSpec
	starts int
}

type described struct {
	out entity.DescribeOut[pipeline.ArtifactSpec, artifactflow.State]
}

func (described) HasValue() bool { return true }

func (d described) Get(ptr any) error {
	raw, err := json.Marshal(d.out)
	if err != nil {
		return err
	}
	return json.Unmarshal(raw, ptr)
}

func (c *artifactClient) QueryWorkflow(context.Context, string, string, string, ...any) (converter.EncodedValue, error) {
	if c.phase == "" {
		return nil, serviceerror.NewNotFound("no such record")
	}
	return described{out: entity.DescribeOut[pipeline.ArtifactSpec, artifactflow.State]{Phase: c.phase, Spec: c.stored,
		State: artifactflow.State{ArtifactState: pipeline.ArtifactState{Verified: true, Blob: c.stored.Blob}}}}, nil
}

// ExecuteWorkflow is the start: created or attached, the record then
// holds the bytes this test declares.
func (c *artifactClient) ExecuteWorkflow(context.Context, client.StartWorkflowOptions, any, ...any) (client.WorkflowRun, error) {
	c.starts++
	if c.phase != entity.PhaseReady && c.phase != entity.PhaseCreating {
		c.stored = pipeline.ArtifactSpec{Blob: first}
	}
	c.phase = entity.PhaseReady
	return nil, nil
}

var (
	first  = ref.BlobRef{Location: "artifacts/f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1/00000000-0000-4000-8000-000000000001", Digest: "sha256:first"}
	again  = ref.BlobRef{Location: "artifacts/f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1/00000000-0000-4000-8000-000000000002", Digest: "sha256:first"}
	before = ref.BlobRef{Location: "blobs/f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1", Digest: "sha256:first"} // of a server that shared locations
	second = ref.BlobRef{Location: "artifacts/5252525252525252525252525252525252525252525252525252525252525252/00000000-0000-4000-8000-000000000001", Digest: "sha256:second"}
)

// An artifact declared again attaches to the live record of that name.
// With the same bytes that is the same artifact; with other bytes it is
// refused, because the record would answer with the old ones.
func TestDeclareArtifactKeepsItsBytes(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name    string
		phase   entity.Phase
		stored  ref.BlobRef
		starts  int
		refused bool
		spare   bool // the upload this declaration brought is not needed
	}{
		{name: "no record yet", starts: 1},
		{name: "the same bytes again", phase: entity.PhaseReady, stored: first, starts: 1},
		{name: "the same content uploaded again", phase: entity.PhaseReady, stored: again, starts: 1, spare: true},
		{name: "the same content of an older server", phase: entity.PhaseReady, stored: before, starts: 1, spare: true},
		{name: "still being verified", phase: entity.PhaseCreating, stored: first, starts: 1},
		{name: "other bytes", phase: entity.PhaseReady, stored: second, refused: true, spare: true},
		{name: "other bytes while verifying", phase: entity.PhaseCreating, stored: second, refused: true, spare: true},
		{name: "the record is gone: a new one", phase: entity.PhaseDeleted, stored: second, starts: 1},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			var suite testsuite.WorkflowTestSuite
			env := suite.NewTestActivityEnvironment()
			env.SetTestTimeout(5 * time.Second)
			cl := &artifactClient{phase: c.phase, stored: pipeline.ArtifactSpec{Blob: c.stored}}
			store := blob.NewFS(t.TempDir())
			for _, b := range []ref.BlobRef{first, again, before, second} {
				_, err := store.Put(context.Background(), "ns", b.Location, strings.NewReader("x"))
				require.NoError(t, err)
			}
			w := &Worker{deps: Deps{Client: cl, ArtifactOps: ops.NewArtifactOps("ns", store), Log: xlog.New(xlog.NopCore{})}, artifactDef: artifactflow.Definition()}
			env.RegisterActivity(w.declareArtifact)
			_, err := env.ExecuteActivity(w.declareArtifact, id.ArtifactId("report-main"), pipeline.ArtifactSpec{Blob: first})
			for b, want := range map[ref.BlobRef]bool{first: !c.spare, again: true, before: true, second: true} {
				have, serr := store.Exists(context.Background(), "ns", b.Location)
				require.NoError(t, serr)
				require.Equal(t, want, have, "bytes at %s", b.Location)
			}
			if !c.refused {
				require.NoError(t, err)
				require.Equal(t, c.starts, cl.starts, "starts asked of Temporal")
				return
			}
			var app *temporal.ApplicationError
			require.True(t, errors.As(err, &app) && app.Type() == pipeline.CodeSpecMismatch && app.NonRetryable(), "err = %v", err)
			require.Zero(t, cl.starts, "a refused redeclaration reached Temporal")
		})
	}
}
