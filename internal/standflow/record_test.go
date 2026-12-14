//go:build record

package standflow

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/graphene-ci/temporal-entity/pkg/entclient"
	"github.com/graphene-ci/temporal-entity/pkg/entdefine"
	entity "github.com/graphene-ci/temporal-entity/pkg/entity"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/worker"
	"google.golang.org/protobuf/encoding/protojson"

	"github.com/graphene-ci/pipeline/pkg/ref"
	"github.com/graphene-ci/pipeline/pkg/wire"
)

// Records stand histories with the CURRENT code into testdata, for the
// golden replay that guards the next change. Run it on the released tag
// before changing the flow:
//
//	GRAPHENE_STAND_RECORD_AS=stand-vX.Y.Z go test -tags record -run TestRecordStandHistory ./internal/standflow/
//
// The prefix names one file per scenario. The names of the holdings are
// deliberately not in sorted order, and several are judged in one pass:
// that is what the replay has to reproduce exactly. These fixtures are
// recorded by the code that walks the holdings in a fixed order; the
// ones before it wrote passes in a random order that no code replays.
func TestRecordStandHistory(t *testing.T) {
	prefix := os.Getenv("GRAPHENE_STAND_RECORD_AS")
	if prefix == "" {
		t.Skip("set GRAPHENE_STAND_RECORD_AS to the testdata file prefix")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	srv, err := testsuite.StartDevServer(ctx, testsuite.DevServerOptions{
		ExistingPath:  os.Getenv("TEMPORAL_CLI"),
		ClientOptions: &client.Options{},
		LogLevel:      "warn",
		SearchAttributes: temporal.NewSearchAttributes(
			entdefine.SearchAttrKind.ValueSet("seed"),
			entdefine.SearchAttrPhase.ValueSet("seed"),
			entdefine.SearchAttrLabels.ValueSet([]string{"seed=seed"}),
			wire.SearchAttrOwner.ValueSet("seed"),
			wire.SearchAttrKeepUntil.ValueSet(time.Now()),
			wire.SearchAttrFlows.ValueSet([]string{"seed"}),
		),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = srv.Stop() }()
	cl := srv.Client()
	def := New(time.Second)
	w := worker.New(cl, wire.ServerQueue, worker.Options{})
	if err := def.Register(w); err != nil {
		t.Fatal(err)
	}
	w.RegisterActivityWithOptions(func(context.Context, string) error { return nil }, activity.RegisterOptions{Name: CascadeActivity})
	// The run named "live" is running: a holding that came from it stays
	// while the others of the same pass go.
	w.RegisterActivityWithOptions(func(_ context.Context, from string) (bool, error) { return from == "run/live", nil },
		activity.RegisterOptions{Name: RunActiveActivity})
	if err := w.Start(); err != nil {
		t.Fatal(err)
	}
	defer w.Stop()

	stands := entclient.Bind(def, cl, wire.ServerQueue)
	for name, scenario := range map[string]struct {
		steps  []any
		settle time.Duration
		delete bool
	}{
		// One holding outlives the run, one expires, one is released by
		// name; then the stand goes and its finalizer releases the rest.
		"life": {
			steps: []any{
				AcceptCmd{Ref: ref.OwnerRef("artifact/kept"), From: "run/one"},
				AcceptCmd{Ref: ref.OwnerRef("artifact/short"), Keep: 2 * time.Second, From: "run/one"},
				ExtendCmd{Ref: ref.OwnerRef("artifact/kept"), Keep: time.Hour},
				AcceptCmd{Ref: ref.OwnerRef("artifact/released"), From: "run/two"},
				ReleaseCmd{Ref: ref.OwnerRef("artifact/released")},
			},
			settle: 5 * time.Second,
			delete: true,
		},
		// Expiry passes over six holdings of three kinds: from a run that
		// is over (asked, then cascaded), from a run that is still live
		// (asked, and kept while its neighbours go), and from no run at
		// all (cascaded without asking). Which activity comes next
		// depends on the order the holdings are walked in, so the replay
		// has to reproduce it exactly — on production a pass like this,
		// walked in map order, failed its replay after 85 cascades and
		// bricked the stand. Two more never expire, and the finalizer
		// takes all that is left.
		"expiry": {
			steps: []any{
				AcceptCmd{Ref: ref.OwnerRef("artifact/zeta"), Keep: 2 * time.Second, From: "run/one"},
				AcceptCmd{Ref: ref.OwnerRef("artifact/alpha"), Keep: 2 * time.Second, From: "run/live"},
				AcceptCmd{Ref: ref.OwnerRef("artifact/mike"), Keep: 2 * time.Second, From: "pipeline/one"},
				AcceptCmd{Ref: ref.OwnerRef("artifact/kappa"), Keep: 2 * time.Second, From: "run/live"},
				AcceptCmd{Ref: ref.OwnerRef("artifact/iota"), Keep: 2 * time.Second, From: "pipeline/two"},
				AcceptCmd{Ref: ref.OwnerRef("artifact/beta"), Keep: 2 * time.Second, From: "run/one"},
				AcceptCmd{Ref: ref.OwnerRef("artifact/long-b"), From: "run/one"},
				AcceptCmd{Ref: ref.OwnerRef("artifact/long-a"), From: "run/one"},
			},
			settle: 8 * time.Second,
			delete: true,
		},
		// A release of everything held, three holdings in one command.
		"release": {
			steps: []any{
				AcceptCmd{Ref: ref.OwnerRef("artifact/romeo"), From: "run/one"},
				AcceptCmd{Ref: ref.OwnerRef("artifact/golf"), From: "run/one"},
				AcceptCmd{Ref: ref.OwnerRef("artifact/tango"), From: "run/one"},
				ReleaseCmd{},
			},
			delete: true,
		},
	} {
		rid := entity.ResourceID(name)
		for i, step := range scenario.steps {
			var err error
			switch cmd := step.(type) {
			case AcceptCmd:
				if i == 0 {
					_, err = entclient.ExecWithStart(ctx, stands, rid, Spec{PipelineId: name}, cmd)
				} else {
					_, err = entclient.Exec(ctx, stands, rid, cmd)
				}
			case ExtendCmd:
				_, err = entclient.Exec(ctx, stands, rid, cmd)
			case ReleaseCmd:
				_, err = entclient.Exec(ctx, stands, rid, cmd)
			}
			if err != nil {
				t.Fatalf("%s, step %d: %v", name, i, err)
			}
		}
		// Ticks past the short keep: the expiry pass takes its holdings down.
		time.Sleep(scenario.settle)
		if scenario.delete {
			if err := stands.Delete(ctx, rid); err != nil {
				t.Fatalf("%s: delete: %v", name, err)
			}
		}
		wid := stands.WorkflowID(rid)
		if scenario.delete {
			if err := cl.GetWorkflow(ctx, wid, "").Get(ctx, nil); err != nil {
				t.Logf("%s: stand ended: %v", name, err)
			}
		}
		history := &historypb.History{}
		iter := cl.GetWorkflowHistory(ctx, wid, "", false, 0)
		for iter.HasNext() {
			ev, err := iter.Next()
			if err != nil {
				t.Fatal(err)
			}
			history.Events = append(history.Events, ev)
		}
		b, err := protojson.MarshalOptions{Indent: "  "}.Marshal(history)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll("testdata", 0o750); err != nil {
			t.Fatal(err)
		}
		out := filepath.Join("testdata", fmt.Sprintf("%s-%s.json", prefix, name))
		if err := os.WriteFile(out, b, 0o600); err != nil { //nolint:gosec // fixture path named by the runner
			t.Fatal(err)
		}
		t.Logf("recorded %s: %d events -> %s", name, len(history.Events), out)
	}
}
