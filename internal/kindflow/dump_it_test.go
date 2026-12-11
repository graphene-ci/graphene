package kindflow

import (
	"context"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/graphene-ci/pipeline/pkg/wire"
	"github.com/graphene-ci/temporal-entity/pkg/entclient"
	"github.com/graphene-ci/temporal-entity/pkg/entdefine"
	"go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/worker"
	"google.golang.org/protobuf/encoding/protojson"
)

// TestDumpKindHistory records the golden fixture of TestReplaysKindHistory
// — the history of an entry as THIS version writes it: a bring, then
// TICKS audits at this version's tick — from a real dev server. Opt-in
// (GRAPHENE_DUMP_KIND_HISTORY=<file>, TEMPORAL_CLI): run it in a checkout
// of the version being left, never in the one that will replay it.
func TestDumpKindHistory(t *testing.T) {
	out := os.Getenv("GRAPHENE_DUMP_KIND_HISTORY")
	if out == "" {
		t.Skip("set GRAPHENE_DUMP_KIND_HISTORY=<file> and TEMPORAL_CLI to record the replay fixture")
	}
	ticks, err := strconv.Atoi(os.Getenv("TICKS"))
	if err != nil || ticks < 1 {
		t.Fatalf("TICKS must name at least one audit: %q", os.Getenv("TICKS"))
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Duration(ticks+3)*auditEvery)
	defer cancel()
	srv, err := testsuite.StartDevServer(ctx, testsuite.DevServerOptions{
		ExistingPath: os.Getenv("TEMPORAL_CLI"), ClientOptions: &client.Options{}, LogLevel: "error",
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

	const queue = "kind-dump"
	w := worker.New(cl, queue, worker.Options{})
	if err := New().Register(w); err != nil {
		t.Fatal(err)
	}
	w.RegisterActivityWithOptions(func(_ context.Context, req AuditReq) (AuditRes, error) {
		return AuditRes{BroughtBy: req.BroughtBy, Records: 2}, nil
	}, activity.RegisterOptions{Name: AuditActivity})
	if err := w.Start(); err != nil {
		t.Fatal(err)
	}
	defer w.Stop()

	entries := entclient.Bind(New(), cl, queue)
	if _, err := entries.CreateOrAttach(ctx, "docker", Spec{Origin: OriginBrought}); err != nil {
		t.Fatal(err)
	}
	if _, err := entclient.Exec(ctx, entries, "docker", BringCmd{PipelineId: "p"}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(time.Duration(ticks)*auditEvery + 5*time.Second)

	var hist historypb.History
	it := cl.GetWorkflowHistory(ctx, "kind/docker", "", false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	for it.HasNext() {
		ev, err := it.Next()
		if err != nil {
			t.Fatal(err)
		}
		hist.Events = append(hist.Events, ev)
	}
	raw, err := protojson.MarshalOptions{Indent: "  "}.Marshal(&hist)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(out, raw, 0o600); err != nil { //nolint:gosec // fixture path named by the runner
		t.Fatal(err)
	}
	t.Logf("dumped %d events, %d bytes", len(hist.Events), len(raw))
}
