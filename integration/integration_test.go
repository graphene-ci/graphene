// Package integration proves the full contour on one developer machine:
// user code (testpipeline, surface v2) → graphene server (Temporal
// proxy, agent registry, server worker, HTTP door, sweeper) → agent
// (exec runtime) → per-(agent × run) container → back. A real Temporal
// dev server underneath (set TEMPORAL_CLI to skip the download); the
// agent and the pipeline run as separate processes, exactly as they
// would in an installation.
package integration

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	workerplanev1 "github.com/graphene-ci/pipeline/pkg/proto/workerplane/v1"
	"go.temporal.io/api/workflowservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/gopherex/xlog"

	"go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/encoding/protojson"

	"github.com/graphene-ci/graphene/internal/config"
	"github.com/graphene-ci/graphene/internal/server"
	managementv1 "github.com/graphene-ci/graphene/pkg/proto/management/v1"
	"github.com/graphene-ci/graphene/pkg/proto/management/v1/managementv1connect"
	"github.com/graphene-ci/pipeline/pkg/wire"
	"github.com/graphene-ci/temporal-entity/pkg/entdefine"
)

const (
	agentToken = "test-agent-token"
	runToken   = "test-run-token"
	adminToken = "test-admin-token"
	agentId    = "vm-e2e"
	runId      = "run-e2e"
)

func TestFullContour(t *testing.T) {
	if testing.Short() {
		t.Skip("integration test needs a dev server and process builds")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	defer cancel()

	// Temporal underneath — visible only to the server. The tree lives
	// in search attributes: owner, keep-until.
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
		),
	})
	if err != nil {
		t.Fatalf("start dev server: %v", err)
	}
	defer func() { _ = srv.Stop() }()

	// Binaries: the agent from its sibling checkout, the pipeline here.
	if _, err := os.Stat(filepath.Join("..", "..", "agent", "go.mod")); err != nil {
		t.Skip("agent sibling checkout not present")
	}
	bins := t.TempDir()
	agentBin := build(t, bins, "graphene-agent", filepath.Join("..", "..", "agent"), "./cmd/graphene-agent")
	pipelineBin := build(t, bins, "testpipeline", "", "github.com/graphene-ci/graphene/integration/testpipeline")
	ctlBin := build(t, bins, "graphenectl", "", "github.com/graphene-ci/graphene/cmd/graphenectl")

	// The server: one gRPC door (agents + Temporal proxy), one HTTP door.
	doorAddr := freeAddr(t)
	blobDir := t.TempDir()
	// The registry behind the door: what reaches it is what the door let
	// through.
	registryHits := make(chan string, 16)
	registry := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v2/" {
			registryHits <- r.Method + " " + r.URL.Path
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer registry.Close()
	// The traces backend as the door sees it: the spans of the server
	// and of every worker arrive here. A traces backend is also what
	// makes the server observe its own records.
	traces := newTraceCapture(t)
	logs := newLogCapture(t)
	cfg := config.Config{
		RegistryUpstream: registry.URL,
		Listen:           doorAddr,
		TemporalHostPort: srv.FrontendHostPort(),
		Tokens: []config.Token{
			{Token: agentToken, Role: "agent", Namespace: "default", AgentId: agentId},
			{Token: runToken, Role: "run", Namespace: "default"},
			{Token: adminToken, Role: "admin", Namespace: "*"},
		},
		BlobDir:               blobDir,
		OtelTraces:            traces.URL + "/insert/opentelemetry/v1/traces",
		OtelLogs:              logs.URL + "/insert/opentelemetry/v1/logs",
		AgentHeartbeatSeconds: 1,
		SweepSeconds:          2,
		ReapSeconds:           2,
		BurialSeconds:         2,
	}
	applyDefaults(&cfg)
	serverCtx, stopServer := context.WithCancel(ctx)
	defer stopServer()
	serverLog := io.Writer(os.Stderr)
	if dir := os.Getenv("GRAPHENE_E2E_LOGS"); dir != "" {
		if f, err := os.Create(filepath.Join(dir, "server.log")); err == nil { //nolint:gosec // test log dir
			serverLog = f
		}
	}
	serverDone := make(chan error, 1)
	go func() {
		serverDone <- server.Run(serverCtx, cfg, xlog.NewConsole(xlog.WithSink(serverLog)))
	}()
	waitHTTP(t, "http://"+doorAddr+"/healthz")

	// The agent: outbound-only, exec runtime (the "container" is the same
	// pipeline binary in the machine role).
	agentData := t.TempDir()
	if dir := os.Getenv("GRAPHENE_E2E_LOGS"); dir != "" {
		agentData = freshDir(t, filepath.Join(dir, "agent-data"))
	}
	agent := command(ctx, agentBin, nil,
		"GRAPHENE_AGENT_SERVER="+doorAddr,
		"GRAPHENE_AGENT_TOKEN="+agentToken,
		"GRAPHENE_AGENT_ID="+agentId,
		"GRAPHENE_AGENT_INSECURE=1",
		"GRAPHENE_AGENT_DATA_DIR="+agentData,
		"GRAPHENE_AGENT_RUNTIME=exec",
	)
	if err := agent.Start(); err != nil {
		t.Fatalf("start agent: %v", err)
	}
	defer stop(agent)

	// The run worker: the same user binary in the run role, dialing the
	// server's proxy — never Temporal itself.
	markerDir := t.TempDir()
	if dir := os.Getenv("GRAPHENE_E2E_LOGS"); dir != "" {
		markerDir = freshDir(t, filepath.Join(dir, "markers"))
	}
	runWorker := command(ctx, pipelineBin, nil,
		"GRAPHENE_ROLE=run",
		"GRAPHENE_RUN_ID="+runId,
		"GRAPHENE_ADDRESS="+doorAddr,
		"GRAPHENE_NAMESPACE=default",
		"GRAPHENE_TOKEN="+runToken,
		"GRAPHENE_IMAGE="+pipelineBin,
		"GRAPHENE_INSECURE=1",
	)
	if err := runWorker.Start(); err != nil {
		t.Fatalf("start run worker: %v", err)
	}
	defer stop(runWorker)

	// Start the run through the server API — the only door.
	// The library-kind leg needs the host's docker daemon — the volume
	// entity's lifecycle activities run against it.
	if exec.Command("docker", "version").Run() != nil {
		t.Skip("integration contour needs a docker daemon (the library-kind leg)")
	}
	volumeName := "graphene-e2e-" + runId
	t.Cleanup(func() { _ = exec.Command("docker", "volume", "rm", "-f", volumeName).Run() })
	paramsJSON, _ := json.Marshal(map[string]any{
		"agentId":    agentId,
		"markerDir":  markerDir,
		"keep":       3 * time.Second,
		"volumeName": volumeName, "artifactName": "e2e-report", "hold": time.Duration(0),
	})
	params := base64.StdEncoding.EncodeToString(paramsJSON)
	// The run starts through the CONNECT port — the browser-facing
	// management plane speaks plain JSON POSTs.
	body, _ := json.Marshal(map[string]any{
		"runId":    runId,
		"pipeline": "e2e",
		"params":   params,
	})
	resp := doJSON(ctx, t, http.MethodPost,
		"http://"+doorAddr+"/graphene.management.v1.RunsAPI/StartRun", adminToken, body)
	if resp.StatusCode != http.StatusOK {
		raw, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		t.Fatalf("start run: %s: %s", resp.Status, raw)
	}
	_ = resp.Body.Close()

	//nolint:errcheck,gosec // debug hook, best effort
	if dir := os.Getenv("GRAPHENE_E2E_LOGS"); dir != "" {
		go func() {
			time.Sleep(45 * time.Second)
			f, _ := os.Create(filepath.Join(dir, "history.log"))
			defer f.Close()
			for _, kind := range []enums.TaskQueueType{enums.TASK_QUEUE_TYPE_WORKFLOW, enums.TASK_QUEUE_TYPE_ACTIVITY} {
				tq, tqErr := srv.Client().DescribeTaskQueue(ctx, "agent/"+agentId+"/run/run/"+runId, kind)
				fmt.Fprintf(f, "TASKQUEUE %v err=%v %v\n", kind, tqErr, tq.String())
			}
			it := srv.Client().GetWorkflowHistory(ctx, "run/"+runId, "", false, 0)
			for it.HasNext() {
				ev, err := it.Next()
				if err != nil {
					fmt.Fprintln(f, "ERR", err)
					return
				}
				fmt.Fprintf(f, "%d %s %s\n", ev.GetEventId(), ev.GetEventType(), ev.String()[:min(300, len(ev.String()))])
			}
		}()
	}

	// The run completes: agent declared and connected, container ensured
	// on first touch, activities executed inside the agent-hosted
	// process, capability published and required, selection fanned out,
	// artifact uploaded and attached, stand transfer done, cleanup ran.
	awaitStatus(ctx, t, doorAddr, "completed")

	// Labels: the agent record is selectable by its user label through
	// the visibility pushdown, and carries the system marker of the run
	// that created it. Asked at once: the run's end hands the agent to
	// the stand for three seconds only.
	// Labels: the agent record is selectable by its user label through
	// the visibility pushdown, and carries the system marker of the run
	// that created it.
	listBody, _ := json.Marshal(map[string]any{
		"selector": map[string]any{"kind": "agent", "labels": map[string]string{"role": "e2e"}},
	})
	listResp := doJSON(ctx, t, http.MethodPost,
		"http://"+doorAddr+"/graphene.management.v1.ResourcesAPI/List", adminToken, listBody)
	var listOut struct {
		Resources []struct {
			Ref    string            `json:"ref"`
			Labels map[string]string `json:"labels"`
			Flows  []struct {
				To string `json:"to"`
			} `json:"flows"`
		} `json:"resources"`
	}
	if err := json.NewDecoder(listResp.Body).Decode(&listOut); err != nil {
		t.Fatalf("decode list: %v", err)
	}
	_ = listResp.Body.Close()
	if len(listOut.Resources) != 1 || listOut.Resources[0].Ref != "agent/"+agentId {
		t.Fatalf("label selection: want [agent/%s], got %+v", agentId, listOut.Resources)
	}
	if got := listOut.Resources[0].Labels[wire.LabelRun]; got != runId {
		t.Fatalf("system label %s: want %q, got %q (labels %v)",
			wire.LabelRun, runId, got, listOut.Resources[0].Labels)
	}
	// Its sixty declared edges are past Temporal's limit on an attribute,
	// which ends a record: it lived, and its row has them all.
	peers := 0
	for _, f := range listOut.Resources[0].Flows {
		if strings.HasPrefix(f.To, "docker/"+runId+"-storage-") {
			peers++
		}
	}
	if peers != 60 {
		t.Fatalf("the agent's row carries %d of its 60 declared edges", peers)
	}

	// One run is one trace: the server's own client started the run — the
	// start span is its root — and the run worker continued that trace.
	traces.awaitTrace(t, "e2e")
	// The machine's own label is on what its executor and its agent ship.
	awaitTrue(ctx, t, "the machine's label on its executor's spans", func() bool { return traces.role(agentId) == "e2e" })
	awaitTrue(ctx, t, "the machine's label on its agent's log", func() bool { return logs.role(agentId) == "e2e" })

	// Deleting a run that is over finishes what it left behind instead of
	// refusing: a run whose teardown hung could once never be ended
	// through the API.
	if resp := doJSON(ctx, t, http.MethodPost,
		"http://"+doorAddr+"/graphene.management.v1.ResourcesAPI/Delete", adminToken,
		[]byte(`{"ref":"run/`+runId+`"}`)); resp.StatusCode != http.StatusOK {
		raw, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		t.Fatalf("delete the finished run: %s: %s", resp.Status, raw)
	} else {
		_ = resp.Body.Close()
	}

	// A service account's issued token reaches the registry door through
	// its bindings, like every API door: developer in "default" may push
	// default's images, not another namespace's; a token nobody issued
	// gets the docker challenge.
	sysApply := func(kind, name string, spec any) {
		raw, _ := json.Marshal(spec)
		body, _ := json.Marshal(map[string]any{"kind": kind, "id": name, "spec": base64.StdEncoding.EncodeToString(raw)})
		req, _ := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+doorAddr+"/graphene.management.v1.ResourcesAPI/Apply", bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+adminToken)
		req.Header.Set("X-Graphene-Namespace", "graphene-system")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("apply %s/%s: %v", kind, name, err)
		}
		raw, _ = io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("apply %s/%s: %s %s", kind, name, resp.Status, raw)
		}
	}
	sysApply("serviceaccount", "pusher", map[string]any{"description": "contour"})
	sysApply("rolebinding", "pusher-dev", map[string]any{"role": "developer", "subjects": []map[string]string{{"kind": "sa", "name": "pusher"}}, "namespace": "default"})
	issueBody, _ := json.Marshal(map[string]any{"account": "pusher"})
	issueReq, _ := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+doorAddr+"/graphene.management.v1.RbacAPI/IssueToken", bytes.NewReader(issueBody))
	issueReq.Header.Set("Content-Type", "application/json")
	issueReq.Header.Set("Authorization", "Bearer "+adminToken)
	issueReq.Header.Set("X-Graphene-Namespace", "graphene-system")
	issueResp, err := http.DefaultClient.Do(issueReq)
	if err != nil {
		t.Fatalf("issue token: %v", err)
	}
	var issued struct {
		Token string `json:"token"`
	}
	_ = json.NewDecoder(issueResp.Body).Decode(&issued)
	_ = issueResp.Body.Close()
	if issued.Token == "" {
		t.Fatalf("issue token: %s", issueResp.Status)
	}
	registryCall := func(method, path, token string) int {
		req, _ := http.NewRequestWithContext(ctx, method, "http://"+doorAddr+path, nil)
		req.SetBasicAuth("token", token)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("%s %s: %v", method, path, err)
		}
		_ = resp.Body.Close()
		return resp.StatusCode
	}
	saStart := time.Now()
	awaitTrue(ctx, t, "service account pushes through the registry door", func() bool {
		return registryCall(http.MethodPut, "/v2/default/e2e/manifests/sa", issued.Token) == http.StatusOK
	})
	t.Logf("service account admitted after %s", time.Since(saStart))
	if got := <-registryHits; got != "PUT /v2/default/e2e/manifests/sa" {
		t.Fatalf("registry saw %q", got)
	}
	if code := registryCall(http.MethodGet, "/v2/", issued.Token); code != http.StatusOK {
		t.Fatalf("registry ping with the account's token: %d", code)
	}
	if code := registryCall(http.MethodGet, "/v2/elsewhere/e2e/manifests/sa", issued.Token); code != http.StatusForbidden {
		t.Fatalf("another namespace's image: %d, want 403", code)
	}
	if code := registryCall(http.MethodGet, "/v2/default/e2e/manifests/sa", "never-issued"); code != http.StatusUnauthorized {
		t.Fatalf("a token nobody issued: %d, want 401", code)
	}

	// The same token on the native gRPC door: the pipeline surface a
	// binding opens answers, the rest of the door does not.
	conn, err := grpc.NewClient(doorAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	saCtx := metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+issued.Token, "x-graphene-namespace", "default")
	if _, err := workerplanev1.NewManifestAPIClient(conn).GetPipeline(saCtx, &workerplanev1.GetPipelineRequest{PipelineId: "e2e"}); err != nil {
		t.Fatalf("service account reads its pipeline over gRPC: %v", err)
	}
	if _, err := workerplanev1.NewSecretsAPIClient(conn).GetSecret(saCtx, &workerplanev1.GetSecretRequest{Name: "x"}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("secrets over gRPC with a binding: %v, want PermissionDenied", err)
	}
	if _, err := workflowservice.NewWorkflowServiceClient(conn).DescribeNamespace(saCtx, &workflowservice.DescribeNamespaceRequest{Namespace: "default"}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("the Temporal proxy with a binding: %v, want PermissionDenied", err)
	}
	elsewhere := metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+issued.Token, "x-graphene-namespace", "elsewhere")
	if _, err := workerplanev1.NewManifestAPIClient(conn).GetPipeline(elsewhere, &workerplanev1.GetPipelineRequest{PipelineId: "e2e"}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("another namespace over gRPC: %v, want PermissionDenied", err)
	}
	never := metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer never-issued")
	if _, err := workerplanev1.NewManifestAPIClient(conn).GetPipeline(never, &workerplanev1.GetPipelineRequest{PipelineId: "e2e"}); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("a token nobody issued over gRPC: %v, want Unauthenticated", err)
	}

	// The pipeline entity's history as THIS version wrote it — the
	// golden fixture a later version must replay (see
	// internal/pipelineflow/replay_test.go). Recorded from an older
	// checkout, never from the version under test.
	if out := os.Getenv("GRAPHENE_DUMP_PIPELINE_HISTORY"); out != "" {
		var hist historypb.History
		it := srv.Client().GetWorkflowHistory(ctx, "pipeline/e2e", "", false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		for it.HasNext() {
			ev, err := it.Next()
			if err != nil {
				t.Fatalf("pipeline history: %v", err)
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
		t.Logf("pipeline history: %d events -> %s", len(hist.Events), out)
	}

	// A run id names ONE logical execution in every state. The same
	// request again — the caller's answer was lost and it asks again —
	// is THIS run, closed as it is: nothing starts twice. Another
	// request under the spent id is a conflict, never a second
	// execution. And a run that never was is absent — and only that
	// reads as absent.
	startAgain := func(body []byte) (int, map[string]any) {
		resp := doJSON(ctx, t, http.MethodPost,
			"http://"+doorAddr+"/graphene.management.v1.RunsAPI/StartRun", adminToken, body)
		defer func() { _ = resp.Body.Close() }()
		var out map[string]any
		_ = json.NewDecoder(resp.Body).Decode(&out)
		return resp.StatusCode, out
	}
	if code, out := startAgain(body); code != http.StatusOK || out["decision"] != "exists" || out["runId"] != runId {
		t.Fatalf("replayed start: %d %v, want 200 decision=exists runId=%s", code, out, runId)
	}
	otherParams, _ := json.Marshal(map[string]any{
		"agentId": agentId, "markerDir": markerDir, "keep": time.Second, "volumeName": volumeName,
		"artifactName": "e2e-report", "hold": time.Duration(0),
	})
	otherBody, _ := json.Marshal(map[string]any{"runId": runId, "pipeline": "e2e", "params": base64.StdEncoding.EncodeToString(otherParams)})
	if code, out := startAgain(otherBody); code != http.StatusConflict {
		t.Fatalf("another request under the spent id: %d %v, want 409", code, out)
	}
	unknown, _ := json.Marshal(map[string]string{"runId": runId + "-never"})
	if resp := doJSON(ctx, t, http.MethodPost, "http://"+doorAddr+"/graphene.management.v1.RunsAPI/GetRun", adminToken, unknown); resp.StatusCode != http.StatusNotFound {
		_ = resp.Body.Close()
		t.Fatalf("a run that never was: %s, want 404", resp.Status)
	} else {
		_ = resp.Body.Close()
	}

	// Observe: dimension 2 — the run's translated history through the
	// door, with payloads (history is secret-free by construction).
	observed := observeEvents(ctx, t, doorAddr, "run/"+runId)
	if !observed["run-completed"] {
		t.Fatalf("events stream misses run-completed: %v", observed)
	}
	if !observed["activity:server.agent.declare"] {
		t.Fatalf("events stream misses the declare activity: %v", observed)
	}
	// Dimension 2 of an ENTITY: the agent record's own history carries
	// its commands.
	agentEvents := observeEvents(ctx, t, doorAddr, "agent/"+agentId)
	if !agentEvents["command-received"] {
		t.Fatalf("agent entity history misses commands: %v", agentEvents)
	}

	for _, marker := range []string{"on-machine", "action", "fan-out"} {
		if _, err := os.Stat(filepath.Join(markerDir, marker)); err != nil { //nolint:gosec // test dir
			t.Fatalf("expected marker %s: %v", marker, err)
		}
	}
	// The machine code ran in the agent-hosted process, not the worker.
	raw, err := os.ReadFile(filepath.Join(markerDir, "on-machine")) //nolint:gosec // test tempdir
	if err != nil {
		t.Fatal(err)
	}
	if want := fmt.Sprintf("pid=%d", runWorker.Process.Pid); string(raw) == want {
		t.Fatalf("machine code ran inside the run worker (pid %d)", runWorker.Process.Pid)
	}

	// The artifact's bytes reached the blob store; the stand TTL then
	// collects the record and its finalizer deletes the bytes.
	awaitTrue(ctx, t, "stand TTL sweep of the artifact", func() bool {
		left, _ := filepath.Glob(filepath.Join(blobDir, "default", "artifacts", "*", "*"))
		return len(left) == 0
	})

	// The library kind lived the entity life: the docker volume was
	// really made on the machine, its record joined the tree, and the
	// stand's cascade removed both the record and the volume.
	awaitTrue(ctx, t, "stand TTL cascade of the docker volume", func() bool {
		return exec.Command("docker", "volume", "inspect", volumeName).Run() != nil
	})

	// Cleanup stopped the machine container: the agent's state drains.
	awaitTrue(ctx, t, "machine container stopped", func() bool {
		entries, err := os.ReadDir(filepath.Join(agentData, "state"))
		return err == nil && len(entries) == 0
	})

	// A run that dies WITHOUT its teardown — Temporal ends a run at its
	// history limit exactly so, from outside — has its leftovers taken
	// down by the server's tick, not left running for a hand delete: a
	// volume the run owned, on the run's machine.
	killed := "run-e2e-killed"
	killedVolume := "graphene-e2e-killed-" + runId
	t.Cleanup(func() { _ = exec.Command("docker", "volume", "rm", "-f", killedVolume).Run() })
	killedWorker := command(ctx, pipelineBin, nil,
		"GRAPHENE_ROLE=run",
		"GRAPHENE_RUN_ID="+killed,
		"GRAPHENE_ADDRESS="+doorAddr,
		"GRAPHENE_NAMESPACE=default",
		"GRAPHENE_TOKEN="+runToken,
		"GRAPHENE_IMAGE="+pipelineBin,
		"GRAPHENE_INSECURE=1",
	)
	var killedWorkerLog bytes.Buffer
	killedWorker.Stderr = &killedWorkerLog
	if err := killedWorker.Start(); err != nil {
		t.Fatalf("start the second run worker: %v", err)
	}
	defer stop(killedWorker)
	// What the stalled run was doing, for the failure message.
	tail := func() string {
		var last []string
		hist := srv.Client().GetWorkflowHistory(ctx, "run/"+killed, "", false, 0)
		for hist.HasNext() {
			event, err := hist.Next()
			if err != nil {
				break
			}
			attrs := event.GetActivityTaskScheduledEventAttributes()
			last = append(last, fmt.Sprintf("%s %s", event.GetEventType().String(), attrs.GetActivityType().GetName()))
			if len(last) > 14 {
				last = last[1:]
			}
		}
		return strings.Join(last, "\n  ") + "\n--- open entity records:\n  " + strings.Join(openEntities(ctx, srv), "\n  ") +
			"\n--- stand:\n  " + pending(ctx, srv, "stand/e2e") + "\n--- agent:\n  " + pending(ctx, srv, "agent/"+agentId) + "\n--- run:\n  " + pending(ctx, srv, "run/"+killed) +
			"\n--- run worker:\n" + tailOf(killedWorkerLog.String(), 3000)
	}
	killedParams, _ := json.Marshal(map[string]any{
		"agentId": agentId, "markerDir": t.TempDir(), "keep": 3 * time.Second,
		"volumeName": killedVolume, "artifactName": "e2e-report-killed", "hold": 10 * time.Minute,
	})
	killedBody, _ := json.Marshal(map[string]any{
		"runId": killed, "pipeline": "e2e", "params": base64.StdEncoding.EncodeToString(killedParams),
	})
	if resp := doJSON(ctx, t, http.MethodPost,
		"http://"+doorAddr+"/graphene.management.v1.RunsAPI/StartRun", adminToken, killedBody); resp.StatusCode != http.StatusOK {
		raw, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		t.Fatalf("start the run to be killed: %s: %s", resp.Status, raw)
	} else {
		_ = resp.Body.Close()
	}
	recordsOf := func(kind, name string) []string {
		body, _ := json.Marshal(map[string]any{"selector": map[string]any{"kind": kind}})
		resp := doJSON(ctx, t, http.MethodPost, "http://"+doorAddr+"/graphene.management.v1.ResourcesAPI/List", adminToken, body)
		defer func() { _ = resp.Body.Close() }()
		var out struct {
			Resources []struct {
				Ref string `json:"ref"`
			} `json:"resources"`
		}
		if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
			t.Fatalf("decode list: %v", err)
		}
		var refs []string
		for _, r := range out.Resources {
			if strings.Contains(r.Ref, name) {
				refs = append(refs, r.Ref)
			}
		}
		return refs
	}
	// The run reaches its hold: its volume record exists.
	waitCtx, cancelWait := context.WithTimeout(ctx, 90*time.Second)
	defer cancelWait()
	volumes := func() string {
		inspect := "present"
		if err := exec.Command("docker", "volume", "inspect", killedVolume).Run(); err != nil {
			inspect = "absent: " + err.Error()
		}
		listed, _ := exec.Command("docker", "volume", "ls", "--format", "{{.Name}}").Output()
		var mine []string
		for _, v := range strings.Split(strings.TrimSpace(string(listed)), "\n") {
			if strings.Contains(v, "e2e") {
				mine = append(mine, v)
			}
		}
		body, _ := json.Marshal(map[string]any{})
		resp := doJSON(ctx, t, http.MethodPost, "http://"+doorAddr+"/graphene.management.v1.ResourcesAPI/List", adminToken, body)
		var all struct {
			Resources []struct {
				Ref   string `json:"ref"`
				Phase string `json:"phase"`
			} `json:"resources"`
		}
		_ = json.NewDecoder(resp.Body).Decode(&all)
		_ = resp.Body.Close()
		var described []string
		for _, r := range all.Resources {
			described = append(described, r.Ref+" "+r.Phase)
		}
		return fmt.Sprintf("docker volume %s; e2e volumes on the daemon %v; records: %v", inspect, mine, described)
	}
	awaiting(waitCtx, t, func() string { return volumes() + "\n" + tail() }, "the run to be killed owns its volume record", func() bool {
		return exec.Command("docker", "volume", "inspect", killedVolume).Run() == nil && len(recordsOf("docker-volume", killedVolume)) == 1
	})
	// What Temporal does at the history limit: the run ends from outside,
	// and nothing of its own teardown runs.
	if err := srv.Client().TerminateWorkflow(ctx, "run/"+killed, "", "Workflow history count exceeds limit."); err != nil {
		t.Fatalf("end the run as the history limit does: %v", err)
	}
	awaiting(waitCtx, t, tail, "the server's sweep took the dead run's volume record down", func() bool {
		return len(recordsOf("docker-volume", killedVolume)) == 0
	})
	awaitTrue(ctx, t, "the dead run's docker volume is gone from the machine", func() bool {
		return exec.Command("docker", "volume", "inspect", killedVolume).Run() != nil
	})
	// …and its machine last: the executor is reaped by the tick that
	// finds the run over and its queue empty. Awaited, or the executor
	// outlives the contour.
	awaitTrue(ctx, t, "the dead run's executor is stopped", func() bool {
		entries, err := os.ReadDir(filepath.Join(agentData, "state"))
		if err != nil {
			return false
		}
		for _, entry := range entries {
			if strings.Contains(entry.Name(), killed) {
				return false
			}
		}
		return true
	})

	// A run nobody serves cannot carry a cancel out: no worker ever takes
	// a task of its workflow, and a cancel is one — Temporal accepts it
	// and the run stays "running" for good (one sat three months on
	// production). Cancelled or deleted through the API, such a run is
	// ended on the spot.
	for _, how := range []struct{ name, api, body string }{
		{"run-e2e-unserved-cancel", "RunsAPI/CancelRun", `{"runId":"run-e2e-unserved-cancel"}`},
		{"run-e2e-unserved-delete", "ResourcesAPI/Delete", `{"ref":"run/run-e2e-unserved-delete"}`},
	} {
		unservedParams, _ := json.Marshal(map[string]any{
			"agentId": agentId, "markerDir": t.TempDir(), "keep": time.Second,
			"volumeName": "graphene-" + how.name + "-" + runId, "artifactName": "e2e-report-unserved", "hold": time.Duration(0),
		})
		start, _ := json.Marshal(map[string]any{"runId": how.name, "pipeline": "e2e", "params": base64.StdEncoding.EncodeToString(unservedParams)})
		if resp := doJSON(ctx, t, http.MethodPost,
			"http://"+doorAddr+"/graphene.management.v1.RunsAPI/StartRun", adminToken, start); resp.StatusCode != http.StatusOK {
			raw, _ := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			t.Fatalf("start the unserved run: %s: %s", resp.Status, raw)
		} else {
			_ = resp.Body.Close()
		}
		if resp := doJSON(ctx, t, http.MethodPost,
			"http://"+doorAddr+"/graphene.management.v1."+how.api, adminToken, []byte(how.body)); resp.StatusCode != http.StatusOK {
			raw, _ := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			t.Fatalf("%s the unserved run: %s: %s", how.api, resp.Status, raw)
		} else {
			_ = resp.Body.Close()
		}
		awaitTrue(ctx, t, "the unserved run "+how.name+" is ended", func() bool {
			resp := doJSON(ctx, t, http.MethodPost,
				"http://"+doorAddr+"/graphene.management.v1.RunsAPI/GetRun", adminToken, []byte(`{"runId":"`+how.name+`"}`))
			defer func() { _ = resp.Body.Close() }()
			var out struct {
				Status string `json:"status"`
			}
			return json.NewDecoder(resp.Body).Decode(&out) == nil && out.Status == "terminated"
		})
	}

	// A stand that is over with records still alive — buried, or ended
	// without its cleanup — has them taken down by the server's tick, as
	// a dead run has, bytes included. On production one stand held 521
	// artifact records for three months behind it.
	deadStand, deadStandVolume := "run-e2e-dead-stand", "graphene-e2e-dead-stand-"+runId
	t.Cleanup(func() { _ = exec.Command("docker", "volume", "rm", "-f", deadStandVolume).Run() })
	deadStandWorker := command(ctx, pipelineBin, nil,
		"GRAPHENE_ROLE=run",
		"GRAPHENE_RUN_ID="+deadStand,
		"GRAPHENE_ADDRESS="+doorAddr,
		"GRAPHENE_NAMESPACE=default",
		"GRAPHENE_TOKEN="+runToken,
		"GRAPHENE_IMAGE="+pipelineBin,
		"GRAPHENE_INSECURE=1",
	)
	if err := deadStandWorker.Start(); err != nil {
		t.Fatalf("start the dead stand's run worker: %v", err)
	}
	defer stop(deadStandWorker)
	deadStandParams, _ := json.Marshal(map[string]any{
		"agentId": agentId, "markerDir": t.TempDir(), "keep": time.Hour,
		"volumeName": deadStandVolume, "artifactName": "e2e-report-dead-stand", "hold": time.Duration(0),
	})
	deadStandBody, _ := json.Marshal(map[string]any{
		"runId": deadStand, "pipeline": "e2e", "params": base64.StdEncoding.EncodeToString(deadStandParams),
	})
	if resp := doJSON(ctx, t, http.MethodPost,
		"http://"+doorAddr+"/graphene.management.v1.RunsAPI/StartRun", adminToken, deadStandBody); resp.StatusCode != http.StatusOK {
		raw, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		t.Fatalf("start the run whose stand dies: %s: %s", resp.Status, raw)
	} else {
		_ = resp.Body.Close()
	}
	awaitTrue(ctx, t, "the run whose stand dies completed and handed its records to the stand", func() bool {
		return runHasStatus(ctx, t, doorAddr, deadStand, "completed") &&
			len(recordsOf("docker-volume", deadStandVolume)) == 1 &&
			len(recordsOf("artifact", "e2e-report-dead-stand")) == 1
	})
	// The run is over and took its own artifact of the same content along;
	// the one on the stand still has its bytes.
	awaitTrue(ctx, t, "the run's twin artifact is gone", func() bool {
		return len(recordsOf("artifact", "e2e-report-dead-stand-twin")) == 0
	})
	if left, _ := filepath.Glob(filepath.Join(blobDir, "default", "artifacts", "*", "*")); len(left) != 1 {
		t.Fatalf("one artifact is left, with %d files: %v", len(left), left)
	}
	// The stand ends from outside, without its cleanup — as one that
	// cannot replay its history is buried, or as one that crashed.
	if err := srv.Client().TerminateWorkflow(ctx, "stand/e2e", "", "ended without its cleanup"); err != nil {
		t.Fatalf("end the stand as a dead one: %v", err)
	}
	// Awaited together with the run's own executor, or it outlives the
	// contour: the reaper stops it on a tick after the run is over.
	awaitTrue(ctx, t, "the dead stand's records are taken down with their bytes", func() bool {
		left, _ := filepath.Glob(filepath.Join(blobDir, "default", "artifacts", "*", "*"))
		return len(recordsOf("docker-volume", deadStandVolume)) == 0 &&
			len(recordsOf("artifact", "e2e-report-dead-stand")) == 0 &&
			len(left) == 0 &&
			exec.Command("docker", "volume", "inspect", deadStandVolume).Run() != nil &&
			!agentServes(agentData, deadStand)
	})

	// A stand that cannot run is deleted all the same, by the person's
	// own way in: graphenectl. It reads the record first, and the door
	// asks a stand whether it is leased; a stand whose history does not
	// replay under the current code cannot answer either. The client
	// goes on, the stand holds no lease then, and its delete buries it.
	// On production one such stand refused its delete twice: once in the
	// client, once in the door, each proven too narrow to see it.
	const brickedStand, brickQueue = "stand/e2e-brick", "brick"
	brickWorker := func(replaying bool) worker.Worker {
		w := worker.New(srv.Client(), brickQueue, worker.Options{StickyScheduleToStartTimeout: 0})
		if replaying {
			w.RegisterWorkflowWithOptions(brickyReplayed, workflow.RegisterOptions{Name: "bricky"})
			return w
		}
		w.RegisterWorkflowWithOptions(brickyWritten, workflow.RegisterOptions{Name: "bricky"})
		w.RegisterActivityWithOptions(func(context.Context) error { return nil }, activity.RegisterOptions{Name: "bricky.step"})
		return w
	}
	writer := brickWorker(false)
	if err := writer.Start(); err != nil {
		t.Fatal(err)
	}
	if _, err := srv.Client().ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: brickedStand, TaskQueue: brickQueue}, "bricky"); err != nil {
		t.Fatal(err)
	}
	awaitTrue(ctx, t, "the stand to be bricked reached its wait", func() bool {
		return historyEvents(ctx, srv.Client(), brickedStand) >= 20
	})
	writer.Stop()
	reader := brickWorker(true)
	if err := reader.Start(); err != nil {
		t.Fatal(err)
	}
	defer reader.Stop()
	awaitTrue(ctx, t, "the stand's history failed to replay", func() bool {
		if historyFailedToReplay(ctx, srv.Client(), brickedStand) {
			return true
		}
		_ = srv.Client().SignalWorkflow(ctx, brickedStand, "", "wake", nil)
		time.Sleep(time.Second)
		return false
	})
	ctlConfig := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(ctlConfig, []byte(fmt.Sprintf(
		"current: e2e\ncontexts:\n  e2e:\n    server: %s\n    token: %s\n    namespace: default\n    insecure: true\n",
		doorAddr, adminToken)), 0o600); err != nil {
		t.Fatal(err)
	}
	ctl := exec.CommandContext(ctx, ctlBin, "--config", ctlConfig, "delete", "--wait", brickedStand) //nolint:gosec // test runs the client it just built
	if out, err := ctl.CombinedOutput(); err != nil {
		t.Fatalf("graphenectl delete the stand that cannot run: %v\n%s", err, out)
	} else if !strings.Contains(string(out), brickedStand+": deleted") {
		t.Fatalf("graphenectl delete the stand that cannot run said: %s", out)
	}
	d, err := srv.Client().DescribeWorkflowExecution(ctx, brickedStand, "")
	if err != nil {
		t.Fatal(err)
	}
	if got := d.GetWorkflowExecutionInfo().GetStatus(); got != enums.WORKFLOW_EXECUTION_STATUS_TERMINATED {
		t.Fatalf("the stand that cannot run is %s after its delete, want TERMINATED", got)
	}

	// The stop is the price of every restart: nothing the door held may
	// hold the process — the server is one pod by design, and for as
	// long as it stops no agent, executor or console reaches anything.
	began := time.Now()
	stopServer()
	<-serverDone
	stopped := time.Since(began)
	t.Logf("MEASURE the server stopped in %s", stopped)
	if stopped > stopBound {
		t.Errorf("the server took %s to stop, more than %s", stopped, stopBound)
	}
}

// stopBound is what a stop may cost at most: the drain's grace for work
// in flight and the final export of telemetry, never a wait for the
// clients to let go. With nothing in flight it is milliseconds.
const stopBound = 10 * time.Second

func build(t *testing.T, dir, name, workdir, pkg string) string {
	t.Helper()
	out := filepath.Join(dir, name)
	cmd := exec.Command("go", "build", "-o", out, pkg) //nolint:gosec // test builds fixed packages
	cmd.Dir = workdir
	cmd.Env = os.Environ()
	if raw, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build %s: %v: %s", pkg, err, raw)
	}
	return out
}

func command(ctx context.Context, bin string, args []string, env ...string) *exec.Cmd {
	cmd := exec.CommandContext(ctx, bin, args...) //nolint:gosec // test runs binaries it just built
	cmd.Env = append(os.Environ(), env...)
	out := os.Stderr
	if dir := os.Getenv("GRAPHENE_E2E_LOGS"); dir != "" {
		//nolint:gosec // test log dir
		f, err := os.OpenFile(filepath.Join(dir, filepath.Base(bin)+".log"),
			os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
		if err == nil {
			out = f
		}
	}
	cmd.Stdout = out
	cmd.Stderr = out
	return cmd
}

func stop(cmd *exec.Cmd) {
	if cmd.Process != nil {
		_ = cmd.Process.Kill()
		_, _ = cmd.Process.Wait()
	}
}

func freeAddr(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	_ = l.Close()
	return addr
}

func doJSON(ctx context.Context, t *testing.T, method, url, token string, body []byte) *http.Response {
	t.Helper()
	req, err := http.NewRequestWithContext(ctx, method, url, bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	return resp
}

func waitHTTP(t *testing.T, url string) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		resp, err := http.Get(url) //nolint:gosec,noctx // local test URL
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatal("server HTTP never came up")
}

func awaitStatus(ctx context.Context, t *testing.T, doorAddr, want string) {
	t.Helper()
	body, _ := json.Marshal(map[string]string{"runId": runId})
	awaitTrue(ctx, t, "run status "+want, func() bool {
		resp := doJSON(ctx, t, http.MethodPost,
			"http://"+doorAddr+"/graphene.management.v1.RunsAPI/GetRun", adminToken, body)
		defer func() { _ = resp.Body.Close() }()
		var status struct {
			Status string `json:"status"`
		}
		if json.NewDecoder(resp.Body).Decode(&status) != nil {
			return false
		}
		if status.Status == "failed" || status.Status == "terminated" {
			// Surface the workflow's own error before dying.
			resBody, _ := json.Marshal(map[string]string{"runId": runId})
			resResp := doJSON(ctx, t, http.MethodPost,
				"http://"+doorAddr+"/graphene.management.v1.RunsAPI/RunResult", adminToken, resBody)
			raw, _ := io.ReadAll(resResp.Body)
			_ = resResp.Body.Close()
			t.Fatalf("run reached %s: %s", status.Status, raw)
		}
		return status.Status == want
	})
}

func awaitTrue(ctx context.Context, t *testing.T, what string, cond func() bool) {
	t.Helper()
	for {
		if cond() {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("timed out waiting for %s", what)
		case <-time.After(500 * time.Millisecond):
		}
	}
}

// applyDefaults mirrors config.Load's defaulting for a hand-built config.
func applyDefaults(cfg *config.Config) {
	if cfg.External == "" {
		cfg.External = cfg.Listen
	}
	if cfg.AgentHeartbeatSeconds == 0 {
		cfg.AgentHeartbeatSeconds = 15
	}
	cfg.AgentHeartbeat = time.Duration(cfg.AgentHeartbeatSeconds) * time.Second
	if cfg.TemporalNamespace == "" {
		cfg.TemporalNamespace = "default"
	}
	if cfg.SweepSeconds == 0 {
		cfg.SweepSeconds = 30
	}
	if cfg.ReapSeconds == 0 {
		cfg.ReapSeconds = 10
	}
}

// observeEvents drains ObserveAPI.Events for a ref and returns the seen
// kinds (activities also as "activity:<subject>").
func observeEvents(ctx context.Context, t *testing.T, doorAddr, ref string) map[string]bool {
	t.Helper()
	client := managementv1connect.NewObserveAPIClient(
		&http.Client{Transport: bearerTransport{token: adminToken}},
		"http://"+doorAddr)
	stream, err := client.Events(ctx, connect.NewRequest(&managementv1.EventsRequest{Ref: ref}))
	if err != nil {
		t.Fatalf("events %s: %v", ref, err)
	}
	seen := map[string]bool{}
	for stream.Receive() {
		ev := stream.Msg()
		seen[ev.GetKind()] = true
		if ev.GetSubject() != "" && strings.HasPrefix(ev.GetKind(), "activity-") {
			seen["activity:"+ev.GetSubject()] = true
		}
	}
	if err := stream.Err(); err != nil {
		t.Fatalf("events %s stream: %v", ref, err)
	}
	return seen
}

type bearerTransport struct{ token string }

func (b bearerTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	req.Header.Set("Authorization", "Bearer "+b.token)
	return http.DefaultTransport.RoundTrip(req)
}

// agentServes reports whether the agent still keeps a container of the
// run.
func agentServes(agentData, runId string) bool {
	entries, err := os.ReadDir(filepath.Join(agentData, "state"))
	if err != nil {
		return true // unknown: keep waiting
	}
	for _, entry := range entries {
		if strings.Contains(entry.Name(), runId) {
			return true
		}
	}
	return false
}

// A record is bricked by new code on an old history, as a stand on
// production was: the worker that wrote the history ran one workflow,
// the worker that follows — a server after an upgrade — runs another
// under the same name, and its first command is of another kind than
// the history's. The SDK matches commands by kind: a timer where the
// history has an activity does not replay.
func brickyWritten(ctx workflow.Context) error {
	actx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: 2 * time.Second})
	for range 3 {
		if err := workflow.ExecuteActivity(actx, "bricky.step").Get(ctx, nil); err != nil {
			return err
		}
	}
	return workflow.Sleep(ctx, time.Hour)
}

func brickyReplayed(ctx workflow.Context) error {
	return workflow.Sleep(ctx, time.Hour)
}

func historyEvents(ctx context.Context, cl client.Client, workflowId string) int64 {
	d, err := cl.DescribeWorkflowExecution(ctx, workflowId, "")
	if err != nil {
		return 0
	}
	return d.GetWorkflowExecutionInfo().GetHistoryLength()
}

// historyFailedToReplay reports a workflow task of the record that
// failed for a cause no retry mends, with none completed after it.
func historyFailedToReplay(ctx context.Context, cl client.Client, workflowId string) bool {
	it := cl.GetWorkflowHistory(ctx, workflowId, "", false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	var failed, completed bool
	for it.HasNext() {
		ev, err := it.Next()
		if err != nil {
			return false
		}
		kind := ev.GetEventType()
		if kind == enums.EVENT_TYPE_WORKFLOW_TASK_COMPLETED {
			failed, completed = false, true
		}
		if failedTask := kind == enums.EVENT_TYPE_WORKFLOW_TASK_FAILED; failedTask {
			cause := ev.GetWorkflowTaskFailedEventAttributes().GetCause()
			completed = false
			failed = cause == enums.WORKFLOW_TASK_FAILED_CAUSE_NON_DETERMINISTIC_ERROR
		}
	}
	return failed && !completed
}

// runHasStatus reads a run's status through the door.
func runHasStatus(ctx context.Context, t *testing.T, doorAddr, runId, want string) bool {
	t.Helper()
	body, _ := json.Marshal(map[string]string{"runId": runId})
	resp := doJSON(ctx, t, http.MethodPost, "http://"+doorAddr+"/graphene.management.v1.RunsAPI/GetRun", adminToken, body)
	defer func() { _ = resp.Body.Close() }()
	var out struct {
		Status string `json:"status"`
	}
	return json.NewDecoder(resp.Body).Decode(&out) == nil && out.Status == want
}

// awaiting is awaitTrue that says what the run was doing when it did
// not happen.
func awaiting(ctx context.Context, t *testing.T, diagnose func() string, what string, cond func() bool) {
	t.Helper()
	for {
		if cond() {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("timed out waiting for %s. The run's last events and its worker's log:\n  %s", what, diagnose())
		case <-time.After(500 * time.Millisecond):
		}
	}
}

// freshDir makes a kept directory hold nothing from a run before this
// one. GRAPHENE_E2E_LOGS keeps the contour's logs between runs for
// inspection; the agent's state and the markers live there too, and
// those are state, not logs: a container record a killed run left is
// loaded by the next agent as its own, and the contour then waits out
// its whole budget for that container to stop.
func freshDir(t *testing.T, dir string) string {
	t.Helper()
	if err := os.RemoveAll(dir); err != nil { //nolint:gosec // test state dir named by the runner
		t.Fatalf("clear %s: %v", dir, err)
	}
	if err := os.MkdirAll(dir, 0o750); err != nil { //nolint:gosec // test state dir named by the runner
		t.Fatalf("create %s: %v", dir, err)
	}
	return dir
}

// tailOf keeps the end of a log for a failure message.
func tailOf(log string, n int) string {
	if len(log) > n {
		return log[len(log)-n:]
	}
	return log
}

// pending names what a workflow is waiting for, for a failure message.
func pending(ctx context.Context, srv *testsuite.DevServer, workflowID string) string {
	d, err := srv.Client().DescribeWorkflowExecution(ctx, workflowID, "")
	if err != nil {
		return err.Error()
	}
	var out []string
	for _, a := range d.GetPendingActivities() {
		out = append(out, fmt.Sprintf("activity %s state=%s attempt=%d last=%q", a.GetActivityType().GetName(), a.GetState(), a.GetAttempt(), a.GetLastFailure().GetMessage()))
	}
	info := d.GetWorkflowExecutionInfo()
	// What the last scheduled activity was given.
	hist := srv.Client().GetWorkflowHistory(ctx, workflowID, "", false, 0)
	for hist.HasNext() {
		event, err := hist.Next()
		if err != nil {
			break
		}
		a := event.GetActivityTaskScheduledEventAttributes()
		if input := a.GetInput().GetPayloads(); len(input) > 0 {
			var arg string
			if converter.GetDefaultDataConverter().FromPayload(input[0], &arg) == nil {
				out = append(out, fmt.Sprintf("input of %s: %q", a.GetActivityType().GetName(), arg))
			}
		}
	}
	return fmt.Sprintf("status=%s history=%d %v\n  last events: %v", info.GetStatus(), info.GetHistoryLength(), out, lastEvents(ctx, srv, workflowID))
}

// lastEvents names a workflow's last history events.
func lastEvents(ctx context.Context, srv *testsuite.DevServer, workflowID string) []string {
	var last []string
	hist := srv.Client().GetWorkflowHistory(ctx, workflowID, "", false, 0)
	for hist.HasNext() {
		event, err := hist.Next()
		if err != nil {
			break
		}
		last = append(last, strings.TrimPrefix(event.GetEventType().String(), "EVENT_TYPE_"))
		if len(last) > 12 {
			last = last[1:]
		}
	}
	return last
}

// openEntities lists the open entity records as Temporal sees them:
// where each runs and what it is.
func openEntities(ctx context.Context, srv *testsuite.DevServer) []string {
	resp, err := srv.Client().ListWorkflow(ctx, &workflowservice.ListWorkflowExecutionsRequest{
		Query: "ExecutionStatus = 'Running' AND EntityKind IS NOT NULL",
	})
	if err != nil {
		return []string{err.Error()}
	}
	var out []string
	for _, info := range resp.GetExecutions() {
		out = append(out, info.GetExecution().GetWorkflowId()+" on "+info.GetTaskQueue())
	}
	return out
}
