package server

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/gopherex/xlog"
	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/graphene-ci/graphene/internal/auth"
	"github.com/graphene-ci/graphene/internal/authz"
	"github.com/graphene-ci/graphene/internal/config"
)

// Against a real dev server and the whole server, opt-in
// (GRAPHENE_TEMPORAL_IT=1, TEMPORAL_CLI): a run token past its deadline
// passes the door while its run is open in the TENANT namespace the
// token acts in, the server's own namespace being another one. That is
// production's shape; asked in the server's namespace, a tenant's run
// was never found, and a day-long run lost the door at its deadline.
func TestARunTokenPastItsDeadlineServesWhileItsTenantRunHolds(t *testing.T) {
	if ok, err := strconv.ParseBool(os.Getenv("GRAPHENE_TEMPORAL_IT")); err != nil || !ok {
		t.Skip("set GRAPHENE_TEMPORAL_IT=1 and TEMPORAL_CLI to run against a dev server")
	}
	const (
		tenant     = "t-tenant"
		signingKey = "run-token-it"
		admin      = "admin-token"
	)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	srv, err := testsuite.StartDevServer(ctx, testsuite.DevServerOptions{
		ExistingPath:  os.Getenv("TEMPORAL_CLI"),
		ClientOptions: &client.Options{},
		LogLevel:      "error",
	})
	if err != nil {
		t.Fatalf("start dev server: %v", err)
	}
	defer func() { _ = srv.Stop() }()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	door := ln.Addr().String()
	_ = ln.Close()
	cfg := config.Config{
		Listen:            door,
		External:          door,
		TemporalHostPort:  srv.FrontendHostPort(),
		TemporalNamespace: "default",
		SigningKey:        signingKey,
		Tokens:            []config.Token{{Token: admin, Role: "admin", Namespace: "*"}},
		BlobDir:           t.TempDir(),
		AgentHeartbeat:    time.Second,
		SweepSeconds:      30,
		ReapSeconds:       30,
		BurialSeconds:     300,
	}
	serverCtx, stopServer := context.WithCancel(ctx)
	served := make(chan error, 1)
	go func() { served <- Run(serverCtx, cfg, xlog.New(xlog.NopCore{})) }()
	defer func() {
		stopServer()
		<-served
	}()

	// The tenant is declared as production declares one: a namespace
	// record in the system namespace, through the door.
	spec, _ := json.Marshal(map[string]any{"description": "tenant"})
	apply, _ := json.Marshal(map[string]any{"kind": "namespace", "id": tenant, "spec": base64.StdEncoding.EncodeToString(spec)})
	awaitTrue(ctx, t, "the tenant namespace is declared", func() bool {
		req, _ := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+door+"/graphene.management.v1.ResourcesAPI/Apply", bytes.NewReader(apply))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+admin)
		req.Header.Set("X-Graphene-Namespace", "graphene-system")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			return false
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		return resp.StatusCode == http.StatusOK
	})
	tenantClient, err := client.Dial(client.Options{HostPort: srv.FrontendHostPort(), Namespace: tenant})
	if err != nil {
		t.Fatal(err)
	}
	defer tenantClient.Close()
	start := func(workflowId string) client.WorkflowRun {
		var run client.WorkflowRun
		awaitTrue(ctx, t, "a run starts in the tenant namespace", func() bool {
			run, err = tenantClient.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: workflowId, TaskQueue: workflowId}, "pipeline")
			return err == nil
		})
		return run
	}
	start("run/open")
	for _, runId := range []string{"over", "kept"} {
		run := start("run/" + runId)
		if err := tenantClient.TerminateWorkflow(ctx, "run/"+runId, run.GetRunID(), "over"); err != nil {
			t.Fatal(err)
		}
	}
	// A record the closed run "kept" made, still alive on a stand: its
	// executor serves it under the run's token.
	// The tenant's search attributes come a moment after its namespace.
	awaitTrue(ctx, t, "a record of the closed run starts", func() bool {
		_, err = tenantClient.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
			ID: "docker/kept-db", TaskQueue: "agent/db/run/kept",
			TypedSearchAttributes: temporal.NewSearchAttributes(
				temporal.NewSearchAttributeKeyKeyword("EntityKind").ValueSet("docker"),
				temporal.NewSearchAttributeKeyKeywordList("EntityLabels").ValueSet([]string{"graphene.io/run=kept"}),
			),
		}, "docker")
		return err == nil
	})

	minter := auth.NewMinter(signingKey)
	conn, err := grpc.NewClient(door, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	temporal := workflowservice.NewWorkflowServiceClient(conn)
	describe := func(runId string) error {
		token, err := minter.Mint(authz.Subject{Kind: authz.SubjectServiceAccount, Name: "run/" + runId}, tenant, string(auth.RoleRun), -time.Second)
		if err != nil {
			t.Fatal(err)
		}
		callCtx := metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+token)
		_, err = temporal.DescribeWorkflowExecution(callCtx, &workflowservice.DescribeWorkflowExecutionRequest{
			Namespace: tenant, Execution: &commonpb.WorkflowExecution{WorkflowId: "run/" + runId},
		})
		return err
	}
	if err := describe("open"); err != nil {
		t.Fatalf("the token of a tenant's open run past its deadline was refused: %v", err)
	}
	awaitTrue(ctx, t, "the token of a closed run whose record is alive passes", func() bool {
		return describe("kept") == nil
	})
	if err := describe("over"); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("the token of a tenant's closed run with nothing left past its deadline: %v, want Unauthenticated", err)
	}
}

// awaitTrue polls a condition until it holds or the context ends.
func awaitTrue(ctx context.Context, t *testing.T, what string, cond func() bool) {
	t.Helper()
	for !cond() {
		select {
		case <-ctx.Done():
			t.Fatalf("timed out waiting for %s", what)
		case <-time.After(200 * time.Millisecond):
		}
	}
}
