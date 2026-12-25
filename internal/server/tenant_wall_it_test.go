package server

import (
	"context"
	"net"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/gopherex/xlog"
	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/api/operatorservice/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/testsuite"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/graphene-ci/graphene/internal/config"
)

// Against the whole server and a real dev server, opt-in
// (GRAPHENE_TEMPORAL_IT=1, TEMPORAL_CLI): a run token speaks Temporal in
// its own namespace and in no other — not another tenant's, not the
// system one, where the installation keeps who may do what.
func TestARunTokenStaysInItsNamespace(t *testing.T) {
	if ok, err := strconv.ParseBool(os.Getenv("GRAPHENE_TEMPORAL_IT")); err != nil || !ok {
		t.Skip("set GRAPHENE_TEMPORAL_IT=1 and TEMPORAL_CLI to run against a dev server")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	srv, err := testsuite.StartDevServer(ctx, testsuite.DevServerOptions{
		ExistingPath: os.Getenv("TEMPORAL_CLI"), ClientOptions: &client.Options{}, LogLevel: "error",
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
	const run, admin = "run-token", "admin-token"
	cfg := config.Config{
		Listen: door, External: door, TemporalHostPort: srv.FrontendHostPort(), TemporalNamespace: "default",
		Tokens:  []config.Token{{Token: run, Role: "run", Namespace: "default"}, {Token: admin, Role: "admin", Namespace: "*"}},
		BlobDir: t.TempDir(), AgentHeartbeat: time.Second, SweepSeconds: 30, ReapSeconds: 30, BurialSeconds: 300,
	}
	serverCtx, stopServer := context.WithCancel(ctx)
	served := make(chan error, 1)
	go func() { served <- Run(serverCtx, cfg, xlog.New(xlog.NopCore{})) }()
	defer func() {
		stopServer()
		<-served
	}()
	conn, err := grpc.NewClient(door, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	temporal := workflowservice.NewWorkflowServiceClient(conn)
	as := func(token string) context.Context {
		return metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+token)
	}
	list := func(token, namespace string) error {
		_, err := temporal.ListWorkflowExecutions(as(token), &workflowservice.ListWorkflowExecutionsRequest{Namespace: namespace, PageSize: 1})
		return err
	}
	awaitTrue(ctx, t, "the system namespace is served", func() bool { return list(admin, "graphene-system") == nil })
	if err := list(run, "default"); err != nil {
		t.Fatalf("its own namespace: %v", err)
	}
	denied := map[string]error{
		"reading the system namespace": list(run, "graphene-system"),
		"terminating a record of the system namespace": func() error {
			_, err := temporal.TerminateWorkflowExecution(as(run), &workflowservice.TerminateWorkflowExecutionRequest{
				Namespace: "graphene-system", WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: "namespace/none"},
			})
			return err
		}(),
		"listing every tenant": func() error {
			_, err := temporal.ListNamespaces(as(run), &workflowservice.ListNamespacesRequest{})
			return err
		}(),
		"the operator's service": func() error {
			_, err := operatorservice.NewOperatorServiceClient(conn).ListSearchAttributes(as(run), &operatorservice.ListSearchAttributesRequest{Namespace: "default"})
			return err
		}(),
	}
	for what, err := range denied {
		if status.Code(err) != codes.PermissionDenied {
			t.Errorf("%s with a run token of default: %v, want PermissionDenied", what, err)
		}
	}
}
