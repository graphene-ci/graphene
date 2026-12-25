package temporalproxy

import (
	"bytes"
	"testing"

	commandpb "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/api/workflowservice/v1"
	"google.golang.org/protobuf/proto"
)

const service = "/temporal.api.workflowservice.v1.WorkflowService/"

func command(c *commandpb.Command) *workflowservice.RespondWorkflowTaskCompletedRequest {
	return &workflowservice.RespondWorkflowTaskCompletedRequest{Namespace: "t-a", Commands: []*commandpb.Command{{}, c}}
}

// A caller of one namespace reaches that namespace and nothing else,
// wherever in the request another one is named.
func TestTheWallKeepsACallerInItsNamespace(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name, method string
		req          proto.Message
		admitted     bool
	}{
		{"its own namespace", service + "StartWorkflowExecution", &workflowservice.StartWorkflowExecutionRequest{Namespace: "t-a"}, true},
		{"another tenant's", service + "StartWorkflowExecution", &workflowservice.StartWorkflowExecutionRequest{Namespace: "t-b"}, false},
		{"the system one", service + "TerminateWorkflowExecution", &workflowservice.TerminateWorkflowExecutionRequest{Namespace: "graphene-system"}, false},
		{"none named", service + "ListWorkflowExecutions", &workflowservice.ListWorkflowExecutionsRequest{}, false},
		{"what an sdk asks on connect", service + "GetSystemInfo", &workflowservice.GetSystemInfoRequest{}, true},
		{"its own described", service + "DescribeNamespace", &workflowservice.DescribeNamespaceRequest{Namespace: "t-a"}, true},
		{"another described by id", service + "DescribeNamespace", &workflowservice.DescribeNamespaceRequest{Namespace: "t-a", Id: "some-uuid"}, false},
		{"every namespace listed", service + "ListNamespaces", &workflowservice.ListNamespacesRequest{}, false},
		{"its own changed", service + "UpdateNamespace", &workflowservice.UpdateNamespaceRequest{Namespace: "t-a"}, false},
		{"one registered", service + "RegisterNamespace", &workflowservice.RegisterNamespaceRequest{Namespace: "t-a"}, false},
		{"the operator's service", "/temporal.api.operatorservice.v1.OperatorService/DeleteNamespace", &workflowservice.GetSystemInfoRequest{}, false},
		{"the admin service", "/temporal.server.api.adminservice.v1.AdminService/DescribeCluster", &workflowservice.GetSystemInfoRequest{}, false},
		{"a method unknown here", service + "NotYetInvented", &workflowservice.GetSystemInfoRequest{}, false},
		{"a child workflow at home", service + "RespondWorkflowTaskCompleted", command(&commandpb.Command{Attributes: &commandpb.Command_StartChildWorkflowExecutionCommandAttributes{
			StartChildWorkflowExecutionCommandAttributes: &commandpb.StartChildWorkflowExecutionCommandAttributes{Namespace: "t-a"}}}), true},
		{"a child workflow elsewhere", service + "RespondWorkflowTaskCompleted", command(&commandpb.Command{Attributes: &commandpb.Command_StartChildWorkflowExecutionCommandAttributes{
			StartChildWorkflowExecutionCommandAttributes: &commandpb.StartChildWorkflowExecutionCommandAttributes{Namespace: "t-b"}}}), false},
		{"a signal elsewhere", service + "RespondWorkflowTaskCompleted", command(&commandpb.Command{Attributes: &commandpb.Command_SignalExternalWorkflowExecutionCommandAttributes{
			SignalExternalWorkflowExecutionCommandAttributes: &commandpb.SignalExternalWorkflowExecutionCommandAttributes{Namespace: "graphene-system"}}}), false},
		{"a start inside a multi-operation", service + "ExecuteMultiOperation", &workflowservice.ExecuteMultiOperationRequest{Namespace: "t-a",
			Operations: []*workflowservice.ExecuteMultiOperationRequest_Operation{{Operation: &workflowservice.ExecuteMultiOperationRequest_Operation_StartWorkflow{
				StartWorkflow: &workflowservice.StartWorkflowExecutionRequest{Namespace: "t-b"}}}}}, false},
		{"another's name in user data", service + "SignalWorkflowExecution", &workflowservice.SignalWorkflowExecutionRequest{Namespace: "t-a", SignalName: "t-b",
			Input: &commonpb.Payloads{Payloads: []*commonpb.Payload{{Metadata: map[string][]byte{"namespace": []byte("t-b")}, Data: []byte(`{"namespace":"t-b"}`)}}}}, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			raw, err := proto.Marshal(c.req)
			if err != nil {
				t.Fatal(err)
			}
			method, err := methodOf(c.method)
			if err == nil {
				err = admit(method, raw, "t-a")
			}
			if (err == nil) != c.admitted {
				t.Fatalf("admitted = %v (%v), want %v", err == nil, err, c.admitted)
			}
		})
	}
	method, err := methodOf(service + "StartWorkflowExecution")
	if err != nil {
		t.Fatal(err)
	}
	if admit(method, []byte{0xff, 0xff}, "t-a") == nil {
		t.Fatal("a request the wall cannot read was admitted")
	}
}

// Every call of a worker passes the wall: what it costs on the busiest
// one and on a large result.
func BenchmarkAdmit(b *testing.B) {
	for name, c := range map[string]struct {
		method string
		req    proto.Message
	}{
		"poll": {"PollWorkflowTaskQueue", &workflowservice.PollWorkflowTaskQueueRequest{Namespace: "t-a", Identity: "worker@host"}},
		"result-1MiB": {"RespondActivityTaskCompleted", &workflowservice.RespondActivityTaskCompletedRequest{Namespace: "t-a",
			Result: &commonpb.Payloads{Payloads: []*commonpb.Payload{{Data: bytes.Repeat([]byte("x"), 1<<20)}}}}},
	} {
		b.Run(name, func(b *testing.B) {
			raw, err := proto.Marshal(c.req)
			if err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			for b.Loop() {
				method, err := methodOf(service + c.method)
				if err != nil {
					b.Fatal(err)
				}
				if err := admit(method, raw, "t-a"); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
