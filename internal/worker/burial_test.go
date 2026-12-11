package worker

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gopherex/xlog"
	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/taskqueue/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/graphene-ci/pipeline/pkg/ref"
	"github.com/graphene-ci/pipeline/pkg/wire"
)

// burialClient is Temporal as teardown sees it: the records open on
// their queues, the pollers of a queue, and what the worker sends.
type burialClient struct {
	client.Client
	mu sync.Mutex // the cascade walks siblings in parallel
	// open is every record still running: its queue.
	open map[string]string
	// owner of a record, for the cascade's "what does X own" lookups.
	owner map[string]string
	// pollers of a queue by name; a queue missing here is polled live.
	pollers map[string][]*taskqueue.PollerInfo

	// stubborn records never close on a delete signal: their teardown
	// cannot run where they are.
	stubborn map[string]bool
	// closing counts the describes a signalled record has left before
	// its finalize ends it.
	closing map[string]int

	described   int
	signals     []string
	terminated  []string
	closeOnStep int // closes every open record on this many describes
}

func (c *burialClient) ListWorkflow(_ context.Context, req *workflowservice.ListWorkflowExecutionsRequest) (*workflowservice.ListWorkflowExecutionsResponse, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := &workflowservice.ListWorkflowExecutionsResponse{}
	if req.Query != runningEntities {
		// A subtree lookup: only the records owned by the named owner.
		_, owner, ok := strings.Cut(req.Query, "EntityOwner = '")
		if !ok {
			return out, nil
		}
		owner, _, _ = strings.Cut(owner, "'")
		for id, o := range c.owner {
			if o == owner {
				if queue, running := c.open[id]; running {
					out.Executions = append(out.Executions, &workflowpb.WorkflowExecutionInfo{Execution: &commonpb.WorkflowExecution{WorkflowId: id}, TaskQueue: queue})
				}
			}
		}
		return out, nil
	}
	for id, queue := range c.open {
		out.Executions = append(out.Executions, &workflowpb.WorkflowExecutionInfo{
			Execution: &commonpb.WorkflowExecution{WorkflowId: id}, TaskQueue: queue,
		})
	}
	return out, nil
}

func (c *burialClient) DescribeWorkflowExecution(_ context.Context, workflowID, _ string) (*workflowservice.DescribeWorkflowExecutionResponse, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	queue, running := c.open[workflowID]
	if !running {
		return nil, serviceerror.NewNotFound("no such workflow")
	}
	c.described++
	if n, ok := c.closing[workflowID]; ok {
		if n--; n == 0 {
			delete(c.open, workflowID)
			return &workflowservice.DescribeWorkflowExecutionResponse{WorkflowExecutionInfo: &workflowpb.WorkflowExecutionInfo{
				Status: enums.WORKFLOW_EXECUTION_STATUS_COMPLETED,
			}}, nil
		}
		c.closing[workflowID] = n
	}
	if c.closeOnStep > 0 && c.described >= c.closeOnStep {
		clear(c.open)
		return &workflowservice.DescribeWorkflowExecutionResponse{WorkflowExecutionInfo: &workflowpb.WorkflowExecutionInfo{
			Status: enums.WORKFLOW_EXECUTION_STATUS_COMPLETED,
		}}, nil
	}
	return &workflowservice.DescribeWorkflowExecutionResponse{WorkflowExecutionInfo: &workflowpb.WorkflowExecutionInfo{
		Execution: &commonpb.WorkflowExecution{WorkflowId: workflowID}, TaskQueue: queue,
		Status: enums.WORKFLOW_EXECUTION_STATUS_RUNNING,
	}}, nil
}

func (c *burialClient) DescribeTaskQueue(_ context.Context, queue string, _ enums.TaskQueueType) (*workflowservice.DescribeTaskQueueResponse, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return &workflowservice.DescribeTaskQueueResponse{Pollers: c.pollers[queue]}, nil
}

func (c *burialClient) SignalWorkflow(_ context.Context, workflowID, _ string, signal string, _ any) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, running := c.open[workflowID]; !running {
		return serviceerror.NewNotFound("workflow execution already completed")
	}
	c.signals = append(c.signals, workflowID)
	if !c.stubborn[workflowID] {
		if c.closing == nil {
			c.closing = map[string]int{}
		}
		c.closing[workflowID] = 3
	}
	return nil
}

func (c *burialClient) TerminateWorkflow(_ context.Context, workflowID, _ string, reason string, _ ...any) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.terminated = append(c.terminated, workflowID+" "+reason)
	delete(c.open, workflowID)
	return nil
}

// pollerAgo is a poller whose last access was d ago.
func pollerAgo(d time.Duration) *taskqueue.PollerInfo {
	return &taskqueue.PollerInfo{LastAccessTime: timestamppb.New(time.Now().Add(-d))}
}

func servedAndDead(dead string) map[string][]*taskqueue.PollerInfo {
	return map[string][]*taskqueue.PollerInfo{dead: nil}
}

// A deleted agent takes its machine's queues with it: whatever still
// runs there, whoever owns it, is deleted first, while the machine can
// still be served. Another machine's records are not touched.
func TestDeletingAgentDrainsItsQueues(t *testing.T) {
	t.Parallel()
	c := &burialClient{open: map[string]string{
		"agent/db":           wire.ServerQueue,
		"docker/r1-db-1-pg":  wire.AgentRunQueue("db", "r1"),
		"docker/r2-db-1-pg":  wire.AgentRunQueue("db", "r2"),
		"docker/r1-other-pg": wire.AgentRunQueue("other", "r1"),
	}}
	w := &Worker{deps: Deps{Client: c, Log: xlog.New(xlog.NopCore{})}}
	require.NoError(t, w.DeleteOne(context.Background(), "agent/db"))

	require.Len(t, c.signals, 3)
	require.Equal(t, "agent/db", c.signals[len(c.signals)-1], "the agent goes after its machine's records")
	require.ElementsMatch(t, []string{"docker/r1-db-1-pg", "docker/r2-db-1-pg"}, c.signals[:2])
	require.Empty(t, c.terminated, "a served machine's records are deleted, not buried")
	require.Equal(t, map[string]string{"docker/r1-other-pg": wire.AgentRunQueue("other", "r1")}, c.open)
}

// A record whose queue nobody polls is buried once the grace passes:
// its teardown can never run, and waiting for it held runs open for days.
func TestUnservedRecordIsBuried(t *testing.T) {
	t.Parallel()
	queue := wire.AgentRunQueue("db", "r1")
	c := &burialClient{open: map[string]string{"docker/r1-db-1-pg": queue}, pollers: servedAndDead(queue), stubborn: map[string]bool{"docker/r1-db-1-pg": true}}
	w := &Worker{deps: Deps{Client: c, Log: xlog.New(xlog.NopCore{})}, burialGrace: 40 * time.Millisecond}

	started := time.Now()
	require.NoError(t, w.DeleteOne(context.Background(), "docker/r1-db-1-pg"))
	took := time.Since(started)

	require.Equal(t, []string{"docker/r1-db-1-pg buried: no worker polled " + queue + " for 40ms"}, c.terminated)
	require.GreaterOrEqual(t, took, w.burialGrace, "the record is given its grace")
	require.Less(t, took, 5*time.Second)
}

// A served record is waited for as long as its teardown takes, and so
// is one on the server's own queue.
func TestServedRecordIsWaitedFor(t *testing.T) {
	t.Parallel()
	queue := wire.AgentRunQueue("db", "r1")
	for _, c := range []struct {
		name   string
		client *burialClient
	}{
		{name: "a live poller on a machine queue", client: &burialClient{
			open: map[string]string{"docker/slow": queue}, pollers: map[string][]*taskqueue.PollerInfo{queue: {pollerAgo(time.Second)}}, closeOnStep: 30,
		}},
		{name: "the server queue is always served", client: &burialClient{
			open: map[string]string{"artifact/report": wire.ServerQueue}, closeOnStep: 30,
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			w := &Worker{deps: Deps{Client: c.client, Log: xlog.New(xlog.NopCore{})}, burialGrace: 20 * time.Millisecond}
			for id := range c.client.open {
				require.NoError(t, w.DeleteOne(context.Background(), id))
			}
			require.Empty(t, c.client.terminated, "a record that closes by itself is not buried")
			require.Empty(t, c.client.open)
		})
	}
}

// Temporal keeps a stopped poller listed for a while: that is not
// service, and the record is still buried.
func TestStalePollerIsNoService(t *testing.T) {
	t.Parallel()
	queue := wire.AgentRunQueue("db", "r1")
	c := &burialClient{
		open:     map[string]string{"docker/r1-db-1-pg": queue},
		pollers:  map[string][]*taskqueue.PollerInfo{queue: {pollerAgo(10 * time.Minute)}},
		stubborn: map[string]bool{"docker/r1-db-1-pg": true},
	}
	w := &Worker{deps: Deps{Client: c, Log: xlog.New(xlog.NopCore{})}, burialGrace: 40 * time.Millisecond}
	require.NoError(t, w.DeleteOne(context.Background(), "docker/r1-db-1-pg"))
	require.Len(t, c.terminated, 1)
	require.True(t, strings.HasPrefix(c.terminated[0], "docker/r1-db-1-pg buried"), c.terminated[0])
}

// The leftovers of a run that is over go down by ownership: a machine's
// records before the machine, a machine before what it sits in, and
// another run's records untouched.
func TestCascadeTakesDownWhatAClosedRunLeft(t *testing.T) {
	t.Parallel()
	runQueue, machineQueue := wire.RunQueue("r1"), wire.AgentRunQueue("db", "r1")
	c := &burialClient{
		open: map[string]string{
			"agent/db":          wire.ServerQueue,
			"docker/r1-db-1-pg": machineQueue,
			"k8s.vm/vm-1":       runQueue,
			"k8s.net/net-1":     runQueue,
			"docker/other-pg":   wire.AgentRunQueue("other", "r2"),
		},
		owner: map[string]string{
			"agent/db":          "run/r1",
			"docker/r1-db-1-pg": "agent/db",
			"k8s.net/net-1":     "run/r1",
			"k8s.vm/vm-1":       "k8s.net/net-1",
			"docker/other-pg":   "run/r2",
		},
	}
	w := &Worker{deps: Deps{Client: c, Log: xlog.New(xlog.NopCore{})}}
	require.NoError(t, w.CascadeDelete(context.Background(), ref.RunOwner("r1")))

	require.Equal(t, map[string]string{"docker/other-pg": wire.AgentRunQueue("other", "r2")}, c.open)
	require.Len(t, c.signals, 4, "each record is deleted once: %v", c.signals)
	// The machine is deleted only after its records are gone.
	require.Less(t, indexOf(c.signals, "docker/r1-db-1-pg"), indexOf(c.signals, "agent/db"))
	// The VM sits in the network: the network waits for it.
	require.Less(t, indexOf(c.signals, "k8s.vm/vm-1"), indexOf(c.signals, "k8s.net/net-1"))
	require.Empty(t, c.terminated)
}

func indexOf(all []string, want string) int {
	for i, s := range all {
		if s == want {
			return i
		}
	}
	return -1
}
