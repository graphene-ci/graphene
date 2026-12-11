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
	"go.temporal.io/sdk/converter"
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
	// runStatus is how Temporal answers for a run's workflow; a run not
	// named here is running.
	runStatus map[string]enums.WorkflowExecutionStatus
	// pollers of a queue by name; a queue missing here is polled live.
	pollers map[string][]*taskqueue.PollerInfo

	// run of each open record: what the delete follows.
	run map[string]string
	// reborn names a record that comes back under the same name, as
	// another run's, the moment it closes.
	reborn map[string]string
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
			SearchAttributes: ownerAttributes(c.owner[id]),
		})
	}
	return out, nil
}

// ownerAttributes is the owner as Temporal lists it: the payload the
// SDK made when the record was given its owner.
func ownerAttributes(owner string) *commonpb.SearchAttributes {
	if owner == "" {
		return nil
	}
	payload, err := converter.GetDefaultDataConverter().ToPayload(owner)
	if err != nil {
		panic(err)
	}
	return &commonpb.SearchAttributes{IndexedFields: map[string]*commonpb.Payload{wire.SearchAttrOwner.GetName(): payload}}
}

func (c *burialClient) DescribeWorkflowExecution(_ context.Context, workflowID, runID string) (*workflowservice.DescribeWorkflowExecutionResponse, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if runId, isRun := strings.CutPrefix(workflowID, "run/"); isRun {
		status := c.runStatus[runId]
		if status == enums.WORKFLOW_EXECUTION_STATUS_UNSPECIFIED {
			status = enums.WORKFLOW_EXECUTION_STATUS_RUNNING
		}
		return &workflowservice.DescribeWorkflowExecutionResponse{WorkflowExecutionInfo: &workflowpb.WorkflowExecutionInfo{
			Execution: &commonpb.WorkflowExecution{WorkflowId: workflowID}, Status: status,
		}}, nil
	}
	queue, running := c.open[workflowID]
	if !running || (runID != "" && runID != c.runOf(workflowID)) {
		return nil, serviceerror.NewNotFound("workflow execution already completed")
	}
	c.described++
	if n, ok := c.closing[workflowID]; ok {
		if n--; n == 0 {
			c.close(workflowID)
			// A reborn name answers with the new record at once, the way
			// Temporal does: the name is taken again the moment it is free.
			if _, reborn := c.reborn[workflowID]; !reborn {
				return &workflowservice.DescribeWorkflowExecutionResponse{WorkflowExecutionInfo: &workflowpb.WorkflowExecutionInfo{
					Status: enums.WORKFLOW_EXECUTION_STATUS_COMPLETED,
				}}, nil
			}
			delete(c.closing, workflowID)
		} else {
			c.closing[workflowID] = n
		}
	}
	if c.closeOnStep > 0 && c.described >= c.closeOnStep {
		clear(c.open)
		return &workflowservice.DescribeWorkflowExecutionResponse{WorkflowExecutionInfo: &workflowpb.WorkflowExecutionInfo{
			Status: enums.WORKFLOW_EXECUTION_STATUS_COMPLETED,
		}}, nil
	}
	return &workflowservice.DescribeWorkflowExecutionResponse{WorkflowExecutionInfo: &workflowpb.WorkflowExecutionInfo{
		Execution: &commonpb.WorkflowExecution{WorkflowId: workflowID, RunId: c.runOf(workflowID)}, TaskQueue: queue,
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
	c.close(workflowID)
	return nil
}

// runOf is the run of an open record: its own when it was given one,
// else one derived from the record.
func (c *burialClient) runOf(id string) string {
	if r, ok := c.run[id]; ok {
		return r
	}
	return "run-of-" + id
}

// close ends a record, and brings back the ones marked reborn under the
// same name with another run.
func (c *burialClient) close(id string) {
	queue := c.open[id]
	delete(c.open, id)
	delete(c.run, id)
	if reborn, ok := c.reborn[id]; ok {
		c.open[id], c.run[id] = queue, reborn
	}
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

// A run that is over while records of it are still alive died without
// its teardown — Temporal ends a run at its history limit exactly so.
// The tick takes them down; a live run's records and a record handed to
// a stand are not touched.
func TestSweepTakesDownWhatADeadRunLeft(t *testing.T) {
	t.Parallel()
	machineQueue := wire.AgentRunQueue("db", "r1")
	c := &burialClient{
		open: map[string]string{
			"agent/db":          wire.ServerQueue,
			"docker/r1-db-1-pg": machineQueue,
			"docker/live-pg":    wire.AgentRunQueue("other", "live"),
			"docker/on-stand":   wire.AgentRunQueue("other", "r9"),
		},
		owner: map[string]string{
			"agent/db":          "run/r1",
			"docker/r1-db-1-pg": "agent/db",
			"docker/live-pg":    "run/live",
			"docker/on-stand":   "stand/s",
		},
		runStatus: map[string]enums.WorkflowExecutionStatus{"r1": enums.WORKFLOW_EXECUTION_STATUS_TERMINATED},
	}
	w := &Worker{deps: Deps{Client: c, Log: xlog.New(xlog.NopCore{})}, burialGrace: 40 * time.Millisecond}

	w.sweepDeadRuns(context.Background())
	w.sweepWG.Wait()

	require.Equal(t, map[string]string{
		"docker/live-pg":  wire.AgentRunQueue("other", "live"),
		"docker/on-stand": wire.AgentRunQueue("other", "r9"),
	}, c.open)
	require.ElementsMatch(t, []string{"docker/r1-db-1-pg", "agent/db"}, c.signals)
}

// With every run alive the sweep starts nothing.
func TestSweepLeavesLivingRunsAlone(t *testing.T) {
	t.Parallel()
	c := &burialClient{
		open:  map[string]string{"docker/live-pg": wire.RunQueue("live")},
		owner: map[string]string{"docker/live-pg": "run/live"},
	}
	w := &Worker{deps: Deps{Client: c, Log: xlog.New(xlog.NopCore{})}}
	w.sweepDeadRuns(context.Background())
	w.sweepWG.Wait()
	require.Empty(t, c.signals)
	require.False(t, w.sweeping.Load())
}

// A record's name is reused run after run. While one record goes, the
// next run's record of the same name comes up: the delete of the first
// ends with the first, and the wait never becomes a wait for the second.
// Waiting for the name held a stand's whole cleanup until the new record
// closed in its turn.
func TestAwaitEndsWithTheRecordItDeleted(t *testing.T) {
	t.Parallel()
	c := &burialClient{
		open:   map[string]string{"agent/db": wire.ServerQueue},
		run:    map[string]string{"agent/db": "run-one"},
		reborn: map[string]string{"agent/db": "run-two"},
	}
	w := &Worker{deps: Deps{Client: c, Log: xlog.New(xlog.NopCore{})}}

	done := make(chan error, 1)
	go func() { done <- w.DeleteOne(context.Background(), "agent/db") }()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("the delete waited for the record born under the same name")
	}
	// The second record is alive and was not touched.
	require.Equal(t, map[string]string{"agent/db": wire.ServerQueue}, c.open)
	require.Equal(t, "run-two", c.runOf("agent/db"))
	require.Equal(t, []string{"agent/db"}, c.signals, "the delete was sent once, to the first record")
}
