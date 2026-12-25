package worker

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gopherex/xlog"
	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/taskqueue/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/graphene-ci/graphene/internal/agents"
	"github.com/graphene-ci/graphene/internal/infrastructure/blob"
	"github.com/graphene-ci/graphene/internal/ops"
	"github.com/graphene-ci/pipeline/pkg/id"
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
	// runErr is Temporal's failure to answer for a run, by run id.
	runErr map[string]error
	// history of a record by workflow id, for the brick check; a record
	// missing here has none, and historyErr makes Temporal fail to hand
	// it over.
	history    map[string][]*historypb.HistoryEvent
	historyErr map[string]error
	// closesAfter overrides how many describes a signalled record
	// survives: a teardown that takes long.
	closesAfter map[string]int
	// records is what a count of records on a queue answers.
	records int64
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
	if runId, isRun := strings.CutPrefix(workflowID, "run/"); isRun || strings.HasPrefix(workflowID, "stand/") {
		if strings.HasPrefix(workflowID, "stand/") {
			runId = workflowID // a stand is keyed by its whole id
		}
		if err := c.runErr[runId]; err != nil {
			return nil, err
		}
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

func (c *burialClient) CountWorkflow(context.Context, *workflowservice.CountWorkflowExecutionsRequest) (*workflowservice.CountWorkflowExecutionsResponse, error) {
	return &workflowservice.CountWorkflowExecutionsResponse{Count: c.records}, nil
}

func (c *burialClient) GetWorkflowHistory(_ context.Context, workflowID, _ string, _ bool, _ enums.HistoryEventFilterType) client.HistoryEventIterator {
	return &historyIterator{events: c.history[workflowID], err: c.historyErr[workflowID]}
}

// historyIterator is a record's history as Temporal hands it over.
type historyIterator struct {
	events []*historypb.HistoryEvent
	err    error
}

func (it *historyIterator) HasNext() bool { return it.err != nil || len(it.events) > 0 }

func (it *historyIterator) Next() (*historypb.HistoryEvent, error) {
	if it.err != nil {
		return nil, it.err
	}
	ev := it.events[0]
	it.events = it.events[1:]
	return ev, nil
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
		if n, ok := c.closesAfter[workflowID]; ok {
			c.closing[workflowID] = n
		}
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
			"stand/s":           wire.ServerQueue,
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
		"stand/s":         wire.ServerQueue,
	}, c.open)
	require.ElementsMatch(t, []string{"docker/r1-db-1-pg", "agent/db"}, c.signals)
}

// Whether a run is over is Temporal's to say, and how it fails to say
// matters. A run purged past the retention is not found, and it is over:
// its records are leftovers like any dead run's, and were kept forever
// while "not found" read as doubt. Any other failure is doubt, and
// nothing is taken down on it.
func TestSweepTakesDownWhatAPurgedRunLeft(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		status map[string]enums.WorkflowExecutionStatus
		err    error
		swept  bool
	}{
		{name: "running"},
		{name: "closed, its status still readable",
			status: map[string]enums.WorkflowExecutionStatus{"r1": enums.WORKFLOW_EXECUTION_STATUS_TERMINATED}, swept: true},
		{name: "closed past the retention: not found", err: serviceerror.NewNotFound("workflow execution not found"), swept: true},
		{name: "Temporal cannot answer: not taken down on doubt", err: serviceerror.NewUnavailable("temporal is away")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			c := &burialClient{
				open:      map[string]string{"docker/r1-db-1-pg": wire.RunQueue("r1")},
				owner:     map[string]string{"docker/r1-db-1-pg": "run/r1"},
				runStatus: tc.status,
				runErr:    map[string]error{"r1": tc.err},
			}
			w := &Worker{deps: Deps{Client: c, Log: xlog.New(xlog.NopCore{})}, burialGrace: 40 * time.Millisecond}
			w.sweepDeadRuns(context.Background())
			w.sweepWG.Wait()
			require.Equal(t, !tc.swept, c.open["docker/r1-db-1-pg"] != "", "the record is alive only when its run may be open")
			require.Equal(t, tc.swept, len(c.signals) == 1, "signals: %v", c.signals)
		})
	}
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

// taskEvent is one workflow task event of a record's history.
func taskEvent(kind enums.EventType, at time.Time) *historypb.HistoryEvent {
	return &historypb.HistoryEvent{EventTime: timestamppb.New(at), EventType: kind}
}

// served returns a worker whose queue the server serves, as every
// server-owned record's is.
func served(t *testing.T) (*burialClient, *Worker) {
	t.Helper()
	c := &burialClient{pollers: map[string][]*taskqueue.PollerInfo{wire.ServerQueue: {pollerAgo(time.Second)}}}
	return c, &Worker{deps: Deps{Client: c, Log: xlog.New(xlog.NopCore{})}, burialGrace: 40 * time.Millisecond}
}

// A record that cannot replay its own history fails every workflow task,
// on a queue that is served like any other. Its delete would wait
// forever, and with it every teardown that waits on the record. A grace
// after the delete, with a task failed since and none completed, it is
// buried, with the reason on it.
func TestDeletingABrickedRecordBuriesIt(t *testing.T) {
	t.Parallel()
	c, w := served(t)
	c.open = map[string]string{"stand/s": wire.ServerQueue}
	c.stubborn = map[string]bool{"stand/s": true}
	c.history = map[string][]*historypb.HistoryEvent{"stand/s": {
		taskEvent(enums.EVENT_TYPE_WORKFLOW_TASK_COMPLETED, time.Now().Add(-time.Hour)),
		taskEvent(enums.EVENT_TYPE_WORKFLOW_TASK_FAILED, time.Now().Add(time.Second)),
	}}
	require.NoError(t, w.DeleteOne(context.Background(), "stand/s"))
	require.Equal(t, []string{"stand/s buried: its workflow task kept failing after the delete"}, c.terminated)
}

// A teardown that takes long is waited for as long as it takes. The
// record's tasks complete, and a failure it recovered from is past.
func TestALongTeardownIsWaitedFor(t *testing.T) {
	t.Parallel()
	c, w := served(t)
	c.open = map[string]string{"docker/slow": wire.ServerQueue}
	c.closesAfter = map[string]int{"docker/slow": 40} // several graces of waiting
	c.history = map[string][]*historypb.HistoryEvent{"docker/slow": {
		taskEvent(enums.EVENT_TYPE_WORKFLOW_TASK_FAILED, time.Now().Add(-time.Hour)),
		taskEvent(enums.EVENT_TYPE_WORKFLOW_TASK_TIMED_OUT, time.Now().Add(-time.Minute)),
		taskEvent(enums.EVENT_TYPE_WORKFLOW_TASK_COMPLETED, time.Now().Add(time.Second)),
	}}
	require.NoError(t, w.DeleteOne(context.Background(), "docker/slow"))
	require.Empty(t, c.terminated, "a record whose tasks complete is not buried, however long it takes")
	require.NotContains(t, c.open, "docker/slow")
}

// A history Temporal cannot hand over buries nothing: the record is
// waited for until the waiter gives up.
func TestABrickIsNotReadFromAFailedHistory(t *testing.T) {
	t.Parallel()
	c, w := served(t)
	c.open = map[string]string{"stand/s": wire.ServerQueue}
	c.stubborn = map[string]bool{"stand/s": true}
	c.historyErr = map[string]error{"stand/s": errors.New("persistence is away")}
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	require.ErrorIs(t, w.DeleteOne(ctx, "stand/s"), context.DeadlineExceeded, "a record whose history cannot be read is waited for, not buried")
	require.Empty(t, c.terminated)
}

// What a stand that is over still holds is taken down, as what a dead run
// holds is: a stand that cannot replay its history is buried, and its
// holdings would otherwise stay for good (one on production held 521
// artifact records for three months). A stand that is alive is not
// touched, and neither is a record some other owner owns.
func TestSweepTakesDownWhatADeadStandLeft(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		status map[string]enums.WorkflowExecutionStatus
		err    error
		swept  bool
	}{
		{name: "alive"},
		{name: "terminated: its status still readable",
			status: map[string]enums.WorkflowExecutionStatus{"stand/s": enums.WORKFLOW_EXECUTION_STATUS_TERMINATED}, swept: true},
		{name: "closed past the retention: not found", err: serviceerror.NewNotFound("workflow execution not found"), swept: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			c := &burialClient{
				open: map[string]string{
					"docker/on-stand": wire.ServerQueue,
					"docker/mine":     wire.ServerQueue,
				},
				owner:     map[string]string{"docker/on-stand": "stand/s", "docker/mine": "pipeline/p"},
				runStatus: tc.status,
				runErr:    map[string]error{"stand/s": tc.err},
			}
			if tc.status == nil && tc.err == nil {
				c.open["stand/s"] = wire.ServerQueue
			}
			w := &Worker{deps: Deps{Client: c, Log: xlog.New(xlog.NopCore{})}, burialGrace: 40 * time.Millisecond}
			w.sweepDeadRuns(context.Background())
			w.sweepWG.Wait()
			if tc.swept {
				require.Equal(t, []string{"docker/on-stand"}, c.signals)
			} else {
				require.Empty(t, c.signals)
			}
			require.Contains(t, c.open, "docker/mine", "a record a pipeline owns is not swept")
		})
	}
}

// startEvent is the first event of a record's history: the spec it was
// started with.
func startEvent(t *testing.T, spec any) *historypb.HistoryEvent {
	t.Helper()
	payload, err := converter.GetDefaultDataConverter().ToPayload(map[string]any{"spec": spec})
	require.NoError(t, err)
	return &historypb.HistoryEvent{
		EventTime: timestamppb.Now(),
		EventType: enums.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
		Attributes: &historypb.HistoryEvent_WorkflowExecutionStartedEventAttributes{
			WorkflowExecutionStartedEventAttributes: &historypb.WorkflowExecutionStartedEventAttributes{
				Input: &commonpb.Payloads{Payloads: []*commonpb.Payload{payload}},
			},
		},
	}
}

// What a record made on a machine leaves behind is not the server's to
// remove. An artifact's bytes are: a buried artifact record takes them
// with it, read from the first event of its history, which needs no
// worker.
func TestABuriedArtifactTakesItsBytes(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := blob.NewFS(t.TempDir())
	_, err := store.Put(ctx, "ns", "artifacts/0000000000000000000000000000000000000000000000000000000000000000/00000000-0000-4000-8000-000000000001", strings.NewReader("the report"))
	require.NoError(t, err)
	c, w := served(t)
	c.open = map[string]string{"artifact/report": wire.ServerQueue}
	c.stubborn = map[string]bool{"artifact/report": true}
	c.history = map[string][]*historypb.HistoryEvent{"artifact/report": {
		startEvent(t, map[string]any{"blob": map[string]string{"location": "artifacts/0000000000000000000000000000000000000000000000000000000000000000/00000000-0000-4000-8000-000000000001", "digest": "sha256:00"}}),
		taskEvent(enums.EVENT_TYPE_WORKFLOW_TASK_COMPLETED, time.Now().Add(-time.Hour)),
		taskEvent(enums.EVENT_TYPE_WORKFLOW_TASK_FAILED, time.Now().Add(time.Second)),
	}}
	w.deps.ArtifactOps = ops.NewArtifactOps("ns", store)
	require.NoError(t, w.DeleteOne(ctx, "artifact/report"))
	require.Len(t, c.terminated, 1)
	exists, err := store.Exists(ctx, "ns", "artifacts/0000000000000000000000000000000000000000000000000000000000000000/00000000-0000-4000-8000-000000000001")
	require.NoError(t, err)
	require.False(t, exists, "the bytes of a buried artifact stay for nothing")
}

// A run sits on its own queue. A run without an image of its own — an
// unmanaged one, or one that never started its worker — is nobody's
// leftover, and the pass that brings workers back said so every tick
// ("orphaned records with no recoverable image") for a dead run on
// production. Records on its queue are what it is about.
func TestARunWithoutAnImageIsWarnedAboutOnlyForRecordsItLeft(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		records int64
		warned  bool
	}{
		{name: "the run alone on its queue: nothing left behind"},
		{name: "records on the queue and no image to serve them with", records: 3, warned: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			c := &burialClient{open: map[string]string{"run/x": wire.RunQueue("x")}, records: tc.records}
			var lines bytes.Buffer
			w := &Worker{deps: Deps{
				Client:   c,
				Log:      xlog.NewConsole(xlog.WithSink(&lines)),
				Registry: agents.New(time.Second, xlog.New(xlog.NopCore{})),
			}}
			w.SetHostEnsurer(func(context.Context, id.RunId, string) (bool, error) { return false, nil })
			w.resurrectExecutors(context.Background())
			require.Equal(t, tc.warned, strings.Contains(lines.String(), "orphaned records with no recoverable image"), "log: %s", lines.String())
		})
	}
}

// unplayableTask is a workflow task that failed for a cause no retry
// mends: the history does not replay under the code that runs it.
func unplayableTask(at time.Time) *historypb.HistoryEvent {
	return &historypb.HistoryEvent{EventTime: timestamppb.New(at), EventType: enums.EVENT_TYPE_WORKFLOW_TASK_FAILED,
		Attributes: &historypb.HistoryEvent_WorkflowTaskFailedEventAttributes{WorkflowTaskFailedEventAttributes: &historypb.WorkflowTaskFailedEventAttributes{
			Cause: enums.WORKFLOW_TASK_FAILED_CAUSE_NON_DETERMINISTIC_ERROR}}}
}

// A history that does not replay never will, and the wait for the record
// knows it at its first turn: buried at once, with no grace waited. On
// production one such stand held 521 artifact records and its delete
// would have kept the operator waiting fifteen minutes for every try.
func TestAHistoryThatDoesNotReplayIsBuriedAtOnce(t *testing.T) {
	t.Parallel()
	c, w := served(t)
	w.burialGrace = time.Hour // never waited: only the first turn's look buries
	c.open = map[string]string{"stand/s": wire.ServerQueue}
	c.stubborn = map[string]bool{"stand/s": true}
	c.history = map[string][]*historypb.HistoryEvent{"stand/s": {
		startEvent(t, map[string]any{}),
		taskEvent(enums.EVENT_TYPE_WORKFLOW_TASK_COMPLETED, time.Now().Add(-time.Hour)),
		unplayableTask(time.Now()),
	}}
	began := time.Now()
	require.NoError(t, w.DeleteOne(context.Background(), "stand/s"))
	require.Less(t, time.Since(began), 10*time.Second, "no grace was waited")
	require.Equal(t, []string{"stand/s buried: its history does not replay under the current code"}, c.terminated)
}
