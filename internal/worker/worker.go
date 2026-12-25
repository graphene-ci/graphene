// Package worker assembles the server's Temporal worker: the system
// entity flows from the pipeline repository, their Ops activities, and
// the server-queue activities the pipeline library calls
// (declare/delete/ensure/user-data). This worker talks to Temporal
// directly — it IS the server; everyone else goes through the proxy.
package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/gopherex/xlog"
	"io"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode"

	"github.com/graphene-ci/temporal-entity/pkg/entclient"
	"github.com/graphene-ci/temporal-entity/pkg/entdefine"
	entity "github.com/graphene-ci/temporal-entity/pkg/entity"
	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/taskqueue/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	temporalotel "go.temporal.io/sdk/contrib/opentelemetry"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/interceptor"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"

	agentpb "github.com/graphene-ci/agent/pkg/proto/agent/v1"
	"github.com/graphene-ci/graphene/internal/agents"
	"github.com/graphene-ci/graphene/internal/authz"
	"github.com/graphene-ci/graphene/internal/infrastructure/blob"
	"github.com/graphene-ci/graphene/internal/kindflow"
	syslabels "github.com/graphene-ci/graphene/internal/labels"
	"github.com/graphene-ci/graphene/internal/materialize"
	"github.com/graphene-ci/graphene/internal/nsflow"
	"github.com/graphene-ci/graphene/internal/ops"
	"github.com/graphene-ci/graphene/internal/pipelineflow"
	"github.com/graphene-ci/graphene/internal/rbacflow"
	"github.com/graphene-ci/graphene/internal/revisionflow"
	"github.com/graphene-ci/graphene/internal/secrets"
	"github.com/graphene-ci/graphene/internal/sourceflow"
	"github.com/graphene-ci/graphene/internal/standflow"
	"github.com/graphene-ci/graphene/internal/temporalclient"
	"github.com/graphene-ci/graphene/internal/triggerflow"
	"github.com/graphene-ci/graphene/internal/valueflow"
	agentflow "github.com/graphene-ci/pipeline/pkg/flow/agent"
	"github.com/graphene-ci/pipeline/pkg/flow/artifact"
	"github.com/graphene-ci/pipeline/pkg/flow/ownership"
	"github.com/graphene-ci/pipeline/pkg/id"
	"github.com/graphene-ci/pipeline/pkg/obs"
	"github.com/graphene-ci/pipeline/pkg/pipeline"
	manifestpb "github.com/graphene-ci/pipeline/pkg/proto/manifest/v1"
	"github.com/graphene-ci/pipeline/pkg/ref"
	"github.com/graphene-ci/pipeline/pkg/wire"
	"google.golang.org/protobuf/encoding/protojson"
)

// Deps is everything the worker needs — one worker per NAMESPACE, its
// client bound to the namespace's Temporal namespace.
type Deps struct {
	Namespace   string
	Client      client.Client
	Registry    *agents.Registry
	AgentOps    *ops.AgentOps
	ArtifactOps *ops.ArtifactOps
	External    string
	ExternalTLS bool
	// StandTick is how often stands check their holdings for expiry.
	StandTick time.Duration
	// BurialGrace is how long a record nobody serves is given before it
	// is buried; zero is the default.
	BurialGrace time.Duration
	// RunToken is the legacy fallback when token minting is unavailable.
	RunToken string
	// MintRunToken issues the namespace/run identity used by machine executors.
	MintRunToken func(namespace, runId string) string
	// Materializer builds source revisions; nil disables the
	// source-first contour on this installation.
	Materializer *materialize.Materializer
	// Blobs holds uploaded sources, manifests and build logs.
	Blobs blob.Store
	// Secrets resolves this namespace's secret values (git credentials).
	Secrets secrets.Store
	// SecretWriter is the sealed store the secret RECORDS keep their
	// values in; nil disables writing them.
	SecretWriter *secrets.Namespaced
	Log          *xlog.Logger
}

// RunStarter starts one run — wired by the bundle after the managed
// runner exists (the same path the management door uses).
type RunStarter func(ctx context.Context, runId, pipelineId string, params []byte, image string, labels map[string]string, trigger, owner string) error

// Worker is the assembled server worker.
type Worker struct {
	w            worker.Worker
	deps         Deps
	agentDef     *entdefine.Definition[pipeline.AgentSpec, agentflow.State]
	artifactDef  *entdefine.Definition[pipeline.ArtifactSpec, artifact.State]
	standDef     *entdefine.Definition[standflow.Spec, standflow.State]
	pipelineDef  *entdefine.Definition[pipelineflow.Spec, pipelineflow.State]
	triggerDef   *entdefine.Definition[triggerflow.Spec, triggerflow.State]
	revisionDef  *entdefine.Definition[revisionflow.Spec, revisionflow.State]
	roleDef      *entdefine.Definition[rbacflow.RoleSpec, rbacflow.RoleState]
	bindingDef   *entdefine.Definition[rbacflow.BindingSpec, rbacflow.BindingState]
	accountDef   *entdefine.Definition[rbacflow.AccountSpec, rbacflow.AccountState]
	varDef       *entdefine.Definition[valueflow.VarSpec, valueflow.VarState]
	secretDef    *entdefine.Definition[valueflow.SecretSpec, valueflow.SecretState]
	namespaceDef *entdefine.Definition[nsflow.Spec, nsflow.State]
	gitSourceDef *entdefine.Definition[sourceflow.GitSpec, sourceflow.GitState]
	kindDef      *entdefine.Definition[kindflow.Spec, kindflow.State]

	// varCache holds variable values for a moment — one submit resolves
	// several names, and each is a record read.
	varCache *valueCache
	// secretWriter is the sealed store behind the secret records; nil
	// on an installation without one.
	secretWriter *secrets.Namespaced

	// kinds is what this installation knows how to declare and command
	// — the vocabulary a generic Apply and a UI both read.
	kinds map[string]*kindEntry

	// burialGrace is how long an unserved record is given before it is
	// buried; zero is the default (burialGrace).
	burialGrace time.Duration
	// runBurial shortens the grace an unserved run is given in a test;
	// zero is the production value.
	runBurial time.Duration
	// unservedRuns is when each running run's queue was first seen
	// without a worker. The reaper's tick is its only reader and writer.
	unservedRuns map[string]time.Time
	// sweeping lets one dead-run sweep run at a time; sweepWG is waited
	// for when the tick ends.
	sweeping atomic.Bool
	sweepWG  sync.WaitGroup

	startRun RunStarter
	// ensureHost brings a run-queue worker container up — the managed
	// runner behind a hook, because the runner is built after this
	// worker. Serves resurrection and the brought-kind apply host.
	ensureHost HostEnsurer
	// ensureNs and retireNs are the bundle manager's half of the
	// namespace record; nil on a worker that is not the default one.
	ensureNs func(ctx context.Context, name string, retentionDays int32) error
	retireNs func(ctx context.Context, name string) error
}

// HostEnsurer makes sure the worker container of one run queue exists
// and polls — minting the run's token on the way. revived reports
// whether anything had to be brought back (an alive worker is a no-op).
type HostEnsurer func(ctx context.Context, runId id.RunId, image string) (revived bool, err error)

// SetHostEnsurer wires the managed runner's ensure path; called by the
// bundle once the runner exists.
func (s *Worker) SetHostEnsurer(fn HostEnsurer) { s.ensureHost = fn }

// SetNamespaceOps wires what only the bundle manager can do: register
// a namespace and stop serving one. The manager builds this worker, so
// the wiring arrives after construction.
func (s *Worker) SetNamespaceOps(ensure func(ctx context.Context, name string, retentionDays int32) error, retire func(ctx context.Context, name string) error) {
	s.ensureNs, s.retireNs = ensure, retire
}

// SetRunStarter wires the start path for trigger-driven runs; called by
// the bundle once the managed runner exists.
func (s *Worker) SetRunStarter(fn RunStarter) { s.startRun = fn }

// StopGrace is how long the server's worker, told to stop, waits for what
// it has in flight — a command halfway to a machine, a cascade — before
// it gives up on it. A Temporal worker stops at once by default: it
// stops polling and returns while its activities are still running,
// which on a server means they are abandoned the moment the process
// exits. The server gives the drain a second more than this and then
// closes the door (server.drainGrace).
const StopGrace = 4 * time.Second

// sdkWorkerOptions is how the server's Temporal worker is made.
func sdkWorkerOptions(interceptors []interceptor.WorkerInterceptor) worker.Options {
	return worker.Options{Interceptors: interceptors, WorkerStopTimeout: StopGrace}
}

// New builds and registers everything; Run starts polling.
func New(deps Deps) (*Worker, error) {
	// Every activity of every system record is observable through the
	// SDK's one interceptor (subject, logs, metrics, retries), plus the
	// Temporal OTel one for spans — the same pair every other worker
	// runs, so a system record and a library record answer dimensions
	// 3-5 identically.
	workerInterceptors := []interceptor.WorkerInterceptor{}
	if tracing, terr := temporalotel.NewTracingInterceptor(temporalotel.TracerOptions{}); terr == nil {
		workerInterceptors = append(workerInterceptors, tracing)
	}
	// obs sits INSIDE tracing so the open span gets the subject.
	workerInterceptors = append(workerInterceptors, &obs.Interceptor{Contour: "server"})
	w := worker.New(deps.Client, wire.ServerQueue, sdkWorkerOptions(workerInterceptors))
	standTick := deps.StandTick
	if standTick == 0 {
		standTick = 30 * time.Second
	}
	s := &Worker{
		w:            w,
		deps:         deps,
		agentDef:     agentflow.Definition(agentflow.Options{}),
		artifactDef:  artifact.Definition(),
		standDef:     standflow.New(standTick),
		pipelineDef:  pipelineflow.New(standTick),
		triggerDef:   triggerflow.New(standTick),
		revisionDef:  revisionflow.New(),
		roleDef:      rbacflow.NewRole(),
		bindingDef:   rbacflow.NewBinding(),
		accountDef:   rbacflow.NewAccount(),
		varDef:       valueflow.NewVar(),
		secretDef:    valueflow.NewSecret(),
		namespaceDef: nsflow.New(),
		gitSourceDef: sourceflow.NewGit(),
		kindDef:      kindflow.New(),
		kinds:        buildKinds(),
		varCache:     newValueCache(3 * time.Second),
		secretWriter: deps.SecretWriter,
		burialGrace:  deps.BurialGrace,
	}

	if err := errors.Join(
		s.agentDef.Register(w), s.artifactDef.Register(w),
		s.standDef.Register(w), s.pipelineDef.Register(w),
		s.triggerDef.Register(w), s.revisionDef.Register(w),
		s.roleDef.Register(w), s.bindingDef.Register(w), s.accountDef.Register(w),
		s.varDef.Register(w), s.secretDef.Register(w),
		s.namespaceDef.Register(w),
		s.gitSourceDef.Register(w),
		s.kindDef.Register(w),
	); err != nil {
		return nil, err
	}

	// Ops behind the flows.
	w.RegisterActivityWithOptions(deps.AgentOps.InstallSSH, activity.RegisterOptions{Name: agentflow.InstallSSHActivity})
	w.RegisterActivityWithOptions(deps.AgentOps.HostKey, activity.RegisterOptions{Name: agentflow.HostKeyActivity})
	w.RegisterActivityWithOptions(deps.AgentOps.Decommission, activity.RegisterOptions{Name: agentflow.DecommissionActivity})
	w.RegisterActivityWithOptions(deps.AgentOps.AgentStatus, activity.RegisterOptions{Name: agentflow.AgentStatusActivity})
	w.RegisterActivityWithOptions(deps.ArtifactOps.Stat, activity.RegisterOptions{Name: artifact.StatActivity})
	w.RegisterActivityWithOptions(deps.ArtifactOps.Delete, activity.RegisterOptions{Name: artifact.DeleteActivity})

	// The server-queue contract the pipeline library calls.
	w.RegisterActivityWithOptions(s.declareAgent, activity.RegisterOptions{Name: wire.DeclareAgentActivity})
	w.RegisterActivityWithOptions(s.declareArtifact, activity.RegisterOptions{Name: wire.DeclareArtifactActivity})
	w.RegisterActivityWithOptions(s.deleteResource, activity.RegisterOptions{Name: wire.DeleteResourceActivity})
	w.RegisterActivityWithOptions(s.ensureContainer, activity.RegisterOptions{Name: wire.EnsureContainerActivity})
	w.RegisterActivityWithOptions(s.runCleanup, activity.RegisterOptions{Name: wire.RunCleanupActivity})
	w.RegisterActivityWithOptions(s.startChildRun, activity.RegisterOptions{Name: wire.StartChildRunActivity})
	w.RegisterActivityWithOptions(s.awaitChildRun, activity.RegisterOptions{Name: wire.AwaitChildRunActivity})
	w.RegisterActivityWithOptions(s.agentUserData, activity.RegisterOptions{Name: wire.AgentUserDataActivity})
	w.RegisterActivityWithOptions(s.attachAgent, activity.RegisterOptions{Name: wire.AttachAgentActivity})
	w.RegisterActivityWithOptions(s.attachArtifact, activity.RegisterOptions{Name: wire.AttachArtifactActivity})
	w.RegisterActivityWithOptions(s.selectAgents, activity.RegisterOptions{Name: wire.SelectAgentsActivity})
	w.RegisterActivityWithOptions(s.publishCapability, activity.RegisterOptions{Name: wire.PublishCapabilityActivity})
	w.RegisterActivityWithOptions(s.reportLeak, activity.RegisterOptions{Name: wire.ReportLeakActivity})
	w.RegisterActivityWithOptions(s.transferResource, activity.RegisterOptions{Name: wire.TransferResourceActivity})
	w.RegisterActivityWithOptions(s.standCascade, activity.RegisterOptions{Name: standflow.CascadeActivity})
	w.RegisterActivityWithOptions(s.runActive, activity.RegisterOptions{Name: standflow.RunActiveActivity})
	w.RegisterActivityWithOptions(s.standExpire, activity.RegisterOptions{Name: standflow.ExpireActivity})
	w.RegisterActivityWithOptions(s.standDirty, activity.RegisterOptions{Name: standflow.DirtyActivity})
	w.RegisterActivityWithOptions(s.runState, activity.RegisterOptions{Name: standflow.RunStateActivity})
	// The trigger contour: the arbiter's arms and the firing path.
	w.RegisterActivityWithOptions(s.triggerFire, activity.RegisterOptions{Name: triggerflow.FireActivity})
	w.RegisterActivityWithOptions(s.autoStartRun, activity.RegisterOptions{Name: pipelineflow.StartActivity})
	w.RegisterActivityWithOptions(s.countRuns, activity.RegisterOptions{Name: pipelineflow.CountActivity})
	w.RegisterActivityWithOptions(s.lookupRun, activity.RegisterOptions{Name: pipelineflow.LookupActivity})
	w.RegisterActivityWithOptions(s.cancelRuns, activity.RegisterOptions{Name: pipelineflow.CancelActivity})
	w.RegisterActivityWithOptions(s.resolveRevision, activity.RegisterOptions{Name: pipelineflow.ResolveActivity})
	w.RegisterActivityWithOptions(s.forgetSecret, activity.RegisterOptions{Name: valueflow.ForgetActivity})
	w.RegisterActivityWithOptions(s.ensureNamespace, activity.RegisterOptions{Name: nsflow.EnsureActivity})
	w.RegisterActivityWithOptions(s.retireNamespace, activity.RegisterOptions{Name: nsflow.RetireActivity})
	// The source contour: a checkout is fetched.
	w.RegisterActivityWithOptions(s.fetchGitSource, activity.RegisterOptions{Name: sourceflow.FetchActivity})
	// The dictionary polices itself through these two.
	w.RegisterActivityWithOptions(s.auditKind, activity.RegisterOptions{Name: kindflow.AuditActivity})
	w.RegisterActivityWithOptions(s.retireKind, activity.RegisterOptions{Name: kindflow.RetireActivity})
	// Deleting a record takes its bytes with it.
	w.RegisterActivityWithOptions(s.sweepSource, activity.RegisterOptions{Name: sourceflow.SweepActivity})
	w.RegisterActivityWithOptions(s.sweepRevision, activity.RegisterOptions{Name: revisionflow.SweepActivity})
	w.RegisterActivityWithOptions(s.sweepPipeline, activity.RegisterOptions{Name: pipelineflow.SweepActivity})
	w.RegisterActivityWithOptions(s.reconcileTriggersAct, activity.RegisterOptions{Name: pipelineflow.ReconcileTriggersActivity})
	// The source-first contour: the revision record's Init calls this.
	w.RegisterActivityWithOptions(s.materializeRevision, activity.RegisterOptions{Name: revisionflow.MaterializeActivity})
	return s, nil
}

// triggerFire lands one firing on the pipeline record — the arbiter.
func (s *Worker) triggerFire(ctx context.Context, req triggerflow.FireRequest) error {
	pipelines := entclient.Bind(s.pipelineDef, s.deps.Client, wire.ServerQueue)
	_, err := entclient.ExecWithStart(ctx, pipelines, entity.ResourceID(req.PipelineId),
		pipelineflow.Spec{}, pipelineflow.FireCmd{Trigger: req.Trigger, Params: req.Params, Event: req.Event})
	return err
}

// resolveRevision reads what one revision holds — the image it built
// and the manifest it left in the blob store. The pipeline record
// calls this while activating, so the manifest never travels through a
// command payload into that record's history.
func (s *Worker) resolveRevision(ctx context.Context, req pipelineflow.ResolveReq) (pipelineflow.Activation, error) {
	ph, _, st, err := s.DescribeRevision(ctx, req.PipelineId, req.RevisionId)
	if err != nil {
		return pipelineflow.Activation{}, err
	}
	if ph != entity.PhaseReady || st.Image == "" {
		return pipelineflow.Activation{}, fmt.Errorf("revision %s is %s, not a built image", req.RevisionId, ph)
	}
	raw, err := s.blobBytes(ctx, st.ManifestLocation)
	if err != nil {
		return pipelineflow.Activation{}, fmt.Errorf("manifest of %s: %w", req.RevisionId, err)
	}
	var m manifestpb.Manifest
	if err := protojson.Unmarshal(raw, &m); err != nil {
		return pipelineflow.Activation{}, fmt.Errorf("manifest: %w", err)
	}
	// A revision that declares a trigger this pipeline cannot serve
	// never becomes the active one.
	if err := validateTriggers(&m); err != nil {
		return pipelineflow.Activation{}, temporal.NewNonRetryableApplicationError(err.Error(), "BadManifest", err)
	}
	return pipelineflow.Activation{Image: st.Image, Manifest: raw, Concurrency: m.GetConcurrency()}, nil
}

// reconcileTriggersAct lands a manifest's declarations as records:
// its triggers, and its kinds into the dictionary — both are records
// of their own, so making them match is a side effect, not a decision.
func (s *Worker) reconcileTriggersAct(ctx context.Context, req pipelineflow.ReconcileReq) error {
	var m manifestpb.Manifest
	if err := protojson.Unmarshal(req.Manifest, &m); err != nil {
		return fmt.Errorf("manifest: %w", err)
	}
	if err := s.reconcileKindRecords(ctx, req.PipelineId, m.GetKinds(), m.GetKindDecls()); err != nil {
		return err
	}
	return s.reconcileTriggers(ctx, req.PipelineId, m.GetTriggers())
}

// blobBytes reads one blob whole.
func (s *Worker) blobBytes(ctx context.Context, location string) ([]byte, error) {
	if location == "" || s.deps.Blobs == nil {
		return nil, fmt.Errorf("no manifest was stored")
	}
	rc, err := s.deps.Blobs.Get(ctx, s.deps.Namespace, location)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rc.Close() }()
	return io.ReadAll(rc)
}

// FirePipeline lands one firing on the pipeline record and returns the
// arbiter's decision — the ONE path a run starts by, whoever asked.
func (s *Worker) FirePipeline(ctx context.Context, pipelineId string, cmd pipelineflow.FireCmd) (pipelineflow.FireRes, error) {
	pipelines := entclient.Bind(s.pipelineDef, s.deps.Client, wire.ServerQueue)
	return entclient.ExecWithStart(ctx, pipelines, entity.ResourceID(pipelineId), pipelineflow.Spec{}, cmd)
}

// autoStartRun starts a trigger-decided run: the image from the
// pipeline record, the webhook body merged into the reserved "event"
// params field.
func (s *Worker) autoStartRun(ctx context.Context, req pipelineflow.StartReq) (string, error) {
	if s.startRun == nil {
		return "", fmt.Errorf("run starter is not wired yet")
	}
	st, err := s.GetPipeline(ctx, req.PipelineId)
	if err != nil {
		return "", err
	}
	params := req.Params
	if len(req.Event) > 0 {
		merged := map[string]json.RawMessage{}
		if len(params) > 0 {
			if err := json.Unmarshal(params, &merged); err != nil {
				return "", fmt.Errorf("trigger params: %w", err)
			}
		}
		merged["event"] = req.Event
		if params, err = json.Marshal(merged); err != nil {
			return "", err
		}
	}
	// A person's firing carries no trigger name; it still goes through
	// the arbiter, so the concurrency policy applies to humans exactly
	// as it applies to cron.
	fired := req.Trigger
	if fired == "" {
		fired = "manual"
	}
	runId := req.RunId
	if runId == "" {
		runId = fmt.Sprintf("%s-%s-%s", req.PipelineId, fired,
			time.Now().UTC().Format("20060102-150405"))
	}
	trigger := triggerLabelValue(st.Manifest, req.Trigger)
	// One run is one trace, rooted at the run: a scheduled start is cut
	// loose from the pipeline record's trace, or every run of a pipeline
	// would lie in one trace. The correlation stays on graphene.run.
	rooted, release := temporalclient.Detached(ctx)
	defer release()
	if err := s.startRun(rooted, runId, req.PipelineId, params, st.Image, req.Labels, trigger, ""); err != nil {
		return "", err
	}
	return runId, nil
}

// triggerLabelValue renders "kind:name" for the run's trigger label —
// the kind comes from the published manifest; a trigger the manifest
// no longer names keeps just its name.
func triggerLabelValue(rawManifest json.RawMessage, name string) string {
	var m manifestpb.Manifest
	if len(rawManifest) > 0 && protojson.Unmarshal(rawManifest, &m) == nil {
		for _, tr := range m.GetTriggers() {
			if tr.GetName() == name {
				return tr.GetKind() + ":" + name
			}
		}
	}
	return name
}

// lookupRun tells the arbiter whether a run id is taken, and whether by
// this very request. Only the service's own NotFound means absent; any
// other failure is an unknown answer and the activity retries.
func (s *Worker) lookupRun(ctx context.Context, req pipelineflow.LookupReq) (pipelineflow.LookupRes, error) {
	desc, err := s.deps.Client.DescribeWorkflowExecution(ctx, "run/"+req.RunId, "")
	var notFound *serviceerror.NotFound
	if errors.As(err, &notFound) {
		return pipelineflow.LookupRes{}, nil
	}
	if err != nil {
		return pipelineflow.LookupRes{}, err
	}
	return pipelineflow.LookupRes{
		Exists: true,
		Same:   pipelineflow.SameRequest(desc.GetWorkflowExecutionInfo(), req.PipelineId, req.Params),
	}, nil
}

// countRuns counts the pipeline's running runs via visibility.
func (s *Worker) countRuns(ctx context.Context, pipelineId string) (int64, error) {
	resp, err := s.deps.Client.CountWorkflow(ctx, &workflowservice.CountWorkflowExecutionsRequest{
		Query: fmt.Sprintf("WorkflowType = %q AND ExecutionStatus = 'Running'", pipelineId),
	})
	if err != nil {
		return 0, err
	}
	return resp.GetCount(), nil
}

// cancelRuns cancels every running run of the pipeline (the
// cancel-previous policy); teardown still runs on each.
func (s *Worker) cancelRuns(ctx context.Context, pipelineId string) error {
	list, err := s.deps.Client.ListWorkflow(ctx, &workflowservice.ListWorkflowExecutionsRequest{
		Query: fmt.Sprintf("WorkflowType = %q AND ExecutionStatus = 'Running'", pipelineId),
	})
	if err != nil {
		return err
	}
	for _, ex := range list.GetExecutions() {
		runId, _ := cutPrefix(ex.GetExecution().GetWorkflowId(), "run/")
		if _, err := CancelRun(ctx, s.deps.Client, runId); err != nil {
			s.deps.Log.Warn("cancel-previous", xlog.String("workflow", ex.GetExecution().GetWorkflowId()), xlog.Err(err))
		}
	}
	return nil
}

// runActive reports whether a workflow (a run) still runs — the
// stand's guard against tearing a holding from under its origin.
func (s *Worker) runActive(ctx context.Context, workflowId string) (bool, error) {
	desc, err := s.deps.Client.DescribeWorkflowExecution(ctx, workflowId, "")
	if err != nil {
		// An unknown record is not a live run.
		return false, nil
	}
	return desc.GetWorkflowExecutionInfo().GetStatus() == enums.WORKFLOW_EXECUTION_STATUS_RUNNING, nil
}

// standExpire deletes the CALLING stand — its TTL or idle timeout ran
// out. The stand is read from the activity's own workflow, so no request
// can expire another stand.
func (s *Worker) standExpire(ctx context.Context) error {
	caller := activity.GetInfo(ctx).WorkflowExecution.ID
	if !strings.HasPrefix(caller, "stand/") {
		return temporal.NewNonRetryableApplicationError(caller+" is not a stand", "not_a_stand", nil)
	}
	return s.DeleteOne(ctx, caller)
}

// standDirty lists the agents on the CALLING stand whose records carry
// leaks: every holding's tree is walked down the owner index. The stand
// is the activity's own workflow, never a request field.
func (s *Worker) standDirty(ctx context.Context) ([]string, error) {
	caller := activity.GetInfo(ctx).WorkflowExecution.ID
	standId, ok := strings.CutPrefix(caller, "stand/")
	if !ok {
		return nil, temporal.NewNonRetryableApplicationError(caller+" is not a stand", "not_a_stand", nil)
	}
	return s.dirtyOf(ctx, standId)
}

// dirtyOf lists the agents with leaks anywhere in the stand's trees.
func (s *Worker) dirtyOf(ctx context.Context, standId string) ([]string, error) {
	stands := entclient.Bind(s.standDef, s.deps.Client, wire.ServerQueue)
	desc, err := stands.Describe(ctx, entity.ResourceID(standId))
	if err != nil {
		return nil, err
	}
	agents := entclient.Bind(s.agentDef, s.deps.Client, wire.ServerQueue)
	var dirty []string
	queue := make([]string, 0, len(desc.State.Holdings))
	for held := range desc.State.Holdings {
		queue = append(queue, held)
	}
	seen := map[string]bool{}
	for len(queue) > 0 {
		record := queue[0]
		queue = queue[1:]
		if seen[record] {
			continue
		}
		seen[record] = true
		if agentId, isAgent := strings.CutPrefix(record, string(agentflow.Kind)+"/"); isAgent {
			a, err := agents.Describe(ctx, entity.ResourceID(agentId))
			if err != nil {
				return nil, err
			}
			if len(a.State.Leaks) > 0 || a.State.LeaksOverflow > 0 {
				dirty = append(dirty, record)
			}
		}
		if err := queryLiteral(record); err != nil {
			return nil, err
		}
		children, err := ownedBy(ctx, s.deps.Client, ref.OwnerRef(record), "")
		if err != nil {
			return nil, err
		}
		queue = append(queue, children...)
	}
	sort.Strings(dirty)
	return dirty, nil
}

// runState answers whether a run is running, closed, or unknown (never
// started) — a lease taken before the run starts waits for it.
func (s *Worker) runState(ctx context.Context, runId string) (string, error) {
	desc, err := s.deps.Client.DescribeWorkflowExecution(ctx, "run/"+runId, "")
	if err != nil {
		if notFound(err) {
			return standflow.RunUnknown, nil
		}
		return "", err
	}
	if desc.GetWorkflowExecutionInfo().GetStatus() == enums.WORKFLOW_EXECUTION_STATUS_RUNNING {
		return standflow.RunRunning, nil
	}
	return standflow.RunClosed, nil
}

// maxOwnerHops bounds an ownership climb.
const maxOwnerHops = 32

// LeasedStandOf reports whether ref sits on a leased stand — it is the
// stand, or its ownership chain ends at one — and which stand.
func (s *Worker) LeasedStandOf(ctx context.Context, record string) (string, bool, error) {
	stand, onStand := strings.CutPrefix(record, "stand/")
	cur := record
	for hops := 0; !onStand; hops++ {
		if hops == maxOwnerHops {
			// A chain this deep is not a tree the server built: refuse
			// rather than guess it is off every stand.
			return "", false, fmt.Errorf("%s: ownership chain deeper than %d", record, maxOwnerHops)
		}
		owner, err := s.ownerOf(ctx, cur)
		if notFound(err) || (err == nil && owner == "") {
			return "", false, nil
		}
		if err != nil {
			return "", false, err
		}
		// A run or a pipeline ends the chain: the record is not parked.
		if kind, _, _ := strings.Cut(owner, "/"); kind == "run" || kind == "pipeline" {
			return "", false, nil
		}
		stand, onStand = strings.CutPrefix(owner, "stand/")
		cur = owner
	}
	stands := entclient.Bind(s.standDef, s.deps.Client, wire.ServerQueue)
	// The question is short: a stand answers in milliseconds, and one
	// that cannot answer must not hold the delete for the client's
	// whole patience.
	qctx, cancel := context.WithTimeout(ctx, standQueryTimeout)
	defer cancel()
	desc, err := stands.Describe(qctx, entity.ResourceID(stand))
	if notFound(err) {
		return "", false, nil
	}
	// A stand that cannot answer cannot hold a lease either: a lease is
	// commands, and none runs on it. What sits on it is then the
	// delete's to take down — the stand's own delete above all, which
	// buries it and lets the sweep take the rest. Only a history of
	// failing tasks says so; a stand that merely did not answer in time
	// still refuses the delete.
	if err != nil && cannotRun(ctx, s.deps.Client, string(standflow.Kind)+"/"+stand) {
		return stand, false, nil
	}
	if err != nil {
		return "", false, err
	}
	return stand, desc.State.Lease != nil, nil
}

// standQueryTimeout bounds the question put to a stand.
const standQueryTimeout = 5 * time.Second

// stuckStreak is how many workflow tasks of any kind of failure in a row,
// with none completed since, make a record one that cannot run. A live
// record completes a task at every tick, and one failed task is an
// ordinary event — a worker that went away mid-task.
const stuckStreak = 3

// taskLedger is what a record's history says of its workflow tasks.
type taskLedger struct {
	completed, failed time.Time // the last of each
	streak            int       // failures and timeouts since the last completion
	// unplayable says the last failure was of a kind no retry mends: the
	// history does not replay under the code, and every retry fails the
	// same way.
	unplayable bool
}

// readTasks walks a record's history for its workflow tasks.
func readTasks(ctx context.Context, c client.Client, workflowId, runId string) (taskLedger, error) {
	it := c.GetWorkflowHistory(ctx, workflowId, runId, false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	var l taskLedger
	for it.HasNext() {
		ev, err := it.Next()
		if err != nil {
			return l, err
		}
		kind := ev.GetEventType()
		if kind == enums.EVENT_TYPE_WORKFLOW_TASK_COMPLETED {
			l.completed, l.streak, l.unplayable = ev.GetEventTime().AsTime(), 0, false
		} else if failed := kind == enums.EVENT_TYPE_WORKFLOW_TASK_FAILED || kind == enums.EVENT_TYPE_WORKFLOW_TASK_TIMED_OUT; failed {
			cause := ev.GetWorkflowTaskFailedEventAttributes().GetCause()
			l.failed, l.streak = ev.GetEventTime().AsTime(), l.streak+1
			l.unplayable = cause == enums.WORKFLOW_TASK_FAILED_CAUSE_NON_DETERMINISTIC_ERROR ||
				cause == enums.WORKFLOW_TASK_FAILED_CAUSE_RESET_WORKFLOW
		}
	}
	return l, nil
}

// cannotRun reports whether the record cannot go on with its tasks: its
// history failed to replay — no retry replays it differently — or its
// tasks fail one after another. No command and no query reaches it
// then. A history that cannot be read says nothing.
func cannotRun(ctx context.Context, c client.Client, workflowId string) bool {
	tasks, err := readTasks(ctx, c, workflowId, "")
	return err == nil && (tasks.unplayable || tasks.streak >= stuckStreak)
}

// notFound reports a Temporal "no such workflow".
func notFound(err error) bool {
	var nf *serviceerror.NotFound
	return errors.As(err, &nf)
}

// standCascade is the stand's teardown arm: subtree first, then the
// resource itself.
func (s *Worker) standCascade(ctx context.Context, held string) error {
	if err := s.CascadeDelete(ctx, ref.OwnerRef(held)); err != nil {
		return err
	}
	return s.DeleteOne(ctx, held)
}

// PublishManifest records what a pipeline binary is (lazy entity, dedup
// by content inside). A non-empty image also updates the pipeline's
// current worker image — that is what a push records.
func (s *Worker) PublishManifest(ctx context.Context, pipelineId string, raw json.RawMessage, image string) error {
	return s.publishManifest(ctx, pipelineId, raw, image)
}

func (s *Worker) publishManifest(ctx context.Context, pipelineId string, raw json.RawMessage, image string) error {
	var m manifestpb.Manifest
	if err := protojson.Unmarshal(raw, &m); err != nil {
		return fmt.Errorf("manifest: %w", err)
	}
	if err := validateTriggers(&m); err != nil {
		return err
	}
	pipelines := entclient.Bind(s.pipelineDef, s.deps.Client, wire.ServerQueue)
	_, err := entclient.ExecWithStart(ctx, pipelines, entity.ResourceID(pipelineId),
		pipelineflow.Spec{},
		pipelineflow.PublishCmd{Manifest: raw, Image: image, Concurrency: m.GetConcurrency()})
	if err != nil {
		return err
	}
	if err := s.reconcileKindRecords(ctx, pipelineId, m.GetKinds(), m.GetKindDecls()); err != nil {
		return err
	}
	return s.reconcileTriggers(ctx, pipelineId, m.GetTriggers())
}

// validateTriggers rejects declarations the pipeline cannot serve: a
// webhook needs the reserved "event" params field to land its body in.
func validateTriggers(m *manifestpb.Manifest) error {
	hasEvent := false
	for _, f := range m.GetParamsSchema().GetFields() {
		if f.GetName() == "event" {
			hasEvent = true
		}
	}
	for _, t := range m.GetTriggers() {
		if (t.GetKind() == "webhook" || t.GetKind() == "pipeline") && !hasEvent {
			return fmt.Errorf("%s trigger %q: the params type needs an `event json.RawMessage` field for the payload", t.GetKind(), t.GetName())
		}
		if t.GetKind() == "pipeline" {
			upstream, _, _ := strings.Cut(t.GetSpec(), ":")
			if upstream == m.GetPipelineId() {
				return fmt.Errorf("trigger %q: a pipeline cannot be its own upstream", t.GetName())
			}
		}
	}
	return nil
}

// reconcileTriggers makes the trigger records match the declarations:
// create the new, delete the vanished, recreate the changed (a spec is
// immutable — the firing history restarts with it).
func (s *Worker) reconcileTriggers(ctx context.Context, pipelineId string, declared []*manifestpb.Trigger) error {
	triggers := entclient.Bind(s.triggerDef, s.deps.Client, wire.ServerQueue)
	want := map[entity.ResourceID]triggerflow.Spec{}
	for _, t := range declared {
		want[triggerflow.Id(pipelineId, t.GetName())] = triggerflow.Spec{
			PipelineId: pipelineId,
			Kind:       t.GetKind(),
			Name:       t.GetName(),
			Spec:       t.GetSpec(),
			SecretName: t.GetSecretName(),
			Params:     t.GetParams(),
		}
	}
	// The existing records of this pipeline, by the ownership mirror.
	list, err := s.deps.Client.ListWorkflow(ctx, &workflowservice.ListWorkflowExecutionsRequest{
		Query: fmt.Sprintf("%s = 'trigger' AND %s = %q AND ExecutionStatus = 'Running'",
			entdefine.SearchAttrKind.GetName(), wire.SearchAttrOwner.GetName(), "pipeline/"+pipelineId),
	})
	if err != nil {
		return err
	}
	existing := map[entity.ResourceID]bool{}
	for _, ex := range list.GetExecutions() {
		rid := entity.ResourceID(strings.TrimPrefix(ex.GetExecution().GetWorkflowId(), string(triggerflow.Kind)+"/"))
		existing[rid] = true
		spec, ok := want[rid]
		if !ok {
			// Vanished from the code — the next push unapplies it.
			if err := triggers.Delete(ctx, rid); err != nil {
				return fmt.Errorf("trigger %s: %w", rid, err)
			}
			continue
		}
		desc, err := triggers.Describe(ctx, rid)
		if err == nil && !specEqual(desc.Spec, spec) {
			// Changed: recreate (specs are immutable).
			if err := triggers.Delete(ctx, rid); err != nil {
				return fmt.Errorf("trigger %s: %w", rid, err)
			}
			existing[rid] = false
		}
	}
	for rid, spec := range want {
		if existing[rid] {
			continue
		}
		if _, err := triggers.CreateOrAttach(ctx, rid, spec,
			entclient.WithLabels(map[string]string{syslabels.Pipeline: pipelineId})); err != nil {
			return fmt.Errorf("trigger %s: %w", rid, err)
		}
	}
	return nil
}

// GetPipeline reads the pipeline record's state.
func (s *Worker) GetPipeline(ctx context.Context, pipelineId string) (pipelineflow.State, error) {
	pipelines := entclient.Bind(s.pipelineDef, s.deps.Client, wire.ServerQueue)
	desc, err := pipelines.Describe(ctx, entity.ResourceID(pipelineId))
	if err != nil {
		return pipelineflow.State{}, err
	}
	return desc.State, nil
}

// DescribePipelineFull reads a pipeline record whole — its declared
// source as well as its current state.
func (s *Worker) DescribePipelineFull(ctx context.Context, pipelineId string) (entity.Phase, pipelineflow.Spec, pipelineflow.State, error) {
	pipelines := entclient.Bind(s.pipelineDef, s.deps.Client, wire.ServerQueue)
	out, err := pipelines.Describe(ctx, entity.ResourceID(pipelineId))
	if err != nil {
		return "", pipelineflow.Spec{}, pipelineflow.State{}, err
	}
	return out.Phase, out.Spec, out.State, nil
}

// materializeRevision is the activity behind a revision's Init: read
// the uploaded source, build it, keep the log. Progress goes out as
// heartbeats — the record's own liveness, readable by anyone watching
// it, with no connection held open anywhere.
func (s *Worker) materializeRevision(ctx context.Context, req revisionflow.MaterializeReq) (revisionflow.MaterializeRes, error) {
	var res revisionflow.MaterializeRes
	if s.deps.Materializer == nil || s.deps.Blobs == nil {
		return res, fmt.Errorf("materialization is not configured on this installation")
	}
	rc, err := s.deps.Blobs.Get(ctx, s.deps.Namespace, req.SourceLocation)
	if err != nil {
		return res, fmt.Errorf("source %s: %w", req.SourceLocation, err)
	}
	src, err := io.ReadAll(rc)
	_ = rc.Close()
	if err != nil {
		return res, fmt.Errorf("source %s: %w", req.SourceLocation, err)
	}

	out, buildErr := s.deps.Materializer.Materialize(ctx, s.deps.Namespace, req.PipelineId, req.RevisionId, req.Runtime, src,
		func(stage, message string) {
			activity.RecordHeartbeat(ctx, stage+": "+message)
		})
	// The log is diagnostics: it is kept for a failed build too — that
	// is the whole point of the record surviving its failure.
	if out.BuildLog != "" {
		location := fmt.Sprintf("revisions/%s/%s/build.log", req.PipelineId, req.RevisionId)
		if _, err := s.deps.Blobs.Put(ctx, s.deps.Namespace, location, strings.NewReader(out.BuildLog)); err == nil {
			res.LogLocation = location
		}
	}
	if buildErr != nil {
		return res, buildErr
	}
	res.Image = out.ImageRef
	res.ManifestLocation = out.ManifestLocation
	// The binary's own name must be the record's: the door starts runs
	// by the RECORD's name, and a worker that answers to another one
	// leaves every run hanging on an empty queue. Refusing here turns
	// a silent forever-Running into a build error.
	if raw, rerr := s.blobBytes(ctx, out.ManifestLocation); rerr == nil {
		var m struct {
			PipelineId string `json:"pipelineId"`
		}
		if json.Unmarshal(raw, &m) == nil && m.PipelineId != "" && m.PipelineId != req.PipelineId {
			return res, temporal.NewNonRetryableApplicationError(
				fmt.Sprintf("the binary declares pipeline %q, the record is %q: pipeline.Main's name must match the record", m.PipelineId, req.PipelineId),
				"WrongPipelineName", nil)
		}
	}
	return res, nil
}

// DeclareRevision creates (or attaches to) one revision record: the
// build IS its Init, so the same source digest attaches to the running
// or finished build instead of starting a second one.
func (s *Worker) DeclareRevision(ctx context.Context, pipelineId, revisionId string, spec revisionflow.Spec) error {
	revisions := entclient.Bind(s.revisionDef, s.deps.Client, wire.ServerQueue)
	raw, err := json.Marshal(spec)
	if err != nil {
		return err
	}
	_, err = revisions.CreateOrAttach(ctx, revisionflow.Id(pipelineId, revisionId), spec,
		entclient.WithLabels(s.marksFor(string(revisionflow.Kind), raw)))
	return err
}

// DescribeRevision reads one revision record.
func (s *Worker) DescribeRevision(ctx context.Context, pipelineId, revisionId string) (entity.Phase, revisionflow.Spec, revisionflow.State, error) {
	revisions := entclient.Bind(s.revisionDef, s.deps.Client, wire.ServerQueue)
	out, err := revisions.Describe(ctx, revisionflow.Id(pipelineId, revisionId))
	if err != nil {
		return "", revisionflow.Spec{}, revisionflow.State{}, err
	}
	return out.Phase, out.Spec, out.State, nil
}

// --- the authorization store (authz.Store) ---

// Roles returns the installation's roles: the built-ins, then whatever
// the installation wrote over them. A record that cannot be read fails
// the whole read — a partial set would deny what the record allows —
// and one gone since the listing is simply not there.
func (s *Worker) Roles(ctx context.Context) (map[string]authz.Rules, error) {
	out := authz.Builtins()
	ids, err := s.listKind(ctx, string(rbacflow.RoleKind))
	if err != nil {
		return nil, err
	}
	roles := entclient.Bind(s.roleDef, s.deps.Client, wire.ServerQueue)
	for _, id := range ids {
		desc, err := roles.Describe(ctx, entity.ResourceID(id))
		if err != nil {
			if gone(err) {
				continue
			}
			return nil, err
		}
		if desc.Phase != entity.PhaseReady {
			continue
		}
		out[id] = desc.State.Rules
	}
	return out, nil
}

// Bindings returns every role binding; each names its namespace. Read
// failures fail the whole read, as for Roles.
func (s *Worker) Bindings(ctx context.Context) ([]authz.Binding, error) {
	ids, err := s.listKind(ctx, string(rbacflow.BindingKind))
	if err != nil {
		return nil, err
	}
	bindings := entclient.Bind(s.bindingDef, s.deps.Client, wire.ServerQueue)
	out := make([]authz.Binding, 0, len(ids))
	for _, id := range ids {
		desc, err := bindings.Describe(ctx, entity.ResourceID(id))
		if err != nil {
			if gone(err) {
				continue
			}
			return nil, err
		}
		if desc.Phase != entity.PhaseReady {
			continue
		}
		st := desc.State
		out = append(out, authz.Binding{Role: st.Role, Subjects: st.Subjects, Namespace: st.Namespace})
	}
	return out, nil
}

// gone reports a record that no longer exists.
func gone(err error) bool {
	var notFound *serviceerror.NotFound
	return errors.As(err, &notFound)
}

// listKind lists the ids of one kind from visibility.
func (s *Worker) listKind(ctx context.Context, kind string) ([]string, error) {
	page, err := s.deps.Client.ListWorkflow(ctx, &workflowservice.ListWorkflowExecutionsRequest{
		Query: fmt.Sprintf("%s = %q AND ExecutionStatus = 'Running'", entdefine.SearchAttrKind.GetName(), kind),
	})
	if err != nil {
		return nil, err
	}
	prefix := kind + "/"
	out := make([]string, 0, len(page.GetExecutions()))
	for _, e := range page.GetExecutions() {
		id := e.GetExecution().GetWorkflowId()
		if len(id) > len(prefix) {
			out = append(out, id[len(prefix):])
		}
	}
	return out, nil
}

// DeclareRole writes one role; its rules are validated by the record.
func (s *Worker) DeclareRole(ctx context.Context, name string, spec rbacflow.RoleSpec) error {
	roles := entclient.Bind(s.roleDef, s.deps.Client, wire.ServerQueue)
	if _, err := roles.CreateOrAttach(ctx, entity.ResourceID(name), spec); err != nil {
		return err
	}
	// An existing role takes the new rules through its own command, so
	// the change lands in its history.
	_, err := entclient.Exec(ctx, roles, entity.ResourceID(name), rbacflow.SetRulesCmd{Rules: spec.Rules})
	return err
}

// DeclareBinding writes one role binding.
func (s *Worker) DeclareBinding(ctx context.Context, name string, spec rbacflow.BindingSpec) error {
	bindings := entclient.Bind(s.bindingDef, s.deps.Client, wire.ServerQueue)
	if _, err := bindings.CreateOrAttach(ctx, entity.ResourceID(name), spec); err != nil {
		return err
	}
	_, err := entclient.Exec(ctx, bindings, entity.ResourceID(name), rbacflow.SetSubjectsCmd{Subjects: spec.Subjects})
	return err
}

// DeclareAccount creates a service account.
func (s *Worker) DeclareAccount(ctx context.Context, name string, spec rbacflow.AccountSpec) error {
	accounts := entclient.Bind(s.accountDef, s.deps.Client, wire.ServerQueue)
	_, err := accounts.CreateOrAttach(ctx, entity.ResourceID(name), spec)
	return err
}

// IssueAccountToken records a minted token on its account, by hash.
func (s *Worker) IssueAccountToken(ctx context.Context, account string, cmd rbacflow.IssueTokenCmd) error {
	accounts := entclient.Bind(s.accountDef, s.deps.Client, wire.ServerQueue)
	_, err := entclient.Exec(ctx, accounts, entity.ResourceID(account), cmd)
	return err
}

// RevokeAccountToken forgets one token of an account.
func (s *Worker) RevokeAccountToken(ctx context.Context, account, tokenId string) error {
	accounts := entclient.Bind(s.accountDef, s.deps.Client, wire.ServerQueue)
	_, err := entclient.Exec(ctx, accounts, entity.ResourceID(account), rbacflow.RevokeTokenCmd{Id: tokenId})
	return err
}

// AccountForToken finds the service account a token hash belongs to.
func (s *Worker) AccountForToken(ctx context.Context, hash string) (string, bool) {
	ids, err := s.listKind(ctx, string(rbacflow.ServiceAccountKind))
	if err != nil {
		return "", false
	}
	accounts := entclient.Bind(s.accountDef, s.deps.Client, wire.ServerQueue)
	now := time.Now()
	for _, id := range ids {
		desc, err := accounts.Describe(ctx, entity.ResourceID(id))
		if err != nil {
			continue
		}
		for _, t := range desc.State.Tokens {
			if t.Hash != hash {
				continue
			}
			if t.Expires != "" {
				if exp, err := time.Parse(time.RFC3339, t.Expires); err == nil && now.After(exp) {
					continue
				}
			}
			return id, true
		}
	}
	return "", false
}

// Note lands one domain event in a record's own history. Used for the
// AUDIT of mutations: who did what to this record, kept where the
// record keeps everything else. Best effort by design — an audit line
// must never fail the operation it describes; a record that is gone
// has nothing to audit.
func (s *Worker) Note(ctx context.Context, ref string, event any) {
	payload, err := json.Marshal(event)
	if err != nil {
		return
	}
	if err := s.deps.Client.SignalWorkflow(ctx, ref, "", entity.NoteSignalName, json.RawMessage(payload)); err != nil {
		s.deps.Log.Debug("audit note not delivered",
			xlog.String("record", ref), xlog.Err(err))
	}
}

// RevisionProgress reads the build's last heartbeat — the record's own
// liveness, no connection held anywhere. Empty when nothing is
// building or the detail is unreadable.
func (s *Worker) RevisionProgress(ctx context.Context, pipelineId, revisionId string) string {
	workflowId := string(revisionflow.Kind) + "/" + string(revisionflow.Id(pipelineId, revisionId))
	desc, err := s.deps.Client.DescribeWorkflowExecution(ctx, workflowId, "")
	if err != nil {
		return ""
	}
	for _, pa := range desc.GetPendingActivities() {
		if pa.GetActivityType().GetName() != revisionflow.MaterializeActivity {
			continue
		}
		var beat string
		if err := converter.GetDefaultDataConverter().FromPayloads(pa.GetHeartbeatDetails(), &beat); err == nil {
			return beat
		}
	}
	return ""
}

// PublishCapability writes a capability onto an agent's record — also
// the HTTP door's implementation.
func (s *Worker) PublishCapability(ctx context.Context, agentId id.AgentId, capability pipeline.Capability) error {
	agents := entclient.Bind(s.agentDef, s.deps.Client, wire.ServerQueue)
	_, err := entclient.Exec(ctx, agents, entity.ResourceID(agentId), agentflow.PublishCapabilityCmd{Capability: capability})
	return err
}

// publishCapability is the activity form.
func (s *Worker) publishCapability(ctx context.Context, agentId id.AgentId, capability pipeline.Capability) error {
	return s.PublishCapability(ctx, agentId, capability)
}

// reportLeak writes onto the machine's record what a record on it could
// not clean up: the machine is dirty until the leak is cleared. The
// record is the CALLING workflow and the machine is the one that
// workflow's queue serves — both read from Temporal, never from the
// request, so a caller cannot dirty a machine it does not run on.
func (s *Worker) reportLeak(ctx context.Context, req wire.ReportLeakRequest) error {
	caller := activity.GetInfo(ctx).WorkflowExecution
	desc, err := s.deps.Client.DescribeWorkflowExecution(ctx, caller.ID, caller.RunID)
	if err != nil {
		return fmt.Errorf("leak report: describe %s: %w", caller.ID, err)
	}
	agentId, _, onMachine := wire.ParseAgentRunQueue(desc.GetExecutionConfig().GetTaskQueue().GetName())
	if !onMachine {
		return temporal.NewNonRetryableApplicationError(
			fmt.Sprintf("leak report: %s does not run on a machine queue", caller.ID), "leak_off_machine", nil)
	}
	agents := entclient.Bind(s.agentDef, s.deps.Client, wire.ServerQueue)
	_, err = entclient.Exec(ctx, agents, entity.ResourceID(agentId), agentflow.ReportLeakCmd{Ref: caller.ID, Error: req.Error})
	return err
}

// attachAgent recognizes an EXISTING agent: no record — an error, never
// a creation. It waits until the agent is ready AND the needs are met.
// AgentExists reports whether an agent record is declared in this
// namespace — the guard against a valid token opening a session for a
// machine no pipeline ever declared. A pipeline declares the record
// before the agent connects, so a legitimate agent always finds one.
//
// A DELETED record no longer answers for its machine: its history still
// describes, but the agent behind it is refused — deny by id, whatever
// token it still holds. A record being deleted keeps its session, so a
// decommission can reach the agent.
func (s *Worker) AgentExists(ctx context.Context, agentId id.AgentId) bool {
	agents := entclient.Bind(s.agentDef, s.deps.Client, wire.ServerQueue)
	desc, err := agents.Describe(ctx, entity.ResourceID(agentId))
	return err == nil && desc.Phase != entity.PhaseDeleted
}

// AgentLabels are the user labels of an agent's record as they are now —
// what the telemetry of its machine is marked with.
func (s *Worker) AgentLabels(ctx context.Context, agentId id.AgentId) (map[string]string, error) {
	agents := entclient.Bind(s.agentDef, s.deps.Client, wire.ServerQueue)
	desc, err := agents.Describe(ctx, entity.ResourceID(agentId))
	if err != nil {
		return nil, fmt.Errorf("labels of agent %s: %w", agentId, err)
	}
	return wire.UserLabels(desc.Labels), nil
}

func (s *Worker) attachAgent(ctx context.Context, agentId id.AgentId, needs []wire.NeedSpec) (pipeline.AgentState, error) {
	ctx = obs.WithEntity(ctx, "agent/"+string(agentId))
	// An attach WAITS for a record it never creates; say so, or the
	// wait reads as silence.
	obs.Info(ctx, "attach: waiting for the agent record to exist and be ready")
	agents := entclient.Bind(s.agentDef, s.deps.Client, wire.ServerQueue)
	rid := entity.ResourceID(agentId)
	for {
		out, err := agents.Describe(ctx, rid)
		if err != nil {
			return pipeline.AgentState{}, fmt.Errorf("agent %s is not known here: %w", agentId, err)
		}
		switch out.Phase {
		case entity.PhaseReady:
			if pipeline.NeedsSatisfied(needs, out.State.Capabilities) {
				return out.State.AgentState, nil
			}
			activity.RecordHeartbeat(ctx, "waiting for capabilities")
		case entity.PhaseCreating:
			activity.RecordHeartbeat(ctx, string(out.Phase))
		case entity.PhaseDeleting, entity.PhaseDeleted, entity.PhaseDeleteFailed, entity.PhaseCreateFailed:
			return pipeline.AgentState{}, fmt.Errorf("agent %s is going away (phase %s)", agentId, out.Phase)
		}
		select {
		case <-ctx.Done():
			return pipeline.AgentState{}, ctx.Err()
		case <-time.After(2 * time.Second):
		}
	}
}

// artifactBytes is what an artifact IS on the wire: its blob and type.
// The owner and the labels are the record's circumstances, not its content.
// Neither is the location: every upload has its own, and the same content
// uploaded again is the same artifact.
func artifactBytes(spec pipeline.ArtifactSpec) any {
	return struct {
		Digest    string `json:"digest"`
		MediaType string `json:"mediaType,omitempty"`
	}{spec.Blob.Digest, spec.MediaType}
}

// discardUpload removes the bytes this declaration brought when the record
// keeps others: the same content at the location of an earlier upload.
// Nobody else can know this location. Best effort: a failure leaves a
// spare copy.
func (s *Worker) discardUpload(ctx context.Context, uploaded, kept ref.BlobRef) {
	if s.deps.ArtifactOps == nil || uploaded.Location == kept.Location {
		return
	}
	if err := s.deps.ArtifactOps.Discard(ctx, uploaded); err != nil {
		s.deps.Log.Warn("a spare upload stayed", xlog.String("location", uploaded.Location), xlog.Err(err))
	}
}

// attachArtifact recognizes an EXISTING artifact.
func (s *Worker) attachArtifact(ctx context.Context, artifactId id.ArtifactId) (pipeline.ArtifactState, error) {
	ctx = obs.WithEntity(ctx, "artifact/"+string(artifactId))
	obs.Info(ctx, "attach: waiting for the artifact record to exist")
	artifacts := entclient.Bind(s.artifactDef, s.deps.Client, wire.ServerQueue)
	rid := entity.ResourceID(artifactId)
	for {
		out, err := artifacts.Describe(ctx, rid)
		if err != nil {
			return pipeline.ArtifactState{}, fmt.Errorf("artifact %s is not known here: %w", artifactId, err)
		}
		switch out.Phase {
		case entity.PhaseReady:
			return out.State.ArtifactState, nil
		case entity.PhaseCreating:
			activity.RecordHeartbeat(ctx, string(out.Phase))
		case entity.PhaseDeleting, entity.PhaseDeleted, entity.PhaseDeleteFailed, entity.PhaseCreateFailed:
			return pipeline.ArtifactState{}, fmt.Errorf("artifact %s is going away (phase %s)", artifactId, out.Phase)
		}
		select {
		case <-ctx.Done():
			return pipeline.ArtifactState{}, ctx.Err()
		case <-time.After(time.Second):
		}
	}
}

// selectAgents lists the agents matching the selector — a snapshot.
func (s *Worker) selectAgents(ctx context.Context, sel wire.AgentSelector) ([]id.AgentId, error) {
	ids, err := listRunning(ctx, s.deps.Client, agentflow.Kind)
	if err != nil {
		return nil, err
	}
	agents := entclient.Bind(s.agentDef, s.deps.Client, wire.ServerQueue)
	var out []id.AgentId
	for _, rid := range ids {
		desc, err := agents.Describe(ctx, rid)
		if err != nil || desc.Phase != entity.PhaseReady {
			continue
		}
		if !labelsMatch(sel.Labels, desc.Spec.Labels) {
			continue
		}
		if !pipeline.NeedsSatisfied(sel.Needs, desc.State.Capabilities) {
			continue
		}
		out = append(out, id.AgentId(rid))
	}
	return out, nil
}

// recordLabels validates the user's labels and adds the system markers:
// graphene.io/run is the creating run, taken from the calling workflow.
func recordLabels(ctx context.Context, user map[string]string) (map[string]string, error) {
	if err := wire.ValidateUserLabels(user); err != nil {
		return nil, err
	}
	out := make(map[string]string, len(user)+1)
	for k, v := range user {
		out[k] = v
	}
	if activity.IsActivity(ctx) {
		info := activity.GetInfo(ctx)
		out[wire.LabelRun] = strings.TrimPrefix(info.WorkflowExecution.ID, "run/")
		// A run's workflow TYPE is its pipeline: a resource created by
		// a run belongs to that project, and asking "what did this
		// project leave behind" must not require walking two records.
		out = syslabels.Merge(out, map[string]string{syslabels.Pipeline: info.WorkflowType.Name})
	}
	return out, nil
}

func labelsMatch(want, have map[string]string) bool {
	for k, v := range want {
		if have[k] != v {
			return false
		}
	}
	return true
}

// transferResource is the activity form of Transfer. The calling
// workflow (the run doing ToStand) is stamped as the transfer's
// origin: the stand will not tear the holding down from under it.
func (s *Worker) transferResource(ctx context.Context, req wire.TransferResourceRequest) error {
	ctx = obs.WithEntity(ctx, string(req.Resource))
	if req.From == "" {
		req.From = activity.GetInfo(ctx).WorkflowExecution.ID
	}
	// Entity updates wait until the resource can accept the command. VM
	// creation may take minutes; that wait is not a dead activity worker.
	// A run may create its OWN pipeline's stand on first use; every other
	// stand must have been applied. The pipeline is the run workflow's
	// type — read from Temporal, never from the request.
	var creator id.PipelineId
	if info := activity.GetInfo(ctx); strings.HasPrefix(info.WorkflowExecution.ID, "run/") {
		creator = id.PipelineId(info.WorkflowType.Name)
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- s.Transfer(ctx, req, creator) }()
	err := heartbeatUntil(ctx, done, "waiting for resource ownership transfer")
	if errors.Is(err, ErrStandMissing) {
		return temporal.NewNonRetryableApplicationError(err.Error(), "stand_missing", err)
	}
	return finalTransferRefusal(err, string(req.Resource), string(req.NewOwner))
}

// CodeTransferRefused names a transfer Temporal refused for good: the
// target closed, the request malformed, the transition forbidden.
const CodeTransferRefused = "transfer_refused"

// closedTarget is Temporal's wording for a precondition that no retry
// changes: the workflow the transfer was aimed at is over.
var closedTarget = regexp.MustCompile(`already completed|not running|is closed`)

// finalTransferRefusal makes Temporal's own refusal of a transfer final.
// A closed target or a malformed request answers the same on every
// retry: retried, it kept finished runs open for hours while their
// machines stayed up. Transport trouble stays retryable, and so does a
// precondition that does not say the target is gone. The refusal names
// the transfer — Temporal's own words name only the cause, and a run
// that ends with it must say which transfer was refused.
func finalTransferRefusal(err error, resource, owner string) error {
	var (
		notFound     *serviceerror.NotFound
		precondition *serviceerror.FailedPrecondition
		invalid      *serviceerror.InvalidArgument
		forbidden    *serviceerror.PermissionDenied
	)
	switch {
	case err == nil, finalAlready(err):
		return err
	case errors.As(err, &notFound), errors.As(err, &invalid), errors.As(err, &forbidden),
		errors.As(err, &precondition) && closedTarget.MatchString(precondition.Message):
		return temporal.NewNonRetryableApplicationError(
			fmt.Sprintf("%s: %s to %s: %v", CodeTransferRefused, resource, owner, err), CodeTransferRefused, err)
	}
	return err
}

// finalAlready reports an error Temporal already treats as final: an
// entity's own non-retryable refusal.
func finalAlready(err error) bool {
	var app *temporal.ApplicationError
	return errors.As(err, &app) && app.NonRetryable()
}

// ErrStandMissing refuses a transfer onto a stand that was never applied:
// a typo in a stand name must not create a stand on the fly.
var ErrStandMissing = errors.New("stand does not exist")

// Transfer gives a resource to a new owner through the entity's own
// transfer command: typed for the system kinds, by wire identity for
// every kind that registered the command (library kinds included).
//
// A resource declared inside an ownership chain moves as ONE tree:
// naming any node hands over the chain's ROOT — the subtree follows by
// ownership. Declared dependencies are indivisible (a vm on a stand
// must not strand its subnet under a finishing run); resources with
// separate fates are simply not chained.
//
// creator is the pipeline whose OWN stand may be created by this transfer
// (a run's ToStand); every other stand must exist already, checked before
// the resource changes hands so a refusal never strands it.
func (s *Worker) Transfer(ctx context.Context, req wire.TransferResourceRequest, creator id.PipelineId) error {
	standId, toStand := strings.CutPrefix(string(req.NewOwner), "stand/")
	stands := entclient.Bind(s.standDef, s.deps.Client, wire.ServerQueue)
	ownStand := toStand && creator != "" && standId == string(creator)
	if toStand && !ownStand {
		desc, err := stands.Describe(ctx, entity.ResourceID(standId))
		if err != nil || desc.Phase != entity.PhaseReady {
			return fmt.Errorf("%w: %s", ErrStandMissing, req.NewOwner)
		}
	}
	if toStand {
		// The climb is a STAND semantic: handing over survivors moves
		// the whole declared tree. A point re-parenting (adopting a
		// declared child) stays point-wise.
		req.Resource = s.transferRoot(ctx, req.Resource)
	}
	kind, resource, ok := strings.Cut(string(req.Resource), "/")
	if !ok {
		return fmt.Errorf("resource ref %q: want kind/id", req.Resource)
	}
	if req.Keep > 0 && !toStand {
		return fmt.Errorf("KeepFor is a stand-stay bound; owner %q is not a stand", req.NewOwner)
	}
	if err := s.transferCmd(ctx, kind, resource, req); err != nil {
		return err
	}
	if toStand {
		// The resource remembers WHERE it is parked. The owner edge
		// already says it, but an owner changes again on release and
		// the marker is what a listing filters by — "what is standing
		// on this stand" must be one query, not a tree walk.
		if err := entclient.SetLabelsRaw(ctx, s.deps.Client, string(req.Resource),
			map[string]string{syslabels.Stand: standId}); err != nil {
			s.deps.Log.Warn("stand marker not set",
				xlog.String("resource", string(req.Resource)), xlog.Err(err))
		}
		// The stand LIVES the handover: its own timer enforces the
		// keep, its history records it.
		accept := standflow.AcceptCmd{Ref: req.Resource, Keep: req.Keep, From: req.From}
		if !ownStand {
			_, err := entclient.Exec(ctx, stands, entity.ResourceID(standId), accept)
			return err
		}
		// A pipeline's own stand is its child, created on first use.
		_, err := entclient.ExecWithStart(ctx, stands, entity.ResourceID(standId),
			standflow.Spec{PipelineId: standId}, accept,
			entclient.WithLabels(map[string]string{syslabels.Pipeline: standId}))
		return err
	}
	return nil
}

// transferRoot climbs the ancestor chain of a resource: an owner that
// is itself a RESOURCE record continues the climb; run, stand,
// pipeline, or no owner ends it. Best effort — an unreadable record
// transfers what was named.
func (s *Worker) transferRoot(ctx context.Context, res ref.OwnerRef) ref.OwnerRef {
	cur := res
	for range 32 {
		owner, err := s.ownerOf(ctx, string(cur))
		if err != nil || owner == "" {
			return cur
		}
		kind, _, ok := strings.Cut(owner, "/")
		if !ok || kind == "run" || kind == "stand" || kind == "pipeline" {
			return cur
		}
		if cur != res {
			s.deps.Log.Info("transfer climbs the ownership chain",
				xlog.String("named", string(res)), xlog.String("via", string(cur)))
		}
		cur = ref.OwnerRef(owner)
	}
	return cur
}

// ownerOf reads a record's EntityOwner from visibility — no workflow
// query, no worker woken.
func (s *Worker) ownerOf(ctx context.Context, workflowId string) (string, error) {
	desc, err := s.deps.Client.DescribeWorkflowExecution(ctx, workflowId, "")
	if err != nil {
		return "", err
	}
	fields := desc.GetWorkflowExecutionInfo().GetSearchAttributes().GetIndexedFields()
	payload, ok := fields[wire.SearchAttrOwner.GetName()]
	if !ok {
		return "", nil
	}
	var owner string
	if err := converter.GetDefaultDataConverter().FromPayload(payload, &owner); err != nil {
		return "", err
	}
	return owner, nil
}

// transferCmd lands transfer-owner on the resource itself.
func (s *Worker) transferCmd(ctx context.Context, kind, resource string, req wire.TransferResourceRequest) error {
	cmd := ownership.TransferCmd{NewOwner: req.NewOwner, Keep: req.Keep}
	switch entity.KindName(kind) {
	case agentflow.Kind:
		agents := entclient.Bind(s.agentDef, s.deps.Client, wire.ServerQueue)
		_, err := entclient.Exec(ctx, agents, entity.ResourceID(resource), cmd)
		return err
	case artifact.Kind:
		artifacts := entclient.Bind(s.artifactDef, s.deps.Client, wire.ServerQueue)
		_, err := entclient.Exec(ctx, artifacts, entity.ResourceID(resource), cmd)
		return err
	default:
		payload, err := json.Marshal(cmd)
		if err != nil {
			return err
		}
		_, err = entclient.ExecRaw(ctx, s.deps.Client, string(req.Resource), wire.TransferOwnerCmdName, payload, "")
		return err
	}
}

// Run polls until ctx ends.
func (s *Worker) Run(ctx context.Context) error {
	err := s.w.Run(interruptFromContext(ctx))
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return err
}

func interruptFromContext(ctx context.Context) <-chan any {
	ch := make(chan any, 1)
	go func() {
		<-ctx.Done()
		ch <- struct{}{}
	}()
	return ch
}

// declareAgent creates (or attaches to) the machine entity and blocks
// until it is ready, heartbeating while it converges.
func (s *Worker) declareAgent(ctx context.Context, agentId id.AgentId, spec pipeline.AgentSpec) (pipeline.AgentState, error) {
	// Called FROM a run, ABOUT an agent: the subject is the agent.
	ctx = obs.WithEntity(ctx, "agent/"+string(agentId))
	machines := entclient.Bind(s.agentDef, s.deps.Client, wire.ServerQueue)
	rid := entity.ResourceID(agentId)
	labels, err := recordLabels(ctx, spec.Labels)
	if err != nil {
		return pipeline.AgentState{}, err
	}
	if _, err := machines.CreateOrAttach(ctx, rid, spec, entclient.WithLabels(labels)); err != nil {
		return pipeline.AgentState{}, err
	}
	for {
		out, err := machines.Describe(ctx, rid)
		if err != nil {
			return pipeline.AgentState{}, err
		}
		switch out.Phase {
		case entity.PhaseReady:
			if pipeline.NeedsSatisfied(spec.Needs, out.State.Capabilities) {
				return out.State.AgentState, nil
			}
			activity.RecordHeartbeat(ctx, "waiting for capabilities")
		case entity.PhaseCreateFailed:
			return pipeline.AgentState{}, fmt.Errorf("agent %s failed to create", agentId)
		case entity.PhaseDeleting, entity.PhaseDeleted, entity.PhaseDeleteFailed:
			return pipeline.AgentState{}, fmt.Errorf("machine %s is going away (phase %s)", agentId, out.Phase)
		case entity.PhaseCreating:
			// still converging — keep polling
		}
		activity.RecordHeartbeat(ctx, string(out.Phase))
		select {
		case <-ctx.Done():
			return pipeline.AgentState{}, ctx.Err()
		case <-time.After(2 * time.Second):
		}
	}
}

// declareArtifact creates the artifact entity and waits for verification.
func (s *Worker) declareArtifact(ctx context.Context, artifactId id.ArtifactId, spec pipeline.ArtifactSpec) (pipeline.ArtifactState, error) {
	ctx = obs.WithEntity(ctx, "artifact/"+string(artifactId))
	artifacts := entclient.Bind(s.artifactDef, s.deps.Client, wire.ServerQueue)
	rid := entity.ResourceID(artifactId)
	labels, err := recordLabels(ctx, spec.Labels)
	if err != nil {
		return pipeline.ArtifactState{}, err
	}
	// A live record of that name keeps the blob it was made with: the
	// start below would only attach to it and answer with the old bytes.
	// An artifact declared again with other ones is refused, never swapped.
	if existing, err := artifacts.Describe(ctx, rid); err == nil &&
		(existing.Phase == entity.PhaseReady || existing.Phase == entity.PhaseCreating) {
		if err := pipeline.CheckRedeclare("artifact", string(artifactId), artifactBytes(existing.Spec), artifactBytes(spec)); err != nil {
			s.discardUpload(ctx, spec.Blob, existing.Spec.Blob)
			return pipeline.ArtifactState{}, err
		}
	}
	if _, err := artifacts.CreateOrAttach(ctx, rid, spec, entclient.WithLabels(labels)); err != nil {
		return pipeline.ArtifactState{}, err
	}
	for {
		out, err := artifacts.Describe(ctx, rid)
		if err != nil {
			return pipeline.ArtifactState{}, err
		}
		switch out.Phase {
		case entity.PhaseReady:
			s.discardUpload(ctx, spec.Blob, out.State.Blob)
			return out.State.ArtifactState, nil
		case entity.PhaseCreateFailed:
			return pipeline.ArtifactState{}, fmt.Errorf("artifact %s failed verification", artifactId)
		case entity.PhaseDeleting, entity.PhaseDeleted, entity.PhaseDeleteFailed:
			return pipeline.ArtifactState{}, fmt.Errorf("artifact %s is going away (phase %s)", artifactId, out.Phase)
		case entity.PhaseCreating:
			// still converging — keep polling
		}
		activity.RecordHeartbeat(ctx, string(out.Phase))
		select {
		case <-ctx.Done():
			return pipeline.ArtifactState{}, ctx.Err()
		case <-time.After(time.Second):
		}
	}
}

// CascadeDelete deletes everything owned by owner, deepest first — the
// sweeper's entry point and the run cleanup's engine. The tree is read
// from the EntityOwner search attribute: one visibility query per node;
// children go before their parent (the vm before the subnet before the
// network).
func (s *Worker) CascadeDelete(ctx context.Context, owner ref.OwnerRef) error {
	return s.cascade(ctx, owner)
}

// DeleteOne deletes one resource by its workflow id and waits for it to
// close.
func (s *Worker) DeleteOne(ctx context.Context, workflowId string) error {
	// An agent takes its machine's queues with it: whatever still runs
	// there, whoever owns it, is deleted while the machine can still be
	// served — once the record is gone nothing can reach its executor.
	if agentId, ok := strings.CutPrefix(workflowId, "agent/"); ok {
		if err := s.drainMachine(ctx, id.AgentId(agentId)); err != nil {
			return err
		}
	}
	// The delete is meant for the record that exists now. Its run is
	// remembered first: names are reused run after run, and a record of
	// the same name born while this one goes is another one.
	runId, running, err := s.runningRun(ctx, workflowId)
	if err != nil {
		return err
	}
	if !running {
		return s.dictionaryAfter(ctx, workflowId) // already gone, or on its way out
	}
	if err := s.deps.Client.SignalWorkflow(ctx, workflowId, "", entity.DeleteSignalName, nil); err != nil {
		// A record that is already gone IS deleted. Teardown has to be
		// idempotent: a stand whose holding vanished some other way
		// would otherwise retry forever and never finish deleting
		// itself, taking the whole project's deletion with it.
		if alreadyGone(err) {
			return s.dictionaryAfter(ctx, workflowId)
		}
		return err
	}
	if err := s.awaitClosed(ctx, workflowId, runId); err != nil {
		return err
	}
	return s.dictionaryAfter(ctx, workflowId)
}

// dictionaryAfter asks the dictionary for one audit when what went is a
// pipeline: the kinds it brought lost a bringer, and an entry nothing
// brings and nothing of it lives removes itself only when told to look.
func (s *Worker) dictionaryAfter(ctx context.Context, gone string) error {
	if !strings.HasPrefix(gone, "pipeline/") {
		return nil
	}
	return s.auditDictionary(ctx)
}

// runningRun is the run of the record that exists now, and whether it is
// running at all.
func (s *Worker) runningRun(ctx context.Context, workflowId string) (string, bool, error) {
	d, err := s.deps.Client.DescribeWorkflowExecution(ctx, workflowId, "")
	if err != nil {
		if alreadyGone(err) {
			return "", false, nil
		}
		return "", false, err
	}
	info := d.GetWorkflowExecutionInfo()
	if info.GetStatus() != enums.WORKFLOW_EXECUTION_STATUS_RUNNING {
		return "", false, nil
	}
	return info.GetExecution().GetRunId(), true, nil
}

// drainMachine deletes every entity record still running on a machine's
// queues, whoever owns it. It runs before the agent's own record goes:
// while the agent is alive its executor can still take down what those
// records made; after it nothing can, and a record nobody serves never
// closes — it held every teardown that waited on it, forever. Each
// record goes down with its own subtree first.
func (s *Worker) drainMachine(ctx context.Context, agentId id.AgentId) error {
	records, err := s.machineRecords(ctx, agentId)
	if err != nil {
		return err
	}
	walk := &cascadeWalk{seen: map[string]bool{}}
	var errs []error
	for _, record := range records {
		if err := s.cascadeOne(ctx, walk, record, false); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// machineRecords lists the running entity records whose queue is one of
// the agent's: agent/<agent>/…, for any run.
func (s *Worker) machineRecords(ctx context.Context, agentId id.AgentId) ([]string, error) {
	prefix := "agent/" + string(agentId) + "/"
	var out []string
	var nextPage []byte
	for {
		resp, err := s.deps.Client.ListWorkflow(ctx, &workflowservice.ListWorkflowExecutionsRequest{
			Query:         runningEntities,
			NextPageToken: nextPage,
		})
		if err != nil {
			return nil, fmt.Errorf("list what runs on agent %s: %w", agentId, err)
		}
		for _, info := range resp.GetExecutions() {
			if strings.HasPrefix(info.GetTaskQueue(), prefix) {
				out = append(out, info.GetExecution().GetWorkflowId())
			}
		}
		nextPage = resp.GetNextPageToken()
		if len(nextPage) == 0 {
			return out, nil
		}
	}
}

// runningEntities is the visibility query for the entity records that
// are open right now.
const runningEntities = "ExecutionStatus = 'Running' AND EntityKind IS NOT NULL"

// alreadyGone reports whether an error means "there is nothing there
// any more" — a finished or never-existing execution.
func alreadyGone(err error) bool {
	var notFound *serviceerror.NotFound
	return errors.As(err, &notFound)
}

// deleteResource is the activity form of the cascade.
func (s *Worker) deleteResource(ctx context.Context, owner ref.OwnerRef) error {
	if err := owner.Validate(); err != nil {
		return err
	}
	return s.cascade(ctx, owner)
}

// cascade deletes everything owned by owner (recursively), deepest
// first; the owner itself is the CALLER's business.
//
// Siblings go down TOGETHER: records under one owner do not depend on
// each other — a dependency is an ownership edge, and a record is
// deleted only after everything it owns is gone. Four machines under one
// subnet take the time of one, not of four.
//
// A record that CLOSED without being deleted — a declaration that failed
// — is gone from the live tree, but what it owns is not: a subnet and
// machines declared under a network the cloud refused keep running, and
// a cascade that walked the live tree alone finished at once and left
// them all. Under a run, the cascade walks the run's closed records too
// and takes down whatever still lives under them.
//
// Names are reused run after run, so below a closed record EVERYTHING is
// looked up within the run: a live record of the same name in another
// run owns its own children, and they are not this teardown's. A closed
// record whose name lives again is skipped for the same reason.
func (s *Worker) cascade(ctx context.Context, owner ref.OwnerRef) error {
	run, _ := strings.CutPrefix(string(owner), "run/")
	c := &cascadeWalk{run: run, seen: map[string]bool{}}
	return s.cascadeIn(ctx, c, owner, false)
}

// cascadeWalk is one cascade: its run ("" — the live tree alone) and the
// records it has already entered, so a record is walked once whatever
// the shape of the closed past.
type cascadeWalk struct {
	run  string
	mu   sync.Mutex
	seen map[string]bool
}

func (c *cascadeWalk) enter(record string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.seen[record] {
		return false
	}
	c.seen[record] = true
	return true
}

// cascadeIn deletes what lives under owner; closedBranch says owner (or
// one above it) is a closed record, where only the run's own records
// count.
func (s *Worker) cascadeIn(ctx context.Context, c *cascadeWalk, owner ref.OwnerRef, closedBranch bool) error {
	if err := queryLiteral(string(owner)); err != nil {
		return err
	}
	scope := ""
	if closedBranch {
		scope = c.run
	}
	children, err := ownedBy(ctx, s.deps.Client, owner, scope)
	if err != nil {
		return err
	}
	var closed []string
	if c.run != "" {
		if closed, err = s.closedOwnedBy(ctx, owner, c.run, children); err != nil {
			return err
		}
	}
	var (
		mu   sync.Mutex
		errs []error
		wg   sync.WaitGroup
		slot = make(chan struct{}, cascadeParallel)
	)
	each := func(ids []string, take func(string) error) {
		for _, id := range ids {
			if !c.enter(id) {
				continue
			}
			wg.Add(1)
			go func() {
				defer wg.Done()
				slot <- struct{}{}
				defer func() { <-slot }()
				if err := take(id); err != nil {
					mu.Lock()
					errs = append(errs, err)
					mu.Unlock()
				}
			}()
		}
	}
	each(children, func(child string) error { return s.cascadeOne(ctx, c, child, closedBranch) })
	// A closed record is not deleted again — only what it still owns.
	each(closed, func(record string) error { return s.cascadeIn(ctx, c, ref.OwnerRef(record), true) })
	wg.Wait()
	return errors.Join(errs...)
}

// cascadeParallel bounds the siblings deleted at once under one owner.
const cascadeParallel = 16

// cascadeOne takes one child down: its own subtree first, then itself.
func (s *Worker) cascadeOne(ctx context.Context, c *cascadeWalk, child string, closedBranch bool) error {
	// A CHILD RUN is not an entity — it does not answer the delete
	// signal, and it owns its OWN subtree which its cleanup interceptor
	// tears down. Cancel it and let its own cascade run; recursing or
	// delete-signalling here would race that cleanup.
	if runId, isRun := cutPrefix(child, "run/"); isRun {
		if _, err := CancelRun(ctx, s.deps.Client, runId); err != nil && !alreadyGone(err) {
			return fmt.Errorf("cancel child run %s: %w", child, err)
		}
		return nil
	}
	if err := s.cascadeIn(ctx, c, ref.OwnerRef(child), closedBranch); err != nil {
		return err
	}
	if err := s.DeleteOne(ctx, child); err != nil {
		return fmt.Errorf("delete %s: %w", child, err)
	}
	return nil
}

// ownedBy lists the workflow ids of the entities currently owned by
// owner. A workflow id IS the resource ref ("kind/id") by construction.
func OwnedBy(ctx context.Context, c client.Client, owner ref.OwnerRef) ([]string, error) {
	if err := queryLiteral(string(owner)); err != nil {
		return nil, err
	}
	return ownedBy(ctx, c, owner, "")
}

// ownedBy is OwnedBy, within one run's records when run is set.
func ownedBy(ctx context.Context, c client.Client, owner ref.OwnerRef, run string) ([]string, error) {
	query := fmt.Sprintf("%s = '%s' AND ExecutionStatus = 'Running'", wire.SearchAttrOwner.GetName(), string(owner))
	if run != "" {
		if err := queryLiteral(run); err != nil {
			return nil, err
		}
		query += fmt.Sprintf(" AND %s IN ('%s=%s')", entdefine.SearchAttrLabels.GetName(), wire.LabelRun, run)
	}
	return listOwned(ctx, c, query, owner)
}

// closedOwnedBy lists the run's records under owner that closed and do
// not live again: a failed declaration, a record deleted earlier. A
// continued-as-new execution is not an end, and a child run tears its
// own tree down.
func (s *Worker) closedOwnedBy(ctx context.Context, owner ref.OwnerRef, run string, live []string) ([]string, error) {
	if err := queryLiteral(run); err != nil {
		return nil, err
	}
	query := fmt.Sprintf("%s = '%s' AND ExecutionStatus != 'Running' AND ExecutionStatus != 'ContinuedAsNew' AND %s IN ('%s=%s')",
		wire.SearchAttrOwner.GetName(), string(owner), entdefine.SearchAttrLabels.GetName(), wire.LabelRun, run)
	ids, err := listOwned(ctx, s.deps.Client, query, owner)
	if err != nil {
		return nil, err
	}
	seen := map[string]bool{}
	for _, id := range live {
		seen[id] = true
	}
	var out []string
	for _, id := range ids {
		if seen[id] || strings.HasPrefix(id, "run/") {
			continue
		}
		seen[id] = true
		// The name lives again (another run declared it): what it owns is
		// that record's, not this one's past.
		if active, err := s.runActive(ctx, id); err != nil || active {
			continue
		}
		out = append(out, id)
	}
	return out, nil
}

// queryLiteral refuses a value that could step out of a quoted
// visibility literal; refs and run ids never carry these.
func queryLiteral(v string) error {
	if strings.ContainsAny(v, "'\\\"") || strings.ContainsFunc(v, unicode.IsControl) {
		return fmt.Errorf("invalid ref %q", v)
	}
	return nil
}

// listOwned pages a visibility query into workflow ids.
func listOwned(ctx context.Context, c client.Client, query string, owner ref.OwnerRef) ([]string, error) {
	var out []string
	var token []byte
	for {
		resp, err := c.ListWorkflow(ctx, &workflowservice.ListWorkflowExecutionsRequest{
			Query:         query,
			NextPageToken: token,
		})
		if err != nil {
			return nil, fmt.Errorf("list owned by %s: %w", owner, err)
		}
		for _, e := range resp.GetExecutions() {
			out = append(out, e.GetExecution().GetWorkflowId())
		}
		token = resp.GetNextPageToken()
		if len(token) == 0 {
			return out, nil
		}
	}
}

// listRunning lists the running entity workflows of one kind through
// visibility.
func listRunning(ctx context.Context, c client.Client, kind entity.KindName) ([]entity.ResourceID, error) {
	query := fmt.Sprintf("EntityKind = '%s' AND ExecutionStatus = 'Running'", kind)
	prefix := string(kind) + "/"
	var out []entity.ResourceID
	var token []byte
	for {
		resp, err := c.ListWorkflow(ctx, &workflowservice.ListWorkflowExecutionsRequest{
			Query:         query,
			NextPageToken: token,
		})
		if err != nil {
			return nil, fmt.Errorf("list %s entities: %w", kind, err)
		}
		for _, e := range resp.GetExecutions() {
			wfid := e.GetExecution().GetWorkflowId()
			if rest, ok := cutPrefix(wfid, prefix); ok {
				out = append(out, entity.ResourceID(rest))
			}
		}
		token = resp.GetNextPageToken()
		if len(token) == 0 {
			return out, nil
		}
	}
}

func cutPrefix(s, prefix string) (string, bool) {
	if len(s) > len(prefix) && s[:len(prefix)] == prefix {
		return s[len(prefix):], true
	}
	return "", false
}

// burialGrace is how long a record's queue may go unserved before its
// teardown is given up: executors are brought back every ten seconds,
// so a queue nobody polls for this long belongs to a machine that went
// away, or to a worker that cannot come up.
const burialGrace = 5 * time.Minute

// pollerFreshness is how recent a poller's last access must be to count
// as serving: Temporal remembers a poller for a while after it stopped.
const pollerFreshness = time.Minute

// runBurialGrace is how long a run's queue may go unserved before the run
// is buried. A run's worker legitimately comes late — a machine is being
// made, an image is being pulled — so a run gets longer than a record,
// whose worker is either there or has nowhere to come from.
const runBurialGrace = time.Hour

// awaitClosed polls until the workflow execution is no longer running.
// The finalize semantics live in the entity itself; a closed workflow
// means the lifecycle — including teardown — has run its course.
//
// The wait is bounded by service, not by time, and a record that cannot
// go on is buried — terminated, with the reason on it — because nothing
// that waits on it would ever end otherwise. Two kinds cannot: a record
// whose queue no worker has polled for the burial grace, and a record
// whose workflow tasks have failed since the delete and none completed —
// one that cannot replay its own history answers every task that way,
// whatever serves its queue. A record that is served and still runs is
// waited for as long as it takes.
//
// runId is the record's own run, read before the delete was sent: the
// wait follows that run, not the name. A record of the same name born
// while this one goes is another one — waiting for the name held every
// teardown of a reused name until the new record closed in its turn,
// and with it the stand whose cleanup it was.
func (s *Worker) awaitClosed(ctx context.Context, workflowId, runId string) error {
	grace, tick := s.burialWait(), s.burialTick()
	var (
		queue    string        // the record's queue, once known
		unserved time.Time     // since when no worker polled it
		since    time.Duration // since the queue was last looked at
		waiting  time.Duration // since the record has been waited for
		looked   = grace       // since the record's workflow tasks were read
		began    = time.Now()
	)
	for {
		d, err := s.deps.Client.DescribeWorkflowExecution(ctx, workflowId, runId)
		if err != nil {
			return nil // not found: already gone
		}
		info := d.GetWorkflowExecutionInfo()
		if info.GetStatus() == enums.WORKFLOW_EXECUTION_STATUS_CONTINUED_AS_NEW {
			// The record went on in a new run; the delete reaches it
			// there, and so does the wait.
			next, err := s.deps.Client.DescribeWorkflowExecution(ctx, workflowId, "")
			if err != nil || next.GetWorkflowExecutionInfo().GetStatus() != enums.WORKFLOW_EXECUTION_STATUS_RUNNING {
				return nil
			}
			runId = next.GetWorkflowExecutionInfo().GetExecution().GetRunId()
			queue = ""
			continue
		}
		if info.GetStatus() != enums.WORKFLOW_EXECUTION_STATUS_RUNNING {
			return nil
		}
		if activity.IsActivity(ctx) {
			activity.RecordHeartbeat(ctx, "awaiting teardown of "+workflowId)
		}
		if queue == "" {
			queue = info.GetTaskQueue()
		}
		since += tick
		waiting += tick
		looked += tick
		// A history that does not replay never will: no worker can serve
		// it, and no grace is waited for. The look is one read of the
		// history, at the first turn of the wait.
		if waiting == tick {
			if tasks, err := readTasks(ctx, s.deps.Client, workflowId, runId); err == nil && tasks.unplayable {
				return s.bury(ctx, workflowId, runId, "its history does not replay under the current code")
			}
		}
		if queue != "" && queue != wire.ServerQueue && since >= grace/10 {
			since = 0
			served, err := s.deps.Client.DescribeTaskQueue(ctx, queue, enums.TASK_QUEUE_TYPE_WORKFLOW)
			switch {
			case err == nil && freshPoller(served.GetPollers()):
				unserved = time.Time{}
			case unserved.IsZero():
				unserved = time.Now()
			case time.Since(unserved) >= grace:
				return s.bury(ctx, workflowId, runId, "no worker polled "+queue+" for "+grace.String())
			}
		}
		// Still open a grace after the delete, on a queue that is served:
		// it may be a record that cannot run at all. Its history is read
		// once a grace, not every tick.
		if waiting >= grace && looked >= grace {
			looked = 0
			if workflowTaskStuck(ctx, s.deps.Client, workflowId, runId, began) {
				return s.bury(ctx, workflowId, runId, "its workflow task kept failing after the delete")
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(tick):
		}
	}
}

// workflowTaskStuck reports whether the record's workflow tasks have
// failed since the wait began and none has completed since: a record
// that cannot replay its own history answers every task that way, for
// good, and no worker can serve it out. A record that cannot be read is
// not stuck: nothing is buried on doubt.
func workflowTaskStuck(ctx context.Context, c client.Client, workflowId, runId string, since time.Time) bool {
	tasks, err := readTasks(ctx, c, workflowId, runId)
	return err == nil && tasks.failed.After(since) && !tasks.completed.After(since)
}

// burialWait is the grace this worker gives an unserved record; a test
// shortens it through the field.
func (s *Worker) burialWait() time.Duration {
	if s.burialGrace > 0 {
		return s.burialGrace
	}
	return burialGrace
}

// burialTick is how often awaitClosed looks at the record again: a
// second in production, a tenth of the grace when a test shortens it.
func (s *Worker) burialTick() time.Duration {
	return min(time.Second, max(s.burialWait()/10, 5*time.Millisecond))
}

// freshPoller reports whether any poller reached the queue recently.
func freshPoller(pollers []*taskqueue.PollerInfo) bool {
	for _, p := range pollers {
		if time.Since(p.GetLastAccessTime().AsTime()) < pollerFreshness {
			return true
		}
	}
	return false
}

// QueuePolled reports whether a worker serves the queue. Temporal keeps
// a queue's pollers listed for five minutes after their last poll
// (measured on Temporal 1.31), so a queue with none has not been served
// for that long. It is asked of the list of pollers and not of how
// fresh one is: an idle worker's last access is the start of its long
// poll and ages for the whole minute that poll lasts, so a fresh-only
// reading now and then calls a served queue unserved. A queue Temporal
// cannot describe counts as served: nothing is ended on doubt.
func QueuePolled(ctx context.Context, c client.Client, queue string) bool {
	tq, err := c.DescribeTaskQueue(ctx, queue, enums.TASK_QUEUE_TYPE_WORKFLOW)
	return err != nil || len(tq.GetPollers()) > 0
}

// CancelRun asks a run to stop and says whether it ended the run itself.
// The run's worker carries a cancel out, as a task of the run's own
// workflow. A run nobody serves has no worker to do it: Temporal accepts
// the cancel all the same, and it sits in the history forever — a run
// whose worker never came was still "running" three months later, its
// cancel asked for three minutes after start. Such a run is ended on
// the spot, with the reason on it; what it left behind is the dead-run
// sweep's. One whose worker may still be there is left to it.
func CancelRun(ctx context.Context, c client.Client, runId string) (bool, error) {
	workflowId := "run/" + runId
	if err := c.CancelWorkflow(ctx, workflowId, ""); err != nil {
		return false, err
	}
	if QueuePolled(ctx, c, wire.RunQueue(id.RunId(runId))) {
		return false, nil
	}
	const reason = "cancelled: no worker served the run to carry the cancel out"
	err := c.TerminateWorkflow(ctx, workflowId, "", reason)
	var gone *serviceerror.NotFound
	if errors.As(err, &gone) {
		return false, nil // closed between the two: the cancel reached a worker after all
	}
	return err == nil, err
}

// bury closes a record that cannot go on — nobody serves its queue, or
// its workflow task keeps failing — with the reason on it. What it made
// is left to the sweeps for dead owners: what it owned is taken down as
// leftovers of an owner that is over, and on a machine that went away
// there is nothing left to remove. The record says why it ended, instead
// of holding every teardown that waits on it.
func (s *Worker) bury(ctx context.Context, workflowId, runId, why string) error {
	reason := "buried: " + why
	if err := s.deps.Client.TerminateWorkflow(ctx, workflowId, runId, reason); err != nil && !alreadyGone(err) {
		return fmt.Errorf("bury %s: %w", workflowId, err)
	}
	s.takeArtifactBytes(ctx, workflowId, runId)
	s.deps.Log.Warn("record buried: it cannot go on",
		xlog.String("record", workflowId), xlog.String("reason", reason))
	obs.Error(obs.WithEntity(ctx, workflowId), "record buried: it cannot go on", obs.Str("reason", reason))
	return nil
}

// takeArtifactBytes removes what a buried artifact record kept. An
// artifact's bytes are the server's own to keep, unlike what a record
// made on a machine: buried without its finalizer, the record would
// leave them for good. Where it keeps them is in the first event of its
// history, which needs no worker to read.
func (s *Worker) takeArtifactBytes(ctx context.Context, workflowId, runId string) {
	name, ok := cutPrefix(workflowId, "artifact/")
	if !ok || s.deps.ArtifactOps == nil {
		return
	}
	kept, err := s.artifactBlob(ctx, workflowId, runId)
	if err != nil {
		s.deps.Log.Warn("a buried artifact's bytes were not found to remove", xlog.String("record", workflowId), xlog.Err(err))
		return
	}
	if err := s.deps.ArtifactOps.Delete(ctx, id.ArtifactId(name), kept); err != nil {
		s.deps.Log.Error("a buried artifact's bytes stayed", xlog.String("record", workflowId), xlog.Err(err))
	}
}

// artifactBlob reads where an artifact record keeps its bytes off the
// first event of its history: that needs no worker, so a record that
// cannot answer tells it too.
func (s *Worker) artifactBlob(ctx context.Context, workflowId, runId string) (ref.BlobRef, error) {
	it := s.deps.Client.GetWorkflowHistory(ctx, workflowId, runId, false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	if !it.HasNext() {
		return ref.BlobRef{}, fmt.Errorf("%s has no history", workflowId)
	}
	ev, err := it.Next()
	if err != nil {
		return ref.BlobRef{}, fmt.Errorf("history of %s: %w", workflowId, err)
	}
	var input struct {
		Spec struct {
			Blob ref.BlobRef `json:"blob"`
		} `json:"spec"`
	}
	payloads := ev.GetWorkflowExecutionStartedEventAttributes().GetInput().GetPayloads()
	if len(payloads) != 1 {
		return ref.BlobRef{}, fmt.Errorf("%s was started with %d inputs, want one", workflowId, len(payloads))
	}
	if err := converter.GetDefaultDataConverter().FromPayload(payloads[0], &input); err != nil {
		return ref.BlobRef{}, fmt.Errorf("input of %s: %w", workflowId, err)
	}
	if input.Spec.Blob.Location == "" {
		return ref.BlobRef{}, fmt.Errorf("%s names no bytes", workflowId)
	}
	return input.Spec.Blob, nil
}

// ensureContainer brings the (machine × run) worker container up on the
// machine's agent. Idempotent — the agent treats a running container as
// a no-op.
func (s *Worker) ensureContainer(ctx context.Context, req wire.EnsureContainerRequest) error {
	if req.Image == "" {
		return errors.New("ensure container: the run has no worker image (" + wire.EnvImage + " was empty)")
	}
	// EnsureContainer BLOCKS while the agent pulls the run image and starts
	// the executor with runc — on a fresh machine, over an insecure
	// registry across NAT, that is routinely longer than the heartbeat
	// timeout. Left un-heartbeated it looks dead: the activity times out
	// mid-pull and the whole run tears down over a slow registry, never
	// over a real failure. Heartbeat while the agent makes progress; the
	// agent's own error still surfaces when it finishes.
	// The executor keeps the labels it was started with, so a read that
	// failed is worth the activity's retry, not a run without them.
	labels, err := s.AgentLabels(ctx, req.AgentId)
	if err != nil {
		return err
	}
	container, err := s.containerSpec(req.AgentId, req.RunId, req.Image, labels)
	if err != nil {
		return err
	}
	done := make(chan error, 1)
	go func() {
		done <- s.deps.Registry.EnsureContainer(ctx, s.deps.Namespace, container)
	}()
	if err := heartbeatUntil(ctx, done, "pulling the run image and starting the executor on the machine"); err != nil {
		return err
	}
	// "Ensured" means the worker inside the container POLLS, not that a
	// process exists: the activity dispatched right after this must land.
	queue := wire.AgentRunQueue(req.AgentId, req.RunId)
	for {
		tq, err := s.deps.Client.DescribeTaskQueue(ctx, queue, enums.TASK_QUEUE_TYPE_ACTIVITY)
		if err == nil && len(tq.GetPollers()) > 0 {
			return nil
		}
		activity.RecordHeartbeat(ctx, "waiting for the container worker to poll")
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second):
		}
	}
}

// heartbeatUntil waits for a blocking operation while keeping the
// activity's heartbeat alive: a cross-machine call that can outlast the
// heartbeat timeout (an image pull) must not read as a dead worker.
func heartbeatUntil(ctx context.Context, done <-chan error, note string) error {
	for {
		select {
		case err := <-done:
			return err
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second):
			activity.RecordHeartbeat(ctx, note)
		}
	}
}

// containerSpec renders the (machine × run) executor container of this
// namespace — ONE shape whether the run's own path ensures it or the
// resurrection tick brings it back.
func (s *Worker) containerSpec(agentId id.AgentId, runId id.RunId, image string, labels map[string]string) (*agentpb.ContainerSpec, error) {
	token := ""
	if s.deps.MintRunToken != nil {
		token = s.deps.MintRunToken(s.deps.Namespace, string(runId))
	}
	if token == "" {
		token = s.deps.RunToken
	}
	if token == "" {
		return nil, errors.New("machine executor has no run token and token minting is unavailable")
	}
	spec := &agentpb.ContainerSpec{
		AgentId: string(agentId),
		RunId:   string(runId),
		Image:   image,
		Env: map[string]string{
			wire.EnvRole:      "machine",
			wire.EnvAddress:   s.deps.External,
			wire.EnvNamespace: s.deps.Namespace,
			wire.EnvRunId:     string(runId),
			wire.EnvAgentId:   string(agentId),
			wire.EnvImage:     image,
			wire.EnvToken:     token,
			wire.EnvInsecure:  strconv.FormatBool(!s.deps.ExternalTLS),
		},
	}
	if encoded := wire.EncodeAgentLabels(labels); encoded != "" {
		spec.Env[wire.EnvAgentLabels] = encoded
	}
	return spec, nil
}

// runCleanup is the guaranteed teardown of a finished run: delete every
// resource the run owns, then stop its containers on every machine —
// EXCEPT where entities still live on the executor's queue (a
// stand-held docker resource keeps its machine executor alive; the
// reaper collects it when the last record dies).
func (s *Worker) runCleanup(ctx context.Context, req wire.RunCleanupRequest) error {
	if err := s.deleteResource(ctx, ref.RunOwner(req.RunId)); err != nil {
		return err
	}
	// Stopping the machine executors is best effort HERE: the run is
	// over when its records are gone, and an executor whose agent cannot
	// be reached now — the VM already deleted under it, a link down — is
	// the reaper's to collect once the run is closed and its queue empty.
	// Failing the cleanup on it held a cancelled run in "cancelling" for
	// as long as one agent kept dropping the stop command.
	//
	// And it is BOUNDED: the agent of a machine deleted a moment ago can
	// look connected for many minutes behind a proxy that still answers
	// its keepalives, and a stop command to it waits for a reply that
	// never comes — without a heartbeat, so the cleanup timed out and
	// retried for twenty minutes after the last record was gone.
	stopCtx, cancel := context.WithTimeout(ctx, executorStopTimeout)
	defer cancel()
	if err := heartbeatWhile(ctx, "stopping the run's executors", func() error {
		return s.deps.Registry.StopRunContainers(stopCtx, s.deps.Namespace, req.RunId, func(agentId id.AgentId) bool {
			return s.queueHasLiveEntities(stopCtx, wire.AgentRunQueue(agentId, req.RunId))
		})
	}); err != nil {
		obs.Warn(ctx, "executor not stopped; the reaper collects it once the run is closed",
			obs.Str("error", err.Error()))
		s.deps.Log.Warn("run cleanup: executor stop deferred to the reaper",
			xlog.Any("run", req.RunId), xlog.Err(err))
	}
	// The CROSS-PIPELINE edge: a finished run is what an Upstream
	// trigger waits for. The pipeline this run executed is the
	// activity's workflow type; firing must not fail the cleanup —
	// a downstream that cannot start is its own record's problem.
	upstream := activity.GetInfo(ctx).WorkflowType.Name
	s.fireDownstream(ctx, upstream, string(req.RunId), req.Outcome)
	return nil
}

// executorStopTimeout bounds stopping a run's machine executors in its
// cleanup; what is not stopped by then is the reaper's.
const executorStopTimeout = 30 * time.Second

// heartbeatWhile runs fn and keeps the activity heartbeating until it
// returns: a wait on someone else's reply is not a dead worker.
func heartbeatWhile(ctx context.Context, note string, fn func() error) error {
	done := make(chan error, 1)
	go func() { done <- fn() }()
	tick := time.NewTicker(10 * time.Second)
	defer tick.Stop()
	for {
		select {
		case err := <-done:
			return err
		case <-tick.C:
			if activity.IsActivity(ctx) {
				activity.RecordHeartbeat(ctx, note)
			}
		}
	}
}

// fireDownstream lands a firing on every pipeline whose Upstream
// trigger names this one with a matching outcome.
func (s *Worker) fireDownstream(ctx context.Context, upstream, runId, outcome string) {
	ids, err := s.listKind(ctx, string(triggerflow.Kind))
	if err != nil {
		s.deps.Log.Warn("downstream scan failed", xlog.Err(err))
		return
	}
	triggers := entclient.Bind(s.triggerDef, s.deps.Client, wire.ServerQueue)
	for _, tid := range ids {
		desc, err := triggers.Describe(ctx, entity.ResourceID(tid))
		if err != nil || desc.Spec.Kind != "pipeline" {
			continue
		}
		wantPipeline, wantOutcome, _ := strings.Cut(desc.Spec.Spec, ":")
		if wantPipeline != upstream {
			continue
		}
		if wantOutcome != "any" && wantOutcome != outcome {
			continue
		}
		event, _ := json.Marshal(map[string]string{
			"upstreamPipeline": upstream, "upstreamRun": runId, "outcome": outcome,
		})
		if err := s.triggerFire(ctx, triggerflow.FireRequest{
			PipelineId: desc.Spec.PipelineId,
			Trigger:    "pipeline:" + desc.Spec.Name,
			Params:     desc.Spec.Params,
			Event:      event,
		}); err != nil {
			s.deps.Log.Warn("downstream firing failed",
				xlog.String("upstream", upstream), xlog.String("downstream", desc.Spec.PipelineId), xlog.Err(err))
		} else {
			s.deps.Log.Info("downstream fired",
				xlog.String("upstream", upstream), xlog.String("downstream", desc.Spec.PipelineId),
				xlog.String("outcome", outcome))
		}
	}
}

// ReapExecutors keeps the "executor lives while its records do"
// invariant in BOTH directions. The reap half collects machine
// executors whose run is over and whose queue carries no live entities;
// the resurrection half brings a worker back for any queue that still
// HAS live entities but nobody serving them — a container removed by
// hand, a pruned daemon, a crashed host that came back. Without it
// those records are orphans forever: reconcile dead, drift unhealed, a
// stand's TTL delete hanging while the cloud resource burns money.
func (s *Worker) ReapExecutors(ctx context.Context, every time.Duration) {
	ticker := time.NewTicker(every)
	defer ticker.Stop()
loop:
	for {
		select {
		case <-ctx.Done():
			break loop
		case <-ticker.C:
		}
		for agentId, runs := range s.deps.Registry.RunContainers(s.deps.Namespace) {
			for _, runId := range runs {
				if s.runOpen(ctx, runId) {
					continue
				}
				if s.queueHasLiveEntities(ctx, wire.AgentRunQueue(agentId, runId)) {
					continue
				}
				s.deps.Log.Info("reaping executor",
					xlog.Any("agent", agentId), xlog.Any("run", runId))
				if err := s.deps.Registry.StopContainer(ctx, s.deps.Namespace, agentId, runId); err != nil {
					s.deps.Log.Error("executor reap", xlog.Err(err))
				}
			}
		}
		s.resurrectExecutors(ctx)
		// Abandoned runs first: one that is buried here is a dead run for
		// the sweep that follows, which takes down what it left.
		s.sweepAbandonedRuns(ctx)
		s.sweepDeadRuns(ctx)
	}
	s.sweepWG.Wait() // a teardown that began is not abandoned with the tick
}

// resurrectExecutors is the tick's second pass: every queue with live
// entity records gets its worker ensured. Ensure paths are idempotent
// and cheap when the worker is already alive, so this simply runs for
// every live queue.
func (s *Worker) resurrectExecutors(ctx context.Context) {
	queues, err := s.liveEntityQueues(ctx)
	if err != nil {
		s.deps.Log.Warn("resurrection scan failed", xlog.Err(err))
		return
	}
	served := s.deps.Registry.RunContainers(s.deps.Namespace)
	for queue := range queues {
		switch {
		case strings.HasPrefix(queue, "run/"):
			if s.ensureHost == nil {
				continue
			}
			runId := id.RunId(strings.TrimPrefix(queue, "run/"))
			image := s.imageForRunQueue(ctx, queue, runId)
			if image == "" {
				// A run is on its own queue too. Without an image of its
				// own it is nobody's leftover — an unmanaged run's worker
				// is its author's — and it is not worth a warning a tick;
				// records on its queue are.
				if s.queueHasRecords(ctx, queue) {
					s.deps.Log.Warn("orphaned records with no recoverable image",
						xlog.String("queue", queue))
				}
				continue
			}
			revived, err := s.ensureHost(ctx, runId, image)
			if err != nil {
				s.deps.Log.Warn("run worker resurrection failed",
					xlog.Any("run", runId), xlog.Err(err))
				continue
			}
			if revived {
				rctx := obs.WithEntity(ctx, "run/"+string(runId))
				obs.Warn(rctx, "run worker resurrected", obs.Str("queue", queue))
				obs.Count(rctx, MetricResurrected, 1, obs.Str("contour", "run"))
			}
		case strings.HasPrefix(queue, "agent/"):
			// agent/<agentId>/run/<runId>
			rest := strings.TrimPrefix(queue, "agent/")
			agentRaw, runRaw, ok := strings.Cut(rest, "/run/")
			if !ok {
				continue
			}
			agentId, runId := id.AgentId(agentRaw), id.RunId(runRaw)
			alive := false
			for _, r := range served[agentId] {
				if r == runId {
					alive = true
					break
				}
			}
			if alive {
				continue
			}
			image := s.imageForRunQueue(ctx, queue, runId)
			if image == "" {
				s.deps.Log.Warn("orphaned records with no recoverable image",
					xlog.String("queue", queue))
				continue
			}
			// The same ensure the run's own path uses; an offline agent
			// is an error here and a retry next tick — a PERMANENTLY
			// dead machine is not resurrection's case but a burial.
			// Its records come first: a machine whose own record is gone
			// or cannot be read still gets its executor back, unlabelled.
			labels, err := s.AgentLabels(ctx, agentId)
			if err != nil {
				s.deps.Log.Warn("executor resurrected without its machine's labels", xlog.Any("agent", agentId), xlog.Err(err))
			}
			container, err := s.containerSpec(agentId, runId, image, labels)
			if err == nil {
				err = s.deps.Registry.EnsureContainer(ctx, s.deps.Namespace, container)
			}
			if err != nil {
				s.deps.Log.Warn("executor resurrection failed",
					xlog.Any("agent", agentId), xlog.Any("run", runId), xlog.Err(err))
				continue
			}
			rctx := obs.WithEntity(ctx, "run/"+string(runId))
			obs.Warn(rctx, "executor resurrected",
				obs.Str("agent", string(agentId)), obs.Str("queue", queue))
			obs.Count(rctx, MetricResurrected, 1, obs.Str("contour", "machine"))
		}
	}
}

// MetricResurrected counts workers brought back for orphaned records.
const MetricResurrected = "graphene.executor.resurrected"

// liveEntityQueues lists the task queues that still serve live entity
// records — visibility is the source, so the scan survives any loss of
// process memory. The server's own queue is not a candidate.
func (s *Worker) liveEntityQueues(ctx context.Context) (map[string]struct{}, error) {
	infos, err := s.runningEntityInfos(ctx)
	if err != nil {
		return nil, err
	}
	queues := map[string]struct{}{}
	for _, info := range infos {
		if q := info.GetTaskQueue(); q != "" && q != wire.ServerQueue {
			queues[q] = struct{}{}
		}
	}
	return queues, nil
}

// runningEntityInfos lists the entity records that are open right now.
func (s *Worker) runningEntityInfos(ctx context.Context) ([]*workflowpb.WorkflowExecutionInfo, error) {
	return s.entityInfos(ctx, runningEntities)
}

// entityInfos lists every running record a visibility query names,
// across its pages.
func (s *Worker) entityInfos(ctx context.Context, query string) ([]*workflowpb.WorkflowExecutionInfo, error) {
	var out []*workflowpb.WorkflowExecutionInfo
	var nextPage []byte
	for {
		resp, err := s.deps.Client.ListWorkflow(ctx, &workflowservice.ListWorkflowExecutionsRequest{
			Query:         query,
			NextPageToken: nextPage,
		})
		if err != nil {
			return nil, err
		}
		out = append(out, resp.GetExecutions()...)
		nextPage = resp.GetNextPageToken()
		if len(nextPage) == 0 {
			return out, nil
		}
	}
}

// sweepAbandonedRuns buries runs nobody serves. Everything that ends a
// run is a task of the run's own workflow — its teardown, a cancel — so
// with no worker on its queue a cancel is accepted and never carried
// out, and the run stays "running" for good: holding its pipeline's
// concurrency and every listing (a run sat three months that way, its
// cancel requested three minutes after start). The clock starts when
// the queue is first seen unserved, and a worker that comes resets it;
// it has to run out between two of the reaper's ticks, so one reading
// that misses a worker ends nothing.
// What a buried run left behind is the dead-run sweep's.
func (s *Worker) sweepAbandonedRuns(ctx context.Context) {
	infos, err := s.entityInfos(ctx, "ExecutionStatus = 'Running' AND EntityKind = 'run'")
	if err != nil {
		s.deps.Log.Warn("abandoned-run scan failed", xlog.Err(err))
		return
	}
	if s.unservedRuns == nil {
		s.unservedRuns = map[string]time.Time{}
	}
	grace := s.runBurialWait()
	live := map[string]bool{}
	for _, info := range infos {
		run := info.GetExecution()
		live[run.GetWorkflowId()] = true
		runId, ok := cutPrefix(run.GetWorkflowId(), "run/")
		if !ok || QueuePolled(ctx, s.deps.Client, wire.RunQueue(id.RunId(runId))) {
			delete(s.unservedRuns, run.GetWorkflowId())
			continue
		}
		since, seen := s.unservedRuns[run.GetWorkflowId()]
		if !seen {
			s.unservedRuns[run.GetWorkflowId()] = time.Now()
			continue
		}
		if time.Since(since) < grace {
			continue
		}
		queue := wire.RunQueue(id.RunId(runId))
		if err := s.bury(ctx, run.GetWorkflowId(), run.GetRunId(), "no worker polled "+queue+" for "+grace.String()); err != nil {
			s.deps.Log.Error("run burial", xlog.String("record", run.GetWorkflowId()), xlog.Err(err))
			continue
		}
		delete(s.unservedRuns, run.GetWorkflowId())
	}
	for workflowId := range s.unservedRuns {
		if !live[workflowId] {
			delete(s.unservedRuns, workflowId)
		}
	}
}

// runBurialWait is the grace this worker gives an unserved run; a test
// shortens it through the field.
func (s *Worker) runBurialWait() time.Duration {
	if s.runBurial > 0 {
		return s.runBurial
	}
	return runBurialGrace
}

// sweepDeadRuns finishes what a run or a stand could not: an owner whose
// workflow is over while records of it are still alive went without its
// teardown — Temporal ends a run at its history limit exactly so, and a
// record that cannot replay its history is buried — and its machines
// would stay up until someone deleted them by hand. The same cascade
// the owner's own cleanup runs takes them down. Runs and stands are the
// owners that hold things; a pipeline's, an agent's, go with them.
//
// Only a record the owner OWNS directly tells of it: what a dead owner's
// records own goes with them. The teardown is minutes, so it runs beside
// the tick, one sweep at a time, and is waited for when the tick ends.
func (s *Worker) sweepDeadRuns(ctx context.Context) {
	infos, err := s.runningEntityInfos(ctx)
	if err != nil {
		s.deps.Log.Warn("dead-owner scan failed", xlog.Err(err))
		return
	}
	var dead []string
	seen := map[string]bool{}
	for _, info := range infos {
		owner := ownerAttribute(info)
		if !holdsRecords(owner) || seen[owner] || s.ownerOpen(ctx, owner) {
			continue
		}
		seen[owner] = true
		dead = append(dead, owner)
	}
	if len(dead) == 0 || !s.sweeping.CompareAndSwap(false, true) {
		return
	}
	s.sweepWG.Add(1)
	go func() {
		defer s.sweeping.Store(false)
		defer s.sweepWG.Done()
		for _, owner := range dead {
			if ctx.Err() != nil {
				return
			}
			s.deps.Log.Warn("an owner is over with records of it alive: taking them down", xlog.String("owner", owner))
			if err := s.CascadeDelete(ctx, ref.OwnerRef(owner)); err != nil && ctx.Err() == nil {
				s.deps.Log.Error("the leftovers of a dead owner did not all go; the next tick tries again",
					xlog.String("owner", owner), xlog.Err(err))
			}
		}
	}()
}

// ownerAttribute reads the owner a record was given off the search
// attributes its listing carries.
func ownerAttribute(info *workflowpb.WorkflowExecutionInfo) string {
	payload, ok := info.GetSearchAttributes().GetIndexedFields()[wire.SearchAttrOwner.GetName()]
	if !ok {
		return ""
	}
	var owner string
	if converter.GetDefaultDataConverter().FromPayload(payload, &owner) != nil {
		return ""
	}
	return owner
}

// imageForRunQueue recovers the worker image of a run's queue: first
// from the run workflow's own attributes (the graphene.io/image mark),
// then — for queues with no run workflow (a brought-kind host) or a
// run past retention — from the pipeline mark on the queue's records,
// resolving the pipeline's ACTIVE image. The fallback may run a newer
// code version than the records were born under; that is the accepted
// price against leaving them orphaned forever (Р-Н23).
func (s *Worker) imageForRunQueue(ctx context.Context, queue string, runId id.RunId) string {
	if desc, err := s.deps.Client.DescribeWorkflowExecution(ctx, "run/"+string(runId), ""); err == nil {
		if img := labelFromAttributes(desc.GetWorkflowExecutionInfo().GetSearchAttributes().GetIndexedFields(), syslabels.Image); img != "" {
			return img
		}
	}
	resp, err := s.deps.Client.ListWorkflow(ctx, &workflowservice.ListWorkflowExecutionsRequest{
		Query:    fmt.Sprintf("TaskQueue = '%s' AND ExecutionStatus = 'Running' AND EntityKind IS NOT NULL", queue),
		PageSize: 1,
	})
	if err != nil || len(resp.GetExecutions()) == 0 {
		return ""
	}
	pipelineId := labelFromAttributes(resp.GetExecutions()[0].GetSearchAttributes().GetIndexedFields(), syslabels.Pipeline)
	if pipelineId == "" {
		return ""
	}
	st, err := s.GetPipeline(ctx, pipelineId)
	if err != nil {
		return ""
	}
	return st.Image
}

// labelFromAttributes digs one "k=v" label out of the EntityLabels
// search attribute.
func labelFromAttributes(fields map[string]*commonpb.Payload, key string) string {
	payload, ok := fields[entdefine.SearchAttrLabels.GetName()]
	if !ok {
		return ""
	}
	var pairs []string
	if err := converter.GetDefaultDataConverter().FromPayload(payload, &pairs); err != nil {
		return ""
	}
	for _, p := range pairs {
		if v, found := strings.CutPrefix(p, key+"="); found {
			return v
		}
	}
	return ""
}

// queueHasRecords reports whether any record other than a run itself is
// open on the queue. A run sits on its own queue; it is not a record
// left behind, and the two must not be confused in what is warned about.
func (s *Worker) queueHasRecords(ctx context.Context, queue string) bool {
	resp, err := s.deps.Client.CountWorkflow(ctx, &workflowservice.CountWorkflowExecutionsRequest{
		Query: fmt.Sprintf("TaskQueue = '%s' AND ExecutionStatus = 'Running' AND EntityKind IS NOT NULL AND EntityKind != 'run'", queue),
	})
	return err == nil && resp.GetCount() > 0
}

// holdsRecords says whether an owner is one that holds records between
// their making and their end — a run or a stand. A pipeline's and an
// agent's records go with them when they are deleted, and that deletion
// is a cascade of its own; nothing is swept behind their backs.
func holdsRecords(owner string) bool {
	return strings.HasPrefix(owner, "run/") || strings.HasPrefix(owner, "stand/")
}

// runOpen reports whether the run workflow is still running.
func (s *Worker) runOpen(ctx context.Context, runId id.RunId) bool {
	return s.ownerOpen(ctx, "run/"+string(runId))
}

// ownerOpen reports whether the owner's workflow is still running.
func (s *Worker) ownerOpen(ctx context.Context, workflowId string) bool {
	desc, err := s.deps.Client.DescribeWorkflowExecution(ctx, workflowId, "")
	if err != nil {
		// Not found is not doubt: a run closed past Temporal's retention
		// is purged, and it is over all the same — its records are
		// leftovers like any dead run's. Anything else is unknown, and
		// nothing is reaped on doubt.
		var gone *serviceerror.NotFound
		return !errors.As(err, &gone)
	}
	return desc.GetWorkflowExecutionInfo().GetStatus() == enums.WORKFLOW_EXECUTION_STATUS_RUNNING
}

// RunHolds reports whether a run still holds anything: it is open, or
// records it made are alive. Those records are served by the run's
// workers — its host on run/<id>, its executors on the machines — and
// the workers carry the run's token: a record kept on a stand outlives
// its run by days, and its workers must keep the door for as long. On
// doubt it says no; the caller is deciding about a credential.
func (s *Worker) RunHolds(ctx context.Context, runId id.RunId) bool {
	if strings.ContainsRune(string(runId), '\'') {
		return false
	}
	desc, err := s.deps.Client.DescribeWorkflowExecution(ctx, "run/"+string(runId), "")
	var gone *serviceerror.NotFound
	switch {
	case err == nil && desc.GetWorkflowExecutionInfo().GetStatus() == enums.WORKFLOW_EXECUTION_STATUS_RUNNING:
		return true
	case err != nil && !errors.As(err, &gone):
		return false
	}
	resp, err := s.deps.Client.CountWorkflow(ctx, &workflowservice.CountWorkflowExecutionsRequest{
		Query: fmt.Sprintf("ExecutionStatus = 'Running' AND (%s = '%s=%s' OR TaskQueue = '%s')",
			entdefine.SearchAttrLabels.GetName(), wire.LabelRun, runId, wire.RunQueue(runId)),
	})
	return err == nil && resp.GetCount() > 0
}

// queueHasLiveEntities reports whether any open entity workflow still
// serves its lifecycle from this task queue.
func (s *Worker) queueHasLiveEntities(ctx context.Context, queue string) bool {
	resp, err := s.deps.Client.CountWorkflow(ctx, &workflowservice.CountWorkflowExecutionsRequest{
		Query: fmt.Sprintf("TaskQueue = '%s' AND ExecutionStatus = 'Running' AND EntityKind IS NOT NULL", queue),
	})
	if err != nil {
		// When visibility cannot answer, keep the executor — losing an
		// executor under a live record is worse than a late reap.
		return true
	}
	return resp.GetCount() > 0
}

// agentUserData renders the install script for a machine.
func (s *Worker) agentUserData(_ context.Context, agentId id.AgentId) (string, error) {
	return s.deps.AgentOps.UserData(agentId)
}

// DescribeTrigger reads a trigger declaration; the door checks the
// webhook's secret against it before delivering.
func (s *Worker) DescribeTrigger(ctx context.Context, pipelineId, name string) (triggerflow.Spec, error) {
	triggers := entclient.Bind(s.triggerDef, s.deps.Client, wire.ServerQueue)
	desc, err := triggers.Describe(ctx, triggerflow.Id(pipelineId, name))
	if err != nil {
		return triggerflow.Spec{}, err
	}
	return desc.Spec, nil
}

// DeliverHook lands one verified webhook delivery on the trigger
// record — the firing and its outcome belong to THAT history.
func (s *Worker) DeliverHook(ctx context.Context, pipelineId, name string, event json.RawMessage) error {
	triggers := entclient.Bind(s.triggerDef, s.deps.Client, wire.ServerQueue)
	_, err := entclient.Exec(ctx, triggers, triggerflow.Id(pipelineId, name), triggerflow.HookCmd{Event: event})
	return err
}

// specEqual compares trigger declarations (RawMessage forbids ==).
func specEqual(a, b triggerflow.Spec) bool {
	return a.PipelineId == b.PipelineId && a.Kind == b.Kind && a.Name == b.Name &&
		a.Spec == b.Spec && a.SecretName == b.SecretName && bytes.Equal(a.Params, b.Params)
}
