package services

import (
	"connectrpc.com/connect"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/gopherex/xlog"
	"github.com/graphene-ci/temporal-entity/pkg/entclient"
	"github.com/graphene-ci/temporal-entity/pkg/entdefine"
	"go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/graphene-ci/graphene/internal/agents"
	"github.com/graphene-ci/graphene/internal/auth"
	"github.com/graphene-ci/graphene/internal/authz"
	"github.com/graphene-ci/graphene/internal/infrastructure/blob"
	syslabels "github.com/graphene-ci/graphene/internal/labels"
	"github.com/graphene-ci/graphene/internal/materialize"
	"github.com/graphene-ci/graphene/internal/nsbundle"
	"github.com/graphene-ci/graphene/internal/nsflow"
	"github.com/graphene-ci/graphene/internal/pipelineflow"
	"github.com/graphene-ci/graphene/internal/runtimes"
	"github.com/graphene-ci/graphene/internal/secrets"
	"github.com/graphene-ci/graphene/internal/selector"
	"github.com/graphene-ci/graphene/internal/standflow"
	"github.com/graphene-ci/graphene/internal/worker"
	managementv1 "github.com/graphene-ci/graphene/pkg/proto/management/v1"
	"github.com/graphene-ci/pipeline/pkg/flow/ownership"
	"github.com/graphene-ci/pipeline/pkg/id"
	"github.com/graphene-ci/pipeline/pkg/obs"
	"github.com/graphene-ci/pipeline/pkg/ref"
	"github.com/graphene-ci/pipeline/pkg/wire"
)

// Management serves the management plane — connect-native: the
// generated connect handlers speak the connect, gRPC, and gRPC-Web
// protocols themselves, so this one implementation is the whole
// surface (mounted on the door's HTTP half by MountConnect).
type Management struct {
	Bundles *nsbundle.Manager
	// Base is a namespace-agnostic client for cluster admin calls.
	Base    client.Client
	Secrets *secrets.Namespaced
	// Materializer serves the source-first contour; nil disables it.
	Materializer *materialize.Materializer
	// Blobs reads revision manifests.
	Blobs blob.Store
	// Runtimes is the installation's toolchain catalogue.
	Runtimes *runtimes.Catalogue
	// Agents is the live agent registry — the machine-shell door's way
	// to the machines; nil on an installation serving none.
	Agents *agents.Registry
	// Authz decides what a caller may do; nil falls back to the
	// built-in roles of the caller's own token.
	Authz *authz.Resolver
	// Minter verifies the short-lived tokens of runs and agents.
	Minter *auth.Minter
	// OIDC verifies the id_tokens of people; nil means this
	// installation has no identity provider (service accounts only).
	OIDC *auth.OIDC
	// Version is the server build version, for ServerInfo.
	Version string
	Log     *xlog.Logger
}

// --- RunsAPI ---

// StartRun starts the run workflow; with an image the run is MANAGED —
// the server launches the worker container itself.
func (m *Management) StartRun(ctx context.Context, creq *connect.Request[managementv1.StartRunRequest]) (*connect.Response[managementv1.StartRunResponse], error) {
	req := creq.Msg
	b, err := m.allow(ctx, authz.VerbRun, authz.KindPipeline)
	if err != nil {
		return nil, err
	}
	// An explicit image is the one case that bypasses the arbiter: it
	// names WHAT to run rather than asking the pipeline to run itself.
	if req.GetImage() != "" {
		out, err := startRunCore(ctx, b, m.Log,
			req.GetRunId(), req.GetPipeline(), req.GetParams(), req.GetImage(), req.GetLabels(),
			syslabels.TriggerManual, "")
		if err != nil {
			return nil, err
		}
		return connect.NewResponse(&managementv1.StartRunResponse{
			WorkflowId: out.WorkflowId, TemporalRunId: out.TemporalRunId, RunId: out.RunId, Decision: out.Decision,
		}), nil
	}
	res, err := fireRun(ctx, b, req.GetPipeline(), req.GetRunId(), req.GetParams(), req.GetLabels())
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(&managementv1.StartRunResponse{
		WorkflowId: "run/" + res.RunId, RunId: res.RunId, Decision: res.Decision, DisplacedRunId: res.Displaced,
	}), nil
}

// StartRunOnBundle exposes the start path to the server wiring: the
// trigger contour starts runs through the same logic as the doors.
func StartRunOnBundle(ctx context.Context, b *nsbundle.Bundle, log *xlog.Logger,
	runId, pipelineId string, params []byte, image string, labels map[string]string, trigger, owner string,
) error {
	_, err := startRunCore(ctx, b, log, runId, pipelineId, params, image, labels, trigger, owner)
	return err
}

// startRunCore is the start logic shared by both doors: the management
// plane and the pipeline binary's own worker-plane RunsAPI.
// fireRun is how a HUMAN starts a run: the same firing a cron sends.
// One arbiter decides for everyone, so the concurrency policy is not
// something manual starts sneak past — which is exactly what they did
// while this went straight to the workflow.
func fireRun(ctx context.Context, b *nsbundle.Bundle, pipelineId, runId string, params []byte, labels map[string]string) (pipelineflow.FireRes, error) {
	if pipelineId == "" {
		return pipelineflow.FireRes{}, status.Error(codes.InvalidArgument, "pipeline is required")
	}
	if err := wire.ValidateUserLabels(labels); err != nil {
		return pipelineflow.FireRes{}, status.Error(codes.InvalidArgument, err.Error())
	}
	// Validate at the DOOR, before the firing enters the arbiter — a bad
	// submit fails the caller synchronously here, instead of surfacing later
	// through the retryable start activity the arbiter drives.
	params, err := normalizeAndValidate(ctx, b, pipelineId, params)
	if err != nil {
		return pipelineflow.FireRes{}, err
	}
	res, err := b.Worker.FirePipeline(ctx, pipelineId, pipelineflow.FireCmd{
		Params: params, RunId: runId, Labels: labels,
	})
	if err != nil {
		// A refusal of the arbiter is the caller's precondition; a
		// transport that never answered is not — the firing may have
		// been accepted, and the caller must be told to ask again, not
		// that it was refused.
		return pipelineflow.FireRes{}, temporalStatus(err, codes.FailedPrecondition)
	}
	if res.Decision == pipelineflow.DecisionConflict {
		return pipelineflow.FireRes{}, status.Errorf(codes.AlreadyExists,
			"run %s already names another request of pipeline %s: a re-run needs a new run id", res.RunId, pipelineId)
	}
	// Queued is an answer, not a refusal: the firing has its id and its
	// place, and the caller can ask about it.
	return res, nil
}

// startOutcome is what a start answered: the execution, and whether this
// call began it or found it — the same request, replayed after a lost
// answer, is the same run.
type startOutcome struct {
	WorkflowId, TemporalRunId, RunId string
	// Decision is pipelineflow.DecisionStarted or DecisionExists.
	Decision string
}

// normalizeAndValidate substitutes ${var:...}, checks the params against the
// pipeline's published manifest, and verifies secret refs — all at the DOOR,
// synchronously, so a bad submit fails the caller at once. Both start paths
// use it: the direct managed start (startRunCore) and the arbiter firing
// (fireRun), so a firing never carries params that would only fail later in
// the retryable start activity. No manifest (never pushed) — no gate.
func normalizeAndValidate(ctx context.Context, b *nsbundle.Bundle, pipelineName string, params []byte) ([]byte, error) {
	params, err := substituteVars(params, b.Vars)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	st, err := b.Worker.GetPipeline(ctx, pipelineName)
	if err != nil || len(st.Manifest) == 0 {
		return params, nil //nolint:nilerr // never pushed: no schema to gate on
	}
	normalized, err := validateParams(st.Manifest, params)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	// A secret-typed param names a secret; the name must resolve NOW — the
	// run must not discover a missing secret hours later inside an activity.
	if err := checkSecretRefs(st.Manifest, normalized, b.Secrets); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	return normalized, nil
}

func startRunCore(ctx context.Context, b *nsbundle.Bundle, log *xlog.Logger,
	runIdRaw, pipelineName string, params []byte, image string, labels map[string]string, trigger, owner string,
) (startOutcome, error) {
	runId, err := id.ParseRunId(runIdRaw)
	if err != nil {
		return startOutcome{}, status.Error(codes.InvalidArgument, err.Error())
	}
	if pipelineName == "" {
		return startOutcome{}, status.Error(codes.InvalidArgument, "pipeline is required")
	}
	if err := wire.ValidateUserLabels(labels); err != nil {
		return startOutcome{}, status.Error(codes.InvalidArgument, err.Error())
	}
	params, err = normalizeAndValidate(ctx, b, pipelineName, params)
	if err != nil {
		return startOutcome{}, err
	}
	opts := client.StartWorkflowOptions{
		ID:        "run/" + string(runId),
		TaskQueue: wire.RunQueue(runId),
		// A run id names ONE logical execution, in EVERY state. A start
		// under a taken id — open or closed, however it closed — fails
		// here and is answered by replayStart: the same request is that
		// run, another request is a conflict. Re-starting a failed run
		// under its own id was allowed once; it forked a second execution
		// under one name whenever a caller retried after a lost answer,
		// and one record then stood for two executions' results, events
		// and resources. A re-run is a new id.
		WorkflowIDConflictPolicy: enums.WORKFLOW_ID_CONFLICT_POLICY_FAIL,
		WorkflowIDReusePolicy:    enums.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE,
		// The request's identity rides with the execution, so a replay
		// is told from a conflict for as long as the execution is
		// remembered — the namespace's retention is the horizon of this
		// promise, and after it a run id is a new name.
		Memo: map[string]any{pipelineflow.MemoRequest: pipelineflow.RequestDigest(pipelineName, params)},
	}
	// The run carries its labels in the same EntityLabels attribute
	// resources use — one label language across the system. The system
	// markers go on after the user's labels are validated: the tree
	// says a run belongs to a pipeline, and these say WHICH version of
	// the code it executes and WHAT started it.
	marked := make(map[string]string, len(labels)+5)
	for k, v := range labels {
		marked[k] = v
	}
	marks := map[string]string{
		syslabels.Pipeline: pipelineName,
		syslabels.Trigger:  trigger,
		syslabels.Image:    image,
	}
	// The revision (and through it the source) is what a person means
	// by "which code ran" — it is not an edge of any tree.
	if st, err := b.Worker.GetPipeline(ctx, pipelineName); err == nil {
		marks[syslabels.Revision] = st.RevisionId
		if st.RevisionId != "" {
			if _, rspec, _, rerr := b.Worker.DescribeRevision(ctx, pipelineName, st.RevisionId); rerr == nil {
				marks[syslabels.Source] = rspec.SourceRef
				marks[syslabels.SourceDigest] = shortDigest(rspec.SourceDigest)
			}
		}
	}
	marked = syslabels.Merge(marked, marks)
	opts.TypedSearchAttributes = runAttributes(pipelineName, owner, marked)
	var args []any
	if len(params) > 0 {
		args = append(args, json.RawMessage(params))
	}
	run, err := b.Client.ExecuteWorkflow(ctx, opts, pipelineName, args...)
	if err != nil {
		var taken *serviceerror.WorkflowExecutionAlreadyStarted
		if errors.As(err, &taken) {
			return replayStart(ctx, b, log, runId, pipelineName, params, image)
		}
		return startOutcome{}, temporalStatus(err, codes.Unavailable)
	}
	if image != "" {
		if err := b.Runner.Start(ctx, runId, image, mintRunToken(b, runId)); err != nil {
			return startOutcome{}, status.Error(codes.Internal, err.Error())
		}
	}
	rctx := obs.WithEntity(ctx, "run/"+string(runId))
	obs.Info(rctx, "run started",
		obs.Str("pipeline", pipelineName), obs.Str("trigger", trigger),
		obs.Str("revision", marks[syslabels.Revision]))
	obs.Count(rctx, MetricRunStarted, 1,
		obs.Str("pipeline", pipelineName), obs.Str("trigger", trigger))
	log.Info("run started",
		xlog.String("namespace", b.Namespace),
		xlog.Any("run", runId),
		xlog.String("pipeline", pipelineName),
		xlog.Bool("managed", image != ""))
	return startOutcome{WorkflowId: run.GetID(), TemporalRunId: run.GetRunID(), RunId: string(runId), Decision: pipelineflow.DecisionStarted}, nil
}

// replayStart answers a start whose id is already taken. The same
// request — pipeline and params — IS that run, in whatever state it is,
// and is returned as it is: nothing begins twice under one name; while
// it is open its managed executor is ensured, so a start whose container
// failed can be asked again. Another request under the id is a conflict,
// never a second execution.
func replayStart(ctx context.Context, b *nsbundle.Bundle, log *xlog.Logger,
	runId id.RunId, pipelineName string, params []byte, image string,
) (startOutcome, error) {
	desc, err := b.Client.DescribeWorkflowExecution(ctx, "run/"+string(runId), "")
	if err != nil {
		return startOutcome{}, temporalStatus(err, codes.Unavailable)
	}
	info := desc.GetWorkflowExecutionInfo()
	if !pipelineflow.SameRequest(info, pipelineName, params) {
		return startOutcome{}, status.Errorf(codes.AlreadyExists,
			"run %s already names another request of pipeline %s: a re-run needs a new run id", runId, info.GetType().GetName())
	}
	if image != "" && info.GetStatus() == enums.WORKFLOW_EXECUTION_STATUS_RUNNING {
		if err := b.Runner.Start(ctx, runId, image, mintRunToken(b, runId)); err != nil {
			// The run exists and the reaper re-ensures executors of live
			// runs; the replayed start still answers what is true.
			log.Warn("managed executor not ensured on a replayed start", xlog.Any("run", runId), xlog.Err(err))
		}
	}
	log.Info("run start replayed", xlog.String("namespace", b.Namespace), xlog.Any("run", runId),
		xlog.String("status", info.GetStatus().String()))
	return startOutcome{
		WorkflowId: info.GetExecution().GetWorkflowId(), TemporalRunId: info.GetExecution().GetRunId(),
		RunId: string(runId), Decision: pipelineflow.DecisionExists,
	}, nil
}

// GetRun reports the run's status.
func (m *Management) GetRun(ctx context.Context, creq *connect.Request[managementv1.GetRunRequest]) (*connect.Response[managementv1.GetRunResponse], error) {
	req := creq.Msg
	b, err := m.allow(ctx, authz.VerbGet, authz.KindRun)
	if err != nil {
		return nil, err
	}
	desc, err := b.Client.DescribeWorkflowExecution(ctx, "run/"+req.GetRunId(), "")
	if err != nil {
		return nil, temporalStatus(err, codes.Unavailable)
	}
	return connect.NewResponse(&managementv1.GetRunResponse{
		Status: selector.RunPhase(desc.GetWorkflowExecutionInfo().GetStatus()),
	}), nil
}

// RunStatus reports the run's in-flight state — the pending activities
// it is waiting on, with attempt count, last failure and latest
// heartbeat note. This is the "what is it doing / why is it stuck" view,
// read straight from the workflow's pending-activity state so no Temporal
// CLI is needed to answer it.
func (m *Management) RunStatus(ctx context.Context, creq *connect.Request[managementv1.RunStatusRequest]) (*connect.Response[managementv1.RunStatusResponse], error) {
	b, err := m.allow(ctx, authz.VerbGet, authz.KindRun)
	if err != nil {
		return nil, err
	}
	desc, err := b.Client.DescribeWorkflowExecution(ctx, "run/"+creq.Msg.GetRunId(), "")
	if err != nil {
		return nil, temporalStatus(err, codes.Unavailable)
	}
	out := &managementv1.RunStatusResponse{
		Status: selector.RunPhase(desc.GetWorkflowExecutionInfo().GetStatus()),
	}
	// Pending activities are only meaningful while the run is RUNNING. A
	// closed run (Completed/Failed/Canceled/Terminated) can still carry a
	// stale pending-activity snapshot in its describe — reporting it as
	// "in flight" on a terminal run is misleading, so drop it.
	if desc.GetWorkflowExecutionInfo().GetStatus() != enums.WORKFLOW_EXECUTION_STATUS_RUNNING {
		return connect.NewResponse(out), nil
	}
	dc := converter.GetDefaultDataConverter()
	for _, pa := range desc.GetPendingActivities() {
		p := &managementv1.PendingActivity{
			ActivityType: pa.GetActivityType().GetName(),
			Attempt:      pa.GetAttempt(),
			State:        pa.GetState().String(),
			LastFailure:  pa.GetLastFailure().GetMessage(),
		}
		if hb := pa.GetHeartbeatDetails(); hb != nil {
			// The agent-facing activities heartbeat a single string note;
			// decode it best-effort, a non-string detail just stays blank.
			var note string
			if dc.FromPayloads(hb, &note) == nil {
				p.HeartbeatDetail = note
			}
		}
		if t := pa.GetLastHeartbeatTime(); t != nil {
			p.LastHeartbeatUnixMs = t.AsTime().UnixMilli()
		}
		out.Pending = append(out.Pending, p)
	}
	return connect.NewResponse(out), nil
}

// WatchRun streams status transitions until a terminal one.
func (m *Management) WatchRun(ctx context.Context, creq *connect.Request[managementv1.WatchRunRequest], stream *connect.ServerStream[managementv1.WatchRunEvent]) error {
	b, err := m.allow(ctx, authz.VerbWatch, authz.KindRun)
	if err != nil {
		return err
	}
	return watchRunCore(ctx, b, creq.Msg.GetRunId(), func(s enums.WorkflowExecutionStatus) error {
		return stream.Send(&managementv1.WatchRunEvent{Status: selector.RunPhase(s)})
	})
}

// watchRunCore polls the run's status and pushes every transition into
// send, ending on a terminal status. Shared by both doors.
func watchRunCore(ctx context.Context, b *nsbundle.Bundle, runId string, send func(enums.WorkflowExecutionStatus) error) error {
	last := enums.WORKFLOW_EXECUTION_STATUS_UNSPECIFIED
	for {
		desc, err := b.Client.DescribeWorkflowExecution(ctx, "run/"+runId, "")
		if err != nil {
			return temporalStatus(err, codes.Unavailable)
		}
		s := desc.GetWorkflowExecutionInfo().GetStatus()
		if s != last {
			if err := send(s); err != nil {
				return err
			}
			last = s
		}
		if s != enums.WORKFLOW_EXECUTION_STATUS_RUNNING {
			return nil
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(2 * time.Second):
		}
	}
}

// RunResult waits for the run and returns its typed result as JSON.
func (m *Management) RunResult(ctx context.Context, creq *connect.Request[managementv1.RunResultRequest]) (*connect.Response[managementv1.RunResultResponse], error) {
	req := creq.Msg
	b, err := m.allow(ctx, authz.VerbGet, authz.KindRun)
	if err != nil {
		return nil, err
	}
	close, err := runClose(ctx, b, "run/"+req.GetRunId())
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(&managementv1.RunResultResponse{Result: close.Result, Error: close.Error}), nil
}

// CancelRun asks the run to stop; the guaranteed-teardown path runs. A
// run nobody serves has no task to carry a cancel out and is ended here.
func (m *Management) CancelRun(ctx context.Context, creq *connect.Request[managementv1.CancelRunRequest]) (*connect.Response[managementv1.CancelRunResponse], error) {
	req := creq.Msg
	b, err := m.allow(ctx, authz.VerbInvoke, authz.KindRun)
	if err != nil {
		return nil, err
	}
	if _, err := worker.CancelRun(ctx, b.Client, req.GetRunId()); err != nil {
		return nil, temporalStatus(err, codes.Unavailable)
	}
	return connect.NewResponse(&managementv1.CancelRunResponse{}), nil
}

// listedKind reads the kind a listing is narrowed to. The SELECTOR is
// trusted: it is a typed field the server compiles itself. A query
// string is parsed by the SAME parser the listing uses, and it narrows
// authorization only when it provably pins one kind — `kind in (a, b)`
// or `kind!=x` name a set, so they need the right to list everything.
func listedKind(sel *managementv1.Selector, query string) authz.Kind {
	if k := sel.GetKind(); k != "" {
		return authz.KindOf(k + "/")
	}
	parsed, err := selector.Parse(query)
	if err != nil {
		return authz.KindAll
	}
	if kind, ok := parsed.PinnedKind(); ok {
		return authz.KindOf(kind + "/")
	}
	return authz.KindAll
}

// listQuery resolves a request's query/selector duality into one
// visibility query. Exactly one of the two may be set.
func listQuery(query string, sel *managementv1.Selector) (string, error) {
	structural := sel.GetKind() != "" || sel.GetPhase() != "" || sel.GetOwner() != "" || len(sel.GetLabels()) > 0
	if query != "" && structural {
		return "", fmt.Errorf("set query or selector, not both")
	}
	if query != "" {
		parsed, err := selector.Parse(query)
		if err != nil {
			return "", err
		}
		return selector.Compile(parsed, time.Now())
	}
	if err := noQuotes(sel.GetKind(), sel.GetPhase(), sel.GetOwner()); err != nil {
		return "", err
	}
	out := `EntityKind IS NOT NULL`
	if sel.GetKind() != "" {
		out = fmt.Sprintf("EntityKind = '%s'", sel.GetKind())
	}
	// A RUN's phase is its execution status, and a finished run is not
	// a dead resource — it is the history a developer came to read. So
	// runs are filtered by status, and never hidden once closed.
	if sel.GetKind() == "run" {
		if sel.GetPhase() != "" {
			execStatus, err := selector.ExecutionStatus(sel.GetPhase())
			if err != nil {
				return "", err
			}
			out += fmt.Sprintf(" AND ExecutionStatus = '%s'", execStatus)
		}
		if owner := sel.GetOwner(); owner != "" {
			out += fmt.Sprintf(" AND %s = '%s'", wire.SearchAttrOwner.GetName(), owner)
		}
		labelTerms, err := labelQueryTerms(sel.GetLabels())
		if err != nil {
			return "", err
		}
		return out + labelTerms, nil
	}
	if sel.GetPhase() != "" {
		out += fmt.Sprintf(" AND EntityPhase = '%s'", sel.GetPhase())
	}
	if sel.GetOwner() != "" {
		out += fmt.Sprintf(" AND EntityOwner = '%s'", sel.GetOwner())
	}
	labelTerms, err := labelQueryTerms(sel.GetLabels())
	if err != nil {
		return "", err
	}
	out += labelTerms
	// Live records — unless the deleted ones were asked for by name.
	if sel.GetPhase() != selector.PhaseDeleted {
		out += ` AND ExecutionStatus = 'Running'`
	}
	return out, nil
}

// Page tokens on the wire are base64 of Temporal's opaque cursor.
func encodePageToken(token []byte) string {
	if len(token) == 0 {
		return ""
	}
	return base64.StdEncoding.EncodeToString(token)
}

func decodePageToken(s string) ([]byte, error) {
	if s == "" {
		return nil, nil
	}
	raw, err := base64.StdEncoding.DecodeString(s)
	if err != nil {
		return nil, fmt.Errorf("page token: %w", err)
	}
	return raw, nil
}

// --- ResourcesAPI ---

// List returns the resources matching the selector.
func (m *Management) List(ctx context.Context, creq *connect.Request[managementv1.ListRequest]) (*connect.Response[managementv1.ListResponse], error) {
	req := creq.Msg
	b, err := m.allow(ctx, authz.VerbList, listedKind(req.GetSelector(), req.GetQuery()))
	if err != nil {
		return nil, err
	}
	query, err := listQuery(req.GetQuery(), req.GetSelector())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	token, err := decodePageToken(req.GetPageToken())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	resp := &managementv1.ListResponse{}
	for {
		page, err := b.Client.ListWorkflow(ctx, &workflowservice.ListWorkflowExecutionsRequest{
			Query:         query,
			PageSize:      req.GetPageSize(),
			NextPageToken: token,
		})
		if err != nil {
			return nil, status.Error(codes.Internal, err.Error())
		}
		for _, e := range page.GetExecutions() {
			// The row comes from VISIBILITY alone: ref, kind, phase,
			// owner, and labels are all mirrored search attributes. A
			// per-entity describe is a workflow QUERY — it wakes the
			// record's worker and made listing O(n) queries; the full
			// record stays behind Get.
			resp.Resources = append(resp.Resources, resourceFromVisibility(e))
		}
		token = page.GetNextPageToken()
		// A bounded request answers with ONE page and the cursor; an
		// unbounded one keeps the old drain-everything behavior.
		if req.GetPageSize() > 0 {
			resp.NextPageToken = encodePageToken(token)
			return connect.NewResponse(resp), nil
		}
		if len(token) == 0 {
			return connect.NewResponse(resp), nil
		}
	}
}

// Count answers how many records match, optionally grouped by
// execution status — visibility's CountWorkflow, no rows fetched.
func (m *Management) Count(ctx context.Context, creq *connect.Request[managementv1.CountRequest]) (*connect.Response[managementv1.CountResponse], error) {
	req := creq.Msg
	b, err := m.allow(ctx, authz.VerbList, listedKind(req.GetSelector(), req.GetQuery()))
	if err != nil {
		return nil, err
	}
	query, err := listQuery(req.GetQuery(), req.GetSelector())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	if req.GetGroupByStatus() {
		query += " GROUP BY ExecutionStatus"
	}
	out, err := b.Client.CountWorkflow(ctx, &workflowservice.CountWorkflowExecutionsRequest{Query: query})
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	resp := &managementv1.CountResponse{Total: out.GetCount()}
	for _, g := range out.GetGroups() {
		group := &managementv1.CountResponse_Group{Count: g.GetCount()}
		for _, v := range g.GetGroupValues() {
			var s string
			if err := converter.GetDefaultDataConverter().FromPayload(v, &s); err == nil {
				group.Status = s
				break
			}
		}
		resp.Groups = append(resp.Groups, group)
	}
	return connect.NewResponse(resp), nil
}

// CountOwned answers how many live records each named owner holds —
// one parallel sweep of cheap visibility counts.
func (m *Management) CountOwned(ctx context.Context, creq *connect.Request[managementv1.CountOwnedRequest]) (*connect.Response[managementv1.CountOwnedResponse], error) {
	req := creq.Msg
	b, err := m.allow(ctx, authz.VerbList, authz.KindAll)
	if err != nil {
		return nil, err
	}
	owners := req.GetOwners()
	if len(owners) > 100 {
		return nil, status.Error(codes.InvalidArgument, "at most 100 owners per call")
	}
	if err := noQuotes(owners...); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	counts := make(map[string]int64, len(owners))
	var mu sync.Mutex
	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(8)
	for _, owner := range owners {
		g.Go(func() error {
			out, err := b.Client.CountWorkflow(gctx, &workflowservice.CountWorkflowExecutionsRequest{
				Query: fmt.Sprintf("EntityOwner = '%s' AND ExecutionStatus = 'Running'", owner),
			})
			if err != nil {
				return err
			}
			mu.Lock()
			counts[owner] = out.GetCount()
			mu.Unlock()
			return nil
		})
	}
	if err := g.Wait(); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	return connect.NewResponse(&managementv1.CountOwnedResponse{Counts: counts}), nil
}

// Get describes one resource.
func (m *Management) Get(ctx context.Context, creq *connect.Request[managementv1.GetRequest]) (*connect.Response[managementv1.GetResponse], error) {
	req := creq.Msg
	b, err := m.allow(ctx, authz.VerbGet, authz.KindOf(req.GetRef()))
	if err != nil {
		return nil, err
	}
	res, err := m.describe(ctx, b, req.GetRef())
	if err != nil {
		// Absent only when the service said so; a Temporal that did not
		// answer is Unavailable, and an unknown kind stays NotFound.
		return nil, temporalStatus(err, codes.NotFound)
	}
	// A record's age is the start of the FIRST run of its chain — a
	// continue-as-new is the same record, not a newborn. A run's describe
	// fills its own start.
	if res.GetStartedAt() == nil {
		if born := recordBirth(ctx, b.Client, req.GetRef()); !born.IsZero() {
			res.StartedAt = timestamppb.New(born)
		}
	}
	return connect.NewResponse(&managementv1.GetResponse{Resource: res}), nil
}

// GetMany describes several records in one call: the full records a
// listing does not carry, without a round trip per ref. Refs that do not
// exist are named in the answer, not failed on.
func (m *Management) GetMany(ctx context.Context, creq *connect.Request[managementv1.GetManyRequest]) (*connect.Response[managementv1.GetManyResponse], error) {
	refs := creq.Msg.GetRefs()
	if len(refs) > 100 {
		return nil, status.Error(codes.InvalidArgument, "at most 100 refs per call")
	}
	// Every ref is authorized on its own kind before anything is read.
	var b *nsbundle.Bundle
	for _, r := range refs {
		bundle, err := m.allow(ctx, authz.VerbGet, authz.KindOf(r))
		if err != nil {
			return nil, err
		}
		b = bundle
	}
	found := make([]*managementv1.Resource, len(refs))
	var mu sync.Mutex
	var missing []string
	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(8)
	for i, r := range refs {
		g.Go(func() error {
			res, err := m.describe(gctx, b, r)
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				missing = append(missing, r)
				return nil
			}
			found[i] = res
			return nil
		})
	}
	if err := g.Wait(); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	out := &managementv1.GetManyResponse{Missing: missing}
	for _, res := range found {
		if res != nil {
			out.Resources = append(out.Resources, res)
		}
	}
	sort.Strings(out.Missing)
	return connect.NewResponse(out), nil
}

// Tree returns the ownership subtree under an owner.
func (m *Management) Tree(ctx context.Context, creq *connect.Request[managementv1.TreeRequest]) (*connect.Response[managementv1.TreeResponse], error) {
	req := creq.Msg
	b, err := m.allow(ctx, authz.VerbList, authz.KindOf(req.GetOwner()))
	if err != nil {
		return nil, err
	}
	// A run's tree is ALWAYS whole: a finished run is history, and its
	// topology after the teardown is what one comes to see.
	withPast := req.GetIncludeDeleted() || strings.HasPrefix(req.GetOwner(), "run/")
	// Names are reused run after run (every run declares its agent/db-1),
	// so among the DELETED records a name alone is ambiguous: the past is
	// walked within one run — the root's, then each node's own.
	runScope, _ := strings.CutPrefix(req.GetOwner(), "run/")
	roots, err := m.subtree(ctx, b, ref.OwnerRef(req.GetOwner()), withPast, runScope)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	return connect.NewResponse(&managementv1.TreeResponse{Roots: roots}), nil
}

func (m *Management) subtree(ctx context.Context, b *nsbundle.Bundle, owner ref.OwnerRef, withPast bool, runScope string) ([]*managementv1.TreeNode, error) {
	query := subtreeQuery(owner, withPast, runScope)
	// Visibility carries everything a tree node shows; a describe per
	// node would wake every record's worker.
	executions, err := treeLevel(ctx, b.Client, query)
	if err != nil {
		return nil, err
	}
	// A pipeline owns every run it ever started — thousands of them — so a
	// run under a PIPELINE is shown shallow (its own tree is asked for
	// separately). But a run under a RUN is a child run of a fan-out: there
	// are few, and the whole point of the parent's tree is to show them and
	// their resources, so recurse into those.
	ownerIsRun := strings.HasPrefix(string(owner), "run/")
	var out []*managementv1.TreeNode
	for _, e := range executions {
		node := &managementv1.TreeNode{Resource: resourceFromVisibility(e)}
		if node.Resource.GetKind() == "run" && !ownerIsRun {
			out = append(out, node)
			continue
		}
		scope := runScope
		if r := node.Resource.GetLabels()[syslabels.Run]; r != "" {
			scope = r
		}
		grand, err := m.subtree(ctx, b, ref.OwnerRef(node.Resource.GetRef()), withPast, scope)
		if err != nil {
			return nil, err
		}
		node.Children = grand
		out = append(out, node)
	}
	return out, nil
}

// treeLevel is one level of the tree: every page of the query, ONE row
// per record. A record's past holds several closed executions — a
// re-declared name, a deleted and then reborn one — and a record shown
// once per execution was walked once per execution too: a run's tree
// multiplied at every level and stopped answering. The live execution
// wins; otherwise the one that closed last.
func treeLevel(ctx context.Context, c client.Client, query string) ([]*workflowpb.WorkflowExecutionInfo, error) {
	var (
		order []string
		byId  = map[string]*workflowpb.WorkflowExecutionInfo{}
		token []byte
	)
	for {
		page, err := c.ListWorkflow(ctx, &workflowservice.ListWorkflowExecutionsRequest{Query: query, NextPageToken: token})
		if err != nil {
			return nil, err
		}
		for _, e := range page.GetExecutions() {
			id := e.GetExecution().GetWorkflowId()
			have, ok := byId[id]
			switch {
			case !ok:
				order = append(order, id)
				byId[id] = e
			case have.GetStatus() == enums.WORKFLOW_EXECUTION_STATUS_RUNNING:
			case e.GetStatus() == enums.WORKFLOW_EXECUTION_STATUS_RUNNING || e.GetCloseTime().AsTime().After(have.GetCloseTime().AsTime()):
				byId[id] = e
			}
		}
		token = page.GetNextPageToken()
		if len(token) == 0 {
			break
		}
	}
	out := make([]*workflowpb.WorkflowExecutionInfo, 0, len(order))
	for _, id := range order {
		out = append(out, byId[id])
	}
	return out, nil
}

// subtreeQuery is the visibility query for one level of the tree.
//
// An EMPTY owner asks for the forest's ROOTS: records nobody owns —
// agents, stands, pipelines. Ownerless is spelled BOTH ways in visibility
// (an absent attribute or an empty value, depending on which path
// upserted it), so the root query covers both.
//
// Under an owner, entity children are shown while LIVE (a closed entity
// workflow is a deleted record), but a run at ANY status — a finished run
// is history, not death, and the tree is where a developer finds it under
// its pipeline. With the past included, closed entity workflows come too:
// visibility keeps them as long as their history lives, owner and phase as
// they were at the end — the END, not a continue-as-new: that execution
// is the same record carried on, with the owner it had back then (an
// agent before its transfer showed up under the run as well as under its
// machine). Names are reused run after run (every run declares
// its agent/db-1), so among the deleted a name alone is ambiguous: the run
// label pins the walk to one run's records.
func subtreeQuery(owner ref.OwnerRef, withPast bool, runScope string) string {
	if owner == "" {
		return fmt.Sprintf("(%s IS NULL OR %s = '') AND %s IS NOT NULL AND ExecutionStatus = 'Running'",
			wire.SearchAttrOwner.GetName(), wire.SearchAttrOwner.GetName(), entdefine.SearchAttrKind.GetName())
	}
	if !withPast {
		return fmt.Sprintf("%s = '%s' AND (ExecutionStatus = 'Running' OR %s = 'run')",
			wire.SearchAttrOwner.GetName(), string(owner), entdefine.SearchAttrKind.GetName())
	}
	query := fmt.Sprintf("%s = '%s' AND ExecutionStatus != 'ContinuedAsNew'", wire.SearchAttrOwner.GetName(), string(owner))
	if runScope != "" {
		query += fmt.Sprintf(" AND %s IN ('%s=%s')", entdefine.SearchAttrLabels.GetName(), syslabels.Run, runScope)
	}
	return query
}

// Delete tears the resource down with its subtree, deepest first.
func (m *Management) Delete(ctx context.Context, creq *connect.Request[managementv1.DeleteRequest]) (*connect.Response[managementv1.DeleteResponse], error) {
	req := creq.Msg
	b, err := m.allow(ctx, authz.VerbDelete, authz.KindOf(req.GetRef()))
	if err != nil {
		return nil, err
	}
	if protectedRef(req.GetRef()) {
		return nil, status.Errorf(codes.FailedPrecondition, "%s is protected and cannot be deleted", req.GetRef())
	}
	// A record on a LEASED stand is in a run's hands: it leaves only after
	// the run, the stand itself included.
	if stand, leased, err := b.Worker.LeasedStandOf(ctx, req.GetRef()); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	} else if leased {
		return nil, refusalStatus(temporal.NewNonRetryableApplicationError(
			fmt.Sprintf("%s is on stand %s, leased by a run", req.GetRef(), stand), standflow.CodeLeased, nil))
	}
	// Deleting what never existed is not a deletion: without this look the
	// audit note and the "record deleting" log below would be written
	// about a name — and then answer `logs` for a record that never was.
	// A record already deleted still has its history, so repeating a
	// delete stays the no-op it was.
	if _, err := b.Client.DescribeWorkflowExecution(ctx, req.GetRef(), ""); err != nil {
		var notFound *serviceerror.NotFound
		if errors.As(err, &notFound) {
			return nil, status.Errorf(codes.NotFound, "no record %s", req.GetRef())
		}
	}
	// The note goes first: after the cascade there is no history left
	// to write it into.
	m.audit(ctx, b, req.GetRef(), authz.VerbDelete)
	dctx := obs.WithEntity(ctx, req.GetRef())
	obs.Info(dctx, "record deleting")
	obs.Count(dctx, MetricRecordDeleted, 1, obs.Str("kind", string(authz.KindOf(req.GetRef()))))
	// Deleting a RUN means cancelling it: the run tears its own
	// resources down on the way out (guaranteed teardown), so cascading
	// them from here would race its own cleanup.
	if runId, ok := strings.CutPrefix(req.GetRef(), "run/"); ok {
		// A teardown has to be followable in the server's own log: it takes
		// minutes, and an operator who sees nothing wonders whether it began.
		logf := func(msg string) {
			if m.Log != nil {
				m.Log.Info(msg, xlog.String("record", req.GetRef()))
			}
		}
		if err := deleteRun(ctx, b.Client, b.Worker, runId, logf); err != nil {
			return nil, err
		}
		return connect.NewResponse(&managementv1.DeleteResponse{}), nil
	}
	if err := b.Worker.CascadeDelete(ctx, ref.OwnerRef(req.GetRef())); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	if err := b.Worker.DeleteOne(ctx, req.GetRef()); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	return connect.NewResponse(&managementv1.DeleteResponse{}), nil
}

// teardownTimeout bounds the teardown of what a run left behind: the
// same bound its own cleanup has.
const teardownTimeout = 30 * time.Minute

// cascader tears down what an owner still holds; the namespace's worker is it.
type cascader interface {
	CascadeDelete(ctx context.Context, owner ref.OwnerRef) error
}

// deleteRun ends a run. A running one is cancelled and tears its own
// resources down on the way out; one that nobody serves cannot even do
// that, so the cancel ends it and what it left is taken down from here.
// A run that is over — completed, failed, terminated by hand or by
// Temporal's history limit — has nothing left to cancel: what it left
// behind is taken down the same way, the cascade walking a run's closed
// records too. Until it did, a run whose teardown had hung could never
// be finished through the API.
//
// The run's status decides, never the cancel's answer: Temporal accepts
// a cancel for a closed run as a no-op and answers success, so a delete
// that looked only at the cancel reported a teardown that never ran.
func deleteRun(ctx context.Context, c client.Client, cas cascader, runId string, logf func(string)) error {
	d, err := c.DescribeWorkflowExecution(ctx, "run/"+runId, "")
	if err != nil {
		return temporalStatus(err, codes.FailedPrecondition)
	}
	running := d.GetWorkflowExecutionInfo().GetStatus() == enums.WORKFLOW_EXECUTION_STATUS_RUNNING
	if running {
		ended, err := worker.CancelRun(ctx, c, runId)
		if err != nil {
			return temporalStatus(err, codes.Unavailable)
		}
		if !ended {
			logf("run cancelled: it tears its own resources down")
			return nil
		}
		logf("run cancelled: nothing served it, so the server ended it")
	}
	// Minutes, not seconds, and not the caller's patience: machines and
	// networks go down one by one, and a teardown that began finishes
	// though the client hangs up. A repeated delete is harmless — the
	// signals and the waits repeat, the records go once.
	logf("run is over: taking down what it left behind")
	teardown, cancel := context.WithTimeout(context.WithoutCancel(ctx), teardownTimeout)
	defer cancel()
	if err := cas.CascadeDelete(teardown, ref.RunOwner(id.RunId(runId))); err != nil {
		logf("the run's leftovers did not all go: repeat the delete")
		return status.Error(codes.Internal, err.Error())
	}
	logf("the run's leftovers are gone")
	return nil
}

// Transfer gives the resource to a new owner.
func (m *Management) Transfer(ctx context.Context, creq *connect.Request[managementv1.TransferRequest]) (*connect.Response[managementv1.TransferResponse], error) {
	req := creq.Msg
	b, err := m.allow(ctx, authz.VerbTransfer, authz.KindOf(req.GetRef()))
	if err != nil {
		return nil, err
	}
	// An operator creates no stand by transferring: a stand is applied.
	if err := b.Worker.Transfer(ctx, wire.TransferResourceRequest{
		Resource: ref.OwnerRef(req.GetRef()),
		NewOwner: ref.OwnerRef(req.GetNewOwner()),
		Keep:     time.Duration(req.GetKeepSeconds()) * time.Second,
	}, ""); err != nil {
		if errors.Is(err, worker.ErrStandMissing) {
			return nil, status.Error(codes.NotFound, err.Error())
		}
		return nil, status.Error(codes.Internal, err.Error())
	}
	m.audit(ctx, b, req.GetRef(), authz.VerbTransfer)
	return connect.NewResponse(&managementv1.TransferResponse{}), nil
}

// Invoke sends an entity command by wire identity.
func (m *Management) Invoke(ctx context.Context, creq *connect.Request[managementv1.InvokeRequest]) (*connect.Response[managementv1.InvokeResponse], error) {
	req := creq.Msg
	b, err := m.allow(ctx, authz.VerbInvoke, authz.KindOf(req.GetRef()))
	if err != nil {
		return nil, err
	}
	out, err := entclient.ExecRaw(ctx, b.Client, req.GetRef(), req.GetCommand(), req.GetPayload(), req.GetRequestId())
	if err != nil {
		return nil, refusalStatus(err)
	}
	m.audit(ctx, b, req.GetRef(), authz.VerbInvoke)
	octx := obs.WithEntity(ctx, req.GetRef())
	obs.Info(octx, "command sent", obs.Str("command", req.GetCommand()))
	obs.Count(octx, MetricCommand, 1, obs.Str("command", req.GetCommand()))
	return connect.NewResponse(&managementv1.InvokeResponse{Result: out}), nil
}

// --- NamespacesAPI ---

// --- NamespacesAPI: what is NOT a record ---

// ServerInfo reports the installation for the console's status line:
// build version and component health. Temporal is probed with the
// cheapest possible call; the answer is a fact about NOW. Any
// authenticated caller may ask; who the caller IS is RbacAPI.WhoAmI's
// one answer.
func (m *Management) ServerInfo(ctx context.Context, _ *connect.Request[managementv1.ServerInfoRequest]) (*connect.Response[managementv1.ServerInfoResponse], error) {
	if _, err := callerNamespace(ctx); err != nil {
		return nil, err
	}
	resp := &managementv1.ServerInfoResponse{Version: m.Version}
	temporalOk, detail := true, ""
	probe, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if _, err := m.Base.CheckHealth(probe, &client.CheckHealthRequest{}); err != nil {
		temporalOk, detail = false, err.Error()
	}
	resp.Components = append(resp.Components, &managementv1.ServerInfoResponse_Component{
		Name: "temporal", Ok: temporalOk, Detail: detail,
	})
	return connect.NewResponse(resp), nil
}

// --- SecretsAPI (management) ---

// SetSecret writes a VALUE into the sealed store and records the
// rotation on the secret's record. The value stops here; everything
// readable about the name lives in the record.
func (m *Management) SetSecret(ctx context.Context, creq *connect.Request[managementv1.SetSecretRequest]) (*connect.Response[managementv1.SetSecretResponse], error) {
	req := creq.Msg
	b, err := m.allow(ctx, authz.VerbCreate, authz.KindSecret)
	if err != nil {
		return nil, err
	}
	if req.GetName() == "" {
		return nil, status.Error(codes.InvalidArgument, "name is required")
	}
	if err := b.Worker.SetSecretValue(ctx, req.GetName(), req.GetValue()); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	_, _, st, err := b.Worker.DescribeSecret(ctx, req.GetName())
	if err != nil {
		return connect.NewResponse(&managementv1.SetSecretResponse{}), nil
	}
	return connect.NewResponse(&managementv1.SetSecretResponse{Version: st.Version}), nil
}

// --- helpers ---

// describeRun reads a run through the same door as every record: the
// live one answers the describe query itself (its worker is up), the
// finished one is read from its history and visibility.
func (m *Management) describeRun(ctx context.Context, b *nsbundle.Bundle, workflowId string) (*managementv1.Resource, error) {
	desc, err := b.Client.DescribeWorkflowExecution(ctx, workflowId, "")
	if err != nil {
		return nil, err
	}
	info := desc.GetWorkflowExecutionInfo()
	res := &managementv1.Resource{
		Ref:        workflowId,
		Kind:       "run",
		Phase:      selector.RunPhase(info.GetStatus()),
		Owner:      "pipeline/" + info.GetType().GetName(),
		StartedAt:  info.GetStartTime(),
		FinishedAt: info.GetCloseTime(),
	}
	if fields := info.GetSearchAttributes().GetIndexedFields(); fields != nil {
		dc := converter.GetDefaultDataConverter()
		if p, ok := fields[wire.SearchAttrOwner.GetName()]; ok {
			var owner string
			if dc.FromPayload(p, &owner) == nil && owner != "" {
				res.Owner = owner
			}
		}
		if p, ok := fields[entdefine.SearchAttrLabels.GetName()]; ok {
			var pairs []string
			if dc.FromPayload(p, &pairs) == nil {
				res.Labels = labelsFromPairs(pairs)
			}
		}
	}
	if info.GetStatus() == enums.WORKFLOW_EXECUTION_STATUS_RUNNING {
		// The live run can speak for itself: params and image come from
		// its own describe.
		if raw, err := entclient.DescribeRaw(ctx, b.Client, workflowId); err == nil {
			var out describeOut
			if json.Unmarshal(raw, &out) == nil {
				res.Spec, res.State = out.Spec, out.State
			}
		}
		return res, nil
	}
	// A finished run's state is what its close left: the result, or the
	// error with the partial result. Reading it needs no worker.
	if close, err := runClose(ctx, b, workflowId); err == nil {
		res.State, _ = json.Marshal(close)
	}
	return res, nil
}

// runCloseState is the state dimension of a closed run.
type runCloseState struct {
	// Result is the run's typed result — whole for a completed run, what
	// the pipeline had collected for one that failed.
	Result json.RawMessage `json:"result,omitempty"`
	// Error is why the run did not complete; empty for a completed one.
	Error string `json:"error,omitempty"`
}

// runClose reads a closed run from its close event. A failed run closes
// with the pipeline's ApplicationError whose details are the partial
// result; a canceled or terminated one leaves only the word.
func runClose(ctx context.Context, b *nsbundle.Bundle, workflowId string) (runCloseState, error) {
	var out runCloseState
	err := b.Client.GetWorkflow(ctx, workflowId, "").Get(ctx, &out.Result)
	if err == nil {
		return out, nil
	}
	var notFound *serviceerror.NotFound
	if errors.As(err, &notFound) {
		return out, status.Error(codes.NotFound, err.Error())
	}
	var app *temporal.ApplicationError
	var canceled *temporal.CanceledError
	var terminated *temporal.TerminatedError
	var timedOut *temporal.TimeoutError
	switch {
	case errors.As(err, &app):
		out.Error = app.Message()
		if app.HasDetails() {
			var partial json.RawMessage
			if app.Details(&partial) == nil && len(partial) > 0 && string(partial) != "null" {
				out.Result = partial
			}
		}
	case errors.As(err, &canceled):
		out.Error = "run canceled"
	case errors.As(err, &terminated):
		out.Error = "run terminated"
	case errors.As(err, &timedOut):
		out.Error = "run timed out"
	default:
		out.Error = err.Error()
	}
	return out, nil
}

// flowsFromMirror reads the edges a record mirrored into visibility.
func flowsFromMirror(keywords []string) []*managementv1.Flow {
	return flowsOf(ownership.FlowsFromMirror(keywords))
}

// flowsOf renders ownership flows on the wire.
func flowsOf(flows []ownership.Flow) []*managementv1.Flow {
	if len(flows) == 0 {
		return nil
	}
	out := make([]*managementv1.Flow, 0, len(flows))
	for _, f := range flows {
		out = append(out, &managementv1.Flow{
			To: f.To, Protocol: string(f.Protocol), Port: int32(f.Port), //nolint:gosec // a port
			Label: f.Label, Virtual: f.Virtual,
		})
	}
	return out
}

// labelsFromPairs turns the "k=v" keyword list back into labels.
func labelsFromPairs(pairs []string) map[string]string {
	out := make(map[string]string, len(pairs))
	for _, pair := range pairs {
		if k, v, ok := strings.Cut(pair, "="); ok {
			out[k] = v
		}
	}
	return out
}

// runAttributes is what makes a run a NODE OF THE TREE: it owns what
// the pipeline declares, so it carries the same attributes every
// record does — a kind to be listed by, an owner to be found under.
// Its phase stays the execution status, which visibility already
// keeps. ONE place, because a run started from a revision and a run
// started from a manifest must look the same in the tree.
func runAttributes(pipelineId, owner string, labels map[string]string) temporal.SearchAttributes {
	// A run's default owner is its pipeline; a CHILD run is owned by the
	// parent run instead ("run/<parent>"), which puts it in the parent's
	// tree and under its cancel cascade.
	if owner == "" {
		owner = "pipeline/" + pipelineId
	}
	return temporal.NewSearchAttributes(
		entdefine.SearchAttrLabels.ValueSet(labelPairs(labels)),
		entdefine.SearchAttrKind.ValueSet("run"),
		wire.SearchAttrOwner.ValueSet(owner),
	)
}

// Metric names of the door's own contour.
const (
	// MetricRecordApplied counts declarations by kind.
	MetricRecordApplied = "graphene.door.apply"
	// MetricCommand counts commands sent to records.
	MetricCommand = "graphene.door.invoke"
	// MetricRunStarted counts runs started, by what started them.
	MetricRunStarted = "graphene.door.run.start"
	// MetricRecordDeleted counts deletions by kind.
	MetricRecordDeleted = "graphene.door.delete"
)

// protectedRef is the ONE source of "the installation refuses to
// delete this": the Delete guard enforces it and every read stamps it
// onto the Resource, so a UI renders the lock instead of mirroring the
// rule. Today only the system namespace qualifies — it holds the
// records that say which namespaces exist, including its own.
func protectedRef(ref string) bool {
	return ref == string(nsflow.Kind)+"/"+nsflow.SystemNamespace
}

// shortDigest renders a content digest the way a label should read:
// unprefixed and bounded, because a label is a filter, not a field.
func shortDigest(digest string) string {
	d := strings.TrimPrefix(digest, "sha256:")
	if len(d) > 16 {
		return d[:16]
	}
	return d
}

// describeOut mirrors temporal-entity's DescribeOut with raw halves.
type describeOut struct {
	Phase             string            `json:"phase"`
	Spec              json.RawMessage   `json:"spec"`
	State             json.RawMessage   `json:"state"`
	Labels            map[string]string `json:"labels"`
	PendingCommands   int32             `json:"pendingCommands"`
	MarkedForDeletion bool              `json:"markedForDeletion"`
}

func (m *Management) describe(ctx context.Context, b *nsbundle.Bundle, workflowId string) (*managementv1.Resource, error) {
	// A RUN is read differently, and not by choice: a describe query
	// needs a worker able to replay the workflow, and a run's worker
	// dies with the run. Its history, however, outlives it — so a
	// finished run is read from what it LEFT, not from what it can
	// answer.
	if strings.HasPrefix(workflowId, "run/") {
		return m.describeRun(ctx, b, workflowId)
	}
	raw, err := entclient.DescribeRaw(ctx, b.Client, workflowId)
	if err != nil {
		// A record that cannot be asked is gone when its workflow is
		// over — one that was buried is, as one that completed is: its
		// state cannot be read and nothing more will happen to it. Only a
		// record still running says why it could not answer.
		var gone *serviceerror.NotFound
		if errors.As(err, &gone) {
			return nil, err
		}
		if over, cerr := workflowOver(ctx, b.Client, workflowId); cerr == nil && over {
			return nil, status.Errorf(codes.NotFound, "no record %s", workflowId)
		}
		return nil, err
	}
	var out describeOut
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, err
	}
	var state struct {
		Owner string           `json:"owner"`
		Flows []ownership.Flow `json:"flows"`
	}
	_ = json.Unmarshal(out.State, &state)
	kind, _, _ := strings.Cut(workflowId, "/")
	return &managementv1.Resource{
		Ref:               workflowId,
		Kind:              kind,
		Phase:             out.Phase,
		Owner:             state.Owner,
		Flows:             flowsOf(state.Flows),
		Spec:              out.Spec,
		State:             out.State,
		Labels:            out.Labels,
		PendingCommands:   out.PendingCommands,
		MarkedForDeletion: out.MarkedForDeletion,
		Protected:         protectedRef(workflowId),
	}, nil
}

// workflowOver reports whether the workflow is no longer running.
func workflowOver(ctx context.Context, c client.Client, workflowId string) (bool, error) {
	d, err := c.DescribeWorkflowExecution(ctx, workflowId, "")
	if err != nil {
		return false, err
	}
	return d.GetWorkflowExecutionInfo().GetStatus() != enums.WORKFLOW_EXECUTION_STATUS_RUNNING, nil
}

// labelQueryTerms renders a label selector as visibility terms over the
// EntityLabels keyword list: one AND per pair. Values with quotes are
// rejected — they cannot be escaped in a visibility query.
func labelQueryTerms(labels map[string]string) (string, error) {
	var out strings.Builder
	for k, v := range labels {
		pair := k + "=" + v
		if err := noQuotes(pair); err != nil {
			return "", err
		}
		fmt.Fprintf(&out, " AND EntityLabels IN ('%s')", pair)
	}
	return out.String(), nil
}

// noQuotes guards every value interpolated into a visibility query:
// quotes cannot be escaped there, so they are refused outright.
func noQuotes(values ...string) error {
	for _, v := range values {
		if strings.ContainsAny(v, `'"`) {
			return fmt.Errorf("%q: quotes are not allowed in a selector", v)
		}
	}
	return nil
}

// labelPairs renders labels as sorted "k=v" keywords.
func labelPairs(labels map[string]string) []string {
	out := make([]string, 0, len(labels))
	for k, v := range labels {
		out = append(out, k+"="+v)
	}
	sort.Strings(out)
	return out
}

// resourceFromVisibility builds a listing row from ONE visibility
// execution: ref, kind, phase, owner, and labels are all mirrored
// search attributes — no workflow query, no worker woken. Spec and
// state stay behind Get: a listing is a projection, not a describe.
func resourceFromVisibility(e *workflowpb.WorkflowExecutionInfo) *managementv1.Resource {
	workflowId := e.GetExecution().GetWorkflowId()
	kind, _, _ := strings.Cut(workflowId, "/")
	res := &managementv1.Resource{
		Ref:        workflowId,
		Kind:       kind,
		Protected:  protectedRef(workflowId),
		StartedAt:  e.GetStartTime(),
		FinishedAt: e.GetCloseTime(),
	}
	fields := e.GetSearchAttributes().GetIndexedFields()
	dc := converter.GetDefaultDataConverter()
	str := func(name string) string {
		p, ok := fields[name]
		if !ok {
			return ""
		}
		var out string
		_ = dc.FromPayload(p, &out)
		return out
	}
	res.Phase = str(entdefine.SearchAttrPhase.GetName())
	res.Owner = str(wire.SearchAttrOwner.GetName())
	if p, ok := fields[wire.SearchAttrFlows.GetName()]; ok {
		var keywords []string
		_ = dc.FromPayload(p, &keywords)
		res.Flows = flowsFromMirror(keywords)
	}
	if p, ok := fields[entdefine.SearchAttrLabels.GetName()]; ok {
		var pairs []string
		_ = dc.FromPayload(p, &pairs)
		labels := make(map[string]string, len(pairs))
		for _, pair := range pairs {
			if k, v, found := strings.Cut(pair, "="); found {
				labels[k] = v
			}
		}
		if len(labels) > 0 {
			res.Labels = labels
		}
	}
	// A run row is a workflow, not an entity record: its phase is the
	// execution status and the pipeline rides as a synthetic label.
	if kind == selector.KindRun {
		res.Phase = selector.RunPhase(e.GetStatus())
		if res.Labels == nil {
			res.Labels = map[string]string{}
		}
		res.Labels["graphene.io/pipeline"] = e.GetType().GetName()
	} else if e.GetStatus() != enums.WORKFLOW_EXECUTION_STATUS_RUNNING && res.Phase != selector.PhaseDeleted && res.Phase != "delete-failed" {
		// A closed entity workflow IS a deleted record, whatever phase its
		// last upsert managed to leave behind.
		res.Phase = selector.PhaseDeleted
	}
	return res
}
