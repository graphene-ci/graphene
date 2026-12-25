// Package agents is the server side of the agent wire: it serves the
// bidirectional session streams, tracks which machines have a connected
// agent, and sends container commands, waiting for their results.
package agents

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"github.com/gopherex/xlog"
	"github.com/graphene-ci/graphene/internal/authz"
	"google.golang.org/grpc/metadata"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	agentpb "github.com/graphene-ci/agent/pkg/proto/agent/v1"
	"github.com/graphene-ci/graphene/internal/auth"
	agentflow "github.com/graphene-ci/pipeline/pkg/flow/agent"
	"github.com/graphene-ci/pipeline/pkg/id"
)

// Registry implements agentpb.AgentAPIServer and answers "is the agent
// of machine X here" for the machine flow's Ops.
type Registry struct {
	agentpb.UnimplementedAgentAPIServer

	heartbeatSeconds uint32
	log              *xlog.Logger

	mu     sync.Mutex
	agents map[agentKey]*session

	// ptys are the live machine shells, by server-minted pty id — the
	// bridge between a management stream and an agent session.
	ptyMu sync.Mutex
	ptys  map[string]*ptyPipe

	// minter renews a session's MINTED credential before it expires;
	// nil leaves static tokens alone (they have no expiry to renew).
	minter *auth.Minter

	// recordExists reports whether an agent record is declared in a
	// namespace. A session is refused for a machine no pipeline ever
	// declared, so a valid token alone cannot claim an agent id. nil
	// disables the guard (a bootstrap installation with no bundles yet).
	recordExists func(namespace string, agentId id.AgentId) bool

	// recordLabels are the user labels of an agent's record, named to the
	// agent in HelloAck for the telemetry it ships itself; nil names none.
	recordLabels func(namespace string, agentId id.AgentId) map[string]string

	// agentBinaryDigest is the sha256 of the binary the installation
	// serves at /agent/binary. It rides HelloAck so a connecting agent
	// whose own binary differs self-updates. Empty disables the check.
	agentBinaryDigest string
}

// SetAgentBinaryDigest wires the digest of the served agent binary, so
// connected agents can self-update to it.
func (r *Registry) SetAgentBinaryDigest(digest string) { r.agentBinaryDigest = digest }

// SetMinter wires token rotation.
func (r *Registry) SetMinter(m *auth.Minter) { r.minter = m }

// SetRecordCheck wires the agent-record guard: a session is only served
// for an agent a pipeline has declared.
func (r *Registry) SetRecordCheck(fn func(namespace string, agentId id.AgentId) bool) {
	r.recordExists = fn
}

// SetRecordLabels wires where the labels of an agent's record come from.
func (r *Registry) SetRecordLabels(fn func(namespace string, agentId id.AgentId) map[string]string) {
	r.recordLabels = fn
}

// agentKey isolates agents per namespace: the same agent id in two
// namespaces is two different agents.
type agentKey struct {
	namespace string
	agentId   id.AgentId
}

// session is one connected agent.
type session struct {
	namespace   string
	agentId     id.AgentId
	facts       *agentpb.Facts
	factsDigest string
	lastSeen    time.Time

	sendMu sync.Mutex
	stream agentpb.AgentAPI_SessionServer
	done   chan struct{} // closed when this session stops receiving replies

	pendingMu sync.Mutex
	pending   map[string]chan string // command id -> error text ("" = ok)

	containersMu sync.Mutex
	containers   map[id.RunId]map[id.AgentId]agentpb.ContainerState
}

// New builds the registry.
func New(heartbeat time.Duration, log *xlog.Logger) *Registry {
	return &Registry{
		heartbeatSeconds: uint32(max(1, int(heartbeat/time.Second))), //nolint:gosec // small positive
		log:              log,
		agents:           map[agentKey]*session{},
	}
}

// Session serves one agent stream for its whole life.
func (r *Registry) Session(stream agentpb.AgentAPI_SessionServer) error {
	principal, ok := auth.FromContext(stream.Context())
	if !ok || principal.Role != auth.RoleAgent {
		return status.Error(codes.PermissionDenied, "agent token required")
	}
	first, err := stream.Recv()
	if err != nil {
		return err
	}
	hello := first.GetHello()
	if hello == nil {
		return status.Error(codes.InvalidArgument, "first message must be hello")
	}
	agentId, err := id.ParseAgentId(hello.GetAgentId())
	if err != nil {
		return status.Error(codes.InvalidArgument, err.Error())
	}
	// The token is scoped to one record: an agent cannot embody another.
	if principal.AgentId != agentId {
		return status.Error(codes.PermissionDenied, "token is not for this agent")
	}
	// A valid token is not enough: the agent must be a DECLARED record.
	// A pipeline declares the machine before it connects, so this refuses
	// only an unclaimed agent — a token opening a session (and a PTY) for
	// a machine no pipeline ever named.
	if r.recordExists != nil && !r.recordExists(principal.Namespace, agentId) {
		return status.Errorf(codes.PermissionDenied,
			"agent %q has no record in namespace %q: a machine is declared by a pipeline before it connects", agentId, principal.Namespace)
	}
	key := agentKey{namespace: principal.Namespace, agentId: agentId}

	s := &session{
		namespace:   principal.Namespace,
		agentId:     agentId,
		facts:       hello.GetFacts(),
		factsDigest: digest(hello.GetFacts()),
		lastSeen:    time.Now(),
		stream:      stream,
		done:        make(chan struct{}),
		pending:     map[string]chan string{},
		containers:  map[id.RunId]map[id.AgentId]agentpb.ContainerState{},
	}
	r.mu.Lock()
	r.agents[key] = s
	r.mu.Unlock()
	defer func() {
		close(s.done)
		r.mu.Lock()
		if r.agents[key] == s {
			delete(r.agents, key)
		}
		r.mu.Unlock()
		r.dropSessionPtys(s)
		r.log.Info("agent disconnected", xlog.Any("agent", agentId), xlog.String("namespace", key.namespace))
	}()
	r.log.Info("agent connected", xlog.Any("agent", agentId), xlog.String("version", hello.GetAgentVersion()))

	ack := &agentpb.HelloAck{HeartbeatSeconds: r.heartbeatSeconds, AgentBinaryDigest: r.agentBinaryDigest}
	if r.recordLabels != nil {
		ack.Labels = r.recordLabels(principal.Namespace, agentId)
	}
	if err := s.send(&agentpb.SessionResponse{Body: &agentpb.SessionResponse_HelloAck{HelloAck: ack}}); err != nil {
		return err
	}
	// Rotation rides the live session: a minted credential is renewed
	// well before its cliff, and the agent persists the replacement. A
	// static token has no expiry — nothing is ever sent for it.
	go r.rotateLoop(stream.Context(), s)

	for {
		msg, err := stream.Recv()
		if err != nil {
			return err
		}
		s.lastSeen = time.Now()
		switch body := msg.GetBody().(type) {
		case *agentpb.SessionRequest_Heartbeat:
			for _, report := range body.Heartbeat.GetContainers() {
				s.track(report)
			}
		case *agentpb.SessionRequest_ContainerReport:
			s.track(body.ContainerReport)
			r.log.Info("container report",
				xlog.String("agent", body.ContainerReport.GetAgentId()),
				xlog.String("run", body.ContainerReport.GetRunId()),
				xlog.String("state", body.ContainerReport.GetState().String()),
				xlog.String("message", body.ContainerReport.GetMessage()))
		case *agentpb.SessionRequest_CommandResult:
			s.deliver(body.CommandResult)
		case *agentpb.SessionRequest_PtyOutput:
			r.routePtyOutput(body.PtyOutput)
		case *agentpb.SessionRequest_PtyClosed:
			r.routePtyClosed(body.PtyClosed)
		}
	}
}

// EnsureContainer asks the machine's agent to bring the container up and
// waits for the command result.
func (r *Registry) EnsureContainer(ctx context.Context, namespace string, spec *agentpb.ContainerSpec) error {
	return r.command(ctx, namespace, id.AgentId(spec.GetAgentId()), func(commandId string) *agentpb.SessionResponse {
		return &agentpb.SessionResponse{Body: &agentpb.SessionResponse_EnsureContainer{
			EnsureContainer: &agentpb.EnsureContainer{CommandId: commandId, Spec: spec},
		}}
	})
}

// StopContainer asks the machine's agent to stop the (machine × run)
// container and waits for the result.
func (r *Registry) StopContainer(ctx context.Context, namespace string, agentId id.AgentId, runId id.RunId) error {
	return r.command(ctx, namespace, agentId, func(commandId string) *agentpb.SessionResponse {
		return &agentpb.SessionResponse{Body: &agentpb.SessionResponse_StopContainer{
			StopContainer: &agentpb.StopContainer{
				CommandId: commandId,
				AgentId:   string(agentId),
				RunId:     string(runId),
			},
		}}
	})
}

// Decommission asks the machine's agent to schedule the uninstall script
// and waits for its answer; the agent goes away shortly after.
func (r *Registry) Decommission(ctx context.Context, namespace string, agentId id.AgentId, script string) error {
	return r.command(ctx, namespace, agentId, func(commandId string) *agentpb.SessionResponse {
		return &agentpb.SessionResponse{Body: &agentpb.SessionResponse_Decommission{
			Decommission: &agentpb.Decommission{CommandId: commandId, Script: script},
		}}
	})
}

// Status reports the agent's presence for the machine flow — with the
// full inventory behind the digest, so the reconcile lands the facts
// on the record and every reader gets them from the state.
func (r *Registry) Status(namespace string, agentId id.AgentId) agentflow.AgentStatus {
	r.mu.Lock()
	s, ok := r.agents[agentKey{namespace: namespace, agentId: agentId}]
	r.mu.Unlock()
	if !ok {
		return agentflow.AgentStatus{}
	}
	return agentflow.AgentStatus{
		Connected:   true,
		Addresses:   s.facts.GetAddresses(),
		FactsDigest: s.factsDigest,
		Facts:       machineFacts(s.facts),
	}
}

// machineFacts translates the wire facts into the record's shape.
func machineFacts(f *agentpb.Facts) *agentflow.MachineFacts {
	if f == nil {
		return nil
	}
	out := &agentflow.MachineFacts{
		Hostname:         f.GetHostname(),
		OS:               f.GetOs(),
		Arch:             f.GetArch(),
		Cpus:             int(f.GetCpus()),
		MemoryBytes:      f.GetMemoryBytes(),
		OSReleaseId:      f.GetOsReleaseId(),
		OSReleaseLike:    f.GetOsReleaseLike(),
		OSReleaseVersion: f.GetOsReleaseVersion(),
		KernelRelease:    f.GetKernelRelease(),
		SystemVendor:     f.GetSystemVendor(),
		Virtualized:      f.GetVirtualized(),
	}
	if cpu := f.GetCpu(); cpu != nil {
		out.CPU = &agentflow.CPU{
			ModelName: cpu.GetModelName(), VendorId: cpu.GetVendorId(),
			Sockets: cpu.GetSockets(), CoresPerSocket: cpu.GetCoresPerSocket(), ThreadsPerCore: cpu.GetThreadsPerCore(),
			BaseMhz: cpu.GetBaseMhz(), MaxMhz: cpu.GetMaxMhz(), NumaNodes: cpu.GetNumaNodes(),
		}
	}
	for _, iface := range f.GetInterfaces() {
		out.Interfaces = append(out.Interfaces, agentflow.InterfaceAddrs{
			Name: iface.GetName(), Addresses: iface.GetAddresses(),
		})
	}
	for _, d := range f.GetDisks() {
		out.Disks = append(out.Disks, agentflow.Disk{
			Name: d.GetName(), SizeBytes: d.GetSizeBytes(), Rotational: d.GetRotational(),
			Transport: d.GetTransport(), Model: d.GetModel(), Serial: d.GetSerial(), ById: d.GetById(),
		})
	}
	return out
}

func (r *Registry) command(ctx context.Context, namespace string, agentId id.AgentId, build func(commandId string) *agentpb.SessionResponse) error {
	r.mu.Lock()
	s, ok := r.agents[agentKey{namespace: namespace, agentId: agentId}]
	r.mu.Unlock()
	if !ok {
		return fmt.Errorf("agent of machine %q is not connected", agentId)
	}
	commandId := uuid.NewString()
	ch := make(chan string, 1)
	s.pendingMu.Lock()
	s.pending[commandId] = ch
	s.pendingMu.Unlock()
	defer func() {
		s.pendingMu.Lock()
		delete(s.pending, commandId)
		s.pendingMu.Unlock()
	}()
	msg := build(commandId)
	// DIAG: pinpoint where a command to an agent stalls — is it dispatched
	// to the right session, does the stream Send return, does the reply come.
	r.log.Info("command dispatch", xlog.Any("agent", agentId), xlog.String("peer", peerAddr(s)),
		xlog.String("kind", commandKind(msg)), xlog.String("commandId", commandId))
	if err := s.send(msg); err != nil {
		r.log.Error("command send failed", xlog.Any("agent", agentId), xlog.Err(err))
		return err
	}
	r.log.Info("command sent, awaiting reply", xlog.Any("agent", agentId), xlog.String("commandId", commandId))
	select {
	case errText := <-ch:
		r.log.Info("command reply", xlog.Any("agent", agentId), xlog.String("commandId", commandId), xlog.String("err", errText))
		if errText != "" {
			return fmt.Errorf("agent: %s", errText)
		}
		return nil
	case <-s.done:
		return fmt.Errorf("agent of machine %q disconnected before command reply", agentId)
	case <-ctx.Done():
		r.log.Info("command context done before reply", xlog.Any("agent", agentId), xlog.String("commandId", commandId))
		return ctx.Err()
	}
}

// peerAddr is the remote address of the session's stream — to tell a live
// session from a stale one in the command diagnostics.
func peerAddr(s *session) string {
	if p, ok := peer.FromContext(s.stream.Context()); ok && p.Addr != nil {
		return p.Addr.String()
	}
	return "?"
}

// commandKind names the command body for the dispatch log.
func commandKind(msg *agentpb.SessionResponse) string {
	switch msg.GetBody().(type) {
	case *agentpb.SessionResponse_EnsureContainer:
		return "ensure-container"
	case *agentpb.SessionResponse_StopContainer:
		return "stop-container"
	case *agentpb.SessionResponse_RotateToken:
		return "rotate-token"
	default:
		return "unknown"
	}
}

func (s *session) send(msg *agentpb.SessionResponse) error {
	s.sendMu.Lock()
	defer s.sendMu.Unlock()
	return s.stream.Send(msg)
}

// RunContainers lists the (agent × run) containers the namespace's
// agents currently report.
func (r *Registry) RunContainers(namespace string) map[id.AgentId][]id.RunId {
	r.mu.Lock()
	sessions := make([]*session, 0, len(r.agents))
	for key, s := range r.agents {
		if key.namespace == namespace {
			sessions = append(sessions, s)
		}
	}
	r.mu.Unlock()
	out := map[id.AgentId][]id.RunId{}
	for _, s := range sessions {
		s.containersMu.Lock()
		for runId := range s.containers {
			out[s.agentId] = append(out[s.agentId], runId)
		}
		s.containersMu.Unlock()
	}
	return out
}

// StopRunContainers stops the run's container on every machine that has
// one — the teardown half of the run cleanup. THE EXECUTOR LIVES WHILE
// ITS RECORDS DO: keep decides per (agent × run) whether the container
// may go — a stand-held docker resource keeps its executor alive.
func (r *Registry) StopRunContainers(ctx context.Context, namespace string, runId id.RunId, keep func(agentId id.AgentId) bool) error {
	r.mu.Lock()
	sessions := make([]*session, 0, len(r.agents))
	for key, s := range r.agents {
		if key.namespace == namespace {
			sessions = append(sessions, s)
		}
	}
	r.mu.Unlock()
	// Every machine at once: one silent agent must not make the rest
	// wait behind it.
	var (
		mu   sync.Mutex
		errs []error
		wg   sync.WaitGroup
	)
	for _, s := range sessions {
		s.containersMu.Lock()
		_, has := s.containers[runId]
		s.containersMu.Unlock()
		if !has {
			continue
		}
		if keep != nil && keep(s.agentId) {
			continue
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := r.StopContainer(ctx, namespace, s.agentId, runId); err != nil {
				mu.Lock()
				errs = append(errs, err)
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	return errors.Join(errs...)
}

// track records the latest reported state of one container; stopped
// containers leave the set.
func (s *session) track(report *agentpb.ContainerReport) {
	runId := id.RunId(report.GetRunId())
	agentId := id.AgentId(report.GetAgentId())
	s.containersMu.Lock()
	defer s.containersMu.Unlock()
	if report.GetState() == agentpb.ContainerState_CONTAINER_STATE_STOPPED {
		if byMachine, ok := s.containers[runId]; ok {
			delete(byMachine, agentId)
			if len(byMachine) == 0 {
				delete(s.containers, runId)
			}
		}
		return
	}
	if s.containers[runId] == nil {
		s.containers[runId] = map[id.AgentId]agentpb.ContainerState{}
	}
	s.containers[runId][agentId] = report.GetState()
}

func (s *session) deliver(res *agentpb.CommandResult) {
	s.pendingMu.Lock()
	ch, ok := s.pending[res.GetCommandId()]
	s.pendingMu.Unlock()
	if ok {
		ch <- res.GetError()
	}
}

// digest fingerprints the facts; the machine record carries only this.
func digest(f *agentpb.Facts) string {
	raw, err := proto.MarshalOptions{Deterministic: true}.Marshal(f)
	if err != nil {
		return ""
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

// rotateBefore is how much remaining life triggers a renewal.
const rotateBefore = 15 * 24 * time.Hour

// mintTTL is the fresh credential's life.
const mintTTL = 30 * 24 * time.Hour

// rotateLoop renews the session's minted token when it nears expiry.
func (r *Registry) rotateLoop(ctx context.Context, s *session) {
	if r.minter == nil {
		return
	}
	token := bearerFrom(ctx)
	if token == "" {
		return
	}
	exp := r.minter.ExpiryOf(token)
	if exp.IsZero() {
		return // static credential: no cliff to renew ahead of
	}
	tick := time.NewTicker(time.Hour)
	defer tick.Stop()
	for {
		if time.Until(exp) < rotateBefore {
			fresh, err := r.minter.Mint(authz.Subject{Kind: authz.SubjectServiceAccount, Name: "agent/" + string(s.agentId)},
				s.namespace, "agent", mintTTL)
			if err == nil {
				if err := s.send(&agentpb.SessionResponse{Body: &agentpb.SessionResponse_RotateToken{
					RotateToken: &agentpb.RotateToken{Token: fresh},
				}}); err == nil {
					r.log.Info("agent token rotated", xlog.Any("agent", s.agentId))
					return // the agent persisted a fresh one; this session is done rotating
				}
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}

// bearerFrom digs the session's own credential out of the metadata —
// the thing whose expiry decides whether to rotate.
func bearerFrom(ctx context.Context) string {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return ""
	}
	for _, v := range md.Get("authorization") {
		if t, ok := strings.CutPrefix(v, "Bearer "); ok {
			return t
		}
	}
	return ""
}
