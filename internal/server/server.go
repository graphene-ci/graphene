// Package server is the composition root of the graphene control plane:
// ONE door (cmux splits the single listener by content: gRPC for agent
// sessions, grpc.health.v1, the Temporal proxy, and the worker and
// management planes; plain HTTP for the ConnectRPC browser surface,
// probes, and the registry proxy), the server worker with the system
// entity flows, the stand sweeper, the managed-run reaper, and the
// infra health runners. Every goroutine starts here, under one
// xshutdown manager that drains and cleans up in order.
package server

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	dockerclient "github.com/docker/docker/client"
	"io"
	"net"
	"net/http"
	"os"
	"strings"
	"sync/atomic"
	"time"

	"github.com/gopherex/xlog"
	grpcprobe "github.com/gopherex/xprobe/pkg/transport/grpc"
	"github.com/gopherex/xshutdown"
	"github.com/soheilhy/cmux"
	"go.temporal.io/sdk/client"
	"google.golang.org/grpc"
	hv1 "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/keepalive"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"

	collogspb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	colmetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	coltracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"

	agentpb "github.com/graphene-ci/agent/pkg/proto/agent/v1"
	"github.com/graphene-ci/graphene/internal/agents"
	"github.com/graphene-ci/graphene/internal/auth"
	"github.com/graphene-ci/graphene/internal/authz"
	"github.com/graphene-ci/graphene/internal/config"
	"github.com/graphene-ci/graphene/internal/httpapi"
	"github.com/graphene-ci/graphene/internal/infrastructure/blob"
	"github.com/graphene-ci/graphene/internal/infrastructure/s3"
	"github.com/graphene-ci/graphene/internal/live"
	"github.com/graphene-ci/graphene/internal/logging"
	"github.com/graphene-ci/graphene/internal/managed"
	"github.com/graphene-ci/graphene/internal/materialize"
	"github.com/graphene-ci/graphene/internal/nsbundle"
	"github.com/graphene-ci/graphene/internal/nsflow"
	"github.com/graphene-ci/graphene/internal/probes"
	"github.com/graphene-ci/graphene/internal/runtimes"
	"github.com/graphene-ci/graphene/internal/secrets"
	"github.com/graphene-ci/graphene/internal/services"
	"github.com/graphene-ci/graphene/internal/temporalclient"
	"github.com/graphene-ci/graphene/internal/temporalproxy"
	"github.com/graphene-ci/graphene/internal/worker"
	"github.com/graphene-ci/graphene/pkg/telemetry"
	"github.com/graphene-ci/pipeline/pkg/id"
	"github.com/graphene-ci/pipeline/pkg/obs"
	workerplanev1 "github.com/graphene-ci/pipeline/pkg/proto/workerplane/v1"
)

// finalExport bounds the telemetry shipped on the way out.
const finalExport = 2 * time.Second

// drainGrace bounds the drain of a stop: how long what is in flight on
// the server's workers may take to finish and report, with the door still
// up for what is connected — the worker's own stop grace, and a second
// for what is left to clean up after it. Everything not connected — the
// console, a reconnecting agent — waits out the drain, so it is seconds;
// what does not finish in them is cut and retried after the restart, as
// everything was when the door closed at once.
const drainGrace = worker.StopGrace + time.Second

// Run assembles the server from config and serves until ctx ends.
func Run(ctx context.Context, cfg config.Config, log *xlog.Logger) error {
	stop := xshutdown.New(ctx,
		xshutdown.WithTimeout(drainGrace),
		xshutdown.WithErrorHandler(func(err error) { log.Error("shutdown", xlog.Err(err)) }),
	)
	// serve tracks the door's own goroutines. They end when the door is
	// closed, and a stop closes the door last — after everything else is
	// drained — so they are waited for apart from the rest.
	serve := xshutdown.New(ctx,
		xshutdown.WithTimeout(10*time.Second),
		xshutdown.WithErrorHandler(func(err error) { log.Error("door shutdown", xlog.Err(err)) }),
	)

	// The server's own telemetry comes FIRST: whatever takes the tracer
	// provider, every Temporal client of this server included (also the
	// ones the namespaces dial later), binds to the provider present at
	// its creation.
	var shutdownObs func(context.Context) error
	if shutdown, oerr := wireOwnTelemetry(ctx, cfg); oerr != nil {
		log.Warn("server telemetry not wired", xlog.Err(oerr))
	} else if shutdown != nil {
		// Kept for the stop, and shut there by hand: it ships through the
		// server's own door, so it must run while that door is open.
		shutdownObs = shutdown
		log.Info("server telemetry wired", xlog.String("door", loopbackDoor(cfg.Listen)))
	}

	temporalClient, err := temporalclient.Dial(cfg.TemporalHostPort, cfg.TemporalNamespace, logging.Temporal(log))
	if err != nil {
		return err
	}
	stop.RegisterFnErr(func(context.Context) error { temporalClient.Close(); return nil })

	minter := auth.NewMinter(cfg.SigningKey)
	authn := auth.New(cfg.Tokens).WithMinter(minter)
	registry := agents.New(cfg.AgentHeartbeat, log.With(xlog.String("component", "agents")))
	// A minted agent credential renews over the live session.
	registry.SetMinter(minter)
	// The digest of the agent binary this installation serves — rides
	// HelloAck so connected agents self-update to it. Best effort: no
	// binary (a dev server) leaves the digest empty and the check off.
	if digest, derr := fileSHA256(agentBinaryFile); derr == nil {
		registry.SetAgentBinaryDigest(digest)
		log.Info("agent binary digest", xlog.String("sha256", digest[:min(12, len(digest))]))
	} else {
		log.Warn("agent binary digest unavailable: self-update disabled", xlog.Err(derr))
	}
	var secretStore *secrets.Namespaced
	if cfg.SecretsKey != "" {
		secretStore, err = secrets.NewPersistent(cfg.SecretsStore, cfg.SecretsKey, cfg.Secrets)
		if err != nil {
			return fmt.Errorf("secret store: %w", err)
		}
	} else {
		log.Warn("secrets are IN MEMORY — set secrets.key for persistence")
		secretStore = secrets.NewNamespaced(cfg.Secrets)
	}
	blobStore, err := buildBlobStore(ctx, cfg)
	if err != nil {
		return fmt.Errorf("blob store: %w", err)
	}

	codecOpt, unknownOpt, closeProxy, err := temporalproxy.New(cfg.TemporalHostPort)
	if err != nil {
		return fmt.Errorf("temporal proxy: %w", err)
	}
	stop.RegisterFnErr(func(context.Context) error { return closeProxy() })

	// The telemetry half of the door — built before the bundles: the
	// managed runner tails run containers into it.
	// The live hub: the collector fans every accepted signal out to
	// follow streams, so a tail is a push and never a poll.
	hub := live.NewHub()
	otlp := &services.OTLP{
		Traces:  cfg.OtelTraces,
		Logs:    cfg.OtelLogs,
		Metrics: cfg.OtelMetrics,
		Hub:     hub,
		Log:     log.With(xlog.String("component", "otlp")),
	}
	otlp.Start(stop.Context())
	stop.RegisterFnErr(func(context.Context) error { otlp.Close(); return nil })
	// The hub's own dimension 4, on the server's obs pipeline. The
	// gauge readings are signals like any other; nobody subscribes to
	// the server's own metrics by default, so the loop does not feed
	// itself.
	go func() {
		tick := time.NewTicker(30 * time.Second)
		defer tick.Stop()
		for {
			select {
			case <-stop.Context().Done():
				return
			case <-tick.C:
				subs, drops := hub.Stats()
				obs.Gauge(stop.Context(), "graphene.hub.subscriptions", float64(subs))
				obs.Gauge(stop.Context(), "graphene.hub.dropped.total", float64(drops))
				obs.Gauge(stop.Context(), "graphene.otlp.dropped.total", float64(otlp.Dropped()))
			}
		}
	}()

	// The source-first contour: server-side builds on the same docker
	// host the managed contour drives. Best effort — no docker, no
	// materialization, everything else keeps working.
	var materializer *materialize.Materializer
	if dc, derr := dockerclient.NewClientWithOpts(dockerclient.FromEnv, dockerclient.WithAPIVersionNegotiation()); derr == nil {
		materializer = &materialize.Materializer{
			Docker:   dc,
			Runtimes: runtimes.New(cfg.Runtimes),
			Registry: cfg.External,
			// A build presents a token scoped to the namespace it builds
			// in, minted for the build and short-lived — not one static
			// token bound to `default`. Without a signing key, fall back
			// to that namespace's configured token.
			MintToken: func(namespace string) string {
				if minter != nil {
					if t, err := minter.Mint(authz.Subject{Kind: authz.SubjectServiceAccount, Name: "build/" + namespace},
						namespace, "run", buildTokenLife); err == nil {
						return t
					}
				}
				return runTokenFor(cfg, namespace)
			},
			Insecure: !cfg.ExternalTLS,
			Blobs:    blobStore,
			Log:      log.With(xlog.String("component", "materialize")),
		}
	} else {
		log.Warn("materialization disabled: no docker", xlog.Err(derr))
	}

	// The managed-run backend factory: docker on the server host by
	// default, Kubernetes Deployments when configured. Built once (the
	// clientset is shared across namespaces), handed per-namespace to
	// each bundle.
	var makeRunner func(namespace string, temporal client.Client) managed.Runner
	if cfg.ManagedBackend == "k8s" {
		k8sConf, kerr := rest.InClusterConfig()
		if kerr != nil {
			log.Warn("managed k8s backend disabled: no in-cluster config", xlog.Err(kerr))
		} else if clientset, cerr := kubernetes.NewForConfig(k8sConf); cerr != nil {
			log.Warn("managed k8s backend disabled: no clientset", xlog.Err(cerr))
		} else {
			// In-cluster run workers dial the internal door address when one
			// is set (traffic never leaves the cluster); otherwise the public
			// one. External bootstrap agents always use the public address.
			runDoor, runInsecure := cfg.ManagedDoor()
			k8sCfg := managed.K8sConfig{
				PodNamespace: cfg.ManagedPodNamespace,
				ExternalGRPC: runDoor,
				PullSecret:   cfg.ManagedPullSecret,
				PullRegistry: cfg.ManagedPullRegistry,
				PodTemplate:  cfg.ManagedPodTemplate,
				Insecure:     runInsecure,
			}
			makeRunner = func(namespace string, temporal client.Client) managed.Runner {
				return managed.NewK8s(namespace, temporal, clientset, runTokenFor(cfg, namespace), k8sCfg,
					log.With(xlog.String("component", "managed"), xlog.String("backend", "k8s")))
			}
			log.Info("managed runs served by the Kubernetes backend", xlog.String("podNamespace", cfg.ManagedPodNamespace))
		}
	}

	// One runtime bundle per namespace: client, server worker, managed
	// reaper, stand sweeper — started lazily, bounded by the manager ctx.
	bundles := nsbundle.New(stop.Context(), nsbundle.Deps{
		Track:            stop.Go,
		TemporalHostPort: cfg.TemporalHostPort,
		TemporalLogger:   logging.Temporal(log),
		Registry:         registry,
		Secrets:          secretStore,
		Materializer:     materializer,
		Blobs:            blobStore,
		External:         cfg.External,
		ExternalTLS:      cfg.ExternalTLS,
		RunTokenFor:      func(ns string) string { return runTokenFor(cfg, ns) },
		MintRunToken: func(ns, runId string) string {
			// A run's token lives as long as a run may — long enough for
			// the slowest pipeline, short enough to be worthless after.
			token, err := minter.Mint(authz.Subject{Kind: authz.SubjectServiceAccount, Name: "run/" + runId},
				ns, "run", runTokenLife)
			if err != nil {
				log.Warn("cannot mint a run token; falling back to the configured one", xlog.Err(err))
				return ""
			}
			return token
		},
		UserDataFor: userDataBuilder(cfg, minter),
		SweepEvery:  time.Duration(cfg.SweepSeconds) * time.Second,
		ReapEvery:   time.Duration(cfg.ReapSeconds) * time.Second,
		BurialGrace: time.Duration(cfg.BurialSeconds) * time.Second,
		LogSink:     otlp.ForwardLogs,
		MakeRunner:  makeRunner,
		// Trigger firings start runs through the same door logic.
		MakeRunStarter: func(b *nsbundle.Bundle) worker.RunStarter {
			return func(ctx context.Context, runId, pipelineId string, params []byte, image string, labels map[string]string, trigger, owner string) error {
				return services.StartRunOnBundle(ctx, b, log, runId, pipelineId, params, image, labels, trigger, owner)
			}
		},
		Log: log,
	})
	// The agent-record guard: a session is served only for a machine a
	// pipeline has declared in the caller's namespace — a valid token
	// alone cannot claim an unowned agent id.
	registry.SetRecordCheck(func(namespace string, agentId id.AgentId) bool {
		b, err := bundles.Get(namespace)
		if err != nil {
			return false
		}
		return b.Worker.AgentExists(stop.Context(), agentId)
	})
	// The agent marks the telemetry it ships itself with its record's
	// labels. A failed read costs the labels of one session, not the
	// session.
	registry.SetRecordLabels(func(namespace string, agentId id.AgentId) map[string]string {
		b, err := bundles.Get(namespace)
		if err != nil {
			return nil
		}
		labels, err := b.Worker.AgentLabels(stop.Context(), agentId)
		if err != nil {
			log.Warn("agent session without its record's labels", xlog.String("namespace", namespace), xlog.Any("agent", agentId), xlog.Err(err))
		}
		return labels
	})
	// A run's token outlives its deadline while the run holds anything:
	// it is open, or records it made are alive and its workers serve
	// them. The run is looked up in the namespace the token acts in:
	// asked in the server's own namespace, a tenant's day-long run was
	// never found, and its workers lost the door at the deadline, their
	// records buried with the cloud resources they held.
	minter.WithRunAlive(func(namespace, runId string) bool {
		b, err := bundles.Get(namespace)
		if err != nil {
			return false
		}
		ctx, cancel := context.WithTimeout(stop.Context(), runAliveTimeout)
		defer cancel()
		return b.Worker.RunHolds(ctx, id.RunId(runId))
	})
	// ONE namespace exists by construction: the SYSTEM one, where the
	// installation itself lives. "default" is a convention, not a
	// pillar: the first boot declares it as an ordinary record, and
	// from then on it is deletable like any project namespace.
	if err := bundles.CreateNamespace(ctx, temporalClient, nsflow.SystemNamespace, 0); err != nil {
		return fmt.Errorf("%s namespace: %w", nsflow.SystemNamespace, err)
	}
	systemBundle, err := bundles.Get(nsflow.SystemNamespace)
	if err != nil {
		return err
	}
	// Registering a namespace and stopping one are the system
	// namespace's own side effects — its records decide them.
	systemBundle.Worker.SetNamespaceOps(
		func(ctx context.Context, name string, retentionDays int32) error {
			return bundles.CreateNamespace(ctx, temporalClient, name, retentionDays)
		},
		func(_ context.Context, name string) error { return bundles.Retire(name) },
	)
	bundles.SetDeclaredCheck(systemBundle.Worker.NamespaceDeclared)
	// Every namespace the durable core already holds is ADOPTED: the
	// installation predates this record, so the record catches up.
	registered, err := bundles.ListNamespaces(ctx, temporalClient)
	if err != nil {
		return fmt.Errorf("list namespaces: %w", err)
	}
	for _, name := range registered {
		// One that already has a record — living or retired — is left
		// alone: adoption is for what the records have never seen.
		if systemBundle.Worker.NamespaceKnown(ctx, name) {
			continue
		}
		if err := systemBundle.Worker.DeclareNamespace(ctx, name, nsflow.Spec{}); err != nil {
			return fmt.Errorf("namespace %s: %w", name, err)
		}
	}
	// The FIRST boot brings "default" to life the ordinary way — a
	// namespace record whose Init registers it. A later boot after the
	// operator deleted it leaves it deleted: known is known.
	if !systemBundle.Worker.NamespaceKnown(ctx, "default") {
		if err := systemBundle.Worker.DeclareNamespace(ctx, "default", nsflow.Spec{Description: "the first project's home"}); err != nil {
			return fmt.Errorf("default namespace: %w", err)
		}
		// The record's Init registers the namespace asynchronously; the
		// FIRST boot waits for it, because the first thing a fresh
		// installation does is use default.
		deadline := time.Now().Add(30 * time.Second)
		for {
			if ok, _ := systemBundle.Worker.NamespaceDeclared(ctx, "default"); ok {
				if _, err := bundles.Get("default"); err == nil {
					break
				}
			}
			if time.Now().After(deadline) {
				log.Warn("default namespace is still converging; continuing")
				break
			}
			time.Sleep(500 * time.Millisecond)
		}
	}

	// Variables are RECORDS: the configured ones are declared into the
	// default namespace, the same way a person would declare them. A
	// deleted default namespace makes the seed moot, not fatal.
	if len(cfg.Vars) > 0 {
		if defaultBundle, derr := bundles.Get("default"); derr == nil {
			for name, value := range cfg.Vars {
				if err := defaultBundle.Worker.DeclareVar(ctx, name, value); err != nil {
					return fmt.Errorf("var %s: %w", name, err)
				}
			}
		} else {
			log.Warn("config vars not seeded: the default namespace is not declared", xlog.Err(derr))
		}
	}

	// Health: cached states fed by runners over the infra dependencies;
	// grpc.health.v1 inside (no token — balancers probe it), HTTP
	// liveness/readiness outside.
	health := probes.New(probes.Deps{
		Temporal:         temporalClient,
		Docker:           systemBundle.Runner,
		RegistryUpstream: cfg.RegistryUpstream,
		Log:              log.With(xlog.String("component", "probes")),
	})

	management := &services.Management{
		Bundles:  bundles,
		Base:     temporalClient,
		Secrets:  secretStore,
		Version:  cfg.Version,
		Blobs:    blobStore,
		Runtimes: runtimes.New(cfg.Runtimes),
		// The machine-shell door reaches machines through the registry.
		Agents: registry,
		// Authorization reads the namespace's roles and bindings — the
		// default namespace's worker is the store.
		Authz:  authz.NewResolver(systemBundle.Worker),
		Minter: minter,
		Log:    log.With(xlog.String("component", "management")),
	}

	if cfg.OIDCIssuer != "" {
		management.OIDC = &auth.OIDC{
			Issuer:        cfg.OIDCIssuer,
			Audience:      cfg.OIDCAudience,
			UsernameClaim: cfg.OIDCUsernameClaim,
			GroupsClaim:   cfg.OIDCGroupsClaim,
		}
		log.Info("identity provider wired", xlog.String("issuer", cfg.OIDCIssuer))
	} else {
		log.Info("no identity provider: this installation authenticates service accounts only")
	}

	observe := &services.Observe{
		Bundles:    bundles,
		Management: management,
		Hub:        hub,
		Log:        log.With(xlog.String("component", "observe")),
	}
	telemetryHTTP := &http.Client{Timeout: 30 * time.Second}
	if cfg.QueryLogs != "" {
		observe.LogsBackend = &telemetry.LogsQL{Base: cfg.QueryLogs, Client: telemetryHTTP}
	}
	if cfg.QueryMetrics != "" {
		observe.MetricsBackend = &telemetry.PromQL{Base: cfg.QueryMetrics, Client: telemetryHTTP, ExtraFilters: cfg.QueryMetricsExtraFilters}
	}
	if cfg.QueryTraces != "" {
		observe.TracesBackend = &telemetry.Jaeger{Base: cfg.QueryTraces, Client: telemetryHTTP}
	}
	workerPlane := &services.WorkerPlane{
		Bundles: bundles,
		Secrets: secretStore,
		Blobs:   blobStore,
		Log:     log.With(xlog.String("component", "workerplane")),
	}

	// The native door admits service accounts and people on the methods
	// open to bindings, decided by the same bindings as the API.
	authn.WithBindings(management)
	grpcServer := grpc.NewServer(
		codecOpt,
		unknownOpt,
		grpc.ChainStreamInterceptor(authn.StreamInterceptor()),
		grpc.ChainUnaryInterceptor(authn.UnaryInterceptor()),
		// Agents keepalive-ping every 15s (with no active call between
		// commands) so a half-open connection surfaces fast. The default
		// enforcement policy (MinTime 5m, streams required) rejects those
		// pings with a GOAWAY "too_many_pings", tearing the session down
		// every few minutes — so permit the agent's cadence, and ping back
		// to detect a dead agent from this side too.
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{
			MinTime:             10 * time.Second,
			PermitWithoutStream: true,
		}),
		grpc.KeepaliveParams(keepalive.ServerParameters{
			Time:    30 * time.Second,
			Timeout: 10 * time.Second,
		}),
	)
	agentpb.RegisterAgentAPIServer(grpcServer, registry)
	hv1.RegisterHealthServer(grpcServer, grpcprobe.New(health.Registry))
	workerplanev1.RegisterSecretsAPIServer(grpcServer, workerPlane)
	workerplanev1.RegisterCapabilitiesAPIServer(grpcServer, workerPlane)
	workerplanev1.RegisterBlobsAPIServer(grpcServer, workerPlane)
	workerplanev1.RegisterEventsAPIServer(grpcServer, workerPlane)
	workerplanev1.RegisterManifestAPIServer(grpcServer, workerPlane)
	workerplanev1.RegisterRunsAPIServer(grpcServer, workerPlane)
	// The standard OTLP surface behind the same door: exporters in
	// workers and agents point at the address they already know.
	coltracepb.RegisterTraceServiceServer(grpcServer, otlp)
	collogspb.RegisterLogsServiceServer(grpcServer, otlp.OTLPLogs())
	colmetricspb.RegisterMetricsServiceServer(grpcServer, otlp.OTLPMetrics())

	// The plain-HTTP half of the door: the ConnectRPC management
	// surface (its own path prefixes), with probes and the registry
	// proxy behind everything else. Unencrypted HTTP/2 stays on so a
	// TLS proxy in front can speak h2c for every protocol at once.
	rootMux := http.NewServeMux()
	services.MountConnect(rootMux, management, observe, authn)
	rootMux.Handle("/", httpapi.New(httpapi.Deps{
		Auth:             authn,
		RegistryUpstream: cfg.RegistryUpstream,
		Health:           health.HTTPMux(),
		Bundles:          bundles,
		Secrets:          secretStore,
		Gate:             management,
		Log:              log.With(xlog.String("component", "http")),
	}))
	httpProtocols := new(http.Protocols)
	httpProtocols.SetHTTP1(true)
	httpProtocols.SetUnencryptedHTTP2(true)
	httpServer := &http.Server{
		Handler:           rootMux,
		Protocols:         httpProtocols,
		ReadHeaderTimeout: 10 * time.Second,
	}

	// ONE listener; cmux splits it by content. gRPC is matched by its
	// content-type header (the SendSettings variant, so clients that
	// wait for the server preface don't hang); everything else is HTTP.
	rootListener, err := net.Listen("tcp", cfg.Listen)
	if err != nil {
		return err
	}
	mux := cmux.New(rootListener)
	grpcListener := mux.MatchWithWriters(
		cmux.HTTP2MatchHeaderFieldSendSettings("content-type", "application/grpc"))
	httpListener := mux.Match(cmux.Any())
	log.Info("serving", xlog.String("door", rootListener.Addr().String()))

	// closing suppresses the accept errors every listener close causes.
	var closing atomic.Bool
	fatal := make(chan error, 3)
	report := func(err error) {
		if err != nil && !closing.Load() {
			fatal <- err
		}
	}
	d := &door{root: rootListener, grpc: grpcListener, http: httpListener, mux: mux, grpcServer: grpcServer, httpServer: httpServer}
	d.serve(serve, report)
	stop.Go(health.Run)

	var cause error
	select {
	case <-ctx.Done():
		cause = ctx.Err()
	case err := <-fatal:
		cause = err
	}
	// The stop is in four steps, each after the one before.
	//
	// 1. Stop accepting. The listeners close: nothing new connects, and
	//    the readiness probe fails from here on, so the Service stops
	//    routing to this pod. What is connected stays connected.
	began := time.Now()
	closing.Store(true)
	d.stopAccepting()
	// 2. Drain. The workers take no new task; what is in flight finishes
	//    and reports — over the Temporal client, and over the door,
	//    which still serves what is connected: an agent's session, an
	//    executor's heartbeat. The drain is bounded by drainGrace. With
	//    the door closed first, as it was, nothing in flight could finish
	//    at all, and nothing waited for it either.
	drainErr := stop.Stop()
	log.Info("drained", xlog.Duration("in", time.Since(began)))
	// 3. Telemetry: what has not been shipped yet goes out, the lines of
	//    the drain among them, while the door still holds the exporter's
	//    own connection. The export is bounded — a stop waits for no
	//    collector.
	if shutdownObs != nil {
		flushCtx, cancel := context.WithTimeout(context.Background(), finalExport)
		if err := shutdownObs(flushCtx); err != nil {
			log.Warn("telemetry not shipped on the way out", xlog.Err(err))
		}
		cancel()
	}
	// 4. The door closes hard: every stream and long poll still open is
	//    cut, none waits for its client. A session cannot be handed to
	//    the process that follows, and a graceful HTTP shutdown would
	//    sit out its whole budget on the executors' long polls, which
	//    never turn idle. The server is one pod by design, so from here
	//    nothing reaches anything until the next pod serves.
	closingBegan := time.Now()
	d.close()
	if err := serve.Stop(); err != nil {
		return errors.Join(cause, drainErr, err)
	}
	log.Info("stopped", xlog.Duration("door_closed_in", time.Since(closingBegan)))
	return errors.Join(cause, drainErr)
}

// door is the listening half of the server: one listener, split by
// content into the gRPC side and the plain-HTTP one. It stops in two
// moves, and a stop is the two in that order: stopAccepting for a drain,
// close when the drain is over.
type door struct {
	root, grpc, http net.Listener
	mux              cmux.CMux
	grpcServer       *grpc.Server
	httpServer       *http.Server
}

// serve runs the door's three accept loops in the given group.
func (d *door) serve(group *xshutdown.Manager, report func(error)) {
	group.Go(func(context.Context) {
		if err := d.grpcServer.Serve(d.grpc); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			report(fmt.Errorf("grpc door: %w", err))
		}
	})
	group.Go(func(context.Context) {
		if err := d.httpServer.Serve(d.http); err != nil && !errors.Is(err, http.ErrServerClosed) {
			report(fmt.Errorf("http door: %w", err))
		}
	})
	group.Go(func(context.Context) {
		if err := d.mux.Serve(); err != nil {
			report(fmt.Errorf("door: %w", err))
		}
	})
}

// stopAccepting closes the listeners: nothing new connects, and what is
// connected goes on being served.
func (d *door) stopAccepting() {
	_ = d.root.Close()
	_ = d.grpc.Close()
	_ = d.http.Close()
}

// close cuts everything still connected.
func (d *door) close() {
	_ = d.httpServer.Close()
	d.grpcServer.Stop()
}

// buildBlobStore picks the configured byte store.
// loopbackDoor renders the server's own door as a dial target: it
// listens on ":7233" and reaches itself on "127.0.0.1:7233".
func loopbackDoor(listen string) string {
	_, port, err := net.SplitHostPort(listen)
	if err != nil || port == "" {
		return listen
	}
	return net.JoinHostPort("127.0.0.1", port)
}

// wireOwnTelemetry makes the server observe its OWN records. It exports
// through its own door — the door IS the collector, so the signals of a
// system record travel the same path, carry the same attributes and land
// in the same backends as a run's. Without this, dimensions 3-5 of every
// system entity are empty by construction while looking like a feature
// that simply has no data yet. The server's own signals live where the
// server lives, the SYSTEM namespace; a record's activities still land in
// their OWN namespace — the obs point attribute from the activity context
// overrides this resource-level default. Without a logs or traces backend
// nothing is wired and the shutdown is nil.
func wireOwnTelemetry(ctx context.Context, cfg config.Config) (func(context.Context) error, error) {
	if cfg.OtelLogs == "" && cfg.OtelTraces == "" {
		return nil, nil
	}
	return obs.Setup(ctx, obs.Config{
		Endpoint:  loopbackDoor(cfg.Listen),
		Token:     firstAdminToken(cfg),
		Insecure:  true,
		Namespace: nsflow.SystemNamespace,
		Role:      "server",
	})
}

// firstAdminToken is the credential the server presents to itself; the
// telemetry path is authenticated like every other.
func firstAdminToken(cfg config.Config) string {
	for _, t := range cfg.Tokens {
		if t.Role == "admin" {
			return t.Token
		}
	}
	return ""
}

func buildBlobStore(ctx context.Context, cfg config.Config) (blob.Store, error) {
	switch cfg.BlobBackend {
	case "s3":
		return s3.New(ctx, s3.Options{
			Endpoint:  cfg.BlobS3.Endpoint,
			Bucket:    cfg.BlobS3.Bucket,
			AccessKey: cfg.BlobS3.AccessKey,
			SecretKey: cfg.BlobS3.SecretKey,
			UseSSL:    cfg.BlobS3.UseSSL,
		})
	default:
		return blob.NewFS(cfg.BlobDir), nil
	}
}

// runTokenFor returns the run token of a namespace.
func runTokenFor(cfg config.Config, namespace string) string {
	for _, t := range cfg.Tokens {
		if t.Role == "run" && (t.Namespace == namespace || t.Namespace == "*") {
			return t.Token
		}
	}
	return ""
}

// userDataBuilder renders the agent install script for a machine: ONE
// script for both paths — a fresh VM's user-data and the ssh install —
// because two scripts would drift. The install token is the agent token
// from the config.
func userDataBuilder(cfg config.Config, minter *auth.Minter) func(string, id.AgentId) (string, error) {
	return func(namespace string, agentId id.AgentId) (string, error) {
		token := ""
		for _, t := range cfg.Tokens {
			if t.Role == "agent" && t.AgentId == string(agentId) && (t.Namespace == namespace || t.Namespace == "*") {
				token = t.Token
				break
			}
		}
		if token == "" && minter != nil {
			// A dynamically named agent has no configured token — and
			// used to retry forever. The server MINTS one instead:
			// scoped to exactly this agent record (the same scope a
			// configured token has), accepted by the same door. The TTL
			// bounds a lost script, not the agent — a connected agent's
			// session outlives it.
			minted, err := minter.Mint(authz.Subject{Kind: authz.SubjectServiceAccount, Name: "agent/" + string(agentId)},
				namespace, "agent", 30*24*time.Hour)
			if err == nil {
				token = minted
			}
		}
		if token == "" {
			return "", fmt.Errorf("no agent token for %q and no signing key to mint one", agentId)
		}
		// The script converges: safe to run twice (ssh install after a
		// user-data boot, a re-run after a failure).
		scheme := "http"
		if cfg.ExternalTLS {
			scheme = "https"
		}
		script := fmt.Sprintf(`#!/bin/sh
set -eu
# ONE machine, ONE agent: this env file is the machine's identity, and
# overwriting it would silently re-badge a live agent. A different id
# already installed here is a loud, non-retryable refusal.
if [ -f /etc/graphene-agent/env ]; then
  existing=$(sed -n 's/^GRAPHENE_AGENT_ID=//p' /etc/graphene-agent/env)
  if [ -n "$existing" ] && [ "$existing" != "%%AGENT_ID%%" ]; then
    echo "GRAPHENE_ALREADY_BOUND agent=$existing" >&2
    exit 78
  fi
fi
# An unprivileged account for the interactive PTY: the agent runs as
# root to drive runc, but the operator's shell should not. Created
# idempotently; the agent reads GRAPHENE_AGENT_PTY_USER to drop to it.
if ! id graphene-run >/dev/null 2>&1; then
  if command -v useradd >/dev/null 2>&1; then
    useradd -m -s /bin/sh graphene-run >/dev/null 2>&1 || true
  elif command -v adduser >/dev/null 2>&1; then
    adduser -D -s /bin/sh graphene-run >/dev/null 2>&1 || true
  fi
fi
pty_user=""
id graphene-run >/dev/null 2>&1 && pty_user=graphene-run
mkdir -p /etc/graphene-agent
cat > /etc/graphene-agent/env <<EOF
GRAPHENE_AGENT_SERVER=%s
GRAPHENE_AGENT_TOKEN=%s
GRAPHENE_AGENT_ID=%s
GRAPHENE_AGENT_REGISTRY=%s
GRAPHENE_AGENT_INSECURE=%t
GRAPHENE_AGENT_PTY_USER=$pty_user
EOF
chmod 600 /etc/graphene-agent/env
if [ ! -x /usr/local/bin/graphene-agent ]; then
  # A rolling server restart or transient network error must not strand
  # a fresh VM. Download into a temporary file, then install atomically.
  url="%s://%s/agent/binary"
  auth="Authorization: Bearer %s"
  if ! command -v curl >/dev/null 2>&1 && ! command -v wget >/dev/null 2>&1; then
    echo "neither curl nor wget on the machine" >&2
    exit 1
  fi
  tmp=$(mktemp /usr/local/bin/.graphene-agent.XXXXXX)
  trap 'rm -f "$tmp"' 0
  # The server can be restarting while the machine boots: a short burst
  # of retries left that machine without an agent for good, and the run
  # waiting for it until its own connect timeout.
  deadline=$(($(date +%%s) + %d))
  attempt=0
  while :; do
    attempt=$((attempt + 1))
    downloaded=false
    if command -v curl >/dev/null 2>&1; then
      curl -fsSL --connect-timeout 10 --max-time 30 -H "$auth" "$url" -o "$tmp" && downloaded=true
    else
      wget -q -T 30 -t 1 --header "$auth" -O "$tmp" "$url" && downloaded=true
    fi
    if [ "$downloaded" = true ] && [ -s "$tmp" ]; then
      chmod 755 "$tmp"
      mv -f "$tmp" /usr/local/bin/graphene-agent
      trap - 0
      break
    fi
    if [ "$(date +%%s)" -ge "$deadline" ]; then
      echo "agent download failed after $attempt attempts: the server stayed unreachable" >&2
      exit 1
    fi
    sleep 5
  done
fi
# runc is required before the agent can advertise an executable machine.
# Package mirrors and cloud-init package locks can be temporarily unavailable.
if ! command -v runc >/dev/null 2>&1; then
  if command -v apt-get >/dev/null 2>&1; then
    install_runc='apt-get -o DPkg::Lock::Timeout=60 -o Acquire::Retries=2 update -qq && apt-get -o DPkg::Lock::Timeout=60 -o Acquire::Retries=2 install -y -qq runc'
  elif command -v dnf >/dev/null 2>&1; then
    install_runc='dnf install -y -q runc'
  elif command -v yum >/dev/null 2>&1; then
    install_runc='yum install -y -q runc'
  elif command -v zypper >/dev/null 2>&1; then
    install_runc='zypper --non-interactive install runc'
  elif command -v pacman >/dev/null 2>&1; then
    install_runc='pacman -Sy --noconfirm runc'
  elif command -v apk >/dev/null 2>&1; then
    install_runc='apk add --no-cache runc'
  else
    echo "runc is missing and no supported package manager was found" >&2
    exit 1
  fi
  attempt=0
  while ! command -v runc >/dev/null 2>&1; do
    attempt=$((attempt + 1))
    if command -v timeout >/dev/null 2>&1; then
      timeout 120 sh -c "$install_runc" || true
    else
      sh -c "$install_runc" || true
    fi
    if command -v runc >/dev/null 2>&1; then
      break
    fi
    if [ "$attempt" -ge 5 ]; then
      echo "runc installation failed after $attempt attempts; agent will not start" >&2
      exit 1
    fi
    sleep 2
  done
fi
runc --version >/dev/null
if command -v systemctl >/dev/null 2>&1; then
  cat > /etc/systemd/system/graphene-agent.service <<'UNIT'
[Unit]
Description=graphene agent
After=network-online.target

[Service]
EnvironmentFile=/etc/graphene-agent/env
ExecStart=/usr/local/bin/graphene-agent
Restart=always
RestartSec=2

[Install]
WantedBy=multi-user.target
UNIT
  systemctl daemon-reload
  systemctl enable graphene-agent >/dev/null 2>&1 || true
  systemctl restart graphene-agent
else
  echo "no systemd: start /usr/local/bin/graphene-agent with /etc/graphene-agent/env yourself" >&2
fi
`, cfg.External, token, agentId, cfg.External, !cfg.ExternalTLS, scheme, cfg.External, token, installWindowSeconds)
		return strings.ReplaceAll(script, "%AGENT_ID%", string(agentId)), nil
	}
}

// installWindowSeconds is how long the install keeps trying to download
// the agent: within the agent record's connect timeout (ten minutes),
// with the margin a machine needs to boot first.
const installWindowSeconds = 7 * 60

// agentBinaryFile is where the served agent binary lives in the image
// (the same file httpapi serves at /agent/binary).
const agentBinaryFile = "/agent/graphene-agent"

// fileSHA256 is the hex sha256 of a file.
func fileSHA256(path string) (string, error) {
	f, err := os.Open(path) //nolint:gosec // a fixed in-image path
	if err != nil {
		return "", err
	}
	defer func() { _ = f.Close() }()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

// runAliveTimeout bounds one look at whether a run is open, made for a
// run token past its deadline and remembered for a moment.
const runAliveTimeout = 5 * time.Second

// runTokenLife bounds a run token for a run that ends: shorter than
// anything worth stealing. A run still alive at the deadline — open, or
// with records of it alive — keeps its token until nothing of it is left.
const runTokenLife = 24 * time.Hour

// buildTokenLife bounds a materialization's registry token: a build is
// minutes, so the token that pushes its image dies within the hour.
const buildTokenLife = time.Hour
