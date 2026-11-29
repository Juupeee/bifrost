package server

import (
	"context"
	"errors"
	"time"

	bifrost "github.com/maximhq/bifrost/core"
	"github.com/maximhq/bifrost/core/relay"
	"github.com/maximhq/bifrost/core/schemas"
	"github.com/maximhq/bifrost/framework/configstore"
	"github.com/maximhq/bifrost/framework/jobaccounting"
	"github.com/maximhq/bifrost/framework/livestore"
	"github.com/maximhq/bifrost/plugins/governance"
	"github.com/maximhq/bifrost/plugins/logging"
	"github.com/maximhq/bifrost/transports/v2/bifrost-http/lib"
)

// InitializeRelays builds the Relays manager over the account, which serves the relays the live
// store holds, and wires it to the core plugin pipeline (so governance and logging see every call)
// and to the global proxy. RegisterAPIRoutes builds its management handler, and
// RegisterInferenceRoutes its gateway handler. Without a config store there is nothing to serve.
func (s *BifrostHTTPServer) InitializeRelays(ctx context.Context) {
	if s.relays != nil || s.Config == nil || s.Config.ConfigStore == nil {
		return
	}
	manager := relay.NewManager(lib.NewBaseAccount(s.Config), logger)
	if s.Client != nil {
		manager.SetPluginPipeline(
			func() relay.PluginPipeline { return s.Client.AcquirePluginPipeline() },
			func(pipeline relay.PluginPipeline) {
				if p, ok := pipeline.(*bifrost.PluginPipeline); ok {
					s.Client.ReleasePluginPipeline(p)
				}
			},
		)
	}
	manager.SetGlobalProxy(func() (*schemas.ProxyConfig, error) { return lib.InheritedGlobalProxy(s.Config.GlobalProxyConfig()) })
	if err := manager.Reload(); err != nil {
		logger.Warn("failed to load relays: %v", err)
	}
	s.relays = manager
	if names := manager.Names(); len(names) > 0 {
		logger.Info("relays initialized: %d endpoint(s)", len(names))
	}
	// Bootstrap wires the other accounting sweepers before this manager exists, so this one starts
	// here; reloads restart it from WireBatchAccountingSweeper.
	s.startEndpointJobSweeper(s.endpointUsageReporter())
}

// startEndpointJobSweeper (re)starts the sweeper that settles async jobs relay
// routes started. It runs on every reload so the reporter tracks the live governance plugin.
// It ticks every 10s, so a job's interval_seconds below 30 is honoured; each tick is one indexed
// query for due relay jobs.
func (s *BifrostHTTPServer) startEndpointJobSweeper(reporter jobaccounting.RelayUsageReporter) {
	s.endpointSweeperMu.Lock()
	defer s.endpointSweeperMu.Unlock()
	if s.endpointSweeperCancel != nil {
		s.endpointSweeperCancel()
		s.endpointSweeperCancel = nil
	}
	if s.relays == nil || s.Config == nil {
		return
	}
	store, ok := s.Config.ConfigStore.(jobaccounting.SweepStore)
	if !ok {
		return
	}
	// Only a call naming a job Bifrost started is relayed free as a status check. The lookup reads
	// the config store alone, so it stays on with logging off: a job started before logging was
	// turned off still has free status checks, though it settles only once logs are back, as batch
	// and video jobs do. A job the store does not have is no job; any other store error is a failed
	// lookup, so the status check is retried rather than charged or refused.
	s.relays.SetJobLookup(func(ctx context.Context, relayName, routeKey, jobID string) (bool, error) {
		known, err := jobaccounting.HasRelayJob(ctx, store, relayName, routeKey, jobID)
		if errors.Is(err, configstore.ErrNotFound) {
			return false, nil
		}
		return known, err
	})
	if s.Config.LogsStore == nil {
		return
	}
	// Named per node, as the batch and video sweepers are, so claims show the relay kind and survive reloads.
	nodeID := ""
	// The logging plugin also reports each settled job to the trace-fed connectors, as it does for
	// batch and video. Assigned only when found, so a missing plugin stays a nil interface.
	var emitter jobaccounting.RelaySettlementEmitter
	if loggerPlugin, err := lib.FindPluginAs[*logging.LoggerPlugin](s.Config, logging.PluginName); err == nil && loggerPlugin != nil {
		nodeID = loggerPlugin.ClusterNodeID()
		// A caller's finished status check is confirmed with Bifrost's own poll.
		loggerPlugin.SetRelayJobPoller(s.relays)
		emitter = loggerPlugin
		// A job settled with no tracer is marked done but its cost never reaches the metrics, and the
		// first sweep runs at once. At boot the tracer comes later and Bootstrap starts the sweeper
		// then; on a reload the rebuilt plugin gets the tracer before the first sweep.
		if s.TracingMiddleware == nil {
			return
		}
		s.setSettlementTracer()
	}
	var base context.Context = context.Background()
	if s.Ctx != nil {
		base = s.Ctx
	}
	sweepCtx, cancel := context.WithCancel(base)
	s.endpointSweeperCancel = cancel
	config := jobaccounting.SweeperConfig{Interval: 10 * time.Second, Logger: logger, ClaimedBy: jobaccounting.RunnerID("relay-sweeper", nodeID)}
	sweeper := jobaccounting.NewRelayJobSweeper(store, s.relays, s.Config.LogsStore, reporter, emitter, config)
	go sweeper.Run(sweepCtx)
}

// rebuildRelays recompiles every endpoint after the global proxy changes, since an endpoint without
// its own proxy resolved the inherited one when it was built. Every relay's row is read into the live
// store again first, so each secret a relay reads from the environment or a vault is resolved again,
// and the endpoints are then rebuilt from the account. A failed read is logged and leaves every
// endpoint as it was.
func (s *BifrostHTTPServer) rebuildRelays(ctx context.Context) {
	if s.relays == nil {
		return
	}
	live, err := s.liveStore()
	if err == nil {
		err = live.RefreshKind(ctx, livestore.KindRelay)
	}
	if err == nil {
		err = s.relays.Reload()
	}
	if err != nil {
		logger.Warn("failed to reload relays after a proxy change: %v", err)
	}
}

// endpointUsageReporter returns the live governance plugin as the job settlement reporter, nil when
// governance is not loaded.
func (s *BifrostHTTPServer) endpointUsageReporter() jobaccounting.RelayUsageReporter {
	plugin, err := lib.FindPluginAs[governance.BaseGovernancePlugin](s.Config, s.getGovernancePluginName())
	if err != nil || plugin == nil {
		return nil
	}
	reporter, _ := plugin.(jobaccounting.RelayUsageReporter)
	return reporter
}

var errRelaysNotInitialized = errors.New("relays are not initialized")

// ReloadRelay is the handlers.RelayManager this server passes to its relays handler: it brings a
// relay the handler wrote into memory. It re-reads the relay's row into the live store through
// lib.RefreshLiveStore, retried with lib.RefreshRetry unless opts are given, then the runtime rebuilds
// the relay's endpoint from the account. A row gone by the time it is read was deleted meanwhile,
// so its record and endpoint are dropped. A failed re-read, or an endpoint that does not compile, is
// a *lib.SavedNotAppliedError, and the endpoint built before stays live; one that does not compile
// also wraps relay.ErrInvalidConfig. Before the relay runtime is built the record still follows the
// row, since the runtime is built from the account, and errRelaysNotInitialized says no endpoint was
// rebuilt.
func (s *BifrostHTTPServer) ReloadRelay(ctx context.Context, name string, opts ...livestore.RefreshOption) error {
	if err := s.refreshRow(ctx, livestore.KindRelay, name, opts...); err != nil {
		return err
	}
	if s.relays == nil {
		return errRelaysNotInitialized
	}
	if err := s.relays.ReloadRelay(name); err != nil {
		return &lib.SavedNotAppliedError{Err: err}
	}
	return nil
}

// RemoveRelay makes memory follow a relay delete the handler committed: the relay's record is
// dropped by name, reading nothing, and the keys that held a grant of it are re-read in the same
// refresh (see removeRecord); then the runtime follows the record, which stops serving the relay.
// The record goes first, so an endpoint a rebuild built from it before it went is removed too. Once
// the record is gone, a failed re-read is returned as a *lib.SavedNotAppliedError. Before the relay
// runtime is built the record is dropped all the same, and errRelaysNotInitialized, joined to any
// re-read failure, says no endpoint followed.
func (s *BifrostHTTPServer) RemoveRelay(ctx context.Context, name string) error {
	err := s.removeRecord(ctx, livestore.KindRelay, name)
	if s.relays == nil {
		return errors.Join(err, errRelaysNotInitialized)
	}
	// With no record the endpoint is removed and this returns nil; it fails only for a relay of the
	// same name created meanwhile that does not compile, which that create's reload answers.
	_ = s.relays.ReloadRelay(name)
	return err
}
