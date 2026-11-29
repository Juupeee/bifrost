package handlers

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	"github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/a2aproject/a2a-go/v2/a2asrv"
	"github.com/maximhq/bifrost/core/agent"
	"github.com/maximhq/bifrost/core/schemas"
	"github.com/maximhq/bifrost/framework/configstore"
	"github.com/maximhq/bifrost/framework/livestore"
	"github.com/maximhq/bifrost/transports/v2/bifrost-http/lib"
	"github.com/maximhq/bifrost/transports/v2/bifrost-http/lib/libtest"
	"github.com/stretchr/testify/require"
	"github.com/valyala/fasthttp"
)

// liveAgentManager is the AgentManager a server passes its agent gateway handler, over a test
// config: a reload re-reads the registration into the live store, then rebuilds the runtime from
// the account; a removal drops the record, the keys that granted it being re-read, then has the
// runtime follow it. It records the names it is called with, and when err is set answers it instead
// of reading.
type liveAgentManager struct {
	config   *lib.Config
	runtime  *agent.Manager
	err      error
	reloads  []string
	removals []string
}

// ReloadAgentRegistration records name, then refreshes the record and rebuilds the runtime, or
// answers err.
func (m *liveAgentManager) ReloadAgentRegistration(ctx context.Context, name string, opts ...livestore.RefreshOption) error {
	m.reloads = append(m.reloads, name)
	if m.err != nil {
		return m.err
	}
	if err := lib.RefreshLiveStore(ctx, m.config.LiveStore, []livestore.Ref{{Kind: livestore.KindAgent, ID: name}}, opts...); err != nil {
		return err
	}
	m.runtime.ReloadRegistration(name)
	return nil
}

// RemoveAgentRegistration records name, then drops the record, the keys that granted it being
// re-read, and has the runtime follow it, or answers err.
func (m *liveAgentManager) RemoveAgentRegistration(ctx context.Context, name string) error {
	m.removals = append(m.removals, name)
	if m.err != nil {
		return m.err
	}
	err := lib.RefreshLiveStore(ctx, m.config.LiveStore, []livestore.Ref{{Kind: livestore.KindAgent, ID: name, Remove: true}})
	m.runtime.ReloadRegistration(name)
	return err
}

// agentTestConfig gives c a new config store and a live store loaded from it, and returns it.
func agentTestConfig(t *testing.T, c *lib.Config) *lib.Config {
	t.Helper()
	return libtest.WithProviders(t, c, nil, nil)
}

// newAgentTestRuntime builds an agent runtime that reads config's account, with loopback upstreams
// allowed, and closes it when the test ends.
func newAgentTestRuntime(t *testing.T, config *lib.Config) *agent.Manager {
	t.Helper()
	runtime, err := agent.NewManager(lib.NewBaseAccount(config), nil, "", http.DefaultClient, agent.ManagerConfig{PrivateAllowlistProvider: func() []string { return []string{"127.0.0.1"} }})
	require.NoError(t, err)
	t.Cleanup(runtime.Close)
	return runtime
}

// registerTestAgent registers req as the create route does: the runtime validates it, the config
// store writes it, then the live store and the runtime follow.
func registerTestAgent(config *lib.Config, runtime *agent.Manager, req agent.CreateRequest) (schemas.AgentRegistrationView, error) {
	ctx := context.Background()
	reg, err := runtime.ValidateCreate(ctx, req)
	if err != nil {
		return schemas.AgentRegistrationView{}, err
	}
	if err := config.ConfigStore.CreateAgentRegistration(ctx, reg); err != nil {
		return schemas.AgentRegistrationView{}, err
	}
	if err := (&liveAgentManager{config: config, runtime: runtime}).ReloadAgentRegistration(ctx, reg.Name); err != nil {
		return schemas.AgentRegistrationView{}, err
	}
	return reg.Redacted(), nil
}

// agentCardUpstream serves an Agent Card with a JSON-RPC interface on the same host and returns the
// card's URL.
func agentCardUpstream(t *testing.T) string {
	t.Helper()
	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	card := &a2a.AgentCard{Name: "upstream", Version: "1", SupportedInterfaces: []*a2a.AgentInterface{a2a.NewAgentInterface(server.URL+"/rpc", a2a.TransportProtocolJSONRPC)}}
	mux.Handle(a2asrv.WellKnownAgentCardPath, a2asrv.NewStaticAgentCardHandler(card))
	return server.URL + a2asrv.WellKnownAgentCardPath
}

// agentRequest builds a management request for name with body.
func agentRequest(name, body string) *fasthttp.RequestCtx {
	ctx := &fasthttp.RequestCtx{}
	if name != "" {
		ctx.SetUserValue("name", name)
	}
	ctx.Request.SetBodyString(body)
	return ctx
}

// agentStoreFaults wraps a config store and fails its agent registration reads with getErr, or its
// deletes with deleteErr, when set.
type agentStoreFaults struct {
	configstore.ConfigStore
	getErr, deleteErr error
}

// GetAgentRegistration answers getErr when set, and the wrapped store's read otherwise.
func (s agentStoreFaults) GetAgentRegistration(ctx context.Context, name string) (*schemas.AgentRegistration, error) {
	if s.getErr != nil {
		return nil, s.getErr
	}
	return s.ConfigStore.GetAgentRegistration(ctx, name)
}

// DeleteAgentRegistration answers deleteErr when set, and the wrapped store's delete otherwise.
func (s agentStoreFaults) DeleteAgentRegistration(ctx context.Context, name string) error {
	if s.deleteErr != nil {
		return s.deleteErr
	}
	return s.ConfigStore.DeleteAgentRegistration(ctx, name)
}

// TestAgentRoutesWriteTheRowThenHaveTheManagerFollow checks that each agent write route writes the
// registration's row itself and then makes one manager call naming it, after which the live store
// and the runtime hold what the row holds: a create is served, a disable stops it, and a delete
// drops the record. The read routes answer from the rows.
func TestAgentRoutesWriteTheRowThenHaveTheManagerFollow(t *testing.T) {
	ctx := context.Background()
	config := agentTestConfig(t, &lib.Config{})
	runtime := newAgentTestRuntime(t, config)
	manager := &liveAgentManager{config: config, runtime: runtime}
	h, err := NewAgentGatewayHandler(runtime, manager, config, pricingOverrideTestGovernanceManager{})
	require.NoError(t, err)
	cardURL := agentCardUpstream(t)

	create := agentRequest("", `{"name":"alpha","agent_card_url":`+strconv.Quote(cardURL)+`,"allow_by_default":true}`)
	h.create(create)
	require.Equal(t, fasthttp.StatusCreated, create.Response.StatusCode(), string(create.Response.Body()))
	requireSingleAuditChange(t, create, "agent.created")
	stored, err := config.ConfigStore.GetAgentRegistration(ctx, "alpha")
	require.NoError(t, err)
	require.True(t, stored.AllowByDefault)
	require.Equal(t, []string{"alpha"}, manager.reloads)
	record, ok := config.LiveStore.Collections.Agents.Get("alpha")
	require.True(t, ok)
	require.True(t, record.AllowByDefault)
	_, ok = runtime.ProtocolHandler("alpha")
	require.True(t, ok, "the created agent is served")

	list := agentRequest("", "")
	h.list(list)
	require.Equal(t, fasthttp.StatusOK, list.Response.StatusCode())
	require.Contains(t, string(list.Response.Body()), `"name":"alpha"`)

	update := agentRequest("alpha", `{"agent_card_url":`+strconv.Quote(cardURL)+`,"enabled":false}`)
	h.update(update)
	require.Equal(t, fasthttp.StatusOK, update.Response.StatusCode(), string(update.Response.Body()))
	requireSingleAuditChange(t, update, "agent.updated")
	require.Equal(t, []string{"alpha", "alpha"}, manager.reloads)
	record, ok = config.LiveStore.Collections.Agents.Get("alpha")
	require.True(t, ok)
	require.False(t, record.Enabled)
	_, ok = runtime.ProtocolHandler("alpha")
	require.False(t, ok, "the disabled agent is no longer served")

	get := agentRequest("alpha", "")
	h.get(get)
	require.Equal(t, fasthttp.StatusOK, get.Response.StatusCode())
	require.Contains(t, string(get.Response.Body()), `"enabled":false`)

	remove := agentRequest("alpha", "")
	h.delete(remove)
	require.Equal(t, fasthttp.StatusNoContent, remove.Response.StatusCode(), string(remove.Response.Body()))
	requireSingleAuditChange(t, remove, "agent.deleted")
	require.Equal(t, []string{"alpha"}, manager.removals)
	_, err = config.ConfigStore.GetAgentRegistration(ctx, "alpha")
	require.ErrorIs(t, err, configstore.ErrNotFound)
	_, ok = config.LiveStore.Collections.Agents.Get("alpha")
	require.False(t, ok, "the deleted agent's record is dropped")

	missing := agentRequest("alpha", "")
	h.delete(missing)
	require.Equal(t, fasthttp.StatusNotFound, missing.Response.StatusCode())
	require.Empty(t, liveAuditChanges(missing), "a missing agent records nothing")
	require.Equal(t, []string{"alpha"}, manager.removals, "a missing agent reaches no manager")
}

// TestAgentReloadFailureAnswersTheSharedFiveHundred checks that an agent write saved whose memory
// cannot follow is recorded, keeps its row and answers the shared saved-but-not-loaded 500, and
// that a create or update still reloads the virtual keys that gained or lost the agent's grant: a
// retried create is refused as a duplicate, and a retried update reads the registration already
// written, so neither would reload a key this write changed.
func TestAgentReloadFailureAnswersTheSharedFiveHundred(t *testing.T) {
	ctx := context.Background()
	config := agentTestConfig(t, &lib.Config{})
	for _, id := range []string{"vk-v", "vk-w"} {
		seedVirtualKey(t, ctx, config.ConfigStore, id, "", "")
	}
	runtime := newAgentTestRuntime(t, config)
	manager := &liveAgentManager{config: config, runtime: runtime, err: &lib.SavedNotAppliedError{Err: errors.New("re-read failed")}}
	reloader := &reloadCountingGovernanceManager{}
	h, err := NewAgentGatewayHandler(runtime, manager, config, reloader)
	require.NoError(t, err)

	create := agentRequest("", `{"name":"alpha","agent_card_url":"https://alpha.example/card","enabled":false,"virtual_key_ids":["vk-v"]}`)
	h.create(create)
	require.Equal(t, fasthttp.StatusInternalServerError, create.Response.StatusCode(), string(create.Response.Body()))
	require.Contains(t, string(create.Response.Body()), "Agent created in database but failed to reload in-memory state")
	require.Contains(t, string(create.Response.Body()), SavedNotAppliedCode)
	requireSingleAuditChange(t, create, "agent.created")
	require.Equal(t, [][]string{{"vk-v"}}, reloader.reloadedBatches, "the key the new agent granted is reloaded")
	_, err = config.ConfigStore.GetAgentRegistration(ctx, "alpha")
	require.NoError(t, err, "the created row is kept")

	reloader.reloadedBatches = nil
	update := agentRequest("alpha", `{"agent_card_url":"https://alpha.example/card","enabled":false,"virtual_key_ids":["vk-w"]}`)
	h.update(update)
	require.Equal(t, fasthttp.StatusInternalServerError, update.Response.StatusCode(), string(update.Response.Body()))
	require.Contains(t, string(update.Response.Body()), "Agent updated in database but failed to reload in-memory state")
	requireSingleAuditChange(t, update, "agent.updated")
	require.Equal(t, [][]string{{"vk-v", "vk-w"}}, reloader.reloadedBatches, "the keys the update dropped and granted are reloaded")
	stored, err := config.ConfigStore.GetAgentRegistration(ctx, "alpha")
	require.NoError(t, err)
	require.Equal(t, []string{"vk-w"}, stored.VirtualKeyIDs, "the updated row is kept")

	reloader.reloadedBatches = nil
	remove := agentRequest("alpha", "")
	h.delete(remove)
	require.Equal(t, fasthttp.StatusInternalServerError, remove.Response.StatusCode(), string(remove.Response.Body()))
	require.Contains(t, string(remove.Response.Body()), "Agent deleted in database but failed to reload in-memory state")
	requireSingleAuditChange(t, remove, "agent.deleted")
	require.Empty(t, reloader.reloadedBatches, "a delete leaves the keys that granted the agent to its manager")
	require.Equal(t, []string{"alpha"}, manager.removals)
}

// TestAgentWriteThatFailsLeavesMemoryAlone checks that an agent write the database refuses, or
// whose stored row cannot be read first, records nothing and reaches no manager, so the runtime
// and the record stay as they were.
func TestAgentWriteThatFailsLeavesMemoryAlone(t *testing.T) {
	config := agentTestConfig(t, &lib.Config{})
	runtime := newAgentTestRuntime(t, config)
	_, err := registerTestAgent(config, runtime, agent.CreateRequest{Name: "alpha", AgentCardURL: agentCardUpstream(t), AllowByDefault: true})
	require.NoError(t, err)
	manager := &liveAgentManager{config: config, runtime: runtime}

	h, err := NewAgentGatewayHandler(runtime, manager, config, pricingOverrideTestGovernanceManager{})
	require.NoError(t, err)
	duplicate := agentRequest("", `{"name":"alpha","agent_card_url":"https://alpha.example/card","enabled":false}`)
	h.create(duplicate)
	require.Equal(t, fasthttp.StatusConflict, duplicate.Response.StatusCode())
	require.Contains(t, string(duplicate.Response.Body()), "An agent with this name already exists")
	require.Empty(t, liveAuditChanges(duplicate), "a refused write records nothing")

	store := config.ConfigStore
	config.ConfigStore = agentStoreFaults{ConfigStore: store, getErr: errors.New("registration store unavailable")}
	update := agentRequest("alpha", `{"agent_card_url":"https://alpha.example/card","enabled":false}`)
	h.update(update)
	require.Equal(t, fasthttp.StatusInternalServerError, update.Response.StatusCode())
	remove := agentRequest("alpha", "")
	h.delete(remove)
	require.Equal(t, fasthttp.StatusInternalServerError, remove.Response.StatusCode())

	config.ConfigStore = agentStoreFaults{ConfigStore: store, deleteErr: errors.New("delete failed")}
	remove = agentRequest("alpha", "")
	h.delete(remove)
	config.ConfigStore = store
	require.Equal(t, fasthttp.StatusInternalServerError, remove.Response.StatusCode())
	require.NotContains(t, string(remove.Response.Body()), "deleted in database", "a failed delete is not answered as saved")
	require.Empty(t, liveAuditChanges(remove), "a failed delete records nothing")

	require.Empty(t, manager.reloads, "no failed write reaches the manager")
	require.Empty(t, manager.removals, "no failed write reaches the manager")
	_, ok := runtime.ProtocolHandler("alpha")
	require.True(t, ok, "the agent is still served")
	record, ok := config.LiveStore.Collections.Agents.Get("alpha")
	require.True(t, ok)
	require.True(t, record.Enabled, "the record is unchanged")
}

// TestAgentListAndGetAnswerWithoutSecrets checks that the list and get routes answer a stored
// registration with its credentials masked: a header's stored value never leaves the gateway.
func TestAgentListAndGetAnswerWithoutSecrets(t *testing.T) {
	ctx := context.Background()
	config := agentTestConfig(t, &lib.Config{})
	runtime := newAgentTestRuntime(t, config)
	h, err := NewAgentGatewayHandler(runtime, &liveAgentManager{config: config, runtime: runtime}, config, pricingOverrideTestGovernanceManager{})
	require.NoError(t, err)
	auth := &schemas.UpstreamAuth{Type: schemas.MCPAuthTypeHeaders, Headers: map[string]schemas.SecretVar{"x-api-key": *schemas.NewSecretVar("sk-agent-route-secret")}}
	now := time.Now().UTC()
	require.NoError(t, config.ConfigStore.CreateAgentRegistration(ctx, &schemas.AgentRegistration{Name: "alpha", AgentCardURL: "https://alpha.example/card", DiscoveryAuth: auth, RuntimeAuth: auth, CreatedAt: now, UpdatedAt: now}))

	list := agentRequest("", "")
	h.list(list)
	get := agentRequest("alpha", "")
	h.get(get)
	for route, request := range map[string]*fasthttp.RequestCtx{"list": list, "get": get} {
		body := string(request.Response.Body())
		require.Equal(t, fasthttp.StatusOK, request.Response.StatusCode(), body)
		require.Contains(t, body, `"name":"alpha"`, route)
		require.Contains(t, body, `\u003cREDACTED\u003e`, "%s masks the stored credentials", route)
		require.NotContains(t, body, "sk-agent-route-secret", "%s never answers a stored secret", route)
	}
}
