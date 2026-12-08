package e2escope

import (
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

const discoveryFixtureQuery = "view=runner%2Bdocs&tag=one&tag=two"

// Require the configured escaped path and query on every poll. Padding keeps
// the response above 1 MiB while preserving the real orchestrator's inventory.
func scopedDiscoverySource(t *testing.T, base, path string) string {
	t.Helper()
	origin, err := url.Parse(base)
	require.NoError(t, err)
	proxy := fixtureProxy(origin)
	proxy.ModifyResponse = func(r *http.Response) error {
		if r.StatusCode == http.StatusOK {
			r.Body = struct {
				io.Reader
				io.Closer
			}{io.MultiReader(r.Body, strings.NewReader(strings.Repeat(" ", 1<<20))), r.Body}
			r.ContentLength = -1
			r.Header.Del("Content-Length")
		}
		return nil
	}
	return newFixtureServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.EscapedPath() != path || r.URL.RawQuery != discoveryFixtureQuery {
			http.Error(w, "expected the configured discovery path and query", http.StatusNotFound)
			return
		}
		r.URL.Path, r.URL.RawPath, r.URL.RawQuery = "/discovery", "", ""
		proxy.ServeHTTP(w, r)
	})).URL + path + "?" + discoveryFixtureQuery
}

func TestNodeDiscoveryOpenAPI(t *testing.T) {
	t.Run("node", func(t *testing.T) {
		const spec = `{"openapi":"3.1.0","info":{"title":"Runner fixture","version":"1"},"paths":{}}`
		upstream := newFixtureServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/health" {
				return
			}
			if r.URL.Path != "/openapi.json" {
				http.NotFound(w, r)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, spec)
		}))
		openAPI := upstream.URL + "/openapi.json?version=1"
		static := writeStaticConfig(t, staticRunnerConfig{Runners: []staticRunnerConfigEntry{{
			Label: "static-openapi", App: "static-openapi", Mode: "single-shot", Capacity: 1,
			RunnerURL: upstream.URL, OpenAPIURL: openAPI,
		}}})
		orch := startOrchestrator(t, orchestratorOptions{backend: "node", staticConfigPath: static})
		payload := heartbeatPayload{RunnerURL: upstream.URL, OpenAPIURL: "openapi.json", Mode: "single-shot",
			App: "dynamic-openapi", Status: "ready", Capacity: 1}
		requireHeartbeatStatus(t, orch, payload, liveRunnerSecret, http.StatusBadRequest)
		payload.OpenAPIURL = openAPI
		reg := registerRunnerHTTP(t, orch, payload, liveRunnerSecret)
		payload.RunnerID = reg.RunnerID
		registerRunnerHTTP(t, orch, payload, reg.HeartbeatSecret)
		require.Equal(t, openAPI, requireDiscoveredRunner(t, orch, reg.RunnerID).OpenAPIURL)
		require.Equal(t, openAPI, requireDiscoveredRunner(t, orch, "static-openapi").OpenAPIURL)

		// A final escaped /discovery segment is stripped when the collector
		// advertises its source. A custom path is preserved and queried as-is.
		path := "/tenant/disc%6fvery"
		canonical := scopedDiscoverySource(t, orch.httpBase, path)
		custom := scopedDiscoverySource(t, orch.httpBase, "/inventory/")
		listen, metrics, dir := freeAddr(t), freeAddr(t), t.TempDir()
		base := publicURL(t, "http://"+listen)
		config := writeTOML(t, filepath.Join(dir, "discovery.toml"), map[string]any{
			"Listen": listen, "MetricsListen": metrics, "Nodes": []string{canonical, custom},
			"Grants": fixtureGrants(t), "RefreshInterval": "250ms",
		})
		process := startChild(t, "discovery-node", binary(t, "node"), dir, []string{"discovery", "--config", config})
		waitForHTTP(t, http.MethodGet, base+"/discovery", http.StatusOK, process.logPath)
		inventory := func() ([]string, []discoveryRunner, []byte) {
			status, body := httpJSON(t, http.MethodGet, base+"/discovery", nil, nil)
			require.Equal(t, http.StatusOK, status, string(body))
			var entries []struct {
				discoveryEntry
				Nodes []struct {
					URL       string    `json:"url"`
					QueriedAt time.Time `json:"queried_at"`
				} `json:"nodes"`
			}
			require.NoError(t, json.Unmarshal(body, &entries))
			var nodes []string
			var runners []discoveryRunner
			for _, entry := range entries {
				for _, node := range entry.Nodes {
					require.False(t, node.QueriedAt.IsZero())
					nodes = append(nodes, node.URL)
				}
				runners = append(runners, entry.Runners...)
			}
			return nodes, runners, body
		}
		var advertisedOpenAPI string
		eventually(t, func() bool {
			nodes, runners, _ := inventory()
			if len(nodes) < 2 {
				return false
			}
			require.ElementsMatch(t, []string{strings.Split(canonical, path)[0] + "/tenant", strings.Split(custom, "?")[0]}, nodes)
			require.Len(t, runners, 2, "duplicate sources must not duplicate runners")
			for _, runner := range runners {
				require.Equal(t, openAPI, runner.OpenAPIURL)
				if runner.App == payload.App {
					advertisedOpenAPI = runner.OpenAPIURL
				}
			}
			return true
		}, envDuration(t, "E2E_DISCOVERY_TIMEOUT", "30s"), 200*time.Millisecond, "collector must poll both fixed-query sources")
		require.NotEmpty(t, advertisedOpenAPI)
		status, document := httpJSON(t, http.MethodGet, advertisedOpenAPI, nil, nil)
		require.Equal(t, http.StatusOK, status)
		require.JSONEq(t, spec, string(document))

		payload.OpenAPIURL = ""
		registerRunnerHTTP(t, orch, payload, reg.HeartbeatSecret)
		eventually(t, func() bool {
			_, runners, body := inventory()
			for _, runner := range runners {
				if runner.App == payload.App && runner.OpenAPIURL == "" {
					require.Equal(t, 1, strings.Count(string(body), `"openapi_url"`), "only the static runner should retain the field")
					return true
				}
			}
			return false
		}, envDuration(t, "E2E_DISCOVERY_TIMEOUT", "30s"), 200*time.Millisecond, "collector must reflect a cleared OpenAPI URL")
	})
}

func TestOnchainNodeSignerDiscovery(t *testing.T) {
	c := preflightChain(t)
	f := setupPaid(t, c, "node", "node", splitWallet, "", "", nil)
	openAPI := f.upstream.url + "/openapi.json?version=2"
	payload := heartbeatPayload{RunnerURL: f.upstream.url, OpenAPIURL: openAPI,
		Mode: "single-shot", App: liveRunnerApp, Capacity: 1, PriceInfo: paidPrice("fixed")}
	reg := registerRunnerHTTP(t, f.orch, payload, liveRunnerSecret)
	payload.RunnerID = reg.RunnerID
	registerRunnerHTTP(t, f.orch, payload, reg.HeartbeatSecret)
	local := discover(t, f.orch)
	require.Len(t, local, 1)
	require.Equal(t, strings.ToLower(f.recipient.address.Hex()), strings.ToLower(local[0].Orchestrator))
	require.NotEqual(t, f.redeemer.address, f.recipient.address)

	endpoint := scopedDiscoverySource(t, f.orch.httpBase, "/catalog")
	addrless := startOrchestrator(t, orchestratorOptions{backend: "node"})
	payload = heartbeatPayload{RunnerURL: f.upstream.url, Mode: "single-shot", App: liveRunnerApp, Capacity: 1}
	other := registerRunnerHTTP(t, addrless, payload, liveRunnerSecret)
	payload.RunnerID = other.RunnerID
	registerRunnerHTTP(t, addrless, payload, other.HeartbeatSecret)
	signer := startSigner(t, signerOptions{backend: "node", chain: c, account: f.payer, orch: f.orch,
		extra: map[string]any{"Orchestrators": []string{endpoint, addrless.httpBase + "#"}, "DiscoveryGrants": fixtureGrants(t)}})
	query := func(filters url.Values) []discoveryEntry {
		var entries []discoveryEntry
		requireJSONStatus(t, http.MethodGet, signer.base+"/discover-orchestrators?"+filters.Encode(), nil, nil, http.StatusOK, &entries)
		return entries
	}
	entries := query(nil)
	require.Len(t, entries, 2, "both discovery sources must be polled")
	entries = query(url.Values{"orchestrator": {f.redeemer.address.Hex(), strings.ToLower(f.recipient.address.Hex())}, "app": {liveRunnerApp}})
	require.Len(t, entries, 1)
	require.Equal(t, f.orch.httpBase, entries[0].Address)
	require.Equal(t, strings.ToLower(f.recipient.address.Hex()), strings.ToLower(entries[0].Orchestrator))
	require.Len(t, entries[0].Runners, 1)
	require.Contains(t, entries[0].Runners[0].URL, "/apps/"+reg.RunnerID+"/")
	require.Equal(t, openAPI, entries[0].Runners[0].OpenAPIURL)
	require.Empty(t, query(url.Values{"orchestrator": {f.redeemer.address.Hex()}}))
	require.Empty(t, query(url.Values{"orchestrator": {""}}))
	require.Empty(t, query(url.Values{"orchestrator": {f.recipient.address.Hex()}, "app": {"absent"}}))
}
