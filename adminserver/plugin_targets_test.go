package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func TestPluginTargets(t *testing.T) {
	state := t.TempDir()
	path := pluginTargetsPath(state)
	set := func(args ...string) error {
		return pluginTargets(append([]string{"--state", state, "--plugin", "kitecache"}, args...), io.Discard)
	}
	read := func() []byte {
		b, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	if err := set("127.0.0.1:9108", "[fd00::1]:9108", "10.0.0.4:9108"); err != nil {
		t.Fatal(err)
	}
	if fi, err := os.Stat(path); err != nil || fi.Mode().Perm() != 0600 {
		t.Fatal("unsafe target file", err)
	}
	before := read()
	var groups []pluginGroup
	if err := json.Unmarshal(before, &groups); err != nil || len(groups) != 1 || !slices.Equal(groups[0].Targets, []string{"127.0.0.1:9108", "[fd00::1]:9108", "10.0.0.4:9108"}) {
		t.Fatal("invalid target file", string(before), err)
	}
	addresses := make([]string, maxPluginTargets+1)
	for i := range addresses {
		addresses[i] = fmt.Sprintf("127.0.0.1:%d", i+1)
	}
	// Reject malformed replacements without losing a known-good deployment.
	for _, args := range [][]string{
		{}, {"--plugin", "../other", "127.0.0.1:90"}, {"--clear", "127.0.0.1:91"},
		{"127.0.0.1:9108", "[::ffff:127.0.0.1]:9108"}, {"https://10.1.2.3:9108"},
		{"secret@127.0.0.1:9108"}, {"10.1.2.3:9108/metrics"}, {"[::]:9108"}, {"127.0.0.1:0"},
		{"169.254.169.254:80"}, {"203.0.113.8:9108"}, {"[fd00::1%eth0]:8080"},
		{"[::ffff:127.0.0.1%eth0]:9108"}, {"10.1.2.3:9108\njob_name: evil"}, addresses,
	} {
		if err := set(args...); err == nil || !bytes.Equal(before, read()) {
			t.Fatal("accepted invalid replacement or overwrote previous targets", args)
		}
	}
	if err := set(addresses[:maxPluginTargets]...); err != nil {
		t.Fatal("maximum supported deployment", err)
	}
	if err := set("10.0.0.9:8800"); err != nil || strings.Contains(string(read()), "127.0.0.1") {
		t.Fatal("old targets remained after replacement", err)
	}
	if err := set("--clear"); err != nil || string(read()) != "[]\n" {
		t.Fatal("clear did not withdraw all targets", err)
	}
}

func TestKiteCachePageWithoutMonitoring(t *testing.T) {
	c := newConsole(defaults(), Store{})
	h := c.handler()
	for path, match := range map[string]string{
		"/":                      `href="/plugins/kitecache"`,
		"/plugins/kitecache":     "plugin-targets --plugin kitecache",
		"/kitecache.js":          "/api/v1/plugins/kitecache",
		"/kitecache_metrics.mjs": "export function parseSamples",
		"/kitecache_shards.mjs":  "export function shardCoverage",
	} {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest("GET", path, nil))
		if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), match) {
			t.Fatalf("missing plugin entry or setup instructions at %s (%d)", path, rec.Code)
		}
	}
}

func TestKiteCacheCardMath(t *testing.T) {
	node, err := exec.LookPath("node")
	if err != nil {
		t.Skip("node is required for dashboard calculations")
	}
	if out, err := exec.Command(node, "kitecache_metrics_test.mjs").CombinedOutput(); err != nil {
		t.Fatal(err, string(out))
	}
}

func TestKiteCacheSamples(t *testing.T) {
	const sample = `{"status":"success","data":{"resultType":"vector","result":[]}}`
	const route = "/api/v1/plugins/kitecache"
	c := defaults()
	query := func(path string) *httptest.ResponseRecorder {
		console := newConsole(c, Store{})
		defer console.http.CloseIdleConnections()
		resp := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, path, nil)
		req.Header.Set("Authorization", "private")
		req.Header.Set("Cookie", "session=private")
		console.handler().ServeHTTP(resp, req)
		return resp
	}
	if resp := query(route); resp.Code != http.StatusNotFound {
		t.Fatal("disabled monitoring exposed plugin data", resp.Code)
	}
	for _, test := range []string{"healthy", "redirect", "invalid"} {
		t.Run(test, func(t *testing.T) {
			prom := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if q := r.URL.Query(); r.URL.Path != "/api/v1/query" || len(q) != 1 || !slices.Equal(q["query"], []string{kiteCacheQuery}) {
					t.Error("unexpected query", r.URL)
				}
				if r.Header.Get("Cookie") != "" || r.Header.Get("Authorization") != "" {
					t.Error("forwarded client credentials")
				}
				switch test {
				case "healthy":
					io.WriteString(w, sample)
				case "redirect":
					http.Redirect(w, r, "/blocked", http.StatusTemporaryRedirect)
				case "invalid":
					io.WriteString(w, "invalid payload")
				}
			}))
			defer prom.Close()
			c.Monitoring = true
			c.PromPort = prom.Listener.Addr().(*net.TCPAddr).Port
			resp := query(route + "?query=ignored&target=ignored")
			if test == "healthy" {
				if resp.Code != http.StatusOK || resp.Body.String() != sample || resp.Header().Get("Cache-Control") != "no-store" {
					t.Fatal("missing current samples", resp.Code, resp.Body.String())
				}
			} else if resp.Code != http.StatusBadGateway {
				t.Fatal("unexpected Prometheus response accepted", resp.Code)
			}
		})
	}
}

// Down endpoints can supply the last immutable namespace size, never a stale assignment or grant.
func TestKiteCacheCoverageQuery(t *testing.T) {
	tool, err := exec.LookPath("promtool")
	if err != nil {
		t.Skip("promtool is required to verify the live PromQL query")
	}
	spec := fmt.Sprintf(`evaluation_interval: 15s
tests:
- interval: 15s
  input_series:
  - series: 'up{instance="app",job="kytestore-plugin",kyte_plugin="kitecache"}'
    values: '1 0 0'
  - series: 'kytestore_kitecache_shard_count{instance="app",job="kytestore-plugin",kyte_plugin="kitecache",namespace_id="7",shard_id="0",sdk_id="2"}'
    values: '8 stale _'
  - series: 'kytestore_kitecache_shard_assignment{instance="app",job="kytestore-plugin",kyte_plugin="kitecache",namespace_id="7",shard_id="0",sdk_id="2",shard_ids="0-2,4"}'
    values: '4 stale _'
  - series: 'kytestore_kitecache_active_writer{instance="app",job="kytestore-plugin",kyte_plugin="kitecache",namespace_id="7",shard_id="0",sdk_id="2"}'
    values: '1 stale _'
  promql_expr_test:
  - expr: 'count(%s)'
    eval_time: 0s
    exp_samples:
    - {labels: '{}', value: 4}
  - expr: '%s'
    eval_time: 30s
    exp_samples:
    - labels: 'up{instance="app",job="kytestore-plugin",kyte_plugin="kitecache"}'
      value: 0
    - labels: 'kytestore_kitecache_shard_count{instance="app",job="kytestore-plugin",kyte_plugin="kitecache",namespace_id="7",shard_id="0",sdk_id="2"}'
      value: 8
`, kiteCacheQuery, kiteCacheQuery)
	path := filepath.Join(t.TempDir(), "coverage.yml")
	if err := os.WriteFile(path, []byte(spec), 0600); err != nil {
		t.Fatal(err)
	}
	if out, err := exec.Command(tool, "test", "rules", path).CombinedOutput(); err != nil {
		t.Fatal(err, string(out))
	}
}
