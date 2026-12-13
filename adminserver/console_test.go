package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestConfigurationModes(t *testing.T) {
	t.Setenv("KYTE_ADMIN_PG", "")
	path := filepath.Join(t.TempDir(), "admin.json")
	uri := "postgres://user@localhost:5432/admin"
	var output bytes.Buffer
	e := configure([]string{"--interactive", "--config", path}, strings.NewReader("127.0.0.1:9700\n"+uri+"\n\nno\n"), &output)
	if e != nil {
		t.Fatal(e)
	}
	info, e := os.Stat(path)
	if e != nil || info.Mode().Perm() != 0600 {
		t.Fatal(info, e)
	}
	c, e := readConfig(path)
	if e != nil || c.Postgres != uri || c.Monitoring {
		t.Fatal(c, e)
	}
	e = configure([]string{"--config", path, "--coordinator", "bad", "--pg", uri}, nil, io.Discard)
	if e == nil {
		t.Fatal("invalid settings replaced previous config")
	}
	if _, e = readConfig(path); e != nil {
		t.Fatal(e)
	}
	t.Setenv("KYTE_ADMIN_PG", uri)
	if e = configure([]string{"--config", path, "--monitoring", "--coordinator", "localhost:9700"}, nil, io.Discard); e != nil {
		t.Fatal(e)
	}
	c, e = readConfig(path)
	if e != nil || !c.Monitoring {
		t.Fatal(c, e)
	}
	// Grafana uses an absolute external URL. A wildcard bind must not redirect remote users to their own machine.
	const listen = "0.0.0.0:9900"
	if e = configure([]string{"--config", path, "--monitoring", "--coordinator", "coordinator:9700", "--listen", listen}, nil, io.Discard); e == nil {
		t.Fatal("accepted wildcard monitoring without a browser-facing origin")
	}
	input := strings.NewReader("coordinator:9700\n" + listen + "\nyes\nhttps://console.example\n")
	if e = configure([]string{"--interactive", "--config", path}, input, io.Discard); e != nil {
		t.Fatal(e)
	}
	if c, e = readConfig(path); e != nil || origin(c) != "https://console.example" {
		t.Fatal(c, e)
	}
	c.PromPort = 9900
	if c.validate() == nil {
		t.Fatal("accepted colliding console and monitoring ports")
	}
}
func TestChangedProcessCannotServeLogs(t *testing.T) {
	old := strings.Repeat("a", 32)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Kyte-Dashboard-Instance", strings.Repeat("b", 32))
		fmt.Fprint(w, "another disk's log")
	}))
	defer srv.Close()
	disk := strings.Repeat("c", 32)
	cfg := defaults()
	c := newConsole(cfg, Store{})
	target := Target{Role: "cs", Disk: disk, Route: strings.TrimPrefix(srv.URL, "http://") + "/" + old, Expires: time.Now().Add(time.Hour)}
	c.install(Catalog{Cluster: "7", At: time.Now(), Targets: []Target{target}}, true)
	handler := c.handler()
	for _, tc := range []struct {
		path string
		code int
	}{{"/logs", 502}, {"/logs?before=cursor&instance=different", 409}, {"/unknown", 404}} {
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, httptest.NewRequest("GET", "/api/v1/process/cs/"+disk+tc.path, nil))
		if rec.Code != tc.code || strings.Contains(rec.Body.String(), "another disk") {
			t.Fatal(rec.Code, rec.Body.String())
		}
	}
}

func TestOccupiedMonitoringPort(t *testing.T) {
	l, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	home := t.TempDir()
	state := t.TempDir()
	for _, part := range []string{"monitoring/prometheus/prometheus", "monitoring/grafana/bin/grafana"} {
		file := filepath.Join(home, part)
		if err = os.MkdirAll(filepath.Dir(file), 0700); err != nil {
			t.Fatal(err)
		}
		if err = os.WriteFile(file, nil, 0700); err != nil {
			t.Fatal(err)
		}
	}
	c := defaults()
	c.PublicURL = "https://console.example"
	c.PromPort = l.Addr().(*net.TCPAddr).Port
	if err = checkMonitoring(c, home, state); err == nil || !strings.Contains(err.Error(), "port") {
		t.Fatalf("occupied port accepted: %v", err)
	}
	graf, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	c.GrafPort = graf.Addr().(*net.TCPAddr).Port
	graf.Close()
	l.Close()
	if _, err = monitorPlan(c, home, state); err != nil {
		t.Fatal(err)
	}
	if raw, err := os.ReadFile(pluginTargetsPath(state)); err != nil || string(raw) != "[]\n" {
		t.Fatal("first boot requires empty plugin discovery", err)
	}
	if err = pluginTargets([]string{"--plugin", "kitecache", "--state", state, "10.0.0.12:9108"}, &bytes.Buffer{}); err != nil {
		t.Fatal(err)
	}
	if _, err = monitorPlan(c, home, state); err != nil {
		t.Fatal(err)
	}
	// A restart reprovisions dashboards and scrape jobs but preserves the operator's target set.
	raw, err := os.ReadFile(pluginTargetsPath(state))
	if err != nil || !bytes.Contains(raw, []byte("10.0.0.12:9108")) {
		t.Fatal("plugin targets lost on restart", err)
	}
	ini, err := os.ReadFile(filepath.Join(state, "grafana.ini"))
	if err != nil || !bytes.Contains(ini, []byte("allow_embedding = true")) || !bytes.Contains(ini, []byte("http_addr = 127.0.0.1")) {
		t.Fatal("expected embedded loopback Grafana", err)
	}
	if !bytes.Contains(ini, []byte("\nroot_url = "+origin(c)+"/grafana/\n")) {
		t.Fatal("Grafana must serve the embedded dashboards at the public /grafana/ path")
	}
	cfg, err := os.ReadFile(filepath.Join(state, "prometheus.yml"))
	if err != nil {
		t.Fatal(err)
	}
	for _, required := range []string{"job_name: kytestore-plugin", "follow_redirects: false", "honor_timestamps: false", "file_sd_configs:", pluginTargetsPath(state), "regex: kytestore_kitecache_.+"} {
		if !bytes.Contains(cfg, []byte(required)) {
			t.Fatalf("missing %s from plugin scrape policy", required)
		}
	}
	for _, name := range []string{"cluster", "disks", "health", "control", "kitecache"} {
		raw, err := os.ReadFile(filepath.Join(state, "dashboard-files", name+".json"))
		if err != nil || !bytes.Contains(raw, []byte(`"url": "https://console.example/"`)) {
			t.Fatal("dashboard omitted the configured public console origin", name, err)
		}
		if (name == "disks" || name == "health") && !bytes.Contains(raw, []byte(`https://console.example/?disk=${__field.labels.kyte_disk}&tab=logs`)) {
			t.Fatal("disk log link resolves under the Grafana subpath", name)
		}
	}
	for _, category := range []string{"plugins", "alerting", "dashboards", "datasources"} {
		if info, err := os.Stat(filepath.Join(state, "provisioning", category)); err != nil || !info.IsDir() {
			t.Fatal("incomplete Grafana provisioning tree", category, err)
		}
	}
}

func TestConsoleWithGrafanaMounted(t *testing.T) {
	graf := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		fmt.Fprint(w, req.Method+" "+req.URL.Path)
	}))
	defer graf.Close()
	c := defaults()
	c.Monitoring = true
	c.GrafPort = graf.Listener.Addr().(*net.TCPAddr).Port
	handler := newConsole(c, Store{}).handler()
	for _, method := range []string{http.MethodGet, http.MethodPost} {
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, httptest.NewRequest(method, "/grafana/api/ds/query", nil))
		if response.Header().Get("X-Frame-Options") != "SAMEORIGIN" || response.Header().Get("Content-Security-Policy") != "frame-ancestors 'self'" {
			t.Fatal("external framing was not blocked")
		}
		if response.Code != 200 || response.Body.String() != method+" /grafana/api/ds/query" {
			t.Fatal(method, response.Code, response.Body.String())
		}
	}
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, httptest.NewRequest(http.MethodPost, "/", nil))
	if response.Code != http.StatusMethodNotAllowed {
		t.Fatal("static console accepted POST", response.Code)
	}
}
func sendFrame(conn net.Conn, fields ...string) {
	var f [frameSize]byte
	copy(f[:], strings.Join(fields, "\t"))
	conn.Write(f[:])
}
func TestInventoryPagesBindScope(t *testing.T) {
	for _, broken := range []bool{false, true} {
		t.Run(fmt.Sprint(broken), func(t *testing.T) {
			l, e := net.Listen("tcp", "127.0.0.1:0")
			if e != nil {
				t.Fatal(e)
			}
			defer l.Close()
			done := make(chan error, 1)
			go func() {
				for step := 0; step < 4; step++ {
					conn, e := l.Accept()
					if e != nil {
						done <- e
						return
					}
					f, e := readFrame(conn)
					if e != nil || len(f) != 7 || f[1] != "INVENTORY" || (step == 0 && f[6] != "0") || (step > 0 && f[6] != "7") || (step == 3 && f[3] != fmt.Sprintf("%032x", pageLimit)) {
						conn.Close()
						done <- fmt.Errorf("bad request %v (%v)", f, e)
						return
					}
					count := 0
					if step == 2 {
						count = pageLimit
					}
					if step == 3 {
						count = 1
					}
					scope := "7"
					if step == 3 && broken {
						scope = "8"
					}
					sendFrame(conn, wire, "INVENTORY_REPLY", "0", scope, fmt.Sprint(count), "ok")
					for i := 0; i < count; i++ {
						n := i + 1
						if step == 3 {
							n += pageLimit
						}
						sendFrame(conn, wire, "TARGET", strings.Repeat("a", 32), fmt.Sprintf("%032x", n), "127.0.0.1", "2", "", "2000000", "12", "active", "1")
					}
					conn.Close()
				}
				done <- nil
			}()
			cat, e := discover(context.Background(), l.Addr().String(), "")
			if broken {
				if e == nil || len(cat.Targets) != 0 {
					t.Fatal("mixed cluster or partial pages published")
				}
			} else if e != nil || len(cat.Targets) != pageLimit+1 {
				t.Fatal(len(cat.Targets), e)
			}
			if e = <-done; e != nil {
				t.Fatal(e)
			}
		})
	}
}

func TestSamplingUsesTheOwnerClockAndCoverage(t *testing.T) {
	const boot = "0123456789abcdef0123456789abcdef"
	var ownerTime atomic.Int64
	ownerTime.Store(1)
	sample := func(current bool) *httptest.Server {
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("X-Kyte-Dashboard-Instance", boot)
			fmt.Fprintf(w, `{"role":"ChunkServer","node_id":"%s","disk_id":"%s","sample_ms":%d,"sample_current":%t,"usable_bytes":4096,"used_bytes":0}`, boot, boot, ownerTime.Load(), current)
		}))
	}
	c := newConsole(defaults(), Store{})
	for _, fresh := range []bool{false, true} {
		server := sample(fresh)
		target := Target{Role: "cs", Node: boot, Disk: boot, Route: strings.TrimPrefix(server.URL, "http://") + "/" + boot, Expires: time.Now().Add(time.Minute)}
		c.install(Catalog{Cluster: "7", At: time.Now(), Targets: []Target{target}}, true)
		rows := c.collect(context.Background(), c.catalog, c.samples)
		if _, ok := rows[target.key()]; ok != fresh {
			t.Fatalf("owner freshness=%t, sampled=%t", fresh, ok)
		}
		if fresh {
			last := rows[target.key()]
			last.received = time.Now().Add(-time.Hour)
			c.samples = map[string]Sample{target.key(): last}
			repeated := c.collect(context.Background(), c.catalog, c.samples)[target.key()]
			if repeated.At != last.At || repeated.freshCapacity(time.Now(), c.freshnessWindow()) {
				t.Fatal("re-reading the same stalled owner sample renewed its capacity coverage")
			}
			ownerTime.Store(2)
			next := c.collect(context.Background(), c.catalog, c.samples)[target.key()]
			if !next.freshCapacity(time.Now(), c.freshnessWindow()) {
				t.Fatal("an advanced owner timestamp did not restore capacity coverage")
			}
		}
		server.Close()
	}
}
