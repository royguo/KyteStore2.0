package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func testInventory(nodes, disks int, now time.Time) (Catalog, map[string]Sample) {
	cat := Catalog{Cluster: "7411", At: now}
	samples := map[string]Sample{}
	used, usable := uint64(2), uint64(10)
	// Deliberately interleave nodes. A page of 100 disk bindings cannot
	// supply even one complete node when the cluster has more than 100 nodes.
	for i := 0; i < nodes*disks; i++ {
		n := i % nodes
		t := Target{Role: "cs", Node: fmt.Sprintf("%032x", n+1), Disk: fmt.Sprintf("%032x", i+1),
			RPC: fmt.Sprintf("10.0.%d.%d:%d", n/254, n%254+1, 9100+i/nodes), Seen: now, Expires: now.Add(time.Minute),
			Policy: "active", Accepts: true, Route: "127.0.0.1:30000/00000000000000000000000000000000"}
		cat.Targets = append(cat.Targets, t)
		samples[t.key()] = Sample{Current: true, At: now.UnixMilli(), Role: "ChunkServer", Phase: "serving", Node: t.Node, Disk: t.Disk, Used: &used, Capacity: &usable, received: now}
	}
	for _, role := range []string{"coordinator", "ms"} {
		for i := 0; i < 3; i++ {
			cat.Targets = append(cat.Targets, Target{Role: role, RPC: fmt.Sprintf("127.0.0.1:%d", 8700+i), Seen: now, Expires: now.Add(time.Minute)})
		}
	}
	return cat, samples
}

func TestClusterGroupsBeforePagingAndFiltering(t *testing.T) {
	c := newConsole(defaults(), Store{})
	now := time.Now().UTC()
	cat, samples := testInventory(101, 3, now)
	first := cat.Targets[0]
	cat.Targets[0].Policy = "no-allocate"
	cat.Targets[101].Expires = now
	delete(samples, cat.Targets[202].key())
	c.install(cat, true)
	c.samples = samples
	c.invalidateLocked()
	published := c.snapshot()
	h := c.handler()
	get := func(query string) resultPage {
		t.Helper()
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("GET", "/api/v1/cluster?"+query, nil))
		var reply struct {
			resultPage
			Counts map[string]int
			Roles  map[string]totals
		}
		if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &reply) != nil {
			t.Fatal(query, w.Code, w.Body.String())
		}
		s := reply.Roles["cs"]
		if reply.Counts["nodes"] != 101 || reply.Counts["affected_nodes"] != 1 || s.Registered != 303 || s.Live != 302 ||
			s.Sampled != 301 || s.Used != 602 || s.Usable != 3010 || s.Paused != 1 || s.Unknown != 1 || s.Expired != 1 {
			t.Fatal(query, reply.Counts, s)
		}
		return reply.resultPage
	}
	p := get("view=nodes")
	if len(p.Nodes) != 100 || len(p.Catalog.Targets) != 0 || p.Matches != 101 || p.Nodes[0].Registered != 3 || p.Filtered.Registered != 303 {
		t.Fatal("node pagination", p.Matches, p.Filtered)
	}
	p = get("view=nodes&offset=100")
	if len(p.Nodes) != 1 || p.Nodes[0].Registered != 3 || p.Filtered.Sampled != 301 {
		t.Fatal("last page", p.Matches, p.Filtered)
	}
	for _, query := range []string{"view=nodes&q=" + cat.Targets[101].Disk, "view=nodes&state=issues", "view=nodes&state=paused", "role=cs&node=" + first.Node} {
		p = get(query)
		if p.Filtered.Registered != 3 || p.Filtered.Used != 2 || p.Filtered.Sampled != 1 {
			t.Fatal(query, p.Filtered)
		}
	}
	if p = get("role=cs&state=expired"); p.Matches != 1 || len(p.Samples) != 0 {
		t.Fatal(p)
	}
	if p = get("role=ms"); p.Matches != 3 || len(p.Catalog.Targets) != 3 {
		t.Fatal(p)
	}
	if p = get("view=summary"); len(p.Catalog.Targets)+len(p.Nodes)+len(p.Samples) != 0 {
		t.Fatal("leaked detail rows")
	}
	if c.snapshot() != published {
		t.Fatal("reads rebuilt the published inventory")
	}
	for _, q := range []string{"node=bad", "view=all", "view=nodes&role=coordinator", "state=other", "role=ms&state=missing", "role=coordinator&state=paused", "view=summary&offset=1", "offset=-1"} {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("GET", "/api/v1/cluster?"+q, nil))
		if w.Code != 400 {
			t.Fatal(q, w.Code)
		}
	}
}

func TestLocalDeadlineAndDiscoveryLoss(t *testing.T) {
	c := newConsole(defaults(), Store{})
	now := time.Now().UTC()
	cat, samples := testInventory(1, 1, now)
	disk := &cat.Targets[0]
	disk.Expires = now.Add(5 * time.Second)
	view := c.buildView(cat, samples, true, now)
	if view.until != disk.Expires || view.totals["cs"].Sampled != 1 {
		t.Fatal(view.until, view.totals)
	}
	next := c.buildView(cat, samples, true, disk.Expires)
	if s := next.totals["cs"]; s.Pending != 1 || s.Expired != 0 || s.Sampled != 0 || s.Live != 0 || s.Used != 0 {
		t.Fatal(s)
	}
	cat.At = disk.Expires
	if s := c.buildView(cat, samples, true, cat.At).totals["cs"]; s.Expired != 1 || s.Pending != 0 {
		t.Fatal(s)
	}
	disk.Expires = now.Add(time.Hour)
	s := c.buildView(cat, samples, true, now.Add(c.freshnessWindow())).totals["cs"]
	if s.Live != 1 || s.Sampled != 0 || s.Unknown != 1 {
		t.Fatal("stale owner", s)
	}
	if s := c.buildView(cat, samples, false, now).totals["cs"]; s != (totals{Registered: 1}) {
		t.Fatal("saved directory", s)
	}
	// The local deadline must withdraw both the proxy and scrape route
	// while pending, without charging a confirmed loss.
	cat.At = now.Add(-3 * time.Second)
	disk.Expires = now.Add(-time.Second)
	c.install(cat, true)
	for path, expect := range map[string]string{"/metrics": `kytestore_admin_disk_lease_pending{kyte_cluster="7411",kyte_node="` + disk.Node + `",kyte_disk="` + disk.Disk + `",policy="active"} 1`,
		"/api/v1/prometheus/targets": "[]", "/api/v1/process/cs/" + disk.Disk + "/status": "No current management route"} {
		w := httptest.NewRecorder()
		c.handler().ServeHTTP(w, httptest.NewRequest("GET", path, nil))
		if !strings.Contains(w.Body.String(), expect) {
			t.Fatal(path, w.Body.String())
		}
	}
	if c.leases[disk.Disk].losses != 0 {
		t.Fatal("charged an unconfirmed expiry")
	}
}

func TestSamplesNeverCrossProcessIdentity(t *testing.T) {
	c := newConsole(defaults(), Store{})
	cat, samples := testInventory(1, 1, time.Now().UTC())
	c.install(cat, true)
	c.samples = samples
	next := cat
	next.Targets = append([]Target(nil), cat.Targets...)
	next.Targets[0].Route = "127.0.0.1:30000/" + strings.Repeat("1", 32)
	c.install(next, true)
	if c.snapshot().totals["cs"].Sampled != 0 {
		t.Fatal("reused capacity across restarts")
	}
}

func BenchmarkInventoryPages(b *testing.B) {
	c := newConsole(defaults(), Store{})
	cat, samples := testInventory(2048, 8, time.Now().UTC())
	c.install(cat, true)
	c.samples = samples
	c.invalidateLocked()
	c.snapshot()
	for _, q := range []string{"view=summary", "view=nodes", "role=ms", "role=cs"} {
		b.Run(q, func(b *testing.B) {
			r := httptest.NewRequest(http.MethodGet, "/api/v1/cluster?"+q, nil)
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				c.summary(httptest.NewRecorder(), r)
			}
		})
	}
}
