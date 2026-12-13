package main

import (
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestObservedLeaseHistory(t *testing.T) {
	c := newConsole(defaults(), Store{})
	start := time.Now()
	publish := func(sec int, lease bool, policy string, confirmed bool) {
		at := start.Add(time.Duration(sec) * time.Second)
		expiry := at
		if lease {
			expiry = at.Add(time.Hour)
		}
		target := Target{Role: "cs", Node: "node", Disk: "disk", Expires: expiry, Policy: policy}
		c.install(Catalog{Cluster: "7", At: at, Targets: []Target{target}}, confirmed)
	}
	for _, step := range []struct {
		at        int     // Seconds since first observation.
		live      bool    // Observed lease at the current step.
		policy    string  // Coordinator policy in the current directory.
		directory bool    // True for a confirmed inventory publication.
		losses    uint64  // Expected live-to-expired events.
		seconds   float64 // Expected cumulative observable exposure.
	}{
		{0, false, "active", true, 0, 0}, {10, true, "active", true, 0, 0},
		{20, false, "active", true, 1, 10}, {30, false, "active", true, 1, 10},
		{40, true, "no-allocate", true, 1, 10}, {50, false, "no-allocate", true, 2, 20},
		{60, true, "active", true, 2, 20}, {70, false, "offline", true, 2, 20},
		{80, true, "offline", true, 2, 20}, {90, false, "active", true, 2, 20},
		{100, true, "active", true, 2, 20}, {110, true, "active", false, 2, 20},
		{120, false, "active", true, 2, 20}, {130, true, "active", true, 2, 20},
		{300, false, "active", true, 2, 20},
	} {
		publish(step.at, step.live, step.policy, step.directory)
		if h := c.leases["disk"]; h.losses != step.losses || h.seconds != step.seconds {
			t.Fatalf("at %ds: got %+v, want %d losses over %g seconds", step.at, h, step.losses, step.seconds)
		}
	}
}

func TestInventoryMetricCoverageAndStaleness(t *testing.T) {
	c := newConsole(defaults(), Store{})
	query := func() string {
		r := httptest.NewRecorder()
		c.handler().ServeHTTP(r, httptest.NewRequest("GET", "/metrics", nil))
		if r.Code != 200 || !strings.HasPrefix(r.Header().Get("Content-Type"), "text/plain") {
			t.Fatal(r.Result().Status, r.Header())
		}
		return r.Body.String()
	}
	if got := query(); !strings.Contains(got, "kytestore_admin_inventory_live{kyte_cluster=\"\"} 0\n") || strings.Contains(got, "disk_registered{") {
		t.Fatal("cold start advertised registered disks or a live directory")
	}
	now := time.Now()
	var disks []Target
	for _, disk := range []string{"empty", "stale", "missing", "invalid", "expired"} {
		target := Target{Role: "cs", Node: "n", Disk: disk, Expires: now.Add(time.Hour), Policy: "active",
			Route: "127.0.0.1:9200/" + strings.Repeat("a", 32)}
		if disk == "expired" {
			target.Expires = now
		}
		disks = append(disks, target)
	}
	cat := Catalog{Cluster: "7", At: now, Targets: disks}
	c.install(cat, true)
	zero, size := uint64(0), uint64(4096)
	c.samples["cs/empty"] = Sample{received: now, Used: &zero, Capacity: &size}
	c.samples["cs/stale"] = Sample{received: now.Add(-time.Hour), Used: &size, Capacity: &size}
	c.samples["cs/invalid"] = Sample{received: now, Used: &size, Capacity: &zero}
	c.samples["cs/expired"] = c.samples["cs/empty"]
	got := query()
	assert := func(fragment string) {
		t.Helper()
		if !strings.Contains(got, fragment+"\n") {
			t.Fatalf("missing metric %s", fragment)
		}
	}
	assert(`registered_targets{kyte_cluster="7",kyte_role="cs"} 5`)
	assert(`live_targets{kyte_cluster="7",kyte_role="cs"} 4`)
	assert(`disk_used_bytes{kyte_cluster="7",kyte_node="n",kyte_disk="empty"} 0`)
	if strings.Count(got, "disk_used_bytes{") != 1 || strings.Count(got, "disk_capacity_sampled{") != 5 {
		t.Fatal("missing, invalid, old or expired samples contributed to physical capacity")
	}
	targets := func() string {
		r := httptest.NewRecorder()
		c.handler().ServeHTTP(r, httptest.NewRequest("GET", "/api/v1/prometheus/targets", nil))
		if r.Code != 200 {
			t.Fatal("failed to retrieve scrape targets", r.Code)
		}
		return strings.TrimSpace(r.Body.String())
	}
	if strings.Count(targets(), `"kyte_disk"`) != 4 {
		t.Fatal("live routes missing before discovery loss")
	}
	for _, stale := range []bool{true, false} {
		cat.At = now.Add(-time.Hour)
		c.install(cat, stale)
		got = query()
		assert(`inventory_live{kyte_cluster="7"} 0`)
		assert(`registered_targets{kyte_cluster="7",kyte_role="cs"} 5`)
		if strings.Contains(got, "disk_lease_live{") || strings.Contains(got, "disk_lease_losses_total{") ||
			strings.Contains(got, "disk_capacity_sampled{") || strings.Contains(got, "live_targets{") {
			t.Fatal("historical directory exposed health or coverage as current")
		}
		if targets() != "[]" {
			t.Fatal("historical targets remained eligible for scraping")
		}
	}
	cat.At = time.Now()
	c.install(cat, true)
	got = query()
	assert(`inventory_live{kyte_cluster="7"} 1`)
	if strings.Count(targets(), `"kyte_disk"`) != 4 {
		t.Fatal("a fresh directory did not restore the eligible routes")
	}
}
