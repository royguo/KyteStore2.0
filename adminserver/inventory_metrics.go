package main

import (
	"bufio"
	"fmt"
	"net/http"
	"time"
)

type leaseHistory struct {
	losses  uint64  // Observed live-to-expired transitions outside administrative offline periods.
	seconds float64 // Observed seconds at risk, measured between consecutive Coordinator directory snapshots.
}

func (c *Console) freshnessWindow() time.Duration {
	return max(15*time.Second, 3*time.Duration(c.config.Refresh)*time.Second)
}

func (c *Console) confirmed(cat Catalog, live bool, now time.Time) bool {
	return live && !cat.At.IsZero() && now.Before(cat.At.Add(c.freshnessWindow()))
}

// Charge an interval to disks that began it live. A directory gap, a new registration or either
// endpoint of a planned offline interval cannot establish a loss or contribute time at risk.
func nextLeaseHistory(old Catalog, index map[string]Target, history map[string]leaseHistory, next Catalog, continuous bool) map[string]leaseHistory {
	result := make(map[string]leaseHistory, len(history))
	interval := next.At.Sub(old.At).Seconds()
	for _, t := range next.Targets {
		if t.Role != "cs" || next.Cluster != old.Cluster {
			continue
		}
		h := history[t.Disk]
		prev, ok := index[t.key()]
		if continuous && interval > 0 && ok && prev.Policy != "offline" && t.Policy != "offline" && prev.Expires.After(old.At) {
			h.seconds += interval
			if !t.Expires.After(next.At) {
				h.losses++
			}
		}
		result[t.Disk] = h
	}
	return result
}

func (s Sample) freshCapacity(now time.Time, maxAge time.Duration) bool {
	return now.Before(s.received.Add(maxAge)) && s.Used != nil && s.Capacity != nil && *s.Capacity > 0 && *s.Used <= *s.Capacity
}

func indicator(value bool) int {
	if value {
		return 1
	}
	return 0
}

// A scrape reads immutable publications and performs no network or database I/O. Keep the last
// registered population available during discovery loss, and withdraw observations that require a live directory.
func (c *Console) inventoryMetrics(w http.ResponseWriter, _ *http.Request) {
	c.mu.RLock()
	cat, live, samples, history := c.catalog, c.live, c.samples, c.leases
	c.mu.RUnlock()
	now := time.Now()
	maxAge := c.freshnessWindow()
	live = c.confirmed(cat, live, now)
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	b := bufio.NewWriter(w)
	defer b.Flush()
	const prefix = "kytestore_admin_"
	for _, m := range [...]struct {
		name string // Family name without the common AdminServer prefix.
		kind string // Prometheus exposition type.
		help string // Meaning of one sample.
	}{
		{"inventory_live", "gauge", "Whether AdminServer has a recent confirmed Coordinator directory."},
		{"inventory_timestamp_seconds", "gauge", "Unix timestamp of the last complete Coordinator directory walk."},
		{"registered_targets", "gauge", "Registered processes in the last complete directory, by role."},
		{"live_targets", "gauge", "Processes with a currently valid lease in the latest confirmed directory, by role."},
		{"disk_registered", "gauge", "One per registered disk with its last Coordinator access policy."},
		{"disk_lease_live", "gauge", "Whether the disk lease is currently valid in the latest confirmed directory."},
		{"disk_lease_pending", "gauge", "Local deadline passed after the last confirmed directory walk, awaiting Coordinator confirmation."},
		{"disk_lease_losses_total", "counter", "Observed live-to-expired transitions outside administrative offline periods."},
		{"disk_observed_live_seconds_total", "counter", "Time between consecutive confirmed observations starting with a live disk, excluding offline policies."},
		{"disk_capacity_sampled", "gauge", "Whether a current lease has a recent valid physical capacity sample."},
		{"disk_usable_bytes", "gauge", "Usable backend bytes on a disk with a valid capacity sample."},
		{"disk_used_bytes", "gauge", "Allocated backend bytes on a disk with a valid capacity sample."},
	} {
		fmt.Fprintf(b, "# HELP %s%s %s\n# TYPE %s%s %s\n", prefix, m.name, m.help, prefix, m.name, m.kind)
	}
	scope := fmt.Sprintf("kyte_cluster=%q", cat.Cluster)
	fmt.Fprintf(b, "%sinventory_live{%s} %d\n", prefix, scope, indicator(live))
	if cat.Cluster == "" {
		return
	}
	fmt.Fprintf(b, "%sinventory_timestamp_seconds{%s} %d\n", prefix, scope, cat.At.Unix())
	var registered, active [3]int
	roles := [...]string{"cs", "ms", "coordinator"}
	for _, t := range cat.Targets {
		lease := t.Expires.After(now)
		for i, role := range roles {
			if t.Role == role {
				registered[i]++
				active[i] += indicator(lease)
				break
			}
		}
		if t.Role != "cs" {
			continue
		}
		disk := fmt.Sprintf("%s,kyte_node=%q,kyte_disk=%q", scope, t.Node, t.Disk)
		fmt.Fprintf(b, "%sdisk_registered{%s,policy=%q} 1\n", prefix, disk, t.Policy)
		if !live {
			continue
		}
		fmt.Fprintf(b, "%sdisk_lease_live{%s,policy=%q} %d\n", prefix, disk, t.Policy, indicator(lease))
		fmt.Fprintf(b, "%sdisk_lease_pending{%s,policy=%q} %d\n", prefix, disk, t.Policy, indicator(!lease && t.Expires.After(cat.At)))
		h := history[t.Disk]
		fmt.Fprintf(b, "%sdisk_lease_losses_total{%s} %d\n%sdisk_observed_live_seconds_total{%s} %g\n", prefix, disk, h.losses, prefix, disk, h.seconds)
		s := samples[t.key()]
		measured := t.Expires.After(now) && s.freshCapacity(now, maxAge)
		fmt.Fprintf(b, "%sdisk_capacity_sampled{%s} %d\n", prefix, disk, indicator(measured))
		if measured {
			fmt.Fprintf(b, "%sdisk_usable_bytes{%s} %d\n%sdisk_used_bytes{%s} %d\n", prefix, disk, *s.Capacity, prefix, disk, *s.Used)
		}
	}
	for i, role := range roles {
		fmt.Fprintf(b, "%sregistered_targets{%s,kyte_role=%q} %d\n", prefix, scope, role, registered[i])
		if live {
			fmt.Fprintf(b, "%slive_targets{%s,kyte_role=%q} %d\n", prefix, scope, role, active[i])
		}
	}
}
