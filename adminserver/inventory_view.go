package main

import (
	"context"
	"net"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"
)

// Group by persistent node ID, never by address or by a page of CS processes.
// All byte sums refer to the same set of valid physical measurements.
type totals struct {
	Registered int    `json:"registered"`
	Live       int    `json:"live"`
	Expired    int    `json:"expired"`
	Pending    int    `json:"pending"`
	Serving    int    `json:"serving"`
	Unknown    int    `json:"unknown"`
	Sampled    int    `json:"sampled"`
	Used       uint64 `json:"used_bytes"`
	Usable     uint64 `json:"usable_bytes"`
	Paused     int    `json:"paused"`
	Offline    int    `json:"offline"`
	Issues     int    `json:"issues"`
}

func (s *totals) add(t totals) {
	s.Registered += t.Registered
	s.Live += t.Live
	s.Expired += t.Expired
	s.Pending += t.Pending
	s.Serving += t.Serving
	s.Unknown += t.Unknown
	s.Sampled += t.Sampled
	s.Used += t.Used
	s.Usable += t.Usable
	s.Paused += t.Paused
	s.Offline += t.Offline
	s.Issues += t.Issues
}

type nodeSummary struct {
	Node string    `json:"node"`
	Host string    `json:"host"`
	Seen time.Time `json:"seen"`
	totals
	disks []int
}

type inventoryView struct {
	cat      Catalog
	samples  map[string]Sample
	live     bool
	until    time.Time
	at       time.Time
	totals   map[string]totals
	byRole   map[string][]int
	byNode   map[string]*nodeSummary
	nodes    []*nodeSummary
	affected int
}

func (v *inventoryView) expire(at time.Time) {
	if at.After(v.at) && (v.until.IsZero() || at.Before(v.until)) {
		v.until = at
	}
}

// An expired local deadline withdraws the route immediately. Only a complete
// Coordinator observation can confirm the expiry. A saved directory supplies no health.
func measure(t Target, sample Sample, live bool, now, observed time.Time, maxAge time.Duration) totals {
	s := totals{Registered: 1}
	if t.Policy == "offline" {
		s.Offline = 1
	}
	if !live {
		return s
	}
	if !t.Expires.After(now) {
		if t.Expires.After(observed) {
			s.Pending = 1
		} else {
			s.Expired = 1
		}
	} else {
		s.Live = 1
		if !sample.received.Add(maxAge).After(now) {
			s.Unknown = 1
		} else if sample.Phase == "serving" {
			s.Serving = 1
		}
		if t.Role == "cs" {
			if s.Offline == 0 && (t.Policy == "no-allocate" || !t.Accepts) {
				s.Paused = 1
			}
			if sample.freshCapacity(now, maxAge) {
				s.Sampled, s.Used, s.Usable = 1, *sample.Used, *sample.Capacity
			}
		}
	}
	if s.Offline == 0 && (s.Serving == 0 || (t.Role == "cs" && s.Sampled == 0)) {
		s.Issues = 1
	}
	return s
}

func (c *Console) buildView(cat Catalog, samples map[string]Sample, live bool, now time.Time) *inventoryView {
	v := &inventoryView{
		cat: cat, samples: samples, live: c.confirmed(cat, live, now), at: now,
		totals: map[string]totals{"cs": {}, "ms": {}, "coordinator": {}}, byRole: make(map[string][]int), byNode: make(map[string]*nodeSummary),
	}
	age := c.freshnessWindow()
	if v.live {
		v.expire(cat.At.Add(age))
	}
	for i, t := range cat.Targets {
		sample := samples[t.key()]
		if v.live {
			v.expire(t.Expires)
			if t.Expires.After(now) {
				v.expire(sample.received.Add(age))
			}
		}
		s := measure(t, sample, v.live, now, cat.At, age)
		role := v.totals[t.Role]
		role.add(s)
		v.totals[t.Role] = role
		v.byRole[t.Role] = append(v.byRole[t.Role], i)
		if t.Role != "cs" {
			continue
		}
		n := v.byNode[t.Node]
		if n == nil {
			n = &nodeSummary{Node: t.Node}
			v.byNode[t.Node] = n
			v.nodes = append(v.nodes, n)
		}
		n.disks = append(n.disks, i)
		if n.Issues == 0 && s.Issues > 0 {
			v.affected++
		}
		n.add(s)
		if n.Host == "" || t.Seen.After(n.Seen) {
			a := t.RPC
			if a == "" {
				a = t.RDMA
			}
			if host, _, err := net.SplitHostPort(a); err == nil {
				n.Host = host
			}
		}
		if t.Seen.After(n.Seen) {
			n.Seen = t.Seen
		}
	}
	sort.Slice(v.nodes, func(i, j int) bool { return v.nodes[i].Node < v.nodes[j].Node })
	return v
}

func (c *Console) invalidateLocked() {
	c.revision++
	c.view = nil
}

// Refresh, sampling and the expiry timer publish immutable views. A request
// between a deadline and the next timer tick also observes that deadline.
// Never hold the directory lock while grouping or sorting a large cluster.
func (c *Console) snapshot() *inventoryView {
	c.mu.RLock()
	cached := c.view
	c.mu.RUnlock()
	if cached != nil && (cached.until.IsZero() || time.Now().Before(cached.until)) {
		return cached
	}
	c.viewMu.Lock()
	defer c.viewMu.Unlock()
	for {
		c.mu.RLock()
		v, cat, samples, live, rev := c.view, c.catalog, c.samples, c.live, c.revision
		c.mu.RUnlock()
		now := time.Now().UTC()
		if v != nil && (v.until.IsZero() || now.Before(v.until)) {
			return v
		}
		v = c.buildView(cat, samples, live, now)
		c.mu.Lock()
		if rev == c.revision {
			c.view = v
			c.mu.Unlock()
			return v
		}
		c.mu.Unlock()
	}
}

func (c *Console) expireViews(ctx context.Context) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			c.snapshot()
		case <-ctx.Done():
			return
		}
	}
}

type directoryFilter struct {
	role, query, node, state, mode string
	offset                         int
}

const pageSize = 100

func (f directoryFilter) accepts(s totals) bool {
	switch f.state {
	case "issues":
		return s.Issues > 0
	case "pending":
		return s.Pending > 0
	case "expired":
		return s.Expired > 0
	case "missing":
		return s.Live > s.Sampled
	case "paused":
		return s.Paused > 0
	case "offline":
		return s.Offline > 0
	case "unavailable":
		return s.Live > s.Serving
	}
	return true
}

func (f directoryFilter) matches(t Target) bool {
	return f.query == "" || strings.Contains(t.Node, f.query) || strings.Contains(t.Disk, f.query) ||
		strings.Contains(t.RPC, f.query) || strings.Contains(t.RDMA, f.query) ||
		strings.Contains(strings.ToLower(roleName(t.Role)), f.query)
}

func (f directoryFilter) valid() bool {
	switch f.state {
	case "missing", "paused", "offline":
		if f.role != "" && f.role != "cs" {
			return false
		}
	case "", "issues", "expired", "pending", "unavailable":
	default:
		return false
	}
	if f.offset < 0 || len(f.query) > 128 || (f.role != "" && roleName(f.role) == "") {
		return false
	}
	if f.mode == "nodes" {
		return f.node == "" && (f.role == "" || f.role == "cs")
	}
	if f.mode == "summary" {
		return f.node == "" && f.role == "" && f.state == "" && f.query == "" && f.offset == 0
	}
	return f.mode == "" && (f.node == "" || (id(f.node) && (f.role == "" || f.role == "cs")))
}

type resultPage struct {
	Catalog  Catalog           `json:"catalog"`
	Samples  map[string]Sample `json:"samples"`
	Nodes    []*nodeSummary    `json:"nodes"`
	Matches  int               `json:"matches"`
	Filtered totals            `json:"filtered"`
}

func (v *inventoryView) page(f directoryFilter, age time.Duration) resultPage {
	p := resultPage{Catalog: Catalog{Cluster: v.cat.Cluster, At: v.cat.At, Targets: []Target{}}, Samples: make(map[string]Sample), Nodes: []*nodeSummary{}}
	if f.mode == "summary" {
		return p
	}
	unfiltered := f.query == "" && f.state == ""
	if f.mode == "nodes" {
		if unfiltered {
			p.Matches = len(v.nodes)
			p.Filtered = v.totals["cs"]
			if f.offset < p.Matches {
				p.Nodes = v.nodes[f.offset:min(p.Matches, f.offset+pageSize)]
			}
			return p
		}
		for _, n := range v.nodes {
			if !f.accepts(n.totals) {
				continue
			}
			if f.query != "" && !strings.Contains(n.Node, f.query) && !strings.Contains(n.Host, f.query) {
				found := false
				for _, i := range n.disks {
					if f.matches(v.cat.Targets[i]) {
						found = true
						break
					}
				}
				if !found {
					continue
				}
			}
			if p.Matches >= f.offset && len(p.Nodes) < pageSize {
				p.Nodes = append(p.Nodes, n)
			}
			p.Filtered.add(n.totals)
			p.Matches++
		}
		return p
	}

	// Use the published role/node indexes for routine paging. Free text
	// searches scan only that scope. Filtered totals include off-page rows.
	var indexes []int
	count := len(v.cat.Targets)
	if f.node != "" {
		n := v.byNode[f.node]
		if n == nil {
			return p
		}
		indexes, count, p.Filtered = n.disks, len(n.disks), n.totals
	} else if f.role != "" {
		indexes = v.byRole[f.role]
		count, p.Filtered = len(indexes), v.totals[f.role]
	} else {
		for _, s := range v.totals {
			p.Filtered.add(s)
		}
	}
	first, end := 0, count
	if unfiltered {
		p.Matches = count
		first = min(count, f.offset)
		end = min(count, first+pageSize)
	} else {
		p.Filtered = totals{}
	}
	for i := first; i < end; i++ {
		pos := i
		if indexes != nil {
			pos = indexes[i]
		}
		t := v.cat.Targets[pos]
		if !f.matches(t) {
			continue
		}
		key := t.key()
		sample := v.samples[key]
		if !unfiltered {
			s := measure(t, sample, v.live, v.at, v.cat.At, age)
			if !f.accepts(s) {
				continue
			}
			p.Filtered.add(s)
			p.Matches++
			if p.Matches <= f.offset || len(p.Catalog.Targets) >= pageSize {
				continue
			}
		}
		p.Catalog.Targets = append(p.Catalog.Targets, t)
		if v.live && t.Expires.After(v.at) && sample.received.Add(age).After(v.at) {
			p.Samples[key] = sample
		}
	}
	return p
}

func (c *Console) summary(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	f := directoryFilter{role: q.Get("role"), query: strings.ToLower(q.Get("q")), node: q.Get("node"), state: q.Get("state"), mode: q.Get("view")}
	var err error
	if q.Get("offset") != "" {
		f.offset, err = strconv.Atoi(q.Get("offset"))
	}
	if err != nil || !f.valid() {
		http.Error(w, "invalid directory filter", http.StatusBadRequest)
		return
	}
	v := c.snapshot()
	page := v.page(f, c.freshnessWindow())
	c.mu.RLock()
	problem, performance, failed := c.problem, c.performance, c.promFailed
	c.mu.RUnlock()
	if !v.live && problem == "" {
		problem = "Waiting for a current Coordinator directory"
	}
	cs := v.totals["cs"]
	counts := map[string]int{"nodes": len(v.nodes), "cs": cs.Registered, "coordinator": v.totals["coordinator"].Registered, "ms": v.totals["ms"].Registered,
		"live_disks": cs.Live, "sampled_disks": cs.Sampled, "affected_nodes": v.affected}
	var route *routeStatus
	if key := q.Get("process"); key != "" && f.mode == "summary" {
		_, current := c.managementRoute(key)
		route = &current
	}
	sendJSON(w, map[string]any{"process": route, "catalog": page.Catalog, "samples": page.Samples, "nodes": page.Nodes, "filtered": page.Filtered,
		"counts": counts, "used_bytes": cs.Used, "usable_bytes": cs.Usable, "roles": v.totals, "matches": page.Matches,
		"page_size": pageSize, "problem": problem, "live": v.live, "monitoring": c.config.Monitoring, "now": time.Now().UTC(),
		"as_of": v.at, "performance_unavailable": failed, "performance": performance.current(v.cat.Cluster, time.Now())})
}
