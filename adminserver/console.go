package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
)

type Sample struct {
	Current  bool      `json:"sample_current"` // True while the owner has supplied a recent sample on its own clock.
	Phase    string    `json:"phase"`          // Lifecycle phase reported by this process.
	Node     string    `json:"node_id"`        // Node identity in the process snapshot.
	Disk     string    `json:"disk_id"`        // Disk identity in the process snapshot.
	Role     string    `json:"role"`           // Module which produced the sample.
	At       int64     `json:"sample_ms"`      // Unix milliseconds at collection.
	Used     *uint64   `json:"used_bytes"`     // Physical backend bytes in use or null when unknown.
	Capacity *uint64   `json:"usable_bytes"`   // Usable backend bytes or null when unknown.
	Free     *uint64   `json:"free_bytes"`     // Available backend bytes or null when unknown.
	received time.Time // Admin clock when the owner confirmed this sample was current.
}
type Console struct {
	config       Config                  // Validated deployment settings shared by all HTTP handlers.
	store        Store                   // Private PostgreSQL catalog for this deployment.
	http         *http.Client            // Bounded transport for read-only process requests.
	mu           sync.RWMutex            // Protects replacement of the advertised directory and samples.
	viewMu       sync.Mutex              // Only one request or timer rebuilds expired aggregates.
	view         *inventoryView          // Published page indexes and counts for one directory and sample set.
	revision     uint64                  // Reject a build overtaken by a new sample or discovery publication.
	performance  *performanceSample      // Optional, independent of inventory and on-demand diagnostics.
	promFailed   bool                    // A failed query withdraws old rates but leaves the directory available.
	catalog      Catalog                 // Last complete directory published to readers.
	indexed      map[string]Target       // Registry lookup by role and stable disk ID or service address.
	samples      map[string]Sample       // Immutable measurements from a bounded sampling round.
	leases       map[string]leaseHistory // Observed incidents and exposure by disk in the last complete directory.
	problem      string                  // Discovery or persistence failure visible alongside the last full catalog.
	live         bool                    // Only a complete live discovery authorizes forwarding to processes.
	nextSample   int                     // First target to consider on the next bounded sampling round.
	bootstrapped bool                    // Only the refresh goroutine reads and writes this field.
	slots        chan struct{}           // Upper bound on concurrent on-demand requests, independent from sampling.
}

func newConsole(c Config, s Store) *Console {
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.Proxy = nil
	tr.MaxConnsPerHost = 4
	return &Console{config: c, store: s, http: &http.Client{Timeout: 2 * time.Second, Transport: tr, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}, problem: "Waiting for PostgreSQL and RootServer", slots: make(chan struct{}, 16)}
}
func (c *Console) install(cat Catalog, live bool) {
	index := make(map[string]Target, len(cat.Targets))
	for _, t := range cat.Targets {
		index[t.key()] = t
	}
	// The refresh goroutine is the sole publisher. Build the next immutable view outside the lock so
	// a large inventory walk does not delay operator requests or Prometheus scrapes.
	c.mu.RLock()
	old, previous, history, samples, wasLive := c.catalog, c.indexed, c.leases, c.samples, c.live
	c.mu.RUnlock()
	leases := nextLeaseHistory(old, previous, history, cat, wasLive && live && cat.At.Sub(old.At) <= c.freshnessWindow())
	// Keep a completed sample visible during the next round only while its process identity and lease still match.
	carry := make(map[string]Sample)
	if live {
		now := time.Now()
		for key, s := range samples {
			if t, ok := index[key]; ok && previous[key].Route == t.Route && t.Expires.After(now) {
				carry[key] = s
			}
		}
	}
	c.mu.Lock()
	c.catalog = cat
	c.indexed = index
	c.leases = leases
	c.samples = carry
	c.live = live
	if live {
		c.problem = ""
	} else {
		c.problem = "Showing saved inventory while waiting for RootServer"
	}
	c.invalidateLocked()
	c.mu.Unlock()
	c.snapshot()
}
func (c *Console) remote(ctx context.Context, t Target, path string, limit int64) ([]byte, int, string, error) {
	if !t.Expires.After(time.Now()) || t.Route == "" {
		return nil, 0, "", errors.New("process lease expired or dashboard disabled")
	}
	a, instance := t.address()
	req, e := http.NewRequestWithContext(ctx, "GET", "http://"+a+path, nil)
	if e != nil {
		return nil, 0, "", e
	}
	res, e := c.http.Do(req)
	if e != nil {
		return nil, 0, "", errors.New("process dashboard unreachable")
	}
	defer res.Body.Close()
	if res.Header.Get("X-Kyte-Dashboard-Instance") != instance {
		return nil, 0, "", errors.New("process changed since inventory refresh")
	}
	b, e := io.ReadAll(io.LimitReader(res.Body, limit+1))
	if int64(len(b)) > limit {
		return nil, 0, "", errors.New("process response exceeds size limit")
	}
	return b, res.StatusCode, res.Header.Get("Content-Type"), e
}
func (c *Console) collect(ctx context.Context, cat Catalog) map[string]Sample {
	samples := make(map[string]Sample, len(cat.Targets))
	c.mu.RLock()
	previous := c.samples // install retained only matching process incarnations.
	c.mu.RUnlock()
	// A bounded round may not visit every disk. Retain unvisited samples
	// only until their original freshness deadline. A failed probe invalidates
	// its own sample immediately.
	for key, sample := range previous {
		if time.Since(sample.received) < c.freshnessWindow() {
			samples[key] = sample
		}
	}
	jobs := make(chan Target)
	var wg sync.WaitGroup
	var mu sync.Mutex
	for i := 0; i < c.config.Workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for t := range jobs {
				b, code, _, err := c.remote(ctx, t, "/api/status", 128<<10)
				var s Sample
				key := t.key()
				if err == nil && code == 200 && json.Unmarshal(b, &s) == nil && s.At != 0 && s.Current && s.Role == roleName(t.Role) && (t.Role != "cs" || (t.Disk == s.Disk && t.Node == s.Node)) {
					s.received = time.Now()
					// A reachable HTTP listener can keep serving a stalled owner's last publication.
					// Measure its age locally without comparing wall clocks on different machines.
					if last, ok := previous[key]; ok && last.At == s.At {
						s.received = last.received
					}
				}
				mu.Lock()
				if s.received.IsZero() {
					delete(samples, key)
				} else {
					samples[key] = s
				}
				mu.Unlock()
			}
		}()
	}
	// Prioritize the small control plane on every round. Resume the
	// potentially much larger CS sweep at the first unvisited binding.
	for _, t := range cat.Targets {
		if t.Role == "cs" || t.Route == "" || !t.Expires.After(time.Now()) {
			continue
		}
		select {
		case jobs <- t:
		case <-ctx.Done():
			close(jobs)
			wg.Wait()
			return samples
		}
	}
	start := c.nextSample
send:
	for i := 0; i < len(cat.Targets); i++ {
		pos := (start + i) % len(cat.Targets)
		t := cat.Targets[pos]
		c.nextSample = pos
		if t.Role != "cs" || t.Route == "" || !t.Expires.After(time.Now()) {
			continue
		}
		select {
		case jobs <- t:
			c.nextSample = (pos + 1) % len(cat.Targets)
		case <-ctx.Done():
			break send
		}
	}
	close(jobs)
	wg.Wait()
	return samples
}
func roleName(s string) string {
	switch s {
	case "rs":
		return "RootServer"
	case "ms":
		return "MetaServer"
	case "cs":
		return "ChunkServer"
	}
	return ""
}
func (c *Console) bootstrap(ctx context.Context) error {
	if c.bootstrapped {
		return nil
	}
	deadline, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	cat, e := c.store.load(deadline)
	if e != nil {
		return catalogError("admin catalog unavailable", e)
	}
	if cat.Cluster != "" {
		c.install(cat, false)
	}
	c.bootstrapped = true
	return nil
}

func (c *Console) refresh(ctx context.Context) error {
	if err := c.bootstrap(ctx); err != nil {
		return err
	}
	c.mu.RLock()
	scope := c.catalog.Cluster
	c.mu.RUnlock()
	var cat Catalog
	var e error
	for _, seed := range c.config.Roots {
		cat, e = discover(ctx, seed, scope)
		if e == nil {
			break
		}
	}
	if e != nil {
		return fmt.Errorf("RootServer inventory unavailable: %w", e)
	}
	deadline, cancel := context.WithTimeout(ctx, 5*time.Second)
	e = c.store.save(deadline, cat)
	cancel()
	if e != nil {
		return catalogError("cannot save complete inventory", e)
	}
	c.install(cat, true)
	sampling, cancel := context.WithTimeout(ctx, time.Duration(c.config.Refresh)*time.Second)
	samples := c.collect(sampling, cat)
	cancel()
	c.mu.Lock()
	c.samples = samples
	c.invalidateLocked()
	c.mu.Unlock()
	c.snapshot()
	return nil
}
func (c *Console) run(ctx context.Context) {
	var last string
	for ctx.Err() == nil {
		e := c.refresh(ctx)
		delay := time.Duration(c.config.Refresh) * time.Second
		if e != nil && ctx.Err() == nil {
			c.mu.Lock()
			c.problem = e.Error()
			c.live = false
			c.invalidateLocked()
			c.mu.Unlock()
			c.snapshot()
			if last != e.Error() {
				log.Printf("inventory refresh: %v", e)
				last = e.Error()
			}
			if delay > 5*time.Second {
				delay = 5 * time.Second
			}
		} else if last != "" {
			log.Print("inventory refresh recovered")
			last = ""
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
		}
	}
}
func (c *Console) process(w http.ResponseWriter, r *http.Request) {
	role, key, kind := r.PathValue("role"), r.PathValue("key"), r.PathValue("kind")
	paths := map[string]string{"status": "/api/status", "config": "/api/config", "metrics": "/metrics", "logs": "/api/logs"}
	path, ok := paths[kind]
	if !ok {
		http.NotFound(w, r)
		return
	}
	after := r.URL.Query().Get("before")
	if after != "" {
		if kind != "logs" || len(after) > 2048 || strings.Trim(after, "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789.-=_;:") != "" {
			http.Error(w, "invalid log cursor", 400)
			return
		}
		path += "?before=" + after
	}
	c.mu.RLock()
	t, ok := c.indexed[role+"/"+key]
	live := c.confirmed(c.catalog, c.live, time.Now())
	c.mu.RUnlock()
	if !ok {
		http.NotFound(w, r)
		return
	}
	if !live || !t.Expires.After(time.Now()) || t.Route == "" {
		http.Error(w, "No current management route", 503)
		return
	}
	if kind == "logs" && after != "" {
		_, boot := t.address()
		if r.URL.Query().Get("instance") != boot {
			http.Error(w, "Log source restarted. Refresh the tail.", 409)
			return
		}
	}
	select {
	case c.slots <- struct{}{}:
		defer func() { <-c.slots }()
	default:
		http.Error(w, "Diagnostic requests busy", 429)
		return
	}
	b, code, typ, e := c.remote(r.Context(), t, path, 2<<20)
	if e != nil {
		http.Error(w, e.Error(), 502)
		return
	}
	if kind == "logs" {
		_, boot := t.address()
		w.Header().Set("X-Kyte-Dashboard-Instance", boot)
	}
	w.Header().Set("Content-Type", typ)
	w.WriteHeader(code)
	w.Write(b)
}
func sendJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(v)
}
func (c *Console) targets(w http.ResponseWriter, r *http.Request) {
	c.mu.RLock()
	cat, live := c.catalog, c.live
	c.mu.RUnlock()
	// An HTTP-SD client retains the previous list after a 503. Withdraw its targets explicitly on discovery loss.
	if !c.confirmed(cat, live, time.Now()) {
		sendJSON(w, []any{})
		return
	}
	type group struct {
		Targets []string          `json:"targets"`
		Labels  map[string]string `json:"labels"`
	}
	groups := []group{}
	for _, t := range cat.Targets {
		if t.Route == "" || !t.Expires.After(time.Now()) {
			continue
		}
		a, boot := t.address()
		endpoint := t.RPC
		if endpoint == "" {
			endpoint = t.RDMA
		}
		groups = append(groups, group{[]string{a}, map[string]string{"kyte_cluster": cat.Cluster, "kyte_role": t.Role, "kyte_node": t.Node, "kyte_disk": t.Disk, "instance": endpoint, "__param_instance": boot}})
	}
	sendJSON(w, groups)
}
func origin(c Config) string {
	if c.PublicURL != "" {
		return strings.TrimRight(c.PublicURL, "/")
	}
	host := c.Listen
	if strings.HasPrefix(host, "0.0.0.0:") {
		host = strings.Replace(host, "0.0.0.0", "127.0.0.1", 1)
	}
	return (&url.URL{Scheme: "http", Host: host}).String()
}
