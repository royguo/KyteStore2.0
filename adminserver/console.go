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

type Console struct {
	config       Config                  // Validated deployment settings shared by all HTTP handlers.
	store        Store                   // Private PostgreSQL catalog for this deployment.
	http         *http.Client            // Bounded transport for read-only process requests.
	mu           sync.RWMutex            // Protects replacement of the advertised directory and samples.
	publishMu    sync.Mutex              // Serialize sample reconciliation with directory replacement, never network I/O.
	resume       chan struct{}           // Start a sampling cycle on first discovery or recovery.
	interrupted  uint64                  // Count directory outages so late probes cannot cross a gap in authority.
	lastSaved    time.Time               // Last successful PostgreSQL checkpoint, owned by discovery.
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
	return &Console{
		config: c, store: s, problem: "Waiting for PostgreSQL and RootServer",
		http: &http.Client{
			Timeout: 2 * time.Second, Transport: tr,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
		slots: make(chan struct{}, 16), resume: make(chan struct{}, 1),
	}
}
func (c *Console) install(cat Catalog, live bool) {
	index := make(map[string]Target, len(cat.Targets))
	for _, t := range cat.Targets {
		index[t.key()] = t
	}
	// Reconcile immutable maps without holding the HTTP readers' lock.
	c.publishMu.Lock()
	c.mu.RLock()
	old, previous, history, samples, wasLive := c.catalog, c.indexed, c.leases, c.samples, c.live
	c.mu.RUnlock()
	leases := nextLeaseHistory(old, previous, history, cat, wasLive && live && cat.At.Sub(old.At) <= c.freshnessWindow())
	carry := make(map[string]Sample, len(samples))
	if live && wasLive {
		now := time.Now()
		for key, s := range samples {
			if sameOwner(previous[key], index[key], now) {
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
	c.publishMu.Unlock()
	if live && !wasLive {
		select {
		case c.resume <- struct{}{}:
		default:
		}
	}
}

func sameOwner(old, current Target, now time.Time) bool {
	return old.Route != "" && old.Route == current.Route && old.Node == current.Node && current.Expires.After(now)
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
	// The first complete discovery binds the database to this cluster.
	// Short leases may require more RS walks, but need no extra PG writes.
	if time.Since(c.lastSaved) >= c.interval() {
		deadline, cancel := context.WithTimeout(ctx, 5*time.Second)
		e = c.store.save(deadline, cat)
		cancel()
		if e != nil {
			return catalogError("cannot save complete inventory", e)
		}
		c.lastSaved = time.Now()
	}
	c.install(cat, true)
	return nil
}

func (c *Console) interval() time.Duration {
	return time.Duration(c.config.Refresh) * time.Second
}

// Recheck halfway to the earliest live deadline. Account for the walk and
// checkpoint time and bound retries when a lease is about to expire.
func directoryDelay(cat Catalog, now time.Time, interval time.Duration) time.Duration {
	delay := interval
	for _, t := range cat.Targets {
		if t.Expires.After(cat.At) {
			delay = min(delay, t.Expires.Sub(now)/2)
		}
	}
	return max(250*time.Millisecond, delay)
}

func (c *Console) withdraw(problem string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.problem = problem
	c.live = false
	c.interrupted++
	c.samples = nil
	c.invalidateLocked()
}

func (c *Console) run(ctx context.Context) {
	var last string
	for ctx.Err() == nil {
		err := c.refresh(ctx)
		if ctx.Err() != nil {
			return
		}
		delay := min(c.interval(), 5*time.Second)
		if err != nil {
			c.withdraw(err.Error())
			if last != err.Error() {
				log.Printf("inventory refresh: %v", err)
				last = err.Error()
			}
		} else {
			delay = directoryDelay(c.catalog, time.Now(), c.interval())
			if last != "" {
				log.Print("inventory refresh recovered")
				last = ""
			}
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
