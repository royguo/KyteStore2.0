package main

import (
	"context"
	"encoding/json"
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

// A single sampler owns the round-robin cursor. Rechecking short leases
// never starts an additional set of workers or resets the sampling budget.
func (c *Console) runSampler(ctx context.Context) {
	ticker := time.NewTicker(c.interval())
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-c.resume:
			ticker.Reset(c.interval())
		case <-ticker.C:
		}
		c.sampleRound(ctx)
	}
}

func (c *Console) sampleRound(ctx context.Context) {
	c.mu.RLock()
	cat, original, previous, epoch := c.catalog, c.indexed, c.samples, c.interrupted
	live := c.confirmed(cat, c.live, time.Now())
	c.mu.RUnlock()
	if !live {
		return
	}
	sampling, cancel := context.WithTimeout(ctx, c.interval())
	samples := c.collect(sampling, cat, previous)
	cancel()
	c.publishMu.Lock()
	defer c.publishMu.Unlock()
	c.mu.RLock()
	index := c.indexed
	c.mu.RUnlock()
	now := time.Now()
	for key := range samples {
		if !sameOwner(original[key], index[key], now) {
			delete(samples, key)
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if epoch == c.interrupted && c.confirmed(c.catalog, c.live, time.Now()) {
		c.samples = samples
		c.invalidateLocked()
	}
}

func (c *Console) collect(ctx context.Context, cat Catalog, previous map[string]Sample) map[string]Sample {
	samples := make(map[string]Sample, len(cat.Targets))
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
			for original := range jobs {
				// A long sweep can outlive several leases. Use the renewed deadline
				// only for the same process, never follow a replacement mid-round.
				key := original.key()
				c.mu.RLock()
				t := c.indexed[key]
				now := time.Now()
				valid := c.confirmed(c.catalog, c.live, now) && sameOwner(original, t, now)
				c.mu.RUnlock()
				if !valid {
					continue
				}
				b, code, _, err := c.remote(ctx, t, "/api/status", 128<<10)
				var s Sample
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
		if t.Role == "cs" || t.Route == "" || !t.Expires.After(cat.At) {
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
		if t.Role != "cs" || t.Route == "" || !t.Expires.After(cat.At) {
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
