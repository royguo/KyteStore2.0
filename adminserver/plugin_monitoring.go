package main

import (
	"encoding/json"
	"io"
	"net/http"
	"net/url"
)

// Keep the live view independent of Grafana startup. Only this fixed instant
// query reaches local Prometheus. Browser headers, URLs and query fields never
// reach application scrape endpoints.
const kiteCacheLabels = `job="kytestore-plugin",kyte_plugin="kitecache"`
const kiteCacheQuery = `{` + kiteCacheLabels + `,__name__=~"up|kytestore_kitecache_(` +
	`shard_count|bucket_count|assigned_shards|shard_assignment|active_writer|owned_buckets|read_only|follower|follower_views|follower_oldest_check_age_seconds|` +
	`follower_fallbacks_total|grant_losses_total|expired_keys_total|evicted_keys_total|cleaner_unlinked_total|cleaner_failures_total)"}` +
	` or kytestore_kitecache_requests_total{` + kiteCacheLabels + `,op="get",result=~"ok|miss"}` +
	` or kytestore_kitecache_requests_total{` + kiteCacheLabels + `,result="error"}` +
	// Keep only the immutable size for a recently lost target. An old assignment or grant
	// must never be used to count writers, even if every application has disappeared.
	` or (last_over_time(kytestore_kitecache_shard_count{` + kiteCacheLabels + `}[15m])` +
	` and on(instance) (up{` + kiteCacheLabels + `} == 0))`

func (c *Console) kiteCacheSamples(w http.ResponseWriter, r *http.Request) {
	select {
	case c.slots <- struct{}{}:
		defer func() { <-c.slots }()
	default:
		http.Error(w, "Diagnostic requests busy", http.StatusTooManyRequests)
		return
	}
	u := "http://" + loopback(c.config.PromPort) + "/api/v1/query?query=" + url.QueryEscape(kiteCacheQuery)
	req, err := http.NewRequestWithContext(r.Context(), http.MethodGet, u, nil)
	if err != nil {
		http.Error(w, "Invalid monitoring configuration", http.StatusInternalServerError)
		return
	}
	res, err := c.http.Do(req)
	if err != nil {
		http.Error(w, "Prometheus is starting or unavailable", http.StatusServiceUnavailable)
		return
	}
	defer res.Body.Close()
	const limit = 8 << 20
	b, err := io.ReadAll(io.LimitReader(res.Body, limit+1))
	if err != nil || len(b) > limit || res.StatusCode != http.StatusOK || !json.Valid(b) {
		http.Error(w, "Cannot read current KiteCache metrics", http.StatusBadGateway)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Write(b)
}
