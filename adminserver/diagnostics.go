package main

import (
	"net/http"
	"strings"
	"time"
)

type routeStatus struct {
	Instance string `json:"instance,omitempty"` // Boot ID of the currently authorized dashboard.
	Problem  string `json:"problem,omitempty"`  // Operator guidance when this route cannot be used.
	code     int    // HTTP failure code for an attempted diagnostic request.
}

// The summary and the proxy share one lease decision. Checking a selected
// process on an overview refresh never fetches logs, config or metrics.
func (c *Console) managementRoute(key string) (Target, routeStatus) {
	c.mu.RLock()
	t, ok := c.indexed[key]
	now := time.Now()
	confirmed := c.confirmed(c.catalog, c.live, now)
	observed := c.catalog.At
	c.mu.RUnlock()
	var problem string
	switch {
	case !confirmed:
		problem = "Coordinator directory unconfirmed"
	case !ok:
		return Target{}, routeStatus{Problem: "Process no longer registered", code: http.StatusNotFound}
	case !t.Expires.After(now):
		problem = "process lease expired"
		if t.Expires.After(observed) {
			problem = "awaiting lease confirmation from Coordinator"
		}
	case t.Route == "":
		problem = "process dashboard disabled"
	default:
		_, boot := t.address()
		return t, routeStatus{Instance: boot}
	}
	return Target{}, routeStatus{Problem: "No current management route: " + problem, code: http.StatusServiceUnavailable}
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
	lookup := role + "/" + key
	t, route := c.managementRoute(lookup)
	if route.Problem != "" {
		http.Error(w, route.Problem, route.code)
		return
	}
	if kind == "logs" && after != "" && r.URL.Query().Get("instance") != route.Instance {
		http.Error(w, "Log source restarted. Refresh the tail.", http.StatusConflict)
		return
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
	// The process or its authority may have changed while reading the body.
	current, latest := c.managementRoute(lookup)
	if latest.Problem != "" {
		http.Error(w, latest.Problem, latest.code)
		return
	}
	if !sameOwner(t, current, time.Now()) {
		http.Error(w, "Process changed during the request. Refresh the page.", http.StatusConflict)
		return
	}
	w.Header().Set("X-Kyte-Dashboard-Instance", route.Instance)
	w.Header().Set("X-Kyte-Received-At", time.Now().UTC().Format(time.RFC3339Nano))
	w.Header().Set("Content-Type", typ)
	w.WriteHeader(code)
	w.Write(b)
}
