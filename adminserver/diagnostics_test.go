package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestDiagnosticRouteAndProxyAgree(t *testing.T) {
	const boot = "0123456789abcdef0123456789abcdef"
	var count atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		count.Add(1)
		w.Header().Set("X-Kyte-Dashboard-Instance", boot)
		fmt.Fprint(w, "diagnostic payload")
	}))
	defer server.Close()
	c := newConsole(defaults(), Store{})
	h := c.handler()
	now := time.Now().UTC()
	cat, _ := testInventory(1, 1, now)
	disk := &cat.Targets[0]
	disk.Route = strings.TrimPrefix(server.URL, "http://") + "/" + boot
	key := disk.key()
	get := func(path string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, path, nil))
		return w
	}
	check := func(status int, reason string) {
		t.Helper()
		start := count.Load()
		overview := get("/api/v1/cluster?view=summary&process=" + url.QueryEscape(key))
		var body struct{ Process routeStatus }
		if err := json.Unmarshal(overview.Body.Bytes(), &body); err != nil || count.Load() != start {
			t.Fatal("summary must not fetch process data", err)
		}
		if status == http.StatusOK {
			if body.Process.Instance != boot || body.Process.Problem != "" {
				t.Fatal(body.Process)
			}
		} else if body.Process.Instance != "" || !strings.Contains(body.Process.Problem, reason) {
			t.Fatal(reason, body.Process)
		}
		for _, kind := range []string{"status", "logs", "config", "metrics"} {
			w := get("/api/v1/process/" + key + "/" + kind)
			if w.Code != status {
				t.Fatal(kind, w.Code, w.Body.String())
			}
			if status != http.StatusOK {
				if !strings.Contains(w.Body.String(), reason) || count.Load() != start {
					t.Fatal("unavailable route fetched or mislabeled", w.Body.String())
				}
			} else if _, err := time.Parse(time.RFC3339Nano, w.Header().Get("X-Kyte-Received-At")); err != nil ||
				w.Header().Get("X-Kyte-Dashboard-Instance") != boot {
				t.Fatal("missing snapshot identity or timestamp", w.Header())
			}
		}
	}
	install := func() {
		// The console retains the input slice, so only mutate our own copy.
		next := cat
		next.Targets = append([]Target(nil), cat.Targets...)
		c.install(next, true)
	}
	install()
	check(200, "")
	c.withdraw("Coordinator unavailable")
	check(503, "directory unconfirmed")
	install()
	check(200, "")
	disk.Expires = now
	install()
	check(503, "lease expired")
	cat.At = now.Add(-time.Second)
	install()
	check(503, "awaiting lease confirmation")
	disk.Expires = now.Add(time.Minute)
	disk.Route = ""
	install()
	check(503, "dashboard disabled")
	cat.Targets = nil
	install()
	check(404, "no longer registered")
}

func TestProxyDiscardsResponseAfterRestart(t *testing.T) {
	c := newConsole(defaults(), Store{})
	cat, _ := testInventory(1, 1, time.Now())
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		next := cat
		next.Targets = append([]Target(nil), cat.Targets...)
		next.Targets[0].Route = "127.0.0.1:10000/" + strings.Repeat("b", 32)
		c.install(next, true)
		w.Header().Set("X-Kyte-Dashboard-Instance", strings.Repeat("a", 32))
		fmt.Fprint(w, "previous process metrics")
	}))
	defer server.Close()
	cat.Targets[0].Route = strings.TrimPrefix(server.URL, "http://") + "/" + strings.Repeat("a", 32)
	c.install(cat, true)
	w := httptest.NewRecorder()
	c.handler().ServeHTTP(w, httptest.NewRequest("GET", "/api/v1/process/"+cat.Targets[0].key()+"/metrics", nil))
	if w.Code != http.StatusConflict || strings.Contains(w.Body.String(), "previous process metrics") {
		t.Fatal(w.Code, w.Body.String())
	}
}
