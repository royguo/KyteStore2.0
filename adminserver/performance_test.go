package main

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestPerformanceScopeIdleAndFailure(t *testing.T) {
	var calls atomic.Int32
	prom := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		q := r.URL.Query().Get("query")
		if len(r.URL.Query()) != 1 || r.URL.Path != "/api/v1/query" || !strings.Contains(q, `kyte_cluster="7411"`) ||
			!strings.Contains(q, "sum by(le,operation)") || !strings.Contains(q, "[5m]") {
			t.Error("unexpected performance query", q)
		}
		switch calls.Load() {
		case 1:
			fmt.Fprint(w, `{"status":"success","data":{"resultType":"vector","result":[
				{"metric":{"stat":"up"},"value":[1,"2"]},
				{"metric":{"stat":"completed","operation":"read"},"value":[1,"0"]},
				{"metric":{"stat":"p99","operation":"read"},"value":[1,"NaN"]},
				{"metric":{"stat":"p99","operation":"append"},"value":[1,"0.003"]}
			]}}`)
		case 2:
			http.Error(w, "unavailable", 503)
		case 3:
			fmt.Fprint(w, `{"status":"success","data":{"resultType":"matrix"}}`)
		case 4:
			fmt.Fprint(w, strings.Repeat(" ", 40<<10))
		}
	}))
	defer prom.Close()
	cfg := defaults()
	cfg.Monitoring = true
	cfg.PromPort = prom.Listener.Addr().(*net.TCPAddr).Port
	c := newConsole(cfg, Store{})
	s, err := c.performanceAt(context.Background(), "7411")
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := s.Operations["read"]["p99"]; ok || len(s.Operations["read"]) != 1 || s.Scrapes["up"] != 2 || s.Operations["append"]["p99"] != 0.003 {
		t.Fatal(s)
	}
	if s.current("7412", s.At) != nil || s.current("7411", s.At.Add(3*performanceInterval)) != nil {
		t.Fatal("stale or unrelated performance published")
	}
	c.performance = s
	c.install(Catalog{Cluster: "7411", At: time.Now()}, true)
	for i := 0; i < 4; i++ {
		w := httptest.NewRecorder()
		c.summary(w, httptest.NewRequest(http.MethodGet, "/api/v1/cluster?view=summary&query=ignored", nil))
		if !strings.Contains(w.Body.String(), `"read":{"completed":0}`) || calls.Load() != 1 {
			t.Fatal("a page load queried Prometheus", w.Body.String())
		}
	}
	c.updatePerformance(context.Background(), "7411")
	if c.performance != nil || !c.promFailed || !c.snapshot().live {
		t.Fatal("a failed Prometheus query must withdraw only performance")
	}
	for range 2 {
		if _, err = c.performanceAt(context.Background(), "7411"); err == nil {
			t.Fatal("accepted an invalid response")
		}
	}
}
