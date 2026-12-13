package main

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestDirectoryFollowsShortLeasesIndependentlyOfSampling(t *testing.T) {
	now := time.Now()
	cat := Catalog{At: now, Targets: []Target{
		{Expires: now}, // Previously expired bindings must not spin the scheduler.
		{Expires: now.Add(120 * time.Second)},
	}}
	interval := newConsole(defaults(), Store{}).interval()
	if d := directoryDelay(cat, now, interval); d != 30*time.Second {
		t.Fatalf("default discovery delay = %v", d)
	}
	cat.Targets = append(cat.Targets, Target{Expires: now.Add(8 * time.Second)})
	for elapsed, want := range map[time.Duration]time.Duration{
		0: 4 * time.Second, 2 * time.Second: 3 * time.Second, 8 * time.Second: 250 * time.Millisecond,
	} {
		if d := directoryDelay(cat, now.Add(elapsed), interval); d != want {
			t.Errorf("elapsed=%v: recheck in %v, want %v", elapsed, d, want)
		}
	}
}

func TestRefreshDuringBlockedSample(t *testing.T) {
	for _, change := range []string{"renew", "restart", "move", "expired", "withdraw"} {
		t.Run(change, func(t *testing.T) {
			cat, _ := testInventory(1, 1, time.Now())
			cat.Targets = cat.Targets[:1]
			started, release := make(chan struct{}), make(chan struct{})
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				close(started)
				select {
				case <-release:
				case <-r.Context().Done():
					return
				}
				disk := cat.Targets[0]
				_, boot := disk.address()
				w.Header().Set("X-Kyte-Dashboard-Instance", boot)
				fmt.Fprintf(w, `{"role":"ChunkServer","node_id":"%s","disk_id":"%s","sample_ms":1,"sample_current":true,"usable_bytes":42,"used_bytes":2}`, disk.Node, disk.Disk)
			}))
			defer server.Close()
			cat.Targets[0].Route = strings.TrimPrefix(server.URL, "http://") + "/" + strings.Repeat("a", 32)
			c := newConsole(defaults(), Store{})
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			c.install(cat, true)
			<-c.resume
			done := make(chan struct{})
			go func() { c.sampleRound(ctx); close(done) }()
			select {
			case <-started:
			case <-ctx.Done():
				t.Fatal("status request did not start")
			}

			next := Catalog{Cluster: cat.Cluster, At: time.Now(), Targets: []Target{cat.Targets[0]}}
			next.Targets[0].Expires = next.At.Add(time.Minute)
			switch change {
			case "restart":
				next.Targets[0].Route = strings.TrimPrefix(server.URL, "http://") + "/" + strings.Repeat("b", 32)
			case "move":
				next.Targets[0].Node = strings.Repeat("c", 32)
			case "expired":
				next.Targets[0].Expires = next.At
			case "withdraw":
				c.withdraw("Coordinator unavailable")
			}
			c.install(next, true)
			if got := c.snapshot().cat.At; got != next.At {
				t.Fatal("blocked sampler delayed directory publication")
			}
			if (len(c.resume) != 0) != (change == "withdraw") {
				t.Fatal("only recovery should trigger another sampling round")
			}
			close(release)
			<-done
			if got := len(c.samples); (got == 1) != (change == "renew") {
				t.Fatalf("%s: %d samples survived a directory update", change, got)
			}
		})
	}
}
