package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

const performanceInterval = 15 * time.Second

type performanceSample struct {
	Cluster    string                        `json:"cluster"`
	At         time.Time                     `json:"at"`
	Operations map[string]map[string]float64 `json:"operations"` // Missing rates and idle quantiles stay absent.
	Scrapes    map[string]float64            `json:"scrapes"`
}

func (s *performanceSample) current(cluster string, now time.Time) *performanceSample {
	if s == nil || s.Cluster != cluster || now.Sub(s.At) >= 3*performanceInterval {
		return nil
	}
	return s
}

// Use one bounded instant query per collection interval, regardless of the
// number of open consoles. Only the cluster ID from discovery enters PromQL.
// Rate precedes aggregation so independent process restarts reset correctly.
func performanceQuery(cluster string) string {
	scope := fmt.Sprintf(`job="kytestore",kyte_role="cs",kyte_cluster=%q`, cluster)
	series := func(name string) string {
		return `rate(kytestore_chunkserver_` + name + `{` + scope + `,operation=~"read|append"}[5m])`
	}
	up := `up{` + scope + `}`
	var queries []string
	add := func(name, expr string) {
		queries = append(queries, `label_replace(`+expr+`, "stat", "`+name+`", "", "")`)
	}
	add("up", "sum("+up+")")
	add("advertised", "count("+up+")")
	add("bytes", "sum by(operation)("+series("io_bytes_total")+")")
	add("completed", "sum by(operation)("+series("completed_total")+")")
	add("failed", "sum by(operation)("+series("failed_total")+")")
	add("p99", "histogram_quantile(0.99, sum by(le,operation)("+series("request_duration_seconds_bucket")+"))")
	return strings.Join(queries, " or ")
}

func (c *Console) performanceAt(ctx context.Context, cluster string) (*performanceSample, error) {
	endpoint := "http://" + loopback(c.config.PromPort) + "/api/v1/query?query=" + url.QueryEscape(performanceQuery(cluster))
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, err
	}
	res, err := c.http.Do(req)
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()
	const limit = 32 << 10
	body, err := io.ReadAll(io.LimitReader(res.Body, limit+1))
	var reply struct {
		Status string
		Data   struct {
			ResultType string
			Result     []struct {
				Metric struct{ Stat, Operation string }
				Value  []json.RawMessage
			}
		}
	}
	if err != nil || res.StatusCode != http.StatusOK || len(body) > limit || json.Unmarshal(body, &reply) != nil ||
		reply.Status != "success" || reply.Data.ResultType != "vector" {
		return nil, errors.New("invalid Prometheus performance response")
	}
	s := &performanceSample{Cluster: cluster, At: time.Now().UTC(), Operations: map[string]map[string]float64{"read": {}, "append": {}}, Scrapes: make(map[string]float64)}
	for _, r := range reply.Data.Result {
		var raw string
		if len(r.Value) != 2 || json.Unmarshal(r.Value[1], &raw) != nil {
			return nil, errors.New("invalid Prometheus sample")
		}
		value, err := strconv.ParseFloat(raw, 64)
		if err != nil || math.IsNaN(value) || math.IsInf(value, 0) || value < 0 {
			continue
		}
		key := r.Metric.Stat
		if key == "up" || key == "advertised" {
			s.Scrapes[key] = value
		} else if op := s.Operations[r.Metric.Operation]; op != nil {
			op[key] = value
		}
	}
	return s, nil
}

func (c *Console) collectPerformance(ctx context.Context) {
	ticker := time.NewTicker(performanceInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			c.mu.RLock()
			cluster := c.catalog.Cluster
			c.mu.RUnlock()
			if cluster == "" {
				continue
			}
			c.updatePerformance(ctx, cluster)
		}
	}
}

func (c *Console) updatePerformance(ctx context.Context, cluster string) {
	s, err := c.performanceAt(ctx, cluster)
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.catalog.Cluster == cluster {
		c.performance, c.promFailed = s, err != nil
	}
}
