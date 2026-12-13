package main

import (
	"bytes"
	"context"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

//go:embed monitoring/*.json
var dashboards embed.FS

func loopback(port int) string { return net.JoinHostPort("127.0.0.1", strconv.Itoa(port)) }
func localConsole(listen string) string {
	host, port, _ := net.SplitHostPort(listen)
	if host == "0.0.0.0" {
		host = "127.0.0.1"
	} else if host == "::" {
		host = "::1"
	}
	return "http://" + net.JoinHostPort(host, port)
}

type child struct {
	name   string   // Component name used in supervisor messages.
	binary string   // Absolute packaged executable.
	args   []string // Static command arguments; secrets are held in the private configuration file.
}

func monitorPaths(root string) (prom, grafHome, graf string) {
	prom = filepath.Join(root, "monitoring", "prometheus", "prometheus")
	grafHome = filepath.Join(root, "monitoring", "grafana")
	graf = filepath.Join(grafHome, "bin", "grafana")
	return
}

func checkMonitoring(c Config, root, state string) error {
	prom, _, graf := monitorPaths(root)
	for _, file := range []string{prom, graf} {
		s, e := os.Stat(file)
		if e != nil || !s.Mode().IsRegular() || s.Mode()&0111 == 0 {
			return errors.New("monitoring binaries missing; install the --with-monitoring package")
		}
	}
	// Check the configured ports before exposing the proxy or launching children that would repeatedly fail to bind.
	for _, port := range []int{c.PromPort, c.GrafPort} {
		listener, err := net.Listen("tcp4", loopback(port))
		if err != nil {
			return fmt.Errorf("monitoring port %d is unavailable: %w", port, err)
		}
		listener.Close()
	}
	for _, s := range []string{c.Postgres, state, origin(c)} {
		if strings.ContainsAny(s, "\r\n") || strings.Contains(s, "\"\"\"") {
			return errors.New("invalid monitoring setting")
		}
	}
	return nil
}

func monitorPlan(c Config, root, state string) ([]child, error) {
	prom, grafHome, graf := monitorPaths(root)
	// Provision a named data source and a versioned dashboard before starting either child.
	configDir := filepath.Join(state, "provisioning")
	for _, sub := range []string{"prometheus", "grafana", "plugins", "plugin-targets", "dashboard-files", "provisioning/plugins", "provisioning/alerting"} {
		if e := os.MkdirAll(filepath.Join(state, sub), 0700); e != nil {
			return nil, e
		}
	}
	const uid = "kytestore-prometheus"
	promOrigin := "http://" + loopback(c.PromPort)
	ds := map[string]any{"apiVersion": 1, "datasources": []any{map[string]any{"name": "KyteStore Prometheus", "type": "prometheus", "access": "proxy", "uid": uid, "url": promOrigin, "isDefault": true, "editable": false}}}
	provider := map[string]any{"apiVersion": 1, "providers": []any{map[string]any{"name": "KyteStore", "type": "file", "allowUiUpdates": false, "options": map[string]string{"path": filepath.Join(state, "dashboard-files")}}}}
	for name, v := range map[string]any{"datasources/kytestore.yaml": ds, "dashboards/kytestore.yaml": provider} {
		b, e := json.Marshal(v)
		if e != nil {
			return nil, e
		}
		if e = atomicFile(filepath.Join(configDir, name), b); e != nil {
			return nil, e
		}
	}
	files, e := dashboards.ReadDir("monitoring")
	if e != nil {
		return nil, e
	}
	// Grafana resolves root-relative links under /grafana/. Disk log and topology links must go
	// to the console's browser-facing origin, including when it is served behind a reverse proxy.
	quotedOrigin, _ := json.Marshal(origin(c))
	for _, file := range files {
		panel, e := dashboards.ReadFile("monitoring/" + file.Name())
		if e != nil {
			return nil, e
		}
		panel = bytes.ReplaceAll(panel, []byte("${KYTE_ADMIN_ORIGIN}"), quotedOrigin[1:len(quotedOrigin)-1])
		if e = atomicFile(filepath.Join(state, "dashboard-files", file.Name()), panel); e != nil {
			return nil, e
		}
	}
	if e = ensurePluginTargets(state); e != nil {
		return nil, e
	}
	promCfg := filepath.Join(state, "prometheus.yml")
	adminOrigin := localConsole(c.Listen)
	content := fmt.Sprintf(`global:
  scrape_interval: 15s
  scrape_timeout: 3s
scrape_configs:
  - job_name: kytestore
    http_sd_configs:
      - url: %q
        refresh_interval: 15s
  - job_name: kytestore-plugin
    follow_redirects: false
    honor_timestamps: false
    body_size_limit: 4MB
    sample_limit: 20000
    target_limit: %d
    file_sd_configs:
      - files: [%q]
        refresh_interval: 15s
    relabel_configs:
      - target_label: kyte_plugin
        replacement: kitecache
    metric_relabel_configs:
      - source_labels: [__name__]
        regex: kytestore_kitecache_.+
        action: keep
  - job_name: kytestore-admin
    static_configs:
      - targets: [%q]
`, adminOrigin+"/api/v1/prometheus/targets", maxPluginTargets, pluginTargetsPath(state), strings.TrimPrefix(adminOrigin, "http://"))
	if e = atomicFile(promCfg, []byte(content)); e != nil {
		return nil, e
	}
	grafCfg := filepath.Join(state, "grafana.ini")
	ini := fmt.Sprintf(`[server]
http_addr = 127.0.0.1
http_port = %d
root_url = %s/grafana/
serve_from_sub_path = true
[security]
allow_embedding = true
[database]
max_open_conn = 5
max_idle_conn = 2
type = postgres
url = """%s"""
[paths]
data = """%s"""
logs = """%s"""
plugins = """%s"""
provisioning = """%s"""
[auth]
disable_login_form = true
disable_signout_menu = true
[auth.basic]
enabled = false
[auth.anonymous]
enabled = true
org_role = Viewer
[users]
allow_sign_up = false
[analytics]
reporting_enabled = false
check_for_updates = false
check_for_plugin_updates = false
[plugins]
preinstall_disabled = true
[log]
mode = console
level = warn
`, c.GrafPort, origin(c), c.Postgres, filepath.Join(state, "grafana"), state, filepath.Join(state, "plugins"), configDir)
	if e = atomicFile(grafCfg, []byte(ini)); e != nil {
		return nil, e
	}
	return []child{{"Prometheus", prom, []string{"--config.file=" + promCfg, "--web.listen-address=" + loopback(c.PromPort), "--storage.tsdb.path=" + filepath.Join(state, "prometheus"), "--storage.tsdb.retention.time=7d", "--storage.tsdb.retention.size=5GB", "--log.level=warn"}}, {"Grafana", graf, []string{"server", "--homepath", grafHome, "--config", grafCfg}}}, nil
}
func supervise(ctx context.Context, children []child, wg *sync.WaitGroup) {
	for _, p := range children {
		wg.Add(1)
		go func(p child) {
			defer wg.Done()
			delay := time.Second
			for ctx.Err() == nil {
				cmd := exec.CommandContext(ctx, p.binary, p.args...)
				cmd.Stdout = os.Stdout
				cmd.Stderr = os.Stderr
				cmd.Cancel = func() error { return cmd.Process.Signal(syscall.SIGTERM) }
				cmd.WaitDelay = 6 * time.Second
				// On Linux, release the child even if the console itself is killed before it can forward SIGTERM.
				cmd.SysProcAttr = &syscall.SysProcAttr{Pdeathsig: syscall.SIGTERM}
				started := time.Now()
				e := cmd.Run()
				if ctx.Err() != nil {
					return
				}
				log.Printf("%s exited (%v); retry in %s", p.name, e, delay)
				select {
				case <-ctx.Done():
					return
				case <-time.After(delay):
				}
				if time.Since(started) > time.Minute {
					delay = time.Second
				} else if delay < 30*time.Second {
					delay = min(30*time.Second, delay*2)
				}
			}
		}(p)
	}
}
