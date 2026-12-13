package main

import (
	"bufio"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

type Config struct {
	Coordinators []string `json:"coordinators"`         // Operator-supplied RPC seeds in failover order.
	Postgres     string   `json:"postgres"`             // PostgreSQL URI for this console's catalog.
	Listen       string   `json:"listen"`               // Management HTTP bind address.
	Refresh      int      `json:"refresh_seconds"`      // Seconds between sampling rounds and maximum discovery delay.
	Workers      int      `json:"sample_workers"`       // Concurrent process status requests per round.
	Monitoring   bool     `json:"monitoring"`           // Launch the packaged Prometheus and Grafana processes.
	PublicURL    string   `json:"public_url,omitempty"` // External origin used for Grafana links.
	PromPort     int      `json:"prometheus_port"`      // Loopback port reserved for Prometheus.
	GrafPort     int      `json:"grafana_port"`         // Loopback port reserved for Grafana.
}

func defaults() Config {
	return Config{Listen: "127.0.0.1:9900", Refresh: 30, Workers: 8, PromPort: 19090, GrafPort: 13000}
}
func addr(s string) bool {
	h, p, e := net.SplitHostPort(s)
	n, err := strconv.ParseUint(p, 10, 16)
	return e == nil && h != "" && !strings.ContainsAny(h, "/ \t\r\n") && err == nil && n != 0
}
func (c Config) validate() error {
	if len(c.Coordinators) == 0 || len(c.Coordinators) > 32 {
		return errors.New("provide 1–32 Coordinator RPC addresses")
	}
	for _, s := range c.Coordinators {
		if !addr(s) {
			return fmt.Errorf("invalid Coordinator address %q", s)
		}
	}
	u, e := url.Parse(c.Postgres)
	if e != nil || (u.Scheme != "postgres" && u.Scheme != "postgresql") || u.Path == "" || u.Path == "/" {
		return errors.New("provide a PostgreSQL URI with a database name")
	}
	if !addr(c.Listen) || c.Refresh < 1 || c.Refresh > 3600 || c.Workers < 1 || c.Workers > 64 {
		return errors.New("invalid listen address, refresh interval (1–3600s), or sample workers (1–64)")
	}
	if c.Monitoring && (c.PromPort <= 0 || c.GrafPort <= 0 || c.PromPort > 65535 || c.GrafPort > 65535 || c.PromPort == c.GrafPort) {
		return errors.New("monitoring needs distinct loopback ports in 1–65535")
	}
	host, port, _ := net.SplitHostPort(c.Listen)
	consolePort, _ := strconv.Atoi(port)
	if c.Monitoring && (consolePort == c.PromPort || consolePort == c.GrafPort) {
		return errors.New("the console and monitoring services need separate ports")
	}
	if c.Monitoring && net.ParseIP(host).IsUnspecified() && c.PublicURL == "" {
		return errors.New("set --public-url to the browser-facing console origin when monitoring on a wildcard address")
	}
	if c.PublicURL != "" {
		u, e = url.Parse(c.PublicURL)
		if e != nil || u.Hostname() == "" || net.ParseIP(u.Hostname()).IsUnspecified() || (u.Scheme != "http" && u.Scheme != "https") || u.User != nil || u.RawQuery != "" || u.Fragment != "" || strings.Trim(u.Path, "/") != "" {
			return errors.New("public URL must be an HTTP(S) origin")
		}
	}
	return nil
}
func readConfig(path string) (Config, error) {
	c := defaults()
	b, e := os.ReadFile(path)
	if e != nil {
		return c, e
	}
	d := json.NewDecoder(strings.NewReader(string(b)))
	d.DisallowUnknownFields()
	if e = d.Decode(&c); e != nil {
		return c, e
	}
	return c, c.validate()
}
func configure(args []string, in io.Reader, out io.Writer) error {
	c := defaults()
	fs := flag.NewFlagSet("configure", flag.ContinueOnError)
	file := fs.String("config", "admin.json", "output configuration file")
	coordinators := fs.String("coordinator", "", "comma-separated Coordinator RPC addresses")
	// The flag package includes defaults in both help and parse errors.
	// Keep credentials out of the FlagSet even when parsing fails.
	fs.StringVar(&c.Postgres, "pg", "", "PostgreSQL URI (or KYTE_ADMIN_PG)")
	fs.StringVar(&c.Listen, "listen", c.Listen, "management HTTP address")
	fs.StringVar(&c.PublicURL, "public-url", "", "external console origin")
	fs.IntVar(&c.Refresh, "refresh", c.Refresh, "sampling interval and maximum discovery delay in seconds")
	fs.IntVar(&c.Workers, "workers", c.Workers, "number of background status collectors")
	fs.IntVar(&c.PromPort, "prometheus-port", c.PromPort, "internal Prometheus port")
	fs.IntVar(&c.GrafPort, "grafana-port", c.GrafPort, "internal Grafana port")
	fs.BoolVar(&c.Monitoring, "monitoring", false, "enable the packaged monitoring stack")
	start := fs.Bool("start", false, "check local dependencies and start the configured console")
	state := fs.String("state", "admin-data", "persistent monitoring directory when starting")
	interactive := fs.Bool("interactive", len(args) == 0, "prompt for settings")
	if e := fs.Parse(args); e != nil {
		return e
	}
	if fs.NArg() != 0 {
		return errors.New("unexpected configure argument")
	}
	if *start && c.Postgres != "" {
		return errors.New("use KYTE_ADMIN_PG or deploy.sh to keep credentials out of the running process arguments")
	}
	if c.Postgres == "" {
		c.Postgres = os.Getenv("KYTE_ADMIN_PG")
	}
	if *interactive {
		r := bufio.NewReader(in)
		ask := func(label, def string) (string, error) {
			fmt.Fprintf(out, "%s [%s]: ", label, def)
			s, e := r.ReadString('\n')
			if e != nil && s == "" {
				return "", e
			}
			s = strings.TrimSpace(s)
			if s == "" {
				s = def
			}
			return s, nil
		}
		var e error
		if *coordinators, e = ask("Coordinator RPC seeds, comma-separated", *coordinators); e != nil {
			return e
		}
		if c.Postgres == "" {
			if c.Postgres, e = ask("PostgreSQL URI (postgres://user@host:5432/database)", ""); e != nil {
				return e
			}
		}
		if c.Listen, e = ask("Console listen address", c.Listen); e != nil {
			return e
		}
		mode, e := ask("Start bundled historical monitoring (yes/no)", map[bool]string{true: "yes", false: "no"}[c.Monitoring])
		if e != nil {
			return e
		}
		switch strings.ToLower(mode) {
		case "yes", "y":
			c.Monitoring = true
		case "no", "n":
			c.Monitoring = false
		default:
			return errors.New("choose yes or no")
		}
		if c.Monitoring {
			host, _, _ := net.SplitHostPort(c.Listen)
			suggested := c.PublicURL
			if suggested == "" && !net.ParseIP(host).IsUnspecified() {
				suggested = origin(c)
			}
			c.PublicURL, e = ask("Browser-facing console origin for Grafana", suggested)
			if e != nil {
				return e
			}
		}
	}
	for _, r := range strings.Split(*coordinators, ",") {
		c.Coordinators = append(c.Coordinators, strings.TrimSpace(r))
	}
	if err := c.validate(); err != nil {
		return err
	}
	save := func() error {
		b, err := json.MarshalIndent(c, "", "  ")
		if err != nil {
			return err
		}
		if err = atomicFile(*file, append(b, '\n')); err != nil {
			return err
		}
		fmt.Fprintf(out, "Configuration saved to %s.\n", *file)
		return nil
	}
	if *start {
		return runConsole(c, *state, save)
	}
	return save()
}
func atomicFile(path string, b []byte) error {
	if e := os.MkdirAll(filepath.Dir(path), 0700); e != nil {
		return e
	}
	f, e := os.CreateTemp(filepath.Dir(path), ".kyte-admin-*")
	if e != nil {
		return e
	}
	defer os.Remove(f.Name())
	_, e = f.Write(b)
	closeErr := f.Close()
	if e != nil {
		return e
	}
	if closeErr != nil {
		return closeErr
	}
	return os.Rename(f.Name(), path)
}
