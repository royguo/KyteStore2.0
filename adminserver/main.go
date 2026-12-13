package main

import (
	"context"
	"database/sql"
	"embed"
	"errors"
	"flag"
	"fmt"
	"io/fs"
	"log"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"
)

//go:embed web/*
var assets embed.FS

//go:embed VERSION
var version string

func (c *Console) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/v1/cluster", c.summary)
	mux.HandleFunc("GET /plugins/kitecache", func(w http.ResponseWriter, r *http.Request) {
		http.ServeFileFS(w, r, assets, "web/kitecache.html")
	})
	mux.HandleFunc("GET /metrics", c.inventoryMetrics)
	mux.HandleFunc("GET /api/v1/prometheus/targets", c.targets)
	mux.HandleFunc("GET /api/v1/process/{role}/{key}/{kind}", c.process)
	if c.config.Monitoring {
		mux.HandleFunc("GET /api/v1/plugins/kitecache", c.kiteCacheSamples)
		u, _ := url.Parse("http://" + loopback(c.config.GrafPort))
		proxy := &httputil.ReverseProxy{Rewrite: func(p *httputil.ProxyRequest) { p.SetURL(u); p.Out.Host = p.In.Host; p.SetXForwarded() }, ModifyResponse: func(resp *http.Response) error {
			// Limit embedding to the console origin, including for the direct Grafana UI.
			resp.Header.Set("X-Frame-Options", "SAMEORIGIN")
			resp.Header.Add("Content-Security-Policy", "frame-ancestors 'self'")
			return nil
		}, ErrorHandler: func(w http.ResponseWriter, _ *http.Request, _ error) {
			http.Error(w, "Grafana is starting or unavailable", 503)
		}}
		mux.Handle("/grafana/", proxy)
	}
	sub, _ := fs.Sub(assets, "web")
	files := http.FileServer(http.FS(sub))
	// Grafana uses POST for dashboard queries. Leave the fallback method-neutral in ServeMux and gate static files here.
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			w.Header().Set("Allow", "GET, HEAD")
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}
		files.ServeHTTP(w, r)
	})
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Content-Type-Options", "nosniff")
		if !strings.HasPrefix(r.URL.Path, "/grafana/") {
			w.Header().Set("Content-Security-Policy", "default-src 'self'; frame-ancestors 'none'; object-src 'none'; base-uri 'none'")
			w.Header().Set("X-Frame-Options", "DENY")
		}
		if strings.HasPrefix(r.URL.Path, "/api/") || r.URL.Path == "/metrics" {
			w.Header().Set("Cache-Control", "no-store")
		}
		mux.ServeHTTP(w, r)
	})
}
func serve(args []string) error {
	f := flag.NewFlagSet("serve", flag.ContinueOnError)
	config := f.String("config", "admin.json", "deployment configuration")
	state := f.String("state", "admin-data", "persistent monitoring directory")
	if e := f.Parse(args); e != nil {
		return e
	}
	if f.NArg() != 0 {
		return errors.New("unexpected serve argument")
	}
	c, e := readConfig(*config)
	if e != nil {
		return e
	}
	return runConsole(c, *state, nil)
}

// A live deployment keeps the listener open from preflight through Serve.
// A restart reads an existing config and can tolerate an unavailable catalog.
func runConsole(c Config, state string, save func() error) error {
	// Neither monitoring child needs the deployment environment variable.
	if err := os.Unsetenv("KYTE_ADMIN_PG"); err != nil {
		return err
	}
	db, e := sql.Open("postgres", c.Postgres)
	if e != nil {
		return errors.New("invalid PostgreSQL settings")
	}
	defer db.Close()
	db.SetMaxOpenConns(2)
	db.SetMaxIdleConns(1)
	console := newConsole(c, Store{db})
	defer console.http.CloseIdleConnections()
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer cancel()
	var wg sync.WaitGroup
	defer func() { cancel(); wg.Wait() }()
	listener, e := net.Listen("tcp", c.Listen)
	if e != nil {
		return e
	}
	defer listener.Close()
	var home, dir string
	if c.Monitoring {
		exe, e := os.Executable()
		if e != nil {
			return e
		}
		exe, e = filepath.EvalSymlinks(exe)
		if e != nil {
			return e
		}
		dir, e = filepath.Abs(state)
		if e != nil {
			return e
		}
		home = filepath.Dir(filepath.Dir(exe))
		if e = checkMonitoring(c, home, dir); e != nil {
			return e
		}
	}
	if save != nil {
		if e := console.bootstrap(ctx); e != nil {
			return e
		}
	}
	var children []child
	if c.Monitoring {
		children, e = monitorPlan(c, home, dir)
		if e != nil {
			return e
		}
	}
	if save != nil {
		if e := save(); e != nil {
			return e
		}
	}
	if c.Monitoring {
		supervise(ctx, children, &wg)
		wg.Add(1)
		go func() { defer wg.Done(); console.collectPerformance(ctx) }()
	}
	wg.Add(3)
	go func() { defer wg.Done(); console.runSampler(ctx) }()
	go func() { defer wg.Done(); console.expireViews(ctx) }()
	go func() { defer wg.Done(); console.run(ctx) }()
	server := &http.Server{Handler: console.handler(), ReadHeaderTimeout: 3 * time.Second, IdleTimeout: 45 * time.Second, MaxHeaderBytes: 32 << 10}
	done := make(chan error, 1)
	go func() { done <- server.Serve(listener) }()
	log.Printf("KyteStore AdminServer %s listening on %s (monitoring=%t)", strings.TrimSpace(version), listener.Addr(), c.Monitoring)
	select {
	case e = <-done:
		return e
	case <-ctx.Done():
		stop, end := context.WithTimeout(context.Background(), 5*time.Second)
		defer end()
		return server.Shutdown(stop)
	}
}
func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "Usage: kytestore-admin configure|serve|plugin-targets|version")
		os.Exit(2)
	}
	var e error
	switch os.Args[1] {
	case "configure":
		e = configure(os.Args[2:], os.Stdin, os.Stdout)
	case "serve":
		e = serve(os.Args[2:])
	case "plugin-targets":
		e = pluginTargets(os.Args[2:], os.Stdout)
	case "version":
		fmt.Print(version)
	case "--help", "help":
		fmt.Println("kytestore-admin configure [--interactive | --coordinator HOST:PORT --pg URI] [--monitoring]\nkytestore-admin serve --config admin.json [--state DIR]\nkytestore-admin plugin-targets --plugin kitecache [--state DIR] IP:PORT ... | --clear")
	default:
		e = errors.New("unknown command; use configure, serve, plugin-targets, or version")
	}
	if e != nil {
		if errors.Is(e, flag.ErrHelp) {
			return
		}
		log.Print(e)
		os.Exit(1)
	}
}
