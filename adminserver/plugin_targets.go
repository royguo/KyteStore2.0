package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/netip"
	"os"
	"path/filepath"
)

// Only the local operator can change scrape destinations. The browser and the
// peer RPC registry cannot supply paths, credentials, labels or target URLs.
const maxPluginTargets = 1024

func pluginTargetsPath(state string) string {
	return filepath.Join(state, "plugin-targets", "kitecache.json")
}

// Install an empty discovery file on first boot. An overlapping CLI replacement
// must win, even if it lands between creation of this file and closing it.
func ensurePluginTargets(state string) error {
	f, err := os.OpenFile(pluginTargetsPath(state), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if errors.Is(err, os.ErrExist) {
		return nil
	}
	if err != nil {
		return err
	}
	_, err = f.WriteString("[]\n")
	return errors.Join(err, f.Close())
}

type pluginGroup struct {
	Targets []string `json:"targets"` // Distinct management IP:port pairs for this deployment.
}

func pluginTargets(args []string, out io.Writer) error {
	fs := flag.NewFlagSet("plugin-targets", flag.ContinueOnError)
	state := fs.String("state", "admin-data", "same persistent monitoring directory as serve")
	plugin := fs.String("plugin", "", "plugin name (kitecache)")
	clear := fs.Bool("clear", false, "remove all targets for this plugin")
	fs.Usage = func() {
		fmt.Fprintln(fs.Output(), "Usage: kytestore-admin plugin-targets --plugin kitecache [--state DIR] IP:PORT ... | --clear")
		fs.PrintDefaults()
	}
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *plugin != "kitecache" || *state == "" {
		return errors.New("provide --plugin kitecache and a nonempty state directory")
	}
	if (*clear && fs.NArg() != 0) || (!*clear && (fs.NArg() < 1 || fs.NArg() > maxPluginTargets)) {
		return fmt.Errorf("provide 1–%d management addresses or --clear", maxPluginTargets)
	}
	var group pluginGroup
	seen := make(map[netip.AddrPort]bool)
	for _, raw := range fs.Args() {
		target, err := netip.ParseAddrPort(raw)
		ip := target.Addr().Unmap()
		if err != nil || target.Addr().Zone() != "" || target.Port() == 0 || !(ip.IsLoopback() || ip.IsPrivate()) {
			return errors.New("expected a private or loopback management IP and nonzero port, e.g. 10.0.0.8:9108")
		}
		target = netip.AddrPortFrom(ip, target.Port())
		if seen[target] {
			return errors.New("duplicate KiteCache scrape target")
		}
		seen[target] = true
		group.Targets = append(group.Targets, target.String())
	}
	groups := []pluginGroup{}
	if !*clear {
		groups = append(groups, group)
	}
	b, err := json.MarshalIndent(groups, "", "  ")
	if err != nil {
		return err
	}
	path := pluginTargetsPath(*state)
	if err := atomicFile(path, append(b, '\n')); err != nil {
		return err
	}
	fmt.Fprintf(out, "Saved %d KiteCache scrape targets in %s. Prometheus watches this file.\n", len(group.Targets), path)
	return nil
}
