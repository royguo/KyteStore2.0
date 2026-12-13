package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"time"
)

const wire = "KRS9"
const coordinatorWireRole = "rs"
const frameSize = 384
const pageLimit = 128

type Target struct {
	Role    string    `json:"role"`             // Inventory role code before publication, public role name in the console.
	Node    string    `json:"node,omitempty"`   // Persistent CS node identity.
	Disk    string    `json:"disk,omitempty"`   // Persistent physical disk identity.
	RDMA    string    `json:"rdma,omitempty"`   // Optional native RDMA data endpoint of a disk.
	RPC     string    `json:"rpc,omitempty"`    // Advertised business endpoint.
	Route   string    `json:"route,omitempty"`  // Dashboard IPv4:port/boot-id, scoped to this lease.
	Expires time.Time `json:"expires"`          // Conservative local expiry from the start of the page request.
	Seen    time.Time `json:"seen"`             // Time of the accepted heartbeat according to the Coordinator database.
	Policy  string    `json:"policy,omitempty"` // Durable disk access policy.
	Accepts bool      `json:"accepts"`          // Disk-reported readiness for new placement.
}

func (t Target) key() string {
	if t.Role == "cs" {
		return "cs/" + t.Disk
	}
	return t.Role + "/" + t.RPC
}
func (t Target) address() (string, string) { a, b, _ := strings.Cut(t.Route, "/"); return a, b }
func id(s string) bool                     { return len(s) == 32 && strings.Trim(s, "0123456789abcdef") == "" }

type Catalog struct {
	Cluster string    `json:"cluster"` // Physical cluster ID in decimal to preserve all 64 bits.
	At      time.Time `json:"at"`      // Completion time of the last full three-role discovery walk.
	Targets []Target  `json:"targets"` // Role and key ordered operator directory, including expired disk bindings.
}

func readFrame(r io.Reader) ([]string, error) {
	var frame [frameSize]byte
	if _, e := io.ReadFull(r, frame[:]); e != nil {
		return nil, e
	}
	end := bytes.IndexByte(frame[:], 0)
	if end < 0 || len(bytes.Trim(frame[end:], "\x00")) != 0 {
		return nil, errors.New("invalid Coordinator frame padding")
	}
	f := strings.Split(string(frame[:end]), "\t")
	if len(f) < 2 || f[0] != wire {
		return nil, errors.New("unsupported Coordinator inventory protocol")
	}
	return f, nil
}
func readPage(ctx context.Context, seed, clusterID, role, after string, port uint16) ([]Target, string, error) {
	start := time.Now()
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	conn, e := (&net.Dialer{}).DialContext(ctx, "tcp", seed)
	if e != nil {
		return nil, "", e
	}
	defer conn.Close()
	d, _ := ctx.Deadline()
	conn.SetDeadline(d)
	line := fmt.Sprintf("%s\tINVENTORY\t%s\t%s\t%d\t%d\t%s", wire, role, after, port, pageLimit, clusterID)
	var frame [frameSize]byte
	if len(line) >= len(frame) {
		return nil, "", errors.New("Coordinator cursor exceeds frame")
	}
	copy(frame[:], line)
	if _, e = io.Copy(conn, bytes.NewReader(frame[:])); e != nil {
		return nil, "", e
	}
	f, e := readFrame(conn)
	if e != nil {
		return nil, "", e
	}
	if len(f) != 6 || f[1] != "INVENTORY_REPLY" {
		return nil, "", errors.New("invalid Coordinator inventory reply")
	}
	if f[2] != "0" {
		return nil, "", fmt.Errorf("Coordinator status %s: %s", f[2], f[5])
	}
	replyClusterID, e := strconv.ParseUint(f[3], 10, 64)
	n, en := strconv.Atoi(f[4])
	if e != nil || replyClusterID == 0 || en != nil || n < 0 || n > pageLimit || (clusterID != "0" && clusterID != f[3]) {
		return nil, "", errors.New("invalid inventory cluster ID or count")
	}
	result := make([]Target, 0, n)
	for i := 0; i < n; i++ {
		v, e := readFrame(conn)
		if e != nil {
			return nil, "", e
		}
		if len(v) != 11 || v[1] != "TARGET" {
			return nil, "", errors.New("invalid target frame")
		}
		lease, e1 := strconv.ParseUint(v[7], 10, 64)
		seen, e2 := strconv.ParseInt(v[8], 10, 64)
		tcp, rdma, hasRDMA := strings.Cut(v[5], "/")
		p, e3 := strconv.ParseUint(tcp, 10, 16)
		if hasRDMA {
			rp, err := strconv.ParseUint(rdma, 10, 16)
			if role != "cs" || rp == 0 || err != nil || v[4] == "" {
				return nil, "", errors.New("invalid RDMA endpoint")
			}
		}
		if e1 != nil || lease > 2*86400*1000000 || e2 != nil || seen < 0 || e3 != nil || (v[10] != "0" && v[10] != "1") {
			return nil, "", errors.New("invalid inventory measurements")
		}
		t := Target{Role: role, Node: v[2], Disk: v[3], Route: v[6], Expires: start.UTC().Add(time.Duration(lease) * time.Microsecond), Seen: time.UnixMicro(seen).UTC(), Policy: v[9], Accepts: v[10] == "1"}
		if v[4] != "" {
			if (p == 0 && !hasRDMA) || net.ParseIP(v[4]).To4() == nil {
				return nil, "", errors.New("invalid RPC endpoint")
			}
			if p != 0 {
				t.RPC = net.JoinHostPort(v[4], tcp)
			}
			if hasRDMA {
				t.RDMA = net.JoinHostPort(v[4], rdma)
			}
		}
		if role == "cs" {
			if !id(t.Node) || !id(t.Disk) {
				return nil, "", errors.New("invalid disk identity")
			}
		} else if t.RPC == "" {
			return nil, "", errors.New("missing service address")
		}
		if t.Route != "" {
			a, b := t.address()
			h, _, _ := net.SplitHostPort(a)
			if !addr(a) || net.ParseIP(h).To4() == nil || !id(b) {
				return nil, "", errors.New("invalid dashboard advertisement")
			}
		}
		result = append(result, t)
	}
	return result, f[3], nil
}
func discover(ctx context.Context, seed, clusterID string) (Catalog, error) {
	if clusterID == "" {
		clusterID = "0"
	}
	c := Catalog{Targets: []Target{}}
	seen := map[string]bool{}
	for _, role := range []string{coordinatorWireRole, "ms", "cs"} {
		after := ""
		var port uint16
		for {
			rows, pageClusterID, e := readPage(ctx, seed, clusterID, role, after, port)
			if e != nil {
				return Catalog{}, e
			}
			clusterID = pageClusterID
			for _, t := range rows {
				if seen[t.key()] {
					return Catalog{}, errors.New("repeated inventory cursor")
				}
				seen[t.key()] = true
				c.Targets = append(c.Targets, t)
			}
			if len(rows) < pageLimit {
				break
			}
			t := rows[len(rows)-1]
			if role == "cs" {
				after = t.Disk
			} else {
				h, p, _ := net.SplitHostPort(t.RPC)
				n, _ := strconv.ParseUint(p, 10, 16)
				after = h
				port = uint16(n)
			}
		}
	}
	c.At = time.Now().UTC()
	c.Cluster = clusterID
	return c, nil
}
