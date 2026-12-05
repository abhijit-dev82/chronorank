package query

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/netip"
	"net/url"
	"os"
	"strconv"
	"strings"
)

type workerEndpoint struct {
	address string
	tls     bool
}

// A logical shard can appear only once, including across scopes or schemes.
func normalizeRoutes(routes map[string][]string) (map[string][]workerEndpoint, error) {
	if len(routes) == 0 {
		return nil, fmt.Errorf("routes must contain at least one scope")
	}
	normalized := make(map[string][]workerEndpoint, len(routes))
	owners := make(map[string]string)
	for scope, workers := range routes {
		if scope == "" || scope != strings.TrimSpace(scope) || len(workers) == 0 {
			return nil, fmt.Errorf("scope %q requires a name and at least one worker", scope)
		}
		for _, worker := range workers {
			endpoint, err := parseEndpoint(worker)
			if err != nil {
				return nil, fmt.Errorf("scope %q: %w", scope, err)
			}
			// Keep a fully qualified DNS name absolute when dialing. Ignore its
			// final dot only when checking for duplicate ownership.
			host, port, _ := net.SplitHostPort(endpoint.address)
			id := net.JoinHostPort(strings.TrimSuffix(host, "."), port)
			if owner, exists := owners[id]; exists {
				return nil, fmt.Errorf("worker %q appears more than once (scopes %q and %q)", endpoint.address, owner, scope)
			}
			owners[id] = scope
			normalized[scope] = append(normalized[scope], endpoint)
		}
	}
	return normalized, nil
}

func parseEndpoint(s string) (workerEndpoint, error) {
	u, err := url.Parse(s)
	if err != nil || (u.Scheme != "grpc" && u.Scheme != "grpcs") || u.User != nil ||
		(u.EscapedPath() != "" && u.EscapedPath() != "/") || u.RawQuery != "" || u.ForceQuery || strings.Contains(s, "#") {
		return workerEndpoint{}, fmt.Errorf("expected grpc://host:port or grpcs://host:port, got %q", s)
	}
	host, port, err := net.SplitHostPort(u.Host)
	p, portErr := strconv.ParseUint(port, 10, 16)
	if err != nil || host == "" || portErr != nil || p == 0 {
		return workerEndpoint{}, fmt.Errorf("worker %q requires a host and numeric port in 1..65535", s)
	}
	if ip, err := netip.ParseAddr(host); err == nil {
		host = ip.Unmap().String()
	} else {
		host = strings.ToLower(host)
		if host == "." || strings.ContainsAny(host, ":/%[]") {
			return workerEndpoint{}, fmt.Errorf("invalid worker host in %q", s)
		}
	}
	return workerEndpoint{address: net.JoinHostPort(host, strconv.FormatUint(p, 10)), tls: u.Scheme == "grpcs"}, nil
}

func loadRoutes(filename string) (map[string][]string, error) {
	f, err := os.Open(filename)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	const maxConfigBytes = 1 << 20
	data, err := io.ReadAll(io.LimitReader(f, maxConfigBytes+1))
	if err != nil {
		return nil, err
	}
	if len(data) > maxConfigBytes {
		return nil, fmt.Errorf("route file exceeds %d bytes", maxConfigBytes)
	}
	d := json.NewDecoder(bytes.NewReader(data))
	if token, err := d.Token(); err != nil || token != json.Delim('{') {
		return nil, fmt.Errorf("expected a JSON object mapping scopes to worker URLs")
	}
	routes := make(map[string][]string)
	for d.More() {
		token, err := d.Token()
		if err != nil {
			return nil, err
		}
		scope, ok := token.(string)
		if !ok {
			return nil, fmt.Errorf("expected a scope name")
		}
		if _, exists := routes[scope]; exists {
			return nil, fmt.Errorf("duplicate scope %q", scope)
		}
		var targets []string
		if err := d.Decode(&targets); err != nil {
			return nil, err
		}
		routes[scope] = targets
	}
	if _, err := d.Token(); err != nil {
		return nil, err
	}
	if _, err := d.Token(); err != io.EOF {
		return nil, fmt.Errorf("unexpected content after route object")
	}
	return routes, nil
}
