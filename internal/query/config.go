package query

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/url"
	"os"
	"path"
	"strconv"
	"strings"
)

// Each scope routes to a disjoint set of worker endpoints. Normalize the
// scheme, host, default port and path before checking for duplicate workers.
func normalizeRoutes(routes map[string][]string) (map[string][]string, error) {
	if len(routes) == 0 {
		return nil, fmt.Errorf("routes must contain at least one scope")
	}
	normalized := make(map[string][]string, len(routes))
	owners := make(map[string]string)
	for scope, workers := range routes {
		if scope == "" || scope != strings.TrimSpace(scope) || len(workers) == 0 {
			return nil, fmt.Errorf("scope %q requires a name and at least one worker", scope)
		}
		for _, worker := range workers {
			base, err := normalizeWorkerURL(worker)
			if err != nil {
				return nil, fmt.Errorf("scope %q: %w", scope, err)
			}
			if owner, exists := owners[base]; exists {
				return nil, fmt.Errorf("worker %q appears more than once (scopes %q and %q)", base, owner, scope)
			}
			owners[base] = scope
			normalized[scope] = append(normalized[scope], base)
		}
	}
	return normalized, nil
}

func normalizeWorkerURL(s string) (string, error) {
	u, err := url.Parse(s)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" ||
		u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || strings.Contains(s, "#") {
		return "", fmt.Errorf("expected an HTTP(S) worker base URL without credentials, query or fragment")
	}
	host, port := strings.ToLower(u.Hostname()), u.Port()
	if port != "" {
		p, err := strconv.ParseUint(port, 10, 16)
		if err != nil || p == 0 {
			return "", fmt.Errorf("invalid worker port")
		}
		port = strconv.FormatUint(p, 10)
		if (u.Scheme == "http" && port == "80") || (u.Scheme == "https" && port == "443") {
			port = ""
		}
	}
	if port != "" {
		u.Host = net.JoinHostPort(host, port)
	} else if strings.Contains(host, ":") {
		u.Host = "[" + host + "]"
	} else {
		u.Host = host
	}
	u.Path = strings.TrimSuffix(path.Clean("/"+u.Path), "/")
	u.RawPath = ""
	return u.String(), nil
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
	return normalizeRoutes(routes)
}
