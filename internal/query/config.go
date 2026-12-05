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

// Each region routes to a disjoint set of worker endpoints. Normalize the
// scheme, host, default port and path before checking for duplicate workers.
func normalizeRoutes(routes map[string][]string) (map[string][]string, error) {
	if len(routes) == 0 {
		return nil, fmt.Errorf("routes must contain at least one region")
	}
	normalized := make(map[string][]string, len(routes))
	owners := make(map[string]string)
	for region, workers := range routes {
		if region == "" || region != strings.TrimSpace(region) || len(workers) == 0 {
			return nil, fmt.Errorf("region %q requires a name and at least one worker", region)
		}
		for _, worker := range workers {
			base, err := normalizeWorkerURL(worker)
			if err != nil {
				return nil, fmt.Errorf("region %q: %w", region, err)
			}
			if owner, exists := owners[base]; exists {
				return nil, fmt.Errorf("worker %q appears more than once (regions %q and %q)", base, owner, region)
			}
			owners[base] = region
			normalized[region] = append(normalized[region], base)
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
		return nil, fmt.Errorf("expected a JSON object mapping regions to worker URLs")
	}
	routes := make(map[string][]string)
	for d.More() {
		token, err := d.Token()
		if err != nil {
			return nil, err
		}
		region, ok := token.(string)
		if !ok {
			return nil, fmt.Errorf("expected a region name")
		}
		if _, exists := routes[region]; exists {
			return nil, fmt.Errorf("duplicate region %q", region)
		}
		var targets []string
		if err := d.Decode(&targets); err != nil {
			return nil, err
		}
		routes[region] = targets
	}
	if _, err := d.Token(); err != nil {
		return nil, err
	}
	if _, err := d.Token(); err != io.EOF {
		return nil, fmt.Errorf("unexpected content after route object")
	}
	return normalizeRoutes(routes)
}
