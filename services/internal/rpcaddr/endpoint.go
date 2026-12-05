// Package rpcaddr parses explicit worker and registry gRPC endpoints.
package rpcaddr

import (
	"fmt"
	"net"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
)

type Endpoint struct {
	Address string
	TLS     bool
}

func Parse(s string) (Endpoint, error) {
	u, err := url.Parse(s)
	if err != nil || (u.Scheme != "grpc" && u.Scheme != "grpcs") || u.User != nil ||
		(u.EscapedPath() != "" && u.EscapedPath() != "/") || u.RawQuery != "" || u.ForceQuery || strings.Contains(s, "#") {
		return Endpoint{}, fmt.Errorf("expected grpc://host:port or grpcs://host:port")
	}
	host, port, err := net.SplitHostPort(u.Host)
	p, portErr := strconv.ParseUint(port, 10, 16)
	if err != nil || host == "" || portErr != nil || p == 0 {
		return Endpoint{}, fmt.Errorf("endpoint requires a host and numeric port in 1..65535")
	}
	if ip, err := netip.ParseAddr(host); err == nil {
		host = ip.Unmap().String()
	} else {
		host = strings.ToLower(host)
		if host == "." || strings.ContainsAny(host, ":/%[]") {
			return Endpoint{}, fmt.Errorf("invalid endpoint hostname")
		}
	}
	return Endpoint{Address: net.JoinHostPort(host, strconv.FormatUint(p, 10)), TLS: u.Scheme == "grpcs"}, nil
}

// ParseAdvertised rejects bind-only addresses in discovery messages.
func ParseAdvertised(s string) (Endpoint, error) {
	e, err := Parse(s)
	if err != nil {
		return Endpoint{}, err
	}
	host, _, _ := net.SplitHostPort(e.Address)
	if ip, err := netip.ParseAddr(host); err == nil && ip.IsUnspecified() {
		return Endpoint{}, fmt.Errorf("advertise a reachable host instead of a wildcard address")
	}
	return e, nil
}

func (e Endpoint) Target() string {
	u := url.URL{Scheme: "passthrough", Path: "/" + e.Address}
	return u.String()
}
