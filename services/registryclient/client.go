// Package registryclient connects workers and operators to the shard registry.
package registryclient

import (
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"strings"

	"github.com/abhijit-dev82/chronorank/services/internal/rpcaddr"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
)

// ValidateEndpoint checks a worker's advertised gRPC URL.
func ValidateEndpoint(endpoint string) error {
	_, err := rpcaddr.ParseAdvertised(endpoint)
	return err
}

// TokenEnv names the shared registry credential used by the example commands.
const TokenEnv = "CHRONORANK_REGISTRY_TOKEN"

// ValidateToken checks that the credential fits in a gRPC authorization header.
func ValidateToken(token string) error {
	if len(token) == 0 {
		return fmt.Errorf("set %s to a shared registry token", TokenEnv)
	}
	for i := 0; i < len(token); i++ {
		if token[i] < '!' || token[i] > '~' {
			return fmt.Errorf("%s must contain printable ASCII without whitespace", TokenEnv)
		}
	}
	return nil
}

type bearer struct {
	token string
	tls   bool
}

func (b bearer) GetRequestMetadata(context.Context, ...string) (map[string]string, error) {
	return map[string]string{"authorization": "Bearer " + b.token}, nil
}

func (b bearer) RequireTransportSecurity() bool { return b.tls }

// Dial creates an idle gRPC client with a bearer credential. Plaintext is
// allowed on loopback. Remote registries require TLS and a trusted certificate.
func Dial(endpoint, token string) (*grpc.ClientConn, error) {
	e, err := rpcaddr.ParseAdvertised(endpoint)
	if err != nil {
		return nil, err
	}
	if err := ValidateToken(token); err != nil {
		return nil, err
	}
	var creds credentials.TransportCredentials = insecure.NewCredentials()
	if e.TLS {
		creds = credentials.NewTLS(&tls.Config{MinVersion: tls.VersionTLS12})
	} else {
		host, _, _ := net.SplitHostPort(e.Address)
		if !net.ParseIP(host).IsLoopback() && strings.TrimSuffix(host, ".") != "localhost" {
			return nil, fmt.Errorf("remote registry requires grpcs:// with TLS")
		}
	}
	return grpc.NewClient(e.Target(), grpc.WithTransportCredentials(creds), grpc.WithPerRPCCredentials(bearer{token, e.TLS}))
}
