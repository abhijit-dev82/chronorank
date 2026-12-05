package main

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"crypto/tls"
	"errors"
	"flag"
	"fmt"
	"os"
	"time"

	workerv1 "github.com/abhijit-dev82/chronorank/services/api/worker/v1"
	"github.com/abhijit-dev82/chronorank/services/internal/query"
	"github.com/abhijit-dev82/chronorank/services/registryclient"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func registryServer(g *query.Gateway, token, certPath, keyPath string) (*grpc.Server, error) {
	if err := registryclient.ValidateToken(token); err != nil {
		return nil, err
	}
	if (certPath == "") != (keyPath == "") {
		return nil, errors.New("configure both -registry-cert and -registry-key for TLS")
	}
	expected := sha256.Sum256([]byte("Bearer " + token))
	auth := func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		values := metadata.ValueFromIncomingContext(ctx, "authorization")
		if len(values) != 1 {
			return nil, status.Error(codes.Unauthenticated, "registry credential required")
		}
		got := sha256.Sum256([]byte(values[0]))
		if subtle.ConstantTimeCompare(expected[:], got[:]) != 1 {
			return nil, status.Error(codes.Unauthenticated, "invalid registry credential")
		}
		return handler(ctx, req)
	}
	opts := []grpc.ServerOption{grpc.UnaryInterceptor(auth), grpc.MaxRecvMsgSize(16 << 10)}
	if certPath != "" {
		pair, err := tls.LoadX509KeyPair(certPath, keyPath)
		if err != nil {
			return nil, fmt.Errorf("load registry credentials: %w", err)
		}
		opts = append(opts, grpc.Creds(credentials.NewTLS(&tls.Config{Certificates: []tls.Certificate{pair}, MinVersion: tls.VersionTLS12})))
	}
	server := grpc.NewServer(opts...)
	workerv1.RegisterShardRegistryServer(server, g)
	return server, nil
}

// An empty instance ID requests operator retirement after the last lease expires.
func retire(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("rankquery retire", flag.ExitOnError)
	registry := fs.String("registry", "", "registry URL, grpc:// or grpcs://")
	scope := fs.String("scope", "", "registered scope")
	shard := fs.String("shard-id", "", "stable ID of the stopped shard")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 0 || *registry == "" || *scope == "" || *shard == "" {
		return errors.New("retire requires -registry, -scope, and -shard-id")
	}
	conn, err := registryclient.Dial(*registry, os.Getenv(registryclient.TokenEnv))
	if err != nil {
		return err
	}
	defer conn.Close()
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	_, err = workerv1.NewShardRegistryClient(conn).Retire(ctx, &workerv1.RetireRequest{Scope: *scope, ShardId: *shard})
	return err
}
