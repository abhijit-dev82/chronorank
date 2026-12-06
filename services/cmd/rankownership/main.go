// Command rankownership stages and activates immutable ownership manifests.
package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"

	"github.com/abhijit-dev82/chronorank/services/ownership"
	_ "github.com/lib/pq"
)

func readJSON(path string, v any) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	d := json.NewDecoder(f)
	d.DisallowUnknownFields()
	if err = d.Decode(v); err != nil {
		return err
	}
	if d.Decode(new(any)) != io.EOF {
		return errors.New("unexpected trailing JSON")
	}
	return nil
}

func run(ctx context.Context) error {
	mode := flag.String("action", "", "stage, activate, or show")
	file := flag.String("manifest", "", "JSON ownership manifest (stage)")
	scope := flag.String("scope", "", "scope to activate or show")
	epoch := flag.Int64("epoch", 0, "staged epoch to activate")
	expected := flag.Int64("expected", 0, "expected active epoch (zero for first activation)")
	barrier := flag.String("cut", "", "JSON file of exclusive offsets by physical partition")
	flag.Parse()
	dsn := os.Getenv("CHRONORANK_REGISTRY_DSN")
	if dsn == "" {
		return errors.New("CHRONORANK_REGISTRY_DSN is required")
	}
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		return err
	}
	defer db.Close()
	if err = ownership.Init(ctx, db); err != nil {
		return err
	}
	switch *mode {
	case "stage":
		var m ownership.Manifest
		if err = readJSON(*file, &m); err != nil {
			return err
		}
		return ownership.Stage(ctx, db, m)
	case "activate":
		var cut ownership.Cut
		if err = readJSON(*barrier, &cut); err != nil {
			return err
		}
		return ownership.Activate(ctx, db, *scope, *expected, *epoch, cut)
	case "show":
		m, err := ownership.Active(ctx, db, *scope)
		if err != nil {
			return err
		}
		return json.NewEncoder(os.Stdout).Encode(m)
	default:
		return errors.New("set -action stage, activate, or show")
	}
}

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt)
	defer cancel()
	if err := run(ctx); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
