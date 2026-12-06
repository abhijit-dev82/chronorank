// Command rankcut registers a producer-certified read cut in the shared registry.
package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/abhijit-dev82/chronorank/services/readcut"
	_ "github.com/lib/pq"
)

func run() error {
	if len(os.Args) != 1 {
		return fmt.Errorf("usage: rankcut < publication.json (set CHRONORANK_REGISTRY_DSN)")
	}
	var p readcut.Publication
	decoder := json.NewDecoder(os.Stdin)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&p); err != nil {
		return err
	}
	if err := decoder.Decode(&struct{}{}); err != io.EOF {
		return fmt.Errorf("expected one publication object")
	}
	dsn := os.Getenv("CHRONORANK_REGISTRY_DSN")
	if dsn == "" {
		return fmt.Errorf("set CHRONORANK_REGISTRY_DSN")
	}
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		return err
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	id, err := readcut.Publish(ctx, db, p)
	if err != nil {
		return err
	}
	fmt.Println(id)
	return nil
}
func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
