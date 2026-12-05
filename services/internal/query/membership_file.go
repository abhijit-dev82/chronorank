package query

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"

	workerv1 "github.com/abhijit-dev82/chronorank/services/api/worker/v1"
)

// Addresses and boot IDs are deliberately transient. The file records which
// logical shards must be accounted for before a scope can answer a query.
type membershipFile struct {
	Version int                 `json:"version"`
	Scopes  map[string][]string `json:"scopes"`
}

func (r *registry) load() error {
	data, err := os.ReadFile(r.file)
	if errors.Is(err, os.ErrNotExist) {
		return r.save()
	}
	if err != nil {
		return err
	}
	var f membershipFile
	if err := json.Unmarshal(data, &f); err != nil {
		return err
	}
	if f.Version != 1 || f.Scopes == nil {
		return fmt.Errorf("invalid shard membership format or version")
	}
	for scope, ids := range f.Scopes {
		if !workerv1.ValidIdentity(scope) || len(ids) == 0 {
			return fmt.Errorf("invalid scope %q in membership file", scope)
		}
		s := &membership{members: make(map[string]*member, len(ids))}
		for _, id := range ids {
			if !workerv1.ValidIdentity(id) || s.members[id] != nil {
				return fmt.Errorf("invalid or duplicate shard %q in scope %q", id, scope)
			}
			s.members[id] = &member{}
		}
		r.scopes[scope] = s
	}
	return nil
}

// save runs with exclusive access. A file and directory sync bracket the
// atomic rename so a successful registration survives a gateway restart.
func (r *registry) save() error {
	f := membershipFile{Version: 1, Scopes: make(map[string][]string, len(r.scopes))}
	for scope, s := range r.scopes {
		ids := make([]string, 0, len(s.members))
		for id := range s.members {
			ids = append(ids, id)
		}
		sort.Strings(ids)
		f.Scopes[scope] = ids
	}
	dir, err := os.Open(filepath.Dir(r.file))
	if err != nil {
		return err
	}
	defer dir.Close()
	tmp, err := os.CreateTemp(dir.Name(), ".chronorank-membership-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	if err = json.NewEncoder(tmp).Encode(f); err == nil {
		err = tmp.Sync()
	}
	if err = errors.Join(err, tmp.Close()); err != nil {
		return err
	}
	if err := os.Rename(tmp.Name(), r.file); err != nil {
		return err
	}
	if err := dir.Sync(); err != nil {
		// The rename succeeded but its durability is unknown. Only a reopen
		// can safely reconcile the persisted state and our caller's rollback.
		r.closed = true
		return err
	}
	return nil
}
