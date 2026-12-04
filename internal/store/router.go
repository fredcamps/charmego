package store

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"

	"github.com/fredcamps/charmego/internal/olap"
)

// Router holds named stores, each opened from a [Config], and routes every
// operation to the store named by its route.
//
// Concurrency: safe for concurrent use. Operations on different routes run
// in parallel; each store serializes its own writes.
type Router struct {
	mu     sync.RWMutex
	routes map[string]Store
	closed bool
}

// NewRouter opens one store per config, routed by Config.Name.
//
// Errors:
//   - [ErrInvalid] if a name is empty or repeated.
//   - Any error of [Open]. Stores opened before the failure are closed.
func NewRouter(configs ...Config) (*Router, error) {
	r := &Router{routes: make(map[string]Store, len(configs))}
	for _, cfg := range configs {
		if err := r.open(cfg); err != nil {
			return nil, errors.Join(err, r.Close())
		}
	}
	return r, nil
}

func (r *Router) open(cfg Config) error {
	if cfg.Name == "" {
		return fmt.Errorf("%w: route name is empty", ErrInvalid)
	}
	if _, taken := r.routes[cfg.Name]; taken {
		return fmt.Errorf("%w: duplicate route %q", ErrInvalid, cfg.Name)
	}
	s, err := Open(cfg)
	if err != nil {
		return fmt.Errorf("route %q: %w", cfg.Name, err)
	}
	r.routes[cfg.Name] = s
	return nil
}

// Route returns the store of route name.
//
// Errors:
//   - [ErrNoRoute] if no store has that name; [ErrClosed] after Close.
func (r *Router) Route(name string) (Store, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.closed {
		return nil, ErrClosed
	}
	s, ok := r.routes[name]
	if !ok {
		return nil, fmt.Errorf("%w: %q", ErrNoRoute, name)
	}
	return s, nil
}

// Routes returns the route names, sorted.
func (r *Router) Routes() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return slices.Sorted(maps.Keys(r.routes))
}

// Insert routes [Store.Insert] to route.
func (r *Router) Insert(route string, rec Record) error {
	return r.with(route, func(s Store) error { return s.Insert(rec) })
}

// Upsert routes [Store.Upsert] to route.
func (r *Router) Upsert(route string, rec Record) error {
	return r.with(route, func(s Store) error { return s.Upsert(rec) })
}

// Update routes [Store.Update] to route.
func (r *Router) Update(route string, rec Record) error {
	return r.with(route, func(s Store) error { return s.Update(rec) })
}

// Delete routes [Store.Delete] to route.
func (r *Router) Delete(route, id string) error {
	return r.with(route, func(s Store) error { return s.Delete(id) })
}

// Get routes [Store.Get] to route.
func (r *Router) Get(route, id string) (rec Record, err error) {
	err = r.with(route, func(s Store) error {
		rec, err = s.Get(id)
		return err
	})
	return rec, err
}

// Search routes [Store.Search] to route.
func (r *Router) Search(route string, q Query) (hits []Hit, err error) {
	err = r.with(route, func(s Store) error {
		hits, err = s.Search(q)
		return err
	})
	return hits, err
}

// Snapshot returns the analytic snapshot of route.
//
// Errors:
//   - [ErrUnsupported] if the route's engine has no analytics (see
//     [Analytical]); the errors of Route and of the store's Snapshot.
func (r *Router) Snapshot(route string) (*olap.Snapshot, error) {
	s, err := r.Route(route)
	if err != nil {
		return nil, err
	}
	analytical, ok := s.(Analytical)
	if !ok {
		return nil, fmt.Errorf("%w: route %q (%s) has no analytics", ErrUnsupported, route, s.Engine())
	}
	return analytical.Snapshot()
}

// with runs op on the store of route.
func (r *Router) with(route string, op func(Store) error) error {
	s, err := r.Route(route)
	if err != nil {
		return err
	}
	return op(s)
}

// Close closes every store and joins their errors. Closing twice is a no-op.
func (r *Router) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return nil
	}
	r.closed = true
	var errs []error
	for _, name := range slices.Sorted(maps.Keys(r.routes)) {
		if err := r.routes[name].Close(); err != nil {
			errs = append(errs, fmt.Errorf("route %q: %w", name, err))
		}
	}
	return errors.Join(errs...)
}
