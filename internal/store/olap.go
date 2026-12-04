package store

import (
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/fredcamps/charmego/internal/olap"
)

// Analytical is implemented by stores that answer graph analytics.
type Analytical interface {
	Store
	// Snapshot returns an immutable analytic view of the committed graph.
	// Queries on it run without locks and never see later writes.
	Snapshot() (*olap.Snapshot, error)
}

// olapStore is the [EngineGraphOLAP] implementation of [Store]: a graph
// store for writes and point reads, plus a cached [olap.Snapshot] for
// analytics.
//
// Specification:
//   - Writes, Get, Search and Len behave exactly as in [EngineGraph].
//   - Snapshot rebuilds the analytic view only when a write committed since
//     the last build; otherwise it returns the cached one.
//
// Concurrency: writes hold build for reading, so they run concurrently with
// each other (the graph serializes them) but never during a snapshot build,
// which holds it for writing and so always reads one committed state.
type olapStore struct {
	*graphStore
	build   sync.RWMutex
	version atomic.Uint64 // incremented by every successful write

	snapshot        *olap.Snapshot // guarded by build
	snapshotVersion uint64         // version snapshot was built at
}

var _ Analytical = (*olapStore)(nil)

func openOLAP(path string) (*olapStore, error) {
	g, err := openGraph(path)
	if err != nil {
		return nil, err
	}
	return &olapStore{graphStore: g}, nil
}

func (s *olapStore) Engine() Engine { return EngineGraphOLAP }

func (s *olapStore) Insert(rec Record) error {
	return s.write(func() error { return s.graphStore.Insert(rec) })
}
func (s *olapStore) Upsert(rec Record) error {
	return s.write(func() error { return s.graphStore.Upsert(rec) })
}
func (s *olapStore) Update(rec Record) error {
	return s.write(func() error { return s.graphStore.Update(rec) })
}
func (s *olapStore) Delete(id string) error {
	return s.write(func() error { return s.graphStore.Delete(id) })
}

// write runs op outside snapshot builds and invalidates the cached snapshot
// if op succeeded.
func (s *olapStore) write(op func() error) error {
	s.build.RLock()
	defer s.build.RUnlock()
	if err := op(); err != nil {
		return err
	}
	s.version.Add(1)
	return nil
}

// Snapshot returns the analytic view of the committed graph, rebuilding it
// if a write committed since the last call.
//
// Errors:
//   - [ErrClosed] after Close.
func (s *olapStore) Snapshot() (*olap.Snapshot, error) {
	s.build.Lock()
	defer s.build.Unlock()

	version := s.version.Load()
	if s.snapshot != nil && s.snapshotVersion == version {
		return s.snapshot, nil
	}
	nodes, err := s.graphStore.olapNodes()
	if err != nil {
		return nil, err
	}
	snapshot, err := olap.Build(nodes)
	if err != nil {
		// The graph keeps every relation inside it, so this means a bug.
		return nil, fmt.Errorf("store: build analytic snapshot: %w", err)
	}
	s.snapshot, s.snapshotVersion = snapshot, version
	return snapshot, nil
}

// Close closes the graph and drops the cached snapshot.
func (s *olapStore) Close() error {
	s.build.Lock()
	defer s.build.Unlock()
	s.snapshot = nil
	return s.graphStore.Close()
}

// olapNodes returns every node of the graph as snapshot input, in insertion
// order.
//
// Errors:
//   - [ErrClosed] after Close.
func (s *graphStore) olapNodes() ([]olap.Node, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return nil, ErrClosed
	}
	graphNodes := s.graph.Nodes()
	nodes := make([]olap.Node, len(graphNodes))
	for i, n := range graphNodes {
		nodes[i] = olap.Node{ID: n.Key(), Metadata: n.Metadata()}
		for _, e := range n.Relations() {
			nodes[i].Edges = append(nodes[i].Edges, olap.Edge{To: e.Target.Key(), Weight: e.Weight})
		}
	}
	return nodes, nil
}
