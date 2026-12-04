// Package store defines the standard database operations shared by every
// storage engine of the project, and routes them to the engine chosen by
// configuration.
//
// Specification:
//   - Every engine implements [Store] with the same verbs: Insert, Upsert,
//     Update, Delete, Get, Search, Len and Close.
//   - Records use one data model, [Record], for every engine. Engines reject
//     the fields they do not support with [ErrUnsupported] instead of
//     silently ignoring them.
//   - [Open] builds a Store from a [Config]; a [Router] holds several named
//     stores and sends each operation to the store named by its route.
//
// Engines:
//   - [EngineGraph]: the in-memory mixed graph of package graph. Records are
//     nodes, Edges are weighted relations, and Search matches metadata text.
//     With Path set, commits are journaled to that file and replayed on open.
//   - [EngineGraphOLAP]: the graph engine plus analytics. Writes and reads
//     behave as in EngineGraph; [Analytical.Snapshot] returns a cached,
//     immutable CSR view of the graph (package olap) for algorithms such as
//     PageRank, shortest paths and connected components. The view is rebuilt
//     only after writes.
//   - [EngineHNSW]: an in-memory HNSW vector index. Not durable: Path must be
//     empty. Search is approximate k-nearest-neighbor search.
//   - [EngineDiskANN]: the durable vector database of package vector (write-
//     ahead log, HNSW memtable, DiskANN segments) in directory Path.
//
// Errors returned by every engine match the sentinels of this package through
// [errors.Is]: [ErrNotFound], [ErrExists], [ErrInvalid], [ErrUnsupported] and
// [ErrClosed]. The engine's own error stays in the chain.
package store

import (
	"errors"
	"fmt"

	"github.com/fredcamps/charmego/internal/vector"
)

// Engine names a storage engine.
type Engine string

// The supported engines.
const (
	EngineGraph     Engine = "graph"
	EngineGraphOLAP Engine = "graph-olap"
	EngineHNSW      Engine = "hnsw"
	EngineDiskANN   Engine = "diskann"
)

var (
	// ErrNotFound is matched by errors for a missing record, store or
	// database.
	ErrNotFound = errors.New("store: not found")
	// ErrExists is matched by errors for inserting an existing record.
	ErrExists = errors.New("store: record already exists")
	// ErrInvalid is matched by errors for an invalid record, query, ID or
	// configuration.
	ErrInvalid = errors.New("store: invalid argument")
	// ErrUnsupported is matched by errors for a field or operation the engine
	// does not support.
	ErrUnsupported = errors.New("store: not supported by engine")
	// ErrClosed is matched by errors for using a closed store.
	ErrClosed = errors.New("store: closed")
	// ErrNoRoute is matched by errors for an unknown route name.
	ErrNoRoute = errors.New("store: no such route")
)

// Record is one stored item, in the data model shared by every engine.
type Record struct {
	// ID identifies the record. Vector engines require the decimal form of a
	// uint64.
	ID string
	// Vector is the embedding of the record. Required by vector engines;
	// unsupported by the graph engine.
	Vector []float32
	// Metadata is free-form text data.
	Metadata map[string]string
	// Directed and Edges describe graph relations. Graph engine only.
	Directed bool
	Edges    []Edge
}

// Edge is a weighted relation from a record to the record with ID To.
type Edge struct {
	To     string
	Weight float64
}

// Query selects records for [Store.Search].
type Query struct {
	// Vector is the query embedding for vector engines.
	Vector []float32
	// Text is matched, ignoring case, against record metadata by the graph
	// engine; an empty Text matches every record.
	Text string
	// K bounds the number of hits. Vector engines require K > 0; for the
	// graph engine, K <= 0 means no limit.
	K int
}

// Hit is one search result.
type Hit struct {
	Record Record
	// Distance is the distance to the query vector for vector engines; zero
	// for the graph engine.
	Distance float32
}

// Store is the standard set of database operations every engine implements.
//
// Specification:
//   - Insert adds a record and fails with [ErrExists] if its ID is taken.
//   - Update replaces a record and fails with [ErrNotFound] if it is missing.
//   - Upsert inserts or replaces a record.
//   - Delete removes a record and fails with [ErrNotFound] if it is missing.
//   - Get returns a copy of a record, or fails with [ErrNotFound].
//   - Search returns hits for q, best first; no match is an empty result,
//     not an error.
//   - Apply runs a batch of operations atomically: all of them or none.
//     Operations see the effects of the ones before them; an [OpCheck]
//     that does not hold fails the batch with [ErrConflict], which gives
//     compare-and-set for read-modify-write. Errors name the failing
//     operation's index.
//   - Each write is atomic: on error the store is unchanged.
//
// Concurrency: implementations are safe for concurrent use.
type Store interface {
	Engine() Engine
	Insert(rec Record) error
	Upsert(rec Record) error
	Update(rec Record) error
	Delete(id string) error
	Apply(ops []Op) error
	Get(id string) (Record, error)
	Search(q Query) ([]Hit, error)
	Len() int
	Close() error
}

// Config selects and configures the engine of a store.
type Config struct {
	// Name is the route of the store in a [Router]. Ignored by [Open].
	Name string
	// Engine selects the storage engine. Required.
	Engine Engine
	// Path is the journal file of the graph and graph-olap engines (optional;
	// empty means in memory only) or the directory of the DiskANN engine
	// (required). Must be empty for the HNSW engine.
	Path string
	// Vector configures the vector engines: Dim is required, and zero values
	// elsewhere take engine defaults. The HNSW engine uses Dim, Metric, M,
	// EfConstruction, EfSearch and Seed. Must be zero for the graph engines.
	Vector vector.Options
	// Schema constrains the records of the store; nil means none, or the
	// schema stored with a durable store.
	//
	// A durable store keeps its schema next to its data (<Path>.schema.json
	// for graph journals, <Path>/schema.json for DiskANN). On open, a schema
	// that differs from the stored one is accepted only if every stored
	// record satisfies it, and then replaces it. To relax a stored schema,
	// pass a looser one, such as &Schema{AllowUnknown: true}.
	Schema *Schema
}

// Open creates or opens the store described by cfg.
//
// Errors:
//   - [ErrInvalid] for an unknown engine, a Path or Vector setting the
//     engine does not accept, an invalid schema, or stored records that
//     violate a new schema (see [Config.Schema]).
//   - Any error of the engine while opening.
func Open(cfg Config) (Store, error) {
	if cfg.Schema != nil {
		if err := checkSchemaForEngine(cfg.Schema, cfg.Engine); err != nil {
			return nil, err
		}
	}
	inner, err := openEngine(cfg)
	if err != nil {
		return nil, err
	}
	schema, err := resolveSchema(cfg, inner)
	if err != nil {
		return nil, errors.Join(err, inner.Close())
	}
	if schema == nil {
		return inner, nil
	}
	return withSchema(inner, schema), nil
}

// openEngine opens the engine of cfg, without its schema.
func openEngine(cfg Config) (Store, error) {
	switch cfg.Engine {
	case EngineGraph, EngineGraphOLAP:
		if cfg.Vector != (vector.Options{}) {
			return nil, fmt.Errorf("%w: %s engine takes no vector options", ErrInvalid, cfg.Engine)
		}
		if cfg.Engine == EngineGraphOLAP {
			return openOLAP(cfg.Path)
		}
		return openGraph(cfg.Path)
	case EngineHNSW:
		if cfg.Path != "" {
			return nil, fmt.Errorf("%w: hnsw engine is in memory only; use %q for a path", ErrInvalid, EngineDiskANN)
		}
		return openHNSW(cfg.Vector)
	case EngineDiskANN:
		if cfg.Path == "" {
			return nil, fmt.Errorf("%w: diskann engine requires a directory path", ErrInvalid)
		}
		return openDiskANN(cfg.Path, cfg.Vector)
	default:
		return nil, fmt.Errorf("%w: unknown engine %q", ErrInvalid, cfg.Engine)
	}
}

// --- Helpers shared by the vector engines ---

// requireVectorRecord rejects graph-only fields.
func requireVectorRecord(rec Record) error {
	if rec.Directed || len(rec.Edges) > 0 {
		return fmt.Errorf("%w: vector engines do not store edges", ErrUnsupported)
	}
	return nil
}

// requireVectorQuery rejects queries a vector engine cannot answer.
func requireVectorQuery(q Query) error {
	if q.Text != "" {
		return fmt.Errorf("%w: vector engines do not search text", ErrUnsupported)
	}
	if q.K <= 0 {
		return fmt.Errorf("%w: k must be positive, got %d", ErrInvalid, q.K)
	}
	return nil
}

// wrap annotates err with the store sentinel it corresponds to, keeping the
// engine's error in the chain.
func wrap(sentinel, err error) error {
	if err == nil || errors.Is(err, sentinel) {
		return err
	}
	return fmt.Errorf("%w: %w", sentinel, err)
}
