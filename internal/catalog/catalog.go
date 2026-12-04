// Package catalog manages multiple named databases, each a namespace of
// stores with their own engine, schema and vector shape.
//
// Specification:
//   - A [Catalog] owns a data directory. catalog.json lists every database
//     and store; it is the source of truth and is replaced atomically on
//     every change, so a crash leaves either the old or the new catalog.
//   - Each store keeps all its files in databases/<database>/<store>/, so
//     dropping a store or a database removes one directory.
//   - Files under databases/ that catalog.json does not list are leftovers of
//     a drop interrupted by a crash; [Open] deletes them.
//   - Names of databases and stores follow [config.ValidateName]. Store
//     names are unique within a database; the same store name may exist in
//     any number of databases, fully isolated from each other.
//   - The default database (config default_database) always exists: Open
//     creates it, and it cannot be dropped. At most config max_databases
//     databases exist.
//   - A store's engine, schema, vector dimension and metric are fixed when it
//     is created and recorded in the catalog, so later changes to the global
//     settings never break existing stores.
//
// Errors match the sentinels of package store through [errors.Is]:
// [store.ErrNotFound], [store.ErrExists], [store.ErrInvalid] and
// [store.ErrClosed].
//
// Concurrency: a Catalog and its Databases are safe for concurrent use.
// Creating and dropping are serialized; reads and store operations run in
// parallel.
package catalog

import (
	"bytes"
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"sync"

	"github.com/fredcamps/charmego/internal/config"
	"github.com/fredcamps/charmego/internal/fsutil"
	"github.com/fredcamps/charmego/internal/store"
	"github.com/fredcamps/charmego/internal/vector/distance"
)

const (
	catalogFile    = "catalog.json"
	databasesDir   = "databases"
	catalogVersion = 1
)

// manifest is the content of catalog.json.
type manifest struct {
	Version   int                       `json:"version"`
	Databases map[string]*databaseEntry `json:"databases"`
}

type databaseEntry struct {
	Stores map[string]*storeEntry `json:"stores"`
}

type storeEntry struct {
	Engine          store.Engine  `json:"engine"`
	VectorDimension int           `json:"vector_dimension,omitempty"`
	VectorMetric    string        `json:"vector_metric,omitempty"`
	Schema          *store.Schema `json:"schema,omitempty"`
}

// StoreOptions configures a new store. Zero values take the settings'
// defaults.
type StoreOptions struct {
	// Engine defaults to default_engine.
	Engine store.Engine
	// Schema constrains the store's records; nil means none.
	Schema *store.Schema
	// VectorDimension and VectorMetric override vector_dimension and
	// vector_metric for a vector store. Must be zero for graph stores.
	VectorDimension int
	VectorMetric    distance.Metric
}

// StoreInfo describes a store.
type StoreInfo struct {
	Name            string
	Engine          store.Engine
	VectorDimension int             // zero for graph stores
	VectorMetric    distance.Metric // zero for graph stores
	Schema          *store.Schema   // nil if none
}

// Catalog is an open set of databases.
type Catalog struct {
	mu        sync.RWMutex
	settings  config.Settings
	manifest  manifest
	databases map[string]*Database
	closed    bool
}

// Database is a named namespace of stores.
//
// A Database obtained before [Catalog.DropDatabase] reports
// [store.ErrNotFound] afterwards, and its stores report [store.ErrClosed].
type Database struct {
	name    string
	catalog *Catalog
	stores  map[string]store.Store // guarded by catalog.mu
	dropped bool                   // guarded by catalog.mu
}

// Open opens the catalog in settings.DataDirectory, creating it on first use,
// and opens every store it lists.
//
// Postconditions:
//   - The default database exists.
//   - Leftover files of interrupted drops and catalog writes are removed.
//
// Errors:
//   - [store.ErrInvalid] for invalid settings, a damaged catalog.json, or a
//     databases/ directory with data but no catalog.json (refusing to treat
//     that data as leftovers).
//   - The error of any store that fails to open, naming it; stores opened
//     before it are closed.
//   - Any I/O error.
func Open(settings config.Settings) (*Catalog, error) {
	if err := settings.Validate(); err != nil {
		return nil, wrapInvalid(err)
	}
	c := &Catalog{settings: settings, databases: make(map[string]*Database)}
	if err := os.MkdirAll(c.path(databasesDir), 0o700); err != nil {
		return nil, fmt.Errorf("catalog: create data directory: %w", err)
	}
	fsutil.RemoveTemp(c.path(catalogFile))
	if err := c.load(); err != nil {
		return nil, err
	}
	if err := c.removeLeftovers(); err != nil {
		return nil, err
	}

	if _, ok := c.manifest.Databases[settings.DefaultDatabase]; !ok {
		c.manifest.Databases[settings.DefaultDatabase] = &databaseEntry{Stores: map[string]*storeEntry{}}
		if err := c.save(); err != nil {
			return nil, err
		}
	}
	for _, dbName := range slices.Sorted(maps.Keys(c.manifest.Databases)) {
		db := &Database{name: dbName, catalog: c, stores: make(map[string]store.Store)}
		c.databases[dbName] = db
		for _, storeName := range slices.Sorted(maps.Keys(c.manifest.Databases[dbName].Stores)) {
			s, err := c.openStore(dbName, storeName, c.manifest.Databases[dbName].Stores[storeName])
			if err != nil {
				return nil, errors.Join(fmt.Errorf("catalog: open store %s/%s: %w", dbName, storeName, err), c.closeAll())
			}
			db.stores[storeName] = s
		}
	}
	return c, nil
}

func (c *Catalog) path(elem ...string) string {
	return filepath.Join(append([]string{c.settings.DataDirectory}, elem...)...)
}

func (c *Catalog) storeDir(db, name string) string { return c.path(databasesDir, db, name) }

// load reads catalog.json into c.manifest; a missing file yields an empty
// manifest when databases/ is empty too.
func (c *Catalog) load() error {
	data, err := os.ReadFile(c.path(catalogFile))
	if errors.Is(err, os.ErrNotExist) {
		entries, err := os.ReadDir(c.path(databasesDir))
		if err != nil {
			return fmt.Errorf("catalog: read data directory: %w", err)
		}
		if len(entries) > 0 {
			return fmt.Errorf("%w: %s holds data but %s is missing; restore the catalog file instead of starting empty",
				store.ErrInvalid, c.path(databasesDir), c.path(catalogFile))
		}
		c.manifest = manifest{Version: catalogVersion, Databases: map[string]*databaseEntry{}}
		return nil
	}
	if err != nil {
		return fmt.Errorf("catalog: read catalog: %w", err)
	}

	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&c.manifest); err != nil {
		return fmt.Errorf("%w: catalog %s: %w", store.ErrInvalid, c.path(catalogFile), err)
	}
	if c.manifest.Version != catalogVersion {
		return fmt.Errorf("%w: catalog version %d is not supported (want %d)", store.ErrInvalid, c.manifest.Version, catalogVersion)
	}
	if c.manifest.Databases == nil {
		c.manifest.Databases = map[string]*databaseEntry{}
	}
	for dbName, db := range c.manifest.Databases {
		if err := config.ValidateName("database", dbName); err != nil {
			return wrapInvalid(err)
		}
		if db == nil || db.Stores == nil {
			c.manifest.Databases[dbName] = &databaseEntry{Stores: map[string]*storeEntry{}}
			continue
		}
		for storeName, entry := range db.Stores {
			if err := config.ValidateName("store", storeName); err != nil {
				return wrapInvalid(err)
			}
			if entry == nil {
				return fmt.Errorf("%w: catalog store %s/%s has no entry", store.ErrInvalid, dbName, storeName)
			}
		}
	}
	return nil
}

// save writes c.manifest to catalog.json atomically.
func (c *Catalog) save() error {
	data, err := json.MarshalIndent(c.manifest, "", "  ")
	if err != nil {
		return fmt.Errorf("catalog: encode catalog: %w", err)
	}
	if err := fsutil.WriteFileAtomic(c.path(catalogFile), append(data, '\n')); err != nil {
		return fmt.Errorf("catalog: write catalog: %w", err)
	}
	return nil
}

// removeLeftovers deletes database and store directories the manifest does
// not list.
func (c *Catalog) removeLeftovers() error {
	dbEntries, err := os.ReadDir(c.path(databasesDir))
	if err != nil {
		return fmt.Errorf("catalog: read data directory: %w", err)
	}
	for _, dbEntry := range dbEntries {
		db, listed := c.manifest.Databases[dbEntry.Name()]
		if !listed {
			if err := os.RemoveAll(c.path(databasesDir, dbEntry.Name())); err != nil {
				return fmt.Errorf("catalog: remove leftover database: %w", err)
			}
			continue
		}
		storeEntries, err := os.ReadDir(c.path(databasesDir, dbEntry.Name()))
		if err != nil {
			return fmt.Errorf("catalog: read database directory: %w", err)
		}
		for _, storeEntry := range storeEntries {
			if _, listed := db.Stores[storeEntry.Name()]; !listed {
				if err := os.RemoveAll(c.storeDir(dbEntry.Name(), storeEntry.Name())); err != nil {
					return fmt.Errorf("catalog: remove leftover store: %w", err)
				}
			}
		}
	}
	return nil
}

// storeConfig returns the store.Config of a catalog entry.
func (c *Catalog) storeConfig(db, name string, entry *storeEntry) (store.Config, error) {
	dir := c.storeDir(db, name)
	cfg := store.Config{Name: name, Engine: entry.Engine, Schema: entry.Schema}
	switch entry.Engine {
	case store.EngineGraph, store.EngineGraphOLAP:
		if c.settings.GraphJournal {
			cfg.Path = filepath.Join(dir, "graph.journal")
		}
		return cfg, nil
	case store.EngineHNSW, store.EngineDiskANN:
		metric, err := parseMetric(entry.VectorMetric)
		if err != nil {
			return store.Config{}, err
		}
		opts := c.settings.VectorOptions()
		opts.Dim, opts.Metric = entry.VectorDimension, metric
		if entry.Engine == store.EngineHNSW {
			opts.R, opts.BuildL, opts.SearchL, opts.Alpha = 0, 0, 0, 0
		} else {
			cfg.Path = filepath.Join(dir, "vector")
		}
		cfg.Vector = opts
		return cfg, nil
	default:
		return store.Config{}, fmt.Errorf("%w: unknown engine %q", store.ErrInvalid, entry.Engine)
	}
}

// openStore opens the store of a catalog entry.
func (c *Catalog) openStore(db, name string, entry *storeEntry) (store.Store, error) {
	cfg, err := c.storeConfig(db, name, entry)
	if err != nil {
		return nil, err
	}
	return store.Open(cfg)
}

func parseMetric(name string) (distance.Metric, error) {
	for m := distance.L2; m.Valid(); m++ {
		if m.String() == name {
			return m, nil
		}
	}
	return 0, fmt.Errorf("%w: unknown vector metric %q", store.ErrInvalid, name)
}

// wrapInvalid makes err match store.ErrInvalid too.
func wrapInvalid(err error) error { return fmt.Errorf("%w: %w", store.ErrInvalid, err) }

// --- Databases ---

// CreateDatabase creates an empty database.
//
// Errors:
//   - [store.ErrInvalid] for an invalid name or when max_databases are
//     reached; [store.ErrExists] if it exists; [store.ErrClosed]; any I/O
//     error writing the catalog, which then stays unchanged.
func (c *Catalog) CreateDatabase(name string) error {
	if err := config.ValidateName("database", name); err != nil {
		return wrapInvalid(err)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return store.ErrClosed
	}
	if _, exists := c.manifest.Databases[name]; exists {
		return fmt.Errorf("%w: database %q", store.ErrExists, name)
	}
	if len(c.manifest.Databases) >= c.settings.MaxDatabases {
		return fmt.Errorf("%w: max_databases (%d) reached", store.ErrInvalid, c.settings.MaxDatabases)
	}

	c.manifest.Databases[name] = &databaseEntry{Stores: map[string]*storeEntry{}}
	if err := c.save(); err != nil {
		delete(c.manifest.Databases, name)
		return err
	}
	c.databases[name] = &Database{name: name, catalog: c, stores: make(map[string]store.Store)}
	return nil
}

// DropDatabase closes every store of a database and deletes it with its data.
//
// Postconditions:
//   - Once the catalog is written the drop is final: an error closing stores
//     or deleting files is reported, and any leftover files are removed by
//     the next Open.
//
// Errors:
//   - [store.ErrInvalid] for the default database; [store.ErrNotFound] if it
//     does not exist; [store.ErrClosed]; any I/O error.
func (c *Catalog) DropDatabase(name string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return store.ErrClosed
	}
	if name == c.settings.DefaultDatabase {
		return fmt.Errorf("%w: the default database %q cannot be dropped", store.ErrInvalid, name)
	}
	entry, exists := c.manifest.Databases[name]
	if !exists {
		return fmt.Errorf("%w: database %q", store.ErrNotFound, name)
	}

	delete(c.manifest.Databases, name)
	if err := c.save(); err != nil {
		c.manifest.Databases[name] = entry
		return err
	}
	db := c.databases[name]
	delete(c.databases, name)
	db.dropped = true
	err := db.closeStores()
	if rmErr := os.RemoveAll(c.path(databasesDir, name)); rmErr != nil {
		err = errors.Join(err, fmt.Errorf("catalog: remove database files: %w", rmErr))
	}
	return err
}

// Databases returns the database names, sorted.
func (c *Catalog) Databases() []string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return slices.Sorted(maps.Keys(c.databases))
}

// Database returns the database with name; "" means the default database.
//
// Errors:
//   - [store.ErrNotFound] if it does not exist; [store.ErrClosed].
func (c *Catalog) Database(name string) (*Database, error) {
	name = cmp.Or(name, c.settings.DefaultDatabase)
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.closed {
		return nil, store.ErrClosed
	}
	db, ok := c.databases[name]
	if !ok {
		return nil, fmt.Errorf("%w: database %q", store.ErrNotFound, name)
	}
	return db, nil
}

// Close closes every store. Closing twice is a no-op.
func (c *Catalog) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil
	}
	c.closed = true
	return c.closeAll()
}

func (c *Catalog) closeAll() error {
	var errs []error
	for _, name := range slices.Sorted(maps.Keys(c.databases)) {
		errs = append(errs, c.databases[name].closeStores())
	}
	return errors.Join(errs...)
}

// --- Stores ---

// Name returns the database name.
func (d *Database) Name() string { return d.name }

// usable reports why d cannot be used, if it cannot.
//
// Preconditions: the caller holds d.catalog.mu.
func (d *Database) usable() error {
	switch {
	case d.catalog.closed:
		return store.ErrClosed
	case d.dropped:
		return fmt.Errorf("%w: database %q was dropped", store.ErrNotFound, d.name)
	default:
		return nil
	}
}

// CreateStore creates and opens a store.
//
// Errors:
//   - [store.ErrInvalid] for an invalid name, engine, schema or vector
//     override (vector overrides on a graph store); [store.ErrExists] if a
//     store has the name; [store.ErrNotFound] if the database was dropped;
//     [store.ErrClosed]; any error opening the store or writing the catalog.
//     On error nothing is created.
func (d *Database) CreateStore(name string, opts StoreOptions) (store.Store, error) {
	if err := config.ValidateName("store", name); err != nil {
		return nil, wrapInvalid(err)
	}
	c := d.catalog
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := d.usable(); err != nil {
		return nil, err
	}
	entries := c.manifest.Databases[d.name].Stores
	if _, exists := entries[name]; exists {
		return nil, fmt.Errorf("%w: store %s/%s", store.ErrExists, d.name, name)
	}
	entry, err := c.newEntry(opts)
	if err != nil {
		return nil, err
	}
	cfg, err := c.storeConfig(d.name, name, entry)
	if err != nil {
		return nil, err
	}

	dir := c.storeDir(d.name, name)
	if err := os.RemoveAll(dir); err != nil { // never reuse leftovers
		return nil, fmt.Errorf("catalog: clear store directory: %w", err)
	}
	s, err := store.Open(cfg)
	if err != nil {
		return nil, errors.Join(err, os.RemoveAll(dir))
	}
	entries[name] = entry
	if err := c.save(); err != nil {
		delete(entries, name)
		return nil, errors.Join(err, s.Close(), os.RemoveAll(dir))
	}
	d.stores[name] = s
	return s, nil
}

// newEntry resolves opts against the settings.
func (c *Catalog) newEntry(opts StoreOptions) (*storeEntry, error) {
	entry := &storeEntry{Engine: cmp.Or(opts.Engine, c.settings.DefaultEngine), Schema: opts.Schema}
	switch entry.Engine {
	case store.EngineGraph, store.EngineGraphOLAP:
		if opts.VectorDimension != 0 || opts.VectorMetric != 0 {
			return nil, fmt.Errorf("%w: %s stores take no vector dimension or metric", store.ErrInvalid, entry.Engine)
		}
	case store.EngineHNSW, store.EngineDiskANN:
		entry.VectorDimension = cmp.Or(opts.VectorDimension, c.settings.VectorDimension)
		metric := cmp.Or(opts.VectorMetric, c.settings.VectorMetric)
		if !metric.Valid() {
			return nil, fmt.Errorf("%w: invalid vector metric %d", store.ErrInvalid, metric)
		}
		entry.VectorMetric = metric.String()
	default:
		return nil, fmt.Errorf("%w: unknown engine %q", store.ErrInvalid, entry.Engine)
	}
	return entry, nil
}

// DropStore closes a store and deletes it with its data.
//
// Postconditions:
//   - Once the catalog is written the drop is final; see
//     [Catalog.DropDatabase].
//
// Errors:
//   - [store.ErrNotFound] if the store or database does not exist;
//     [store.ErrClosed]; any I/O error.
func (d *Database) DropStore(name string) error {
	c := d.catalog
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := d.usable(); err != nil {
		return err
	}
	entries := c.manifest.Databases[d.name].Stores
	entry, exists := entries[name]
	if !exists {
		return fmt.Errorf("%w: store %s/%s", store.ErrNotFound, d.name, name)
	}

	delete(entries, name)
	if err := c.save(); err != nil {
		entries[name] = entry
		return err
	}
	s := d.stores[name]
	delete(d.stores, name)
	err := s.Close()
	if rmErr := os.RemoveAll(c.storeDir(d.name, name)); rmErr != nil {
		err = errors.Join(err, fmt.Errorf("catalog: remove store files: %w", rmErr))
	}
	return err
}

// Store returns the store with name.
//
// Errors:
//   - [store.ErrNotFound] if the store or database does not exist;
//     [store.ErrClosed].
func (d *Database) Store(name string) (store.Store, error) {
	d.catalog.mu.RLock()
	defer d.catalog.mu.RUnlock()
	if err := d.usable(); err != nil {
		return nil, err
	}
	s, ok := d.stores[name]
	if !ok {
		return nil, fmt.Errorf("%w: store %s/%s", store.ErrNotFound, d.name, name)
	}
	return s, nil
}

// Stores describes every store of the database, sorted by name.
//
// Errors:
//   - [store.ErrNotFound] if the database was dropped; [store.ErrClosed].
func (d *Database) Stores() ([]StoreInfo, error) {
	c := d.catalog
	c.mu.RLock()
	defer c.mu.RUnlock()
	if err := d.usable(); err != nil {
		return nil, err
	}
	entries := c.manifest.Databases[d.name].Stores
	infos := make([]StoreInfo, 0, len(entries))
	for _, name := range slices.Sorted(maps.Keys(entries)) {
		entry := entries[name]
		metric, _ := parseMetric(entry.VectorMetric) // zero for graph stores
		infos = append(infos, StoreInfo{
			Name: name, Engine: entry.Engine,
			VectorDimension: entry.VectorDimension, VectorMetric: metric,
			Schema: store.SchemaOf(d.stores[name]),
		})
	}
	return infos, nil
}

// closeStores closes every store of d.
//
// Preconditions: the caller holds d.catalog.mu for writing.
func (d *Database) closeStores() error {
	var errs []error
	for _, name := range slices.Sorted(maps.Keys(d.stores)) {
		if err := d.stores[name].Close(); err != nil {
			errs = append(errs, fmt.Errorf("catalog: close store %s/%s: %w", d.name, name, err))
		}
	}
	return errors.Join(errs...)
}
