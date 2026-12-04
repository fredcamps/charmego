package catalog

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/fredcamps/charmego/internal/config"
	"github.com/fredcamps/charmego/internal/store"
	"github.com/fredcamps/charmego/internal/vector/distance"
)

func testSettings(t *testing.T) config.Settings {
	t.Helper()
	s := config.Default()
	s.DataDirectory = t.TempDir()
	s.VectorDimension = 2
	return s
}

func openCatalog(t *testing.T, settings config.Settings) *Catalog {
	t.Helper()
	c, err := Open(settings)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func mustOK(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func mustErr(t *testing.T, err, want error) {
	t.Helper()
	if !errors.Is(err, want) {
		t.Fatalf("err = %v, want %v", err, want)
	}
}

func database(t *testing.T, c *Catalog, name string) *Database {
	t.Helper()
	db, err := c.Database(name)
	mustOK(t, err)
	return db
}

func createStore(t *testing.T, db *Database, name string, opts StoreOptions) store.Store {
	t.Helper()
	s, err := db.CreateStore(name, opts)
	if err != nil {
		t.Fatalf("CreateStore(%s): %v", name, err)
	}
	return s
}

func vectorRecord(id string, md map[string]string) store.Record {
	return store.Record{ID: id, Vector: []float32{1, 2}, Metadata: md}
}

func exists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

func TestOpen_createsDefaultDatabase(t *testing.T) {
	settings := testSettings(t)
	c := openCatalog(t, settings)
	if got := c.Databases(); !slices.Equal(got, []string{"default"}) {
		t.Fatalf("Databases = %v", got)
	}
	db := database(t, c, "")
	if db.Name() != "default" {
		t.Fatalf("Database(\"\") = %q, want the default", db.Name())
	}
	if !exists(filepath.Join(settings.DataDirectory, "catalog.json")) {
		t.Fatal("catalog.json not written")
	}
}

func TestCatalog_databasesAreIsolated(t *testing.T) {
	c := openCatalog(t, testSettings(t))
	mustOK(t, c.CreateDatabase("sales"))
	mustOK(t, c.CreateDatabase("hr"))
	if got := c.Databases(); !slices.Equal(got, []string{"default", "hr", "sales"}) {
		t.Fatalf("Databases = %v", got)
	}

	// The same store name and record ID live independently in each database.
	for _, name := range []string{"sales", "hr"} {
		s := createStore(t, database(t, c, name), "people", StoreOptions{Engine: store.EngineGraph})
		mustOK(t, s.Insert(store.Record{ID: "1", Metadata: map[string]string{"db": name}}))
	}
	for _, name := range []string{"sales", "hr"} {
		s, err := database(t, c, name).Store("people")
		mustOK(t, err)
		got, err := s.Get("1")
		if err != nil || got.Metadata["db"] != name {
			t.Fatalf("%s/people Get = (%+v, %v)", name, got, err)
		}
	}
}

func TestDatabase_everyEngine(t *testing.T) {
	c := openCatalog(t, testSettings(t))
	db := database(t, c, "")
	schema := &store.Schema{Fields: map[string]store.Field{"n": {Type: store.TypeInt}}}

	for _, engine := range []store.Engine{store.EngineGraph, store.EngineGraphOLAP, store.EngineHNSW, store.EngineDiskANN} {
		s := createStore(t, db, string(engine), StoreOptions{Engine: engine, Schema: schema})
		rec := store.Record{ID: "1", Metadata: map[string]string{"n": "007"}}
		if engine == store.EngineHNSW || engine == store.EngineDiskANN {
			rec.Vector = []float32{1, 2}
		}
		mustOK(t, s.Insert(rec))
		if got, _ := s.Get("1"); got.Metadata["n"] != "7" {
			t.Fatalf("%s: schema not applied: %+v", engine, got)
		}
		_, analytical := s.(store.Analytical)
		if analytical != (engine == store.EngineGraphOLAP) {
			t.Fatalf("%s: Analytical = %v", engine, analytical)
		}
	}

	infos, err := db.Stores()
	mustOK(t, err)
	if len(infos) != 4 || infos[0].Name != "diskann" || infos[0].VectorDimension != 2 || infos[0].VectorMetric != distance.Cosine {
		t.Fatalf("Stores = %+v", infos)
	}
	if graph := infos[1]; graph.Engine != store.EngineGraph || graph.VectorDimension != 0 || graph.VectorMetric != 0 || graph.Schema == nil {
		t.Fatalf("graph info = %+v", graph)
	}
}

func TestDatabase_defaultsAndOverrides(t *testing.T) {
	settings := testSettings(t)
	settings.DefaultEngine = store.EngineHNSW
	c := openCatalog(t, settings)
	db := database(t, c, "")

	s := createStore(t, db, "defaults", StoreOptions{})
	if s.Engine() != store.EngineHNSW {
		t.Fatalf("default engine = %s", s.Engine())
	}
	wide := createStore(t, db, "wide", StoreOptions{VectorDimension: 3, VectorMetric: distance.L2})
	mustOK(t, wide.Insert(store.Record{ID: "1", Vector: []float32{1, 2, 3}}))
	mustErr(t, wide.Insert(store.Record{ID: "2", Vector: []float32{1, 2}}), store.ErrInvalid)

	infos, _ := db.Stores()
	if infos[1].VectorDimension != 3 || infos[1].VectorMetric != distance.L2 {
		t.Fatalf("override info = %+v", infos[1])
	}
}

func TestCatalog_reopen(t *testing.T) {
	settings := testSettings(t)
	c, err := Open(settings)
	mustOK(t, err)
	mustOK(t, c.CreateDatabase("sales"))
	sales := database(t, c, "sales")
	schema := &store.Schema{Fields: map[string]store.Field{"k": {Type: store.TypeString, Required: true}}}
	graph := createStore(t, sales, "orders", StoreOptions{Engine: store.EngineGraph, Schema: schema})
	mustOK(t, graph.Insert(store.Record{ID: "o1", Metadata: map[string]string{"k": "v"}}))
	vectors := createStore(t, sales, "docs", StoreOptions{Engine: store.EngineDiskANN})
	mustOK(t, vectors.Insert(vectorRecord("1", nil)))
	memory := createStore(t, sales, "cache", StoreOptions{Engine: store.EngineHNSW, Schema: schema})
	mustOK(t, memory.Insert(vectorRecord("1", map[string]string{"k": "v"})))
	mustOK(t, c.Close())
	mustOK(t, c.Close())

	// Changing the global vector settings must not affect existing stores.
	settings.VectorDimension = 8
	settings.VectorMetric = distance.InnerProduct
	c = openCatalog(t, settings)
	if got := c.Databases(); !slices.Equal(got, []string{"default", "sales"}) {
		t.Fatalf("Databases after reopen = %v", got)
	}
	sales = database(t, c, "sales")

	orders, err := sales.Store("orders")
	mustOK(t, err)
	if got, err := orders.Get("o1"); err != nil || got.Metadata["k"] != "v" {
		t.Fatalf("durable graph data lost: (%+v, %v)", got, err)
	}
	mustErr(t, orders.Insert(store.Record{ID: "o2"}), store.ErrInvalid) // schema kept

	docs, err := sales.Store("docs")
	mustOK(t, err)
	if _, err := docs.Get("1"); err != nil {
		t.Fatalf("durable vector data lost: %v", err)
	}
	mustOK(t, docs.Insert(vectorRecord("2", nil))) // still dimension 2

	cache, err := sales.Store("cache")
	mustOK(t, err)
	if cache.Len() != 0 {
		t.Fatalf("in-memory store kept %d records across a restart", cache.Len())
	}
	mustErr(t, cache.Insert(vectorRecord("1", nil)), store.ErrInvalid) // schema from the catalog
}

func TestCatalog_graphJournalOff(t *testing.T) {
	settings := testSettings(t)
	settings.GraphJournal = false
	c, err := Open(settings)
	mustOK(t, err)
	s := createStore(t, database(t, c, ""), "g", StoreOptions{Engine: store.EngineGraph})
	mustOK(t, s.Insert(store.Record{ID: "1"}))
	mustOK(t, c.Close())

	c = openCatalog(t, settings)
	s, err = database(t, c, "").Store("g")
	mustOK(t, err)
	if s.Len() != 0 {
		t.Fatal("memory-only graph store kept data")
	}
}

func TestCatalog_dropStore(t *testing.T) {
	settings := testSettings(t)
	c := openCatalog(t, settings)
	db := database(t, c, "")
	s := createStore(t, db, "docs", StoreOptions{Engine: store.EngineDiskANN})
	mustOK(t, s.Insert(vectorRecord("1", nil)))
	dir := filepath.Join(settings.DataDirectory, "databases", "default", "docs")
	if !exists(dir) {
		t.Fatal("store directory missing")
	}

	mustOK(t, db.DropStore("docs"))
	if exists(dir) {
		t.Fatal("store files kept after drop")
	}
	_, err := s.Get("1")
	mustErr(t, err, store.ErrClosed)
	_, err = db.Store("docs")
	mustErr(t, err, store.ErrNotFound)
	mustErr(t, db.DropStore("docs"), store.ErrNotFound)

	// The name can be reused, starting empty.
	again := createStore(t, db, "docs", StoreOptions{Engine: store.EngineDiskANN})
	if again.Len() != 0 {
		t.Fatal("recreated store has old data")
	}
}

func TestCatalog_dropDatabase(t *testing.T) {
	settings := testSettings(t)
	c := openCatalog(t, settings)
	mustOK(t, c.CreateDatabase("tmp"))
	db := database(t, c, "tmp")
	s := createStore(t, db, "g", StoreOptions{Engine: store.EngineGraph})
	mustOK(t, s.Insert(store.Record{ID: "1"}))

	mustOK(t, c.DropDatabase("tmp"))
	if exists(filepath.Join(settings.DataDirectory, "databases", "tmp")) {
		t.Fatal("database files kept after drop")
	}
	mustErr(t, s.Insert(store.Record{ID: "2"}), store.ErrClosed)
	_, err := c.Database("tmp")
	mustErr(t, err, store.ErrNotFound)
	_, err = db.Store("g")
	mustErr(t, err, store.ErrNotFound)
	_, err = db.CreateStore("x", StoreOptions{})
	mustErr(t, err, store.ErrNotFound)
	mustErr(t, db.DropStore("g"), store.ErrNotFound)
	_, err = db.Stores()
	mustErr(t, err, store.ErrNotFound)
	mustErr(t, c.DropDatabase("tmp"), store.ErrNotFound)

	mustOK(t, c.CreateDatabase("tmp"))
	infos, _ := database(t, c, "tmp").Stores()
	if len(infos) != 0 {
		t.Fatal("recreated database has old stores")
	}
}

func TestCatalog_errors(t *testing.T) {
	settings := testSettings(t)
	settings.MaxDatabases = 2
	c := openCatalog(t, settings)
	db := database(t, c, "")

	mustErr(t, c.CreateDatabase("Bad Name"), store.ErrInvalid)
	mustErr(t, c.CreateDatabase("default"), store.ErrExists)
	mustOK(t, c.CreateDatabase("second"))
	mustErr(t, c.CreateDatabase("third"), store.ErrInvalid) // max_databases
	mustErr(t, c.DropDatabase("default"), store.ErrInvalid)
	_, err := c.Database("missing")
	mustErr(t, err, store.ErrNotFound)

	createStore(t, db, "s", StoreOptions{Engine: store.EngineGraph})
	for name, tc := range map[string]struct {
		store string
		opts  StoreOptions
		want  error
	}{
		"bad name":            {"../x", StoreOptions{}, store.ErrInvalid},
		"exists":              {"s", StoreOptions{}, store.ErrExists},
		"unknown engine":      {"x", StoreOptions{Engine: "btree"}, store.ErrInvalid},
		"vector dim on graph": {"x", StoreOptions{Engine: store.EngineGraph, VectorDimension: 3}, store.ErrInvalid},
		"metric on graph":     {"x", StoreOptions{Engine: store.EngineGraphOLAP, VectorMetric: distance.L2}, store.ErrInvalid},
		"bad metric":          {"x", StoreOptions{Engine: store.EngineHNSW, VectorMetric: 9}, store.ErrInvalid},
		"bad schema":          {"x", StoreOptions{Schema: &store.Schema{Fields: map[string]store.Field{"f": {Type: "uuid"}}}}, store.ErrInvalid},
		"edge rule on vector": {"x", StoreOptions{Engine: store.EngineHNSW, Schema: &store.Schema{Edges: &store.EdgeRule{}}}, store.ErrInvalid},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := db.CreateStore(tc.store, tc.opts)
			mustErr(t, err, tc.want)
		})
	}
	infos, _ := db.Stores()
	if len(infos) != 1 {
		t.Fatalf("failed creates left stores behind: %+v", infos)
	}
	if exists(filepath.Join(settings.DataDirectory, "databases", "default", "x")) {
		t.Fatal("failed create left files behind")
	}
}

func TestCatalog_closed(t *testing.T) {
	c, err := Open(testSettings(t))
	mustOK(t, err)
	db := database(t, c, "")
	s := createStore(t, db, "s", StoreOptions{Engine: store.EngineGraph})
	mustOK(t, c.Close())

	mustErr(t, s.Insert(store.Record{ID: "1"}), store.ErrClosed)
	mustErr(t, c.CreateDatabase("x"), store.ErrClosed)
	mustErr(t, c.DropDatabase("x"), store.ErrClosed)
	_, err = c.Database("")
	mustErr(t, err, store.ErrClosed)
	_, err = db.Store("s")
	mustErr(t, err, store.ErrClosed)
	_, err = db.CreateStore("t", StoreOptions{})
	mustErr(t, err, store.ErrClosed)
}

func TestOpen_removesLeftovers(t *testing.T) {
	settings := testSettings(t)
	c, err := Open(settings)
	mustOK(t, err)
	createStore(t, database(t, c, ""), "kept", StoreOptions{Engine: store.EngineGraph})
	mustOK(t, c.Close())

	root := settings.DataDirectory
	for _, dir := range []string{
		filepath.Join(root, "databases", "dropped-db", "s"),
		filepath.Join(root, "databases", "default", "dropped-store"),
	} {
		mustOK(t, os.MkdirAll(dir, 0o700))
	}
	mustOK(t, os.WriteFile(filepath.Join(root, "catalog.json.tmp-123"), nil, 0o600))

	openCatalog(t, settings)
	for _, gone := range []string{"databases/dropped-db", "databases/default/dropped-store", "catalog.json.tmp-123"} {
		if exists(filepath.Join(root, gone)) {
			t.Errorf("leftover %s not removed", gone)
		}
	}
	if !exists(filepath.Join(root, "databases", "default", "kept")) {
		t.Fatal("listed store removed")
	}
}

func TestOpen_refusesDataWithoutCatalog(t *testing.T) {
	settings := testSettings(t)
	mustOK(t, os.MkdirAll(filepath.Join(settings.DataDirectory, "databases", "sales", "orders"), 0o700))
	_, err := Open(settings)
	mustErr(t, err, store.ErrInvalid)
	if !exists(filepath.Join(settings.DataDirectory, "databases", "sales", "orders")) {
		t.Fatal("data deleted although the catalog was missing")
	}
}

func TestOpen_damagedCatalog(t *testing.T) {
	for name, content := range map[string]string{
		"not json":        `{`,
		"unknown key":     `{"version": 1, "databases": {}, "extra": 1}`,
		"wrong version":   `{"version": 2, "databases": {}}`,
		"bad db name":     `{"version": 1, "databases": {"Bad": {"stores": {}}}}`,
		"bad store name":  `{"version": 1, "databases": {"default": {"stores": {"a/b": {"engine": "graph"}}}}}`,
		"null store":      `{"version": 1, "databases": {"default": {"stores": {"s": null}}}}`,
		"unknown engine":  `{"version": 1, "databases": {"default": {"stores": {"s": {"engine": "btree"}}}}}`,
		"unknown metric":  `{"version": 1, "databases": {"default": {"stores": {"s": {"engine": "hnsw", "vector_dimension": 2, "vector_metric": "manhattan"}}}}}`,
		"invalid setting": "",
	} {
		t.Run(name, func(t *testing.T) {
			settings := testSettings(t)
			if name == "invalid setting" {
				settings.MaxDatabases = 0
			} else {
				mustOK(t, os.WriteFile(filepath.Join(settings.DataDirectory, "catalog.json"), []byte(content), 0o600))
			}
			_, err := Open(settings)
			mustErr(t, err, store.ErrInvalid)
		})
	}
}

func TestOpen_minimalCatalogs(t *testing.T) {
	for _, content := range []string{
		`{"version": 1}`,
		`{"version": 1, "databases": {"default": null, "other": {}}}`,
	} {
		settings := testSettings(t)
		mustOK(t, os.WriteFile(filepath.Join(settings.DataDirectory, "catalog.json"), []byte(content), 0o600))
		c := openCatalog(t, settings)
		db := database(t, c, "")
		createStore(t, db, "s", StoreOptions{Engine: store.EngineGraph})
	}
}

func TestOpen_storeFailureClosesOthers(t *testing.T) {
	settings := testSettings(t)
	c, err := Open(settings)
	mustOK(t, err)
	db := database(t, c, "")
	createStore(t, db, "a", StoreOptions{Engine: store.EngineGraph})
	createStore(t, db, "b", StoreOptions{Engine: store.EngineGraph})
	mustOK(t, c.Close())

	// Replace b's journal with a directory so b cannot open.
	journal := filepath.Join(settings.DataDirectory, "databases", "default", "b", "graph.journal")
	mustOK(t, os.Remove(journal))
	mustOK(t, os.Mkdir(journal, 0o700))
	_, err = Open(settings)
	if err == nil || !strings.Contains(err.Error(), "default/b") {
		t.Fatalf("err = %v, want failure naming default/b", err)
	}

	// a was closed by the failed Open, so it can be opened again.
	mustOK(t, os.Remove(journal))
	openCatalog(t, settings)
}

func TestCatalog_saveFailureChangesNothing(t *testing.T) {
	settings := testSettings(t)
	c := openCatalog(t, settings)
	mustOK(t, c.CreateDatabase("existing"))
	db := database(t, c, "")
	createStore(t, db, "kept", StoreOptions{Engine: store.EngineGraph})

	root := settings.DataDirectory
	mustOK(t, os.Chmod(root, 0o500)) // catalog.json can no longer be replaced
	t.Cleanup(func() { _ = os.Chmod(root, 0o700) })

	if err := c.CreateDatabase("new"); err == nil {
		t.Fatal("CreateDatabase succeeded without writing the catalog")
	}
	if err := c.DropDatabase("existing"); err == nil {
		t.Fatal("DropDatabase succeeded without writing the catalog")
	}
	if _, err := db.CreateStore("new", StoreOptions{Engine: store.EngineGraph}); err == nil {
		t.Fatal("CreateStore succeeded without writing the catalog")
	}
	if err := db.DropStore("kept"); err == nil {
		t.Fatal("DropStore succeeded without writing the catalog")
	}
	mustOK(t, os.Chmod(root, 0o700))

	if got := c.Databases(); !slices.Equal(got, []string{"default", "existing"}) {
		t.Fatalf("Databases = %v", got)
	}
	infos, _ := db.Stores()
	if len(infos) != 1 || infos[0].Name != "kept" {
		t.Fatalf("Stores = %+v", infos)
	}
	if _, err := db.Store("kept"); err != nil {
		t.Fatalf("kept store unusable: %v", err)
	}
	if exists(filepath.Join(root, "databases", "default", "new")) {
		t.Fatal("failed CreateStore left files behind")
	}
}

func TestCatalog_concurrentUse(t *testing.T) {
	c := openCatalog(t, testSettings(t))
	var wg sync.WaitGroup
	for w := range 4 {
		wg.Go(func() {
			name := fmt.Sprint("db", w)
			if err := c.CreateDatabase(name); err != nil {
				t.Error(err)
				return
			}
			db, err := c.Database(name)
			if err != nil {
				t.Error(err)
				return
			}
			for i := range 5 {
				s, err := db.CreateStore(fmt.Sprint("s", i), StoreOptions{Engine: store.EngineGraph})
				if err != nil {
					t.Error(err)
					return
				}
				if err := s.Insert(store.Record{ID: "1"}); err != nil {
					t.Error(err)
				}
				if i%2 == 0 {
					if err := db.DropStore(fmt.Sprint("s", i)); err != nil {
						t.Error(err)
					}
				}
			}
			_, _ = db.Stores()
			_ = c.Databases()
		})
	}
	wg.Wait()
	for w := range 4 {
		infos, _ := database(t, c, fmt.Sprint("db", w)).Stores()
		if len(infos) != 2 {
			t.Fatalf("db%d has %d stores, want 2", w, len(infos))
		}
	}
}
