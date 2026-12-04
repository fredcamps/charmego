package config

import (
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/fredcamps/charmego/internal/store"
	"github.com/fredcamps/charmego/internal/vector"
	"github.com/fredcamps/charmego/internal/vector/distance"
)

// The shipped settings file documents the defaults, so it must parse to
// exactly Default().
func TestShippedFileMatchesDefault(t *testing.T) {
	s, err := Load(filepath.Join("..", "..", "config", "charmego.conf"))
	if err != nil {
		t.Fatal(err)
	}
	if s != Default() {
		t.Fatalf("config/charmego.conf = %+v\nDefault() = %+v", s, Default())
	}
	if err := Default().Validate(); err != nil {
		t.Fatalf("defaults are invalid: %v", err)
	}
}

func TestParse(t *testing.T) {
	s, err := Parse(strings.NewReader(`
# comment
   host = 0.0.0.0
port=9000
max_connections = 5
max_receive_message_length = 16M
default_engine = DiskANN
data_directory = /var/lib/charmego
default_database = main
max_databases = 3
graph_journal = off
vector_dimension = 1536
vector_metric = Inner_Product
hnsw_m = 32
hnsw_ef_construction = 400
hnsw_ef_search = 128
diskann_max_degree = 96
diskann_build_list_size = 150
diskann_search_list_size = 200
diskann_alpha = 1.5
initial_size_ram = 1G
max_size = 4GB
server_memory_pagecache_size = 2048m
memory_transaction_max_limit = 0
transaction_timeout = 1m30s
number_of_workers = 8
cap_log_retention = 1T
slow_query_logging = 250ms
`))
	if err != nil {
		t.Fatal(err)
	}
	want := Settings{
		Host: "0.0.0.0", Port: 9000, MaxConnections: 5, MaxReceiveMessageLength: 16 * MiB,
		DefaultEngine: store.EngineDiskANN, DataDirectory: "/var/lib/charmego", GraphJournal: false,
		DefaultDatabase: "main", MaxDatabases: 3,
		VectorDimension: 1536, VectorMetric: distance.InnerProduct,
		HNSWM: 32, HNSWEfConstruction: 400, HNSWEfSearch: 128,
		DiskANNMaxDegree: 96, DiskANNBuildListSize: 150, DiskANNSearchListSize: 200, DiskANNAlpha: 1.5,
		InitialRAM: GiB, MaxRAM: 4 * GiB, PageCacheSize: 2 * GiB, TransactionMemoryLimit: 0,
		TransactionTimeout: 90 * time.Second, Workers: 8,
		LogRetentionCap: TiB, SlowQueryThreshold: 250 * time.Millisecond,
	}
	if s != want {
		t.Fatalf("Parse = %+v\nwant    %+v", s, want)
	}
	if s.Addr() != "0.0.0.0:9000" || s.WorkerCount() != 8 {
		t.Fatalf("Addr = %q, WorkerCount = %d", s.Addr(), s.WorkerCount())
	}
}

func TestParse_emptyGivesDefaults(t *testing.T) {
	s, err := Parse(strings.NewReader(""))
	if err != nil || s != Default() {
		t.Fatalf("Parse(\"\") = (%+v, %v), want defaults", s, err)
	}
	if s.WorkerCount() != runtime.NumCPU() {
		t.Fatalf("WorkerCount = %d, want NumCPU", s.WorkerCount())
	}
	if s.Addr() != "127.0.0.1:9090" {
		t.Fatalf("Addr = %q", s.Addr())
	}
}

func TestParse_errors(t *testing.T) {
	for name, tc := range map[string]struct{ input, wantText string }{
		"no equals":         {"host", "line 1: want key = value"},
		"empty key":         {" = x", "want key = value"},
		"unknown key":       {"hots = x", `unknown key "hots"`},
		"repeated key":      {"port = 1\n\nport = 2", `line 3: key "port" already set on line 1`},
		"bad int":           {"port = eighty", "port"},
		"bad size":          {"max_size = 1X", `size "1X"`},
		"negative size":     {"max_size = -1G", "size"},
		"overflowing size":  {"max_size = 9999999999T", "size"},
		"bad duration":      {"transaction_timeout = soon", "transaction_timeout"},
		"bad slow query":    {"slow_query_logging = yes", "slow_query_logging"},
		"port range":        {"port = 70000", "port 70000"},
		"no connections":    {"max_connections = 0", "max_connections"},
		"zero message size": {"max_receive_message_length = 0", "max_receive_message_length"},
		"bad engine":        {"default_engine = btree", "default_engine"},
		"empty host":        {"host =", "host is empty"},
		"zero initial ram":  {"initial_size_ram = 0", "initial_size_ram"},
		"empty data dir":    {"data_directory =", "data_directory"},
		"bad database name": {"default_database = Main", "default_database"},
		"zero databases":    {"max_databases = 0", "max_databases"},
		"bad bool":          {"graph_journal = maybe", "graph_journal"},
		"zero dimension":    {"vector_dimension = 0", "vector_dimension"},
		"bad metric":        {"vector_metric = manhattan", `unknown metric "manhattan"`},
		"small hnsw m":      {"hnsw_m = 1", "hnsw_m 1"},
		"ef below m":        {"hnsw_m = 32\nhnsw_ef_construction = 16", "below hnsw_m"},
		"zero ef search":    {"hnsw_ef_search = 0", "hnsw_ef_search"},
		"zero degree":       {"diskann_max_degree = 0", "diskann_max_degree"},
		"build L below R":   {"diskann_build_list_size = 10", "below diskann_max_degree"},
		"zero search L":     {"diskann_search_list_size = 0", "diskann_search_list_size"},
		"alpha below one":   {"diskann_alpha = 0.5", "diskann_alpha"},
		"infinite alpha":    {"diskann_alpha = +Inf", "diskann_alpha"},
		"bad alpha":         {"diskann_alpha = high", "diskann_alpha"},
		"max below initial": {"initial_size_ram = 2G\nmax_size = 1G", "below initial_size_ram"},
		"pagecache too big": {"server_memory_pagecache_size = 2G", "pagecache"},
		"tx memory too big": {"memory_transaction_max_limit = 2G", "memory_transaction_max_limit"},
		"negative timeout":  {"transaction_timeout = -1s", "transaction_timeout"},
		"negative workers":  {"number_of_workers = -1", "number_of_workers"},
		"zero log cap":      {"cap_log_retention = 0", "cap_log_retention"},
		"negative slow log": {"slow_query_logging = -1s", "slow_query_logging"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := Parse(strings.NewReader(tc.input))
			if !errors.Is(err, ErrInvalid) || !strings.Contains(err.Error(), tc.wantText) {
				t.Fatalf("err = %v, want ErrInvalid containing %q", err, tc.wantText)
			}
		})
	}
}

func TestValidate_reportsEverySetting(t *testing.T) {
	err := Settings{}.Validate()
	for _, key := range []string{"host", "port", "max_connections", "max_receive_message_length", "default_engine", "initial_size_ram", "cap_log_retention"} {
		if !strings.Contains(err.Error(), key) {
			t.Errorf("Validate of zero settings does not mention %s: %v", key, err)
		}
	}
}

func TestLoad_errors(t *testing.T) {
	if _, err := Load(filepath.Join(t.TempDir(), "missing.conf")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("missing file: err = %v", err)
	}
	path := filepath.Join(t.TempDir(), "bad.conf")
	if err := os.WriteFile(path, []byte("port = x\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Load(path); !errors.Is(err, ErrInvalid) || !strings.Contains(err.Error(), path) {
		t.Fatalf("bad file: err = %v", err)
	}
	if _, err := Load(t.TempDir()); err == nil {
		t.Fatal("loading a directory succeeded")
	}
}

func TestSize(t *testing.T) {
	for text, want := range map[string]Size{
		"0": 0, "1024": KiB, "1k": KiB, "1KB": KiB, " 3M ": 3 * MiB, "10G": 10 * GiB, "2tb": 2 * TiB,
	} {
		if got, err := ParseSize(text); err != nil || got != want {
			t.Errorf("ParseSize(%q) = (%v, %v), want %v", text, got, err, want)
		}
	}
	for _, text := range []string{"", "B", "G", "1.5G", "-1", "1P"} {
		if _, err := ParseSize(text); !errors.Is(err, ErrInvalid) {
			t.Errorf("ParseSize(%q) err = %v, want ErrInvalid", text, err)
		}
	}
	for size, want := range map[Size]string{0: "0", 1000: "1000", KiB: "1K", 1536 * KiB: "1536K", 10 * GiB: "10G", TiB: "1T"} {
		if got := size.String(); got != want {
			t.Errorf("Size(%d).String() = %q, want %q", int64(size), got, want)
		}
	}
}

func TestBoolField(t *testing.T) {
	for text, want := range map[string]bool{"on": true, "OFF": false, "true": true, "0": false, "T": true} {
		s, err := Parse(strings.NewReader("graph_journal = " + text))
		if err != nil || s.GraphJournal != want {
			t.Errorf("graph_journal = %s: (%v, %v), want %v", text, s.GraphJournal, err, want)
		}
	}
}

func TestVectorOptions(t *testing.T) {
	want := vector.Options{
		Dim: 768, Metric: distance.Cosine, M: 16, EfConstruction: 200, EfSearch: 64,
		R: 64, BuildL: 100, SearchL: 100, Alpha: 1.2,
	}
	if got := Default().VectorOptions(); got != want {
		t.Fatalf("VectorOptions = %+v, want %+v", got, want)
	}
}

func TestStoreConfig(t *testing.T) {
	s := Default()
	s.DataDirectory = "/data"

	graph, err := s.StoreConfig("users", "")
	if err != nil || graph != (store.Config{Name: "users", Engine: store.EngineGraph, Path: filepath.Join("/data", "graph", "users.journal")}) {
		t.Fatalf("default engine config = (%+v, %v)", graph, err)
	}

	olapCfg, err := s.StoreConfig("stats", store.EngineGraphOLAP)
	if err != nil || olapCfg.Path != filepath.Join("/data", "graph-olap", "stats.journal") {
		t.Fatalf("graph-olap config = (%+v, %v)", olapCfg, err)
	}
	if olap, err := Parse(strings.NewReader("default_engine = graph-olap")); err != nil || olap.DefaultEngine != store.EngineGraphOLAP {
		t.Fatalf("default_engine = graph-olap: (%v, %v)", olap.DefaultEngine, err)
	}

	s.GraphJournal = false
	if graph, _ := s.StoreConfig("users", store.EngineGraph); graph.Path != "" {
		t.Fatalf("graph_journal off still sets a journal path: %q", graph.Path)
	}

	hnsw, _ := s.StoreConfig("docs", store.EngineHNSW)
	if hnsw.Path != "" || hnsw.Vector.Dim != 768 || hnsw.Vector.M != 16 || hnsw.Vector.R != 0 || hnsw.Vector.Alpha != 0 {
		t.Fatalf("hnsw config = %+v", hnsw)
	}

	diskann, _ := s.StoreConfig("docs", store.EngineDiskANN)
	if diskann.Path != filepath.Join("/data", "vector", "docs") || diskann.Vector != s.VectorOptions() {
		t.Fatalf("diskann config = %+v", diskann)
	}

	for _, name := range []string{"", ".", "..", "a/b", `a\\b`} {
		if _, err := s.StoreConfig(name, store.EngineGraph); !errors.Is(err, ErrInvalid) {
			t.Errorf("StoreConfig(%q) err = %v, want ErrInvalid", name, err)
		}
	}
	if _, err := s.StoreConfig("x", "btree"); !errors.Is(err, ErrInvalid) {
		t.Errorf("unknown engine err = %v, want ErrInvalid", err)
	}
}

// Every engine opens from the store config the settings produce.
func TestStoreConfig_opensEveryEngine(t *testing.T) {
	s := Default()
	s.DataDirectory = t.TempDir()
	s.VectorDimension = 2
	for _, engine := range []store.Engine{store.EngineGraph, store.EngineGraphOLAP, store.EngineHNSW, store.EngineDiskANN} {
		cfg, err := s.StoreConfig("main", engine)
		if err != nil {
			t.Fatal(err)
		}
		st, err := store.Open(cfg)
		if err != nil {
			t.Fatalf("%s: Open(%+v): %v", engine, cfg, err)
		}
		if err := st.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestValidateName(t *testing.T) {
	for _, name := range []string{"a", "sales", "sales_2026", "eu-west", strings.Repeat("a", 63)} {
		if err := ValidateName("database", name); err != nil {
			t.Errorf("ValidateName(%q) = %v", name, err)
		}
	}
	for _, name := range []string{"", strings.Repeat("a", 64), "Sales", "2026", "_x", "-x", "a b", "a/b", "a.b", "..", "ção"} {
		if err := ValidateName("database", name); !errors.Is(err, ErrInvalid) || !strings.Contains(err.Error(), "database") {
			t.Errorf("ValidateName(%q) = %v, want ErrInvalid naming the kind", name, err)
		}
	}
}
