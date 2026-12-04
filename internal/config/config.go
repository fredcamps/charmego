// Package config loads the database settings file.
//
// Specification:
//   - A settings file has one "key = value" per line; blank lines and lines
//     starting with # are ignored. config/charmego.conf documents every key.
//   - Every key is optional and defaults to the value of [Default]. Unknown
//     and repeated keys are errors, so a typo never goes unnoticed.
//   - Sizes are bytes, or a number with a binary unit K, M, G or T and an
//     optional trailing B ("512M", "10GB"). Durations use [time.ParseDuration]
//     syntax.
//   - [Load] and [Parse] return validated settings (see [Settings.Validate]).
package config

import (
	"bufio"
	"cmp"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"time"

	"github.com/fredcamps/charmego/internal/store"
	"github.com/fredcamps/charmego/internal/vector"
	"github.com/fredcamps/charmego/internal/vector/diskann"
	"github.com/fredcamps/charmego/internal/vector/distance"
	"github.com/fredcamps/charmego/internal/vector/hnsw"
)

// ErrInvalid is matched by every error about a settings file or value.
var ErrInvalid = errors.New("config: invalid settings")

// Size is a number of bytes.
type Size int64

// Binary size units.
const (
	KiB Size = 1 << (10 * (iota + 1))
	MiB
	GiB
	TiB
)

// String formats s with the largest unit that divides it exactly.
func (s Size) String() string {
	for _, u := range []struct {
		size   Size
		suffix string
	}{{TiB, "T"}, {GiB, "G"}, {MiB, "M"}, {KiB, "K"}} {
		if s != 0 && s%u.size == 0 {
			return strconv.FormatInt(int64(s/u.size), 10) + u.suffix
		}
	}
	return strconv.FormatInt(int64(s), 10)
}

// ParseSize parses a size such as "1024", "512M" or "10GB".
//
// Errors:
//   - [ErrInvalid] for a malformed, negative or overflowing size.
func ParseSize(text string) (Size, error) {
	value := strings.TrimSuffix(strings.ToUpper(strings.TrimSpace(text)), "B")
	unit := Size(1)
	if n := len(value); n > 0 {
		switch value[n-1] {
		case 'K':
			unit = KiB
		case 'M':
			unit = MiB
		case 'G':
			unit = GiB
		case 'T':
			unit = TiB
		}
		if unit != 1 {
			value = value[:n-1]
		}
	}
	n, err := strconv.ParseInt(value, 10, 64)
	if err != nil || n < 0 || n > math.MaxInt64/int64(unit) {
		return 0, fmt.Errorf("%w: size %q", ErrInvalid, text)
	}
	return Size(n) * unit, nil
}

// Settings are the database settings. Field comments name their keys.
type Settings struct {
	Host           string // host
	Port           int    // port
	MaxConnections int    // max_connections

	MaxReceiveMessageLength Size // max_receive_message_length

	DefaultEngine store.Engine // default_engine
	DataDirectory string       // data_directory

	DefaultDatabase string // default_database
	MaxDatabases    int    // max_databases

	GraphJournal bool // graph_journal

	VectorDimension int             // vector_dimension
	VectorMetric    distance.Metric // vector_metric

	HNSWM              int // hnsw_m
	HNSWEfConstruction int // hnsw_ef_construction
	HNSWEfSearch       int // hnsw_ef_search

	DiskANNMaxDegree      int     // diskann_max_degree
	DiskANNBuildListSize  int     // diskann_build_list_size
	DiskANNSearchListSize int     // diskann_search_list_size
	DiskANNAlpha          float64 // diskann_alpha

	InitialRAM             Size // initial_size_ram
	MaxRAM                 Size // max_size
	PageCacheSize          Size // server_memory_pagecache_size
	TransactionMemoryLimit Size // memory_transaction_max_limit; 0 = unlimited

	TransactionTimeout time.Duration // transaction_timeout; 0 = none
	Workers            int           // number_of_workers; 0 = one per CPU

	LogRetentionCap    Size          // cap_log_retention
	SlowQueryThreshold time.Duration // slow_query_logging; 0 = off
}

// Default returns the default settings, the values config/charmego.conf
// documents.
func Default() Settings {
	return Settings{
		Host:                    "127.0.0.1",
		Port:                    9090,
		MaxConnections:          100,
		MaxReceiveMessageLength: 4 * MiB,
		DefaultEngine:           store.EngineGraph,
		DataDirectory:           "data",
		DefaultDatabase:         "default",
		MaxDatabases:            100,
		GraphJournal:            true,
		VectorDimension:         768,
		VectorMetric:            distance.Cosine,
		HNSWM:                   hnsw.DefaultM,
		HNSWEfConstruction:      hnsw.DefaultEfConstruction,
		HNSWEfSearch:            hnsw.DefaultEfSearch,
		DiskANNMaxDegree:        diskann.DefaultR,
		DiskANNBuildListSize:    diskann.DefaultL,
		DiskANNSearchListSize:   diskann.DefaultL,
		DiskANNAlpha:            diskann.DefaultAlpha,
		InitialRAM:              256 * MiB,
		MaxRAM:                  1 * GiB,
		PageCacheSize:           512 * MiB,
		TransactionMemoryLimit:  256 * MiB,
		TransactionTimeout:      30 * time.Second,
		Workers:                 0,
		LogRetentionCap:         10 * GiB,
		SlowQueryThreshold:      0,
	}
}

// Addr returns the listen address, host:port.
func (s Settings) Addr() string {
	return net.JoinHostPort(s.Host, strconv.Itoa(s.Port))
}

// WorkerCount returns the number of workers to start: Workers, or the number
// of CPUs when Workers is 0.
func (s Settings) WorkerCount() int {
	if s.Workers == 0 {
		return runtime.NumCPU()
	}
	return s.Workers
}

// maxNameLength bounds database and store names.
const maxNameLength = 63

// ValidateName checks a database or store name: 1-63 characters, lowercase
// ASCII letters, digits, _ and -, starting with a letter. Such names are safe
// as file names on every platform. kind names the thing in the error.
//
// Errors:
//   - [ErrInvalid] describing the problem.
func ValidateName(kind, name string) error {
	if name == "" || len(name) > maxNameLength {
		return fmt.Errorf("%w: %s %q must have 1-%d characters", ErrInvalid, kind, name, maxNameLength)
	}
	for i, r := range name {
		letter := r >= 'a' && r <= 'z'
		if !letter && (i == 0 || !(r >= '0' && r <= '9' || r == '_' || r == '-')) {
			return fmt.Errorf("%w: %s %q must start with a lowercase letter and contain only a-z, 0-9, _ and -", ErrInvalid, kind, name)
		}
	}
	return nil
}

// VectorOptions returns the options of a vector database built from the
// vector, hnsw and diskann settings.
func (s Settings) VectorOptions() vector.Options {
	return vector.Options{
		Dim:            s.VectorDimension,
		Metric:         s.VectorMetric,
		M:              s.HNSWM,
		EfConstruction: s.HNSWEfConstruction,
		EfSearch:       s.HNSWEfSearch,
		R:              s.DiskANNMaxDegree,
		BuildL:         s.DiskANNBuildListSize,
		SearchL:        s.DiskANNSearchListSize,
		Alpha:          s.DiskANNAlpha,
	}
}

// StoreConfig returns the [store.Config] of the store named name, with engine
// (DefaultEngine when empty) and the settings of that engine:
//   - graph and graph-olap: journaled to
//     <data_directory>/<engine>/<name>.journal when graph_journal is on, in
//     memory only otherwise;
//   - hnsw: in memory, with the vector and hnsw settings;
//   - diskann: stored in <data_directory>/vector/<name>, with every vector
//     setting.
//
// Errors:
//   - [ErrInvalid] if name is not a plain file name (empty, ".", ".." or
//     containing a path separator) or engine is unknown.
func (s Settings) StoreConfig(name string, engine store.Engine) (store.Config, error) {
	if name == "" || name == "." || name == ".." || strings.ContainsAny(name, `/\`) {
		return store.Config{}, fmt.Errorf("%w: store name %q is not a plain file name", ErrInvalid, name)
	}
	cfg := store.Config{Name: name, Engine: cmp.Or(engine, s.DefaultEngine)}
	switch cfg.Engine {
	case store.EngineGraph, store.EngineGraphOLAP:
		if s.GraphJournal {
			cfg.Path = filepath.Join(s.DataDirectory, string(cfg.Engine), name+".journal")
		}
	case store.EngineHNSW:
		opts := s.VectorOptions()
		opts.R, opts.BuildL, opts.SearchL, opts.Alpha = 0, 0, 0, 0
		cfg.Vector = opts
	case store.EngineDiskANN:
		cfg.Path = filepath.Join(s.DataDirectory, "vector", name)
		cfg.Vector = s.VectorOptions()
	default:
		return store.Config{}, fmt.Errorf("%w: unknown engine %q", ErrInvalid, cfg.Engine)
	}
	return cfg, nil
}

// Validate reports every invalid setting, joined in one error.
//
// Errors:
//   - [ErrInvalid] naming each key whose value is out of range or
//     inconsistent with another key.
func (s Settings) Validate() error {
	var errs []error
	check := func(ok bool, format string, args ...any) {
		if !ok {
			errs = append(errs, fmt.Errorf("%w: "+format, append([]any{ErrInvalid}, args...)...))
		}
	}
	check(s.Host != "", "host is empty")
	check(s.Port >= 1 && s.Port <= 65535, "port %d is not in 1-65535", s.Port)
	check(s.MaxConnections > 0, "max_connections %d must be positive", s.MaxConnections)
	check(s.MaxReceiveMessageLength > 0, "max_receive_message_length must be positive")
	switch s.DefaultEngine {
	case store.EngineGraph, store.EngineGraphOLAP, store.EngineHNSW, store.EngineDiskANN:
	default:
		check(false, "default_engine %q is not graph, graph-olap, hnsw or diskann", s.DefaultEngine)
	}
	check(s.DataDirectory != "", "data_directory is empty")
	if err := ValidateName("default_database", s.DefaultDatabase); err != nil {
		errs = append(errs, err)
	}
	check(s.MaxDatabases >= 1, "max_databases %d must be at least 1", s.MaxDatabases)
	check(s.VectorDimension > 0, "vector_dimension %d must be positive", s.VectorDimension)
	check(s.VectorMetric.Valid(), "vector_metric is not l2, cosine or inner_product")
	check(s.HNSWM >= 2, "hnsw_m %d must be at least 2", s.HNSWM)
	check(s.HNSWEfConstruction >= s.HNSWM, "hnsw_ef_construction %d is below hnsw_m %d", s.HNSWEfConstruction, s.HNSWM)
	check(s.HNSWEfSearch > 0, "hnsw_ef_search %d must be positive", s.HNSWEfSearch)
	check(s.DiskANNMaxDegree > 0, "diskann_max_degree %d must be positive", s.DiskANNMaxDegree)
	check(s.DiskANNBuildListSize >= s.DiskANNMaxDegree,
		"diskann_build_list_size %d is below diskann_max_degree %d", s.DiskANNBuildListSize, s.DiskANNMaxDegree)
	check(s.DiskANNSearchListSize > 0, "diskann_search_list_size %d must be positive", s.DiskANNSearchListSize)
	check(s.DiskANNAlpha >= 1 && !math.IsInf(s.DiskANNAlpha, 0), "diskann_alpha %v must be finite and at least 1", s.DiskANNAlpha)
	check(s.InitialRAM > 0, "initial_size_ram must be positive")
	check(s.MaxRAM >= s.InitialRAM, "max_size %v is below initial_size_ram %v", s.MaxRAM, s.InitialRAM)
	check(s.PageCacheSize >= 0 && s.PageCacheSize <= s.MaxRAM,
		"server_memory_pagecache_size %v exceeds max_size %v", s.PageCacheSize, s.MaxRAM)
	check(s.TransactionMemoryLimit >= 0 && s.TransactionMemoryLimit <= s.MaxRAM,
		"memory_transaction_max_limit %v exceeds max_size %v", s.TransactionMemoryLimit, s.MaxRAM)
	check(s.TransactionTimeout >= 0, "transaction_timeout must not be negative")
	check(s.Workers >= 0, "number_of_workers %d must not be negative", s.Workers)
	check(s.LogRetentionCap > 0, "cap_log_retention must be positive")
	check(s.SlowQueryThreshold >= 0, "slow_query_logging must not be negative")
	return errors.Join(errs...)
}

// Load reads and validates the settings file at path.
//
// Errors:
//   - Any error opening path; errors of [Parse].
func Load(path string) (Settings, error) {
	file, err := os.Open(path)
	if err != nil {
		return Settings{}, fmt.Errorf("config: %w", err)
	}
	defer file.Close()
	s, err := Parse(file)
	if err != nil {
		return Settings{}, fmt.Errorf("%s: %w", path, err)
	}
	return s, nil
}

// Parse reads settings from r over the defaults, then validates them.
//
// Errors:
//   - [ErrInvalid] naming the line of a malformed line, an unknown or
//     repeated key, or a bad value; or the errors of [Settings.Validate].
func Parse(r io.Reader) (Settings, error) {
	s := Default()
	fields := s.fields()
	seen := make(map[string]int)

	scanner := bufio.NewScanner(r)
	for line := 1; scanner.Scan(); line++ {
		text := strings.TrimSpace(scanner.Text())
		if text == "" || strings.HasPrefix(text, "#") {
			continue
		}
		key, value, ok := strings.Cut(text, "=")
		key, value = strings.TrimSpace(key), strings.TrimSpace(value)
		if !ok || key == "" {
			return Settings{}, fmt.Errorf("%w: line %d: want key = value, got %q", ErrInvalid, line, text)
		}
		set, known := fields[key]
		if !known {
			return Settings{}, fmt.Errorf("%w: line %d: unknown key %q", ErrInvalid, line, key)
		}
		if first, repeated := seen[key]; repeated {
			return Settings{}, fmt.Errorf("%w: line %d: key %q already set on line %d", ErrInvalid, line, key, first)
		}
		seen[key] = line
		if err := set(value); err != nil {
			return Settings{}, fmt.Errorf("%w: line %d: %s: %w", ErrInvalid, line, key, err)
		}
	}
	if err := scanner.Err(); err != nil {
		return Settings{}, fmt.Errorf("config: read settings: %w", err)
	}
	return s, s.Validate()
}

// fields maps each key to a function that parses a value into s.
func (s *Settings) fields() map[string]func(string) error {
	return map[string]func(string) error{
		"host":                         func(v string) error { s.Host = v; return nil },
		"port":                         intField(&s.Port),
		"max_connections":              intField(&s.MaxConnections),
		"max_receive_message_length":   sizeField(&s.MaxReceiveMessageLength),
		"default_engine":               func(v string) error { s.DefaultEngine = store.Engine(strings.ToLower(v)); return nil },
		"data_directory":               func(v string) error { s.DataDirectory = v; return nil },
		"default_database":             func(v string) error { s.DefaultDatabase = v; return nil },
		"max_databases":                intField(&s.MaxDatabases),
		"graph_journal":                boolField(&s.GraphJournal),
		"vector_dimension":             intField(&s.VectorDimension),
		"vector_metric":                metricField(&s.VectorMetric),
		"hnsw_m":                       intField(&s.HNSWM),
		"hnsw_ef_construction":         intField(&s.HNSWEfConstruction),
		"hnsw_ef_search":               intField(&s.HNSWEfSearch),
		"diskann_max_degree":           intField(&s.DiskANNMaxDegree),
		"diskann_build_list_size":      intField(&s.DiskANNBuildListSize),
		"diskann_search_list_size":     intField(&s.DiskANNSearchListSize),
		"diskann_alpha":                floatField(&s.DiskANNAlpha),
		"initial_size_ram":             sizeField(&s.InitialRAM),
		"max_size":                     sizeField(&s.MaxRAM),
		"server_memory_pagecache_size": sizeField(&s.PageCacheSize),
		"memory_transaction_max_limit": sizeField(&s.TransactionMemoryLimit),
		"transaction_timeout":          durationField(&s.TransactionTimeout),
		"number_of_workers":            intField(&s.Workers),
		"cap_log_retention":            sizeField(&s.LogRetentionCap),
		"slow_query_logging": func(v string) error {
			if strings.EqualFold(v, "off") {
				s.SlowQueryThreshold = 0
				return nil
			}
			return durationField(&s.SlowQueryThreshold)(v)
		},
	}
}

func intField(dst *int) func(string) error {
	return func(v string) (err error) {
		*dst, err = strconv.Atoi(v)
		return err
	}
}

// boolField accepts on/off as well as the forms of [strconv.ParseBool].
func boolField(dst *bool) func(string) error {
	return func(v string) (err error) {
		switch strings.ToLower(v) {
		case "on":
			*dst = true
		case "off":
			*dst = false
		default:
			*dst, err = strconv.ParseBool(v)
		}
		return err
	}
}

func floatField(dst *float64) func(string) error {
	return func(v string) (err error) {
		*dst, err = strconv.ParseFloat(v, 64)
		return err
	}
}

func metricField(dst *distance.Metric) func(string) error {
	return func(v string) error {
		for m := distance.L2; m.Valid(); m++ {
			if strings.EqualFold(v, m.String()) {
				*dst = m
				return nil
			}
		}
		return fmt.Errorf("unknown metric %q", v)
	}
}

func sizeField(dst *Size) func(string) error {
	return func(v string) (err error) {
		*dst, err = ParseSize(v)
		return err
	}
}

func durationField(dst *time.Duration) func(string) error {
	return func(v string) (err error) {
		*dst, err = time.ParseDuration(v)
		return err
	}
}
