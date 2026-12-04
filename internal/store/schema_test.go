package store

import (
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/fredcamps/charmego/internal/vector"
)

func ptr[T any](v T) *T { return &v }

// citySchema is used by most tests.
func citySchema() *Schema {
	return &Schema{
		Fields: map[string]Field{
			"name":       {Type: TypeString, Required: true},
			"population": {Type: TypeInt},
			"area":       {Type: TypeFloat},
			"capital":    {Type: TypeBool},
			"founded":    {Type: TypeTime},
			"region":     {Type: TypeEnum, Values: []string{"north", "south"}},
		},
	}
}

func mustErrContaining(t *testing.T, err error, want error, text string) {
	t.Helper()
	if !errors.Is(err, want) || !strings.Contains(err.Error(), text) {
		t.Fatalf("err = %v, want %v containing %q", err, want, text)
	}
}

func TestField_canonical(t *testing.T) {
	enum := Field{Type: TypeEnum, Values: []string{"a", "b"}}
	for _, tc := range []struct {
		field Field
		in    string
		want  string
		ok    bool
	}{
		{Field{Type: TypeString}, " any text ", " any text ", true},
		{Field{Type: TypeInt}, "042", "42", true},
		{Field{Type: TypeInt}, "+7", "7", true},
		{Field{Type: TypeInt}, "-3", "-3", true},
		{Field{Type: TypeInt}, "1.5", "", false},
		{Field{Type: TypeInt}, "99999999999999999999", "", false},
		{Field{Type: TypeFloat}, "1.50", "1.5", true},
		{Field{Type: TypeFloat}, "1e3", "1000", true},
		{Field{Type: TypeFloat}, "NaN", "", false},
		{Field{Type: TypeFloat}, "Inf", "", false},
		{Field{Type: TypeFloat}, "abc", "", false},
		{Field{Type: TypeBool}, "TRUE", "true", true},
		{Field{Type: TypeBool}, "0", "false", true},
		{Field{Type: TypeBool}, "yes", "", false},
		{Field{Type: TypeTime}, "2026-12-04T10:00:00+01:00", "2026-12-04T09:00:00Z", true},
		{Field{Type: TypeTime}, "2026-12-04", "", false},
		{enum, "a", "a", true},
		{enum, "A", "", false},
	} {
		got, err := tc.field.canonical(tc.in)
		if (err == nil) != tc.ok || got != tc.want {
			t.Errorf("%s canonical(%q) = (%q, %v), want (%q, ok=%v)", tc.field.Type, tc.in, got, err, tc.want, tc.ok)
		}
	}
}

func TestSchema_Validate(t *testing.T) {
	if err := citySchema().Validate(); err != nil {
		t.Fatal(err)
	}
	for name, tc := range map[string]struct {
		schema Schema
		text   string
	}{
		"empty name":       {Schema{Fields: map[string]Field{"": {Type: TypeString}}}, "name is empty"},
		"unknown type":     {Schema{Fields: map[string]Field{"x": {Type: "uuid"}}}, `unknown type "uuid"`},
		"enum no values":   {Schema{Fields: map[string]Field{"x": {Type: TypeEnum}}}, "enum needs values"},
		"enum repeated":    {Schema{Fields: map[string]Field{"x": {Type: TypeEnum, Values: []string{"a", "a"}}}}, "repeated"},
		"enum empty value": {Schema{Fields: map[string]Field{"x": {Type: TypeEnum, Values: []string{""}}}}, "empty"},
		"values on int":    {Schema{Fields: map[string]Field{"x": {Type: TypeInt, Values: []string{"1"}}}}, "only allowed on enum"},
		"inverted range":   {Schema{Edges: &EdgeRule{MinWeight: ptr(5.0), MaxWeight: ptr(1.0)}}, "exceeds max_weight"},
		"infinite weight":  {Schema{Edges: &EdgeRule{MaxWeight: ptr(posInf())}}, "max_weight must be finite"},
	} {
		t.Run(name, func(t *testing.T) {
			mustErrContaining(t, tc.schema.Validate(), ErrInvalid, tc.text)
		})
	}
}

func posInf() float64 { var zero float64; return 1 / zero }

func TestSchema_apply(t *testing.T) {
	s := citySchema()
	in := Record{ID: "1", Metadata: map[string]string{
		"name": "Lisbon", "population": "0545000", "area": "100.050", "capital": "T",
		"founded": "1147-10-25T00:00:00+00:00", "region": "south",
	}}
	original := maps.Clone(in.Metadata)
	out, err := s.apply(in)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]string{
		"name": "Lisbon", "population": "545000", "area": "100.05", "capital": "true",
		"founded": "1147-10-25T00:00:00Z", "region": "south",
	}
	if !maps.Equal(out.Metadata, want) {
		t.Fatalf("apply metadata = %v, want %v", out.Metadata, want)
	}
	if !maps.Equal(in.Metadata, original) {
		t.Fatal("apply modified its input")
	}

	// Every problem is reported at once.
	_, err = s.apply(Record{ID: "2", Metadata: map[string]string{"population": "many", "ctiy": "x"}})
	for _, text := range []string{`record "2"`, `field "ctiy" is not in the schema`, `field "population"`, `required field "name" is missing`} {
		mustErrContaining(t, err, ErrInvalid, text)
	}

	open := citySchema()
	open.AllowUnknown = true
	if out, err := open.apply(Record{ID: "3", Metadata: map[string]string{"name": "x", "extra": "kept"}}); err != nil || out.Metadata["extra"] != "kept" {
		t.Fatalf("AllowUnknown apply = (%v, %v)", out, err)
	}

	empty := &Schema{}
	if out, err := empty.apply(Record{ID: "4"}); err != nil || out.Metadata != nil {
		t.Fatalf("nil metadata = (%v, %v), want nil kept", out.Metadata, err)
	}
}

func TestSchema_applyEdges(t *testing.T) {
	s := &Schema{AllowUnknown: true, Edges: &EdgeRule{MinWeight: ptr(0.0), MaxWeight: ptr(10.0), Directed: ptr(true)}}
	if _, err := s.apply(Record{ID: "a", Directed: true, Edges: []Edge{{To: "b", Weight: 0}, {To: "c", Weight: 10}}}); err != nil {
		t.Fatal(err)
	}
	_, err := s.apply(Record{ID: "a", Edges: []Edge{{To: "b", Weight: -1}, {To: "c", Weight: 11}}})
	for _, text := range []string{"directed = true", `edge to "b": weight -1`, `edge to "c": weight 11`} {
		mustErrContaining(t, err, ErrInvalid, text)
	}
}

func TestSchemaStore_everyEngine(t *testing.T) {
	for _, cfg := range engines(t) {
		t.Run(cfg.Name, func(t *testing.T) {
			cfg.Schema = citySchema()
			s := openStore(t, cfg)
			e := cfg.Engine

			mustOK(t, s.Insert(record(e, "1", 1, map[string]string{"name": "Lisbon", "population": "007"})))
			got, _ := s.Get("1")
			if got.Metadata["population"] != "7" {
				t.Fatalf("stored population = %q, want canonical 7", got.Metadata["population"])
			}

			mustErrContaining(t, s.Insert(record(e, "2", 2, map[string]string{"population": "x"})), ErrInvalid, "required")
			mustErrContaining(t, s.Upsert(record(e, "2", 2, map[string]string{"name": "x", "zzz": "1"})), ErrInvalid, "zzz")
			mustErrContaining(t, s.Update(record(e, "1", 3, map[string]string{"name": "x", "capital": "maybe"})), ErrInvalid, "capital")
			if s.Len() != 1 {
				t.Fatalf("rejected writes changed the store: Len = %d", s.Len())
			}
			mustOK(t, s.Update(record(e, "1", 3, map[string]string{"name": "Porto", "region": "north"})))
			mustOK(t, s.Delete("1"))

			if sc := SchemaOf(s); sc == nil || sc.Fields["name"].Type != TypeString {
				t.Fatalf("SchemaOf = %+v", sc)
			}
			_, isAnalytical := s.(Analytical)
			if isAnalytical != (e == EngineGraphOLAP) {
				t.Fatalf("Analytical = %v for %s", isAnalytical, e)
			}
		})
	}
}

func TestSchemaStore_analyticsKept(t *testing.T) {
	s := openStore(t, Config{Engine: EngineGraphOLAP, Schema: &Schema{AllowUnknown: true}})
	mustOK(t, s.Insert(Record{ID: "a"}))
	snap, err := s.(Analytical).Snapshot()
	if err != nil || snap.Len() != 1 {
		t.Fatalf("Snapshot = (%v, %v)", snap, err)
	}
}

func TestSchemaStore_edgeRules(t *testing.T) {
	s := openStore(t, Config{Engine: EngineGraph, Schema: &Schema{Edges: &EdgeRule{MinWeight: ptr(0.0)}}})
	mustOK(t, s.Insert(Record{ID: "a"}))
	mustErrContaining(t, s.Insert(Record{ID: "b", Edges: []Edge{{To: "a", Weight: -2}}}), ErrInvalid, "weight -2")

	_, err := Open(Config{Engine: EngineHNSW, Vector: vector.Options{Dim: 2}, Schema: &Schema{Edges: &EdgeRule{}}})
	mustErrContaining(t, err, ErrInvalid, "need a graph engine")
}

func TestOpen_invalidSchema(t *testing.T) {
	dir := t.TempDir()
	_, err := Open(Config{Engine: EngineDiskANN, Path: filepath.Join(dir, "v"), Vector: vector.Options{Dim: 2},
		Schema: &Schema{Fields: map[string]Field{"x": {Type: "uuid"}}}})
	mustErrContaining(t, err, ErrInvalid, "uuid")
	if _, statErr := os.Stat(filepath.Join(dir, "v")); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatal("an invalid schema still created the store directory")
	}
}

// Each durable engine keeps its schema next to its data and enforces it on
// reopen, even when the reopen passes no schema.
func TestSchema_persistedWithStore(t *testing.T) {
	dir := t.TempDir()
	for _, tc := range []struct {
		cfg  Config
		file string
	}{
		{Config{Engine: EngineGraph, Path: filepath.Join(dir, "g.journal")}, filepath.Join(dir, "g.journal.schema.json")},
		{Config{Engine: EngineGraphOLAP, Path: filepath.Join(dir, "o.journal")}, filepath.Join(dir, "o.journal.schema.json")},
		{Config{Engine: EngineDiskANN, Path: filepath.Join(dir, "v"), Vector: vector.Options{Dim: 2}}, filepath.Join(dir, "v", "schema.json")},
	} {
		t.Run(string(tc.cfg.Engine), func(t *testing.T) {
			withSchema := tc.cfg
			withSchema.Schema = citySchema()
			s, err := Open(withSchema)
			mustOK(t, err)
			mustOK(t, s.Insert(record(tc.cfg.Engine, "1", 1, map[string]string{"name": "Lisbon"})))
			mustOK(t, s.Close())
			if _, err := LoadSchema(tc.file); err != nil {
				t.Fatalf("schema file: %v", err)
			}

			reopened := openStore(t, tc.cfg) // no schema given
			mustErrContaining(t, reopened.Insert(record(tc.cfg.Engine, "2", 2, nil)), ErrInvalid, "required")
			if SchemaOf(reopened) == nil {
				t.Fatal("stored schema not loaded")
			}
		})
	}
}

func TestSchema_changes(t *testing.T) {
	journal := filepath.Join(t.TempDir(), "g.journal")
	schemaFile := journal + ".schema.json"
	open := func(schema *Schema) (Store, error) {
		return Open(Config{Engine: EngineGraph, Path: journal, Schema: schema})
	}

	// A store created without a schema accepts anything.
	s, err := open(nil)
	mustOK(t, err)
	for i := range 7 {
		mustOK(t, s.Insert(Record{ID: fmt.Sprint(i), Metadata: map[string]string{"name": fmt.Sprint("city", i)}}))
	}
	mustOK(t, s.Insert(Record{ID: "bad", Metadata: map[string]string{"population": "lots"}}))
	mustOK(t, s.Close())

	// Adding a schema that stored data violates is refused, naming records.
	_, err = open(citySchema())
	mustErrContaining(t, err, ErrInvalid, `record "bad"`)
	if _, statErr := os.Stat(schemaFile); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatal("refused schema was stored")
	}

	// A schema the data satisfies is accepted and stored.
	loose := &Schema{Fields: map[string]Field{"name": {Type: TypeString}}, AllowUnknown: true}
	s, err = open(loose)
	mustOK(t, err)
	mustOK(t, s.Delete("bad"))
	mustOK(t, s.Close())
	if stored, _ := LoadSchema(schemaFile); !stored.AllowUnknown {
		t.Fatalf("stored schema = %+v, want the loose one", stored)
	}

	// Tightening is accepted once the data allows it.
	s, err = open(citySchema())
	mustOK(t, err)
	mustOK(t, s.Close())

	// Only the first violations are named.
	tight := &Schema{Fields: map[string]Field{"name": {Type: TypeInt}}}
	_, err = open(tight)
	if n := strings.Count(err.Error(), "is not a valid int"); n != maxReportedViolations {
		t.Fatalf("named %d violations, want %d: %v", n, maxReportedViolations, err)
	}

	// The store still opens with its stored schema after a refused change.
	s, err = open(nil)
	mustOK(t, err)
	if sc := SchemaOf(s); sc == nil || sc.AllowUnknown {
		t.Fatalf("stored schema after refusal = %+v, want citySchema", sc)
	}
	mustOK(t, s.Close())
}

func TestSchema_damagedFile(t *testing.T) {
	journal := filepath.Join(t.TempDir(), "g.journal")
	mustOK(t, os.WriteFile(journal+".schema.json", []byte(`{"fields": {"x": {"type": "int"}}, "strict": true}`), 0o600))
	_, err := Open(Config{Engine: EngineGraph, Path: journal})
	mustErrContaining(t, err, ErrInvalid, "unknown field")

	mustOK(t, os.Remove(journal+".schema.json"))
	mustOK(t, os.Mkdir(journal+".schema.json", 0o700))
	_, err = Open(Config{Engine: EngineGraph, Path: journal})
	if err == nil || !strings.Contains(err.Error(), "read schema") {
		t.Fatalf("schema path is a directory: err = %v", err)
	}
}

func TestSchema_writeFailureClosesStore(t *testing.T) {
	dir := t.TempDir()
	journal := filepath.Join(dir, "g.journal")
	s, err := Open(Config{Engine: EngineGraph, Path: journal})
	mustOK(t, err)
	mustOK(t, s.Close())
	mustOK(t, os.Chmod(dir, 0o500))
	t.Cleanup(func() { _ = os.Chmod(dir, 0o700) })

	if _, err := Open(Config{Engine: EngineGraph, Path: journal, Schema: &Schema{}}); err == nil || !strings.Contains(err.Error(), "write schema") {
		t.Fatalf("read-only directory: err = %v", err)
	}
	mustOK(t, os.Chmod(dir, 0o700))
	// The failed open closed the store, so it can be opened again.
	openStore(t, Config{Engine: EngineGraph, Path: journal})
}

func TestLoadSchema(t *testing.T) {
	path := filepath.Join(t.TempDir(), "s.json")
	mustOK(t, os.WriteFile(path, citySchema().encode(), 0o600))
	s, err := LoadSchema(path)
	if err != nil || string(s.encode()) != string(citySchema().encode()) {
		t.Fatalf("LoadSchema round trip = (%+v, %v)", s, err)
	}

	mustOK(t, os.WriteFile(path, []byte(`{"fields": {"x": {"type": "enum"}}}`), 0o600))
	_, err = LoadSchema(path)
	mustErrContaining(t, err, ErrInvalid, "enum needs values")

	mustOK(t, os.WriteFile(path, []byte(`not json`), 0o600))
	_, err = LoadSchema(path)
	mustErrContaining(t, err, ErrInvalid, "schema")

	if _, err := LoadSchema(filepath.Join(t.TempDir(), "missing.json")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("missing file: err = %v", err)
	}
}

func TestSchemaOf(t *testing.T) {
	plain := openStore(t, Config{Engine: EngineGraph})
	if SchemaOf(plain) != nil {
		t.Fatal("store without schema reported one")
	}
	s := openStore(t, Config{Engine: EngineGraph, Schema: citySchema()})
	copied := SchemaOf(s)
	copied.Fields["name"] = Field{Type: TypeInt}
	if SchemaOf(s).Fields["name"].Type != TypeString {
		t.Fatal("SchemaOf returned the store's own schema")
	}
}

func TestSchema_clone(t *testing.T) {
	s := citySchema()
	s.Edges = &EdgeRule{MinWeight: ptr(1.0), MaxWeight: ptr(2.0), Directed: ptr(true)}
	c := s.clone()
	*c.Edges.MinWeight = 9
	c.Fields["region"].Values[0] = "changed"
	if *s.Edges.MinWeight != 1 || s.Fields["region"].Values[0] != "north" {
		t.Fatal("clone shares data with the original")
	}
	if (&Schema{}).clone().Fields != nil {
		t.Fatal("clone of empty schema allocated fields")
	}
}

func TestRouter_passesSchema(t *testing.T) {
	r, err := NewRouter(Config{Name: "cities", Engine: EngineGraph, Schema: citySchema()})
	mustOK(t, err)
	t.Cleanup(func() { _ = r.Close() })
	mustErrContaining(t, r.Insert("cities", Record{ID: "1"}), ErrInvalid, "required")
	mustOK(t, r.Insert("cities", Record{ID: "1", Metadata: map[string]string{"name": "Faro"}}))
}

func TestScanRecords_everyEngine(t *testing.T) {
	for _, cfg := range engines(t) {
		t.Run(cfg.Name, func(t *testing.T) {
			s := openStore(t, cfg)
			mustOK(t, s.Insert(record(cfg.Engine, "1", 1, map[string]string{"k": "a"})))
			mustOK(t, s.Insert(record(cfg.Engine, "2", 2, nil)))
			scanner := s.(recordScanner)

			seen := map[string]string{}
			mustOK(t, scanner.scanRecords(func(rec Record) error {
				seen[rec.ID] = rec.Metadata["k"]
				return nil
			}))
			if !maps.Equal(seen, map[string]string{"1": "a", "2": ""}) {
				t.Fatalf("scanned %v", seen)
			}

			stop := errors.New("stop")
			if err := scanner.scanRecords(func(Record) error { return stop }); !errors.Is(err, stop) {
				t.Fatalf("stop: err = %v", err)
			}
			mustOK(t, s.Close())
			if err := scanner.scanRecords(func(Record) error { return nil }); !errors.Is(err, ErrClosed) {
				t.Fatalf("closed: err = %v", err)
			}
		})
	}
}

func TestSchema_diskannStoredDataChecked(t *testing.T) {
	cfg := Config{Engine: EngineDiskANN, Path: filepath.Join(t.TempDir(), "v"), Vector: vector.Options{Dim: 2}}
	s, err := Open(cfg)
	mustOK(t, err)
	mustOK(t, s.Insert(Record{ID: "1", Vector: []float32{1, 1}, Metadata: map[string]string{"n": "x"}}))
	mustOK(t, s.Close())

	cfg.Schema = &Schema{Fields: map[string]Field{"n": {Type: TypeInt}}}
	_, err = Open(cfg)
	mustErrContaining(t, err, ErrInvalid, `record "1"`)
}
