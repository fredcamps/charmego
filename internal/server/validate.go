package server

import (
	"fmt"
	"maps"
	"math"
	"slices"

	"github.com/fredcamps/charmego/internal/catalog"
	"github.com/fredcamps/charmego/internal/config"
	pb "github.com/fredcamps/charmego/internal/server/gen/charmego/v1"
	"github.com/fredcamps/charmego/internal/store"
	"github.com/fredcamps/charmego/internal/vector/distance"
)

// Request limits of the contract.
const (
	maxK             = 10_000 // Search k, TopByDegree k
	maxWorkers       = 1024   // ShortestPath workers
	maxPageRankIters = 10_000 // PageRank max_iterations
	maxBatch         = 1_000  // Batch operations
)

// This file holds the strict half of the contract: every request is checked
// here before it reaches the catalog, and every check fails with
// INVALID_ARGUMENT naming the field. Deeper rules (vector dimension, schema
// conformance, record existence) are enforced by the stores themselves.

func validateName(field, kind, name string) error {
	if err := config.ValidateName(kind, name); err != nil {
		return invalid("%s: %v", field, err)
	}
	return nil
}

func validateRef(ref *pb.StoreRef) error {
	if ref == nil {
		return invalid("store is required")
	}
	if err := validateName("store.database", "database", ref.GetDatabase()); err != nil {
		return err
	}
	return validateName("store.store", "store", ref.GetStore())
}

func required(field, value string) error {
	if value == "" {
		return invalid("%s is required", field)
	}
	return nil
}

func finite(x float64) bool { return !math.IsNaN(x) && !math.IsInf(x, 0) }

func validateVector(field string, v []float32) error {
	for i, x := range v {
		if !finite(float64(x)) {
			return invalid("%s[%d] must be finite", field, i)
		}
	}
	return nil
}

// --- Records ---

// toRecord validates the record in request field field.
func toRecord(field string, r *pb.Record) (store.Record, error) {
	if r == nil {
		return store.Record{}, invalid("%s is required", field)
	}
	if err := required(field+".id", r.GetId()); err != nil {
		return store.Record{}, err
	}
	if err := validateVector(field+".vector", r.GetVector()); err != nil {
		return store.Record{}, err
	}
	for key := range r.GetMetadata() {
		if key == "" {
			return store.Record{}, invalid("%s.metadata keys must not be empty", field)
		}
	}
	rec := store.Record{
		ID:       r.GetId(),
		Vector:   r.GetVector(),
		Metadata: r.GetMetadata(),
		Directed: r.GetDirected(),
	}
	for i, e := range r.GetEdges() {
		if e.GetTo() == "" {
			return store.Record{}, invalid("%s.edges[%d].to is required", field, i)
		}
		if !finite(e.GetWeight()) {
			return store.Record{}, invalid("%s.edges[%d].weight must be finite", field, i)
		}
		rec.Edges = append(rec.Edges, store.Edge{To: e.GetTo(), Weight: e.GetWeight()})
	}
	return rec, nil
}

func fromRecord(r store.Record) *pb.Record {
	out := &pb.Record{Id: r.ID, Vector: r.Vector, Metadata: r.Metadata, Directed: r.Directed}
	for _, e := range r.Edges {
		out.Edges = append(out.Edges, &pb.Edge{To: e.To, Weight: e.Weight})
	}
	return out
}

// --- Enums ---

var engines = map[pb.Engine]store.Engine{
	pb.Engine_ENGINE_GRAPH:      store.EngineGraph,
	pb.Engine_ENGINE_GRAPH_OLAP: store.EngineGraphOLAP,
	pb.Engine_ENGINE_HNSW:       store.EngineHNSW,
	pb.Engine_ENGINE_DISKANN:    store.EngineDiskANN,
}

// toEngine maps e; UNSPECIFIED maps to "" (the catalog's default engine).
func toEngine(e pb.Engine) (store.Engine, error) {
	if e == pb.Engine_ENGINE_UNSPECIFIED {
		return "", nil
	}
	engine, ok := engines[e]
	if !ok {
		return "", invalid("engine: unknown value %d", e)
	}
	return engine, nil
}

func fromEngine(e store.Engine) pb.Engine {
	for k, v := range engines {
		if v == e {
			return k
		}
	}
	return pb.Engine_ENGINE_UNSPECIFIED
}

// toMetric maps m; UNSPECIFIED maps to 0 (the catalog's default metric). The
// proto and distance numberings are the same.
func toMetric(m pb.Metric) (distance.Metric, error) {
	if m == pb.Metric_METRIC_UNSPECIFIED {
		return 0, nil
	}
	if metric := distance.Metric(m); metric.Valid() && int32(m) == int32(metric) {
		return metric, nil
	}
	return 0, invalid("vector_metric: unknown value %d", m)
}

var fieldTypes = map[pb.FieldType]store.FieldType{
	pb.FieldType_FIELD_TYPE_STRING: store.TypeString,
	pb.FieldType_FIELD_TYPE_INT:    store.TypeInt,
	pb.FieldType_FIELD_TYPE_FLOAT:  store.TypeFloat,
	pb.FieldType_FIELD_TYPE_BOOL:   store.TypeBool,
	pb.FieldType_FIELD_TYPE_TIME:   store.TypeTime,
	pb.FieldType_FIELD_TYPE_ENUM:   store.TypeEnum,
}

func toPrivilege(field string, p pb.Privilege) (Privilege, error) {
	if privilege := Privilege(p); privilege.Valid() && int32(p) == int32(privilege) {
		return privilege, nil
	}
	return 0, invalid("%s: must be READ, WRITE or ADMIN", field)
}

// --- Schemas ---

func toSchema(s *pb.Schema) (*store.Schema, error) {
	if s == nil {
		return nil, nil
	}
	out := &store.Schema{AllowUnknown: s.GetAllowUnknown()}
	if len(s.GetFields()) > 0 {
		out.Fields = make(map[string]store.Field, len(s.GetFields()))
	}
	for _, name := range slices.Sorted(maps.Keys(s.GetFields())) {
		f := s.GetFields()[name]
		if name == "" {
			return nil, invalid("schema.fields: field names must not be empty")
		}
		typ, ok := fieldTypes[f.GetType()]
		if !ok {
			return nil, invalid("schema.fields[%q].type: must be set to a known type", name)
		}
		if typ != store.TypeEnum && len(f.GetValues()) > 0 {
			return nil, invalid("schema.fields[%q].values: only enum fields take values", name)
		}
		out.Fields[name] = store.Field{Type: typ, Required: f.GetRequired(), Values: f.GetValues()}
	}
	if e := s.GetEdges(); e != nil {
		for field, w := range map[string]*float64{"min_weight": e.MinWeight, "max_weight": e.MaxWeight} {
			if w != nil && !finite(*w) {
				return nil, invalid("schema.edges.%s must be finite", field)
			}
		}
		out.Edges = &store.EdgeRule{MinWeight: e.MinWeight, MaxWeight: e.MaxWeight, Directed: e.Directed}
	}
	if err := out.Validate(); err != nil {
		return nil, invalid("schema: %v", err)
	}
	return out, nil
}

func fromSchema(s *store.Schema) *pb.Schema {
	if s == nil {
		return nil
	}
	out := &pb.Schema{AllowUnknown: s.AllowUnknown}
	for name, f := range s.Fields {
		if out.Fields == nil {
			out.Fields = map[string]*pb.Field{}
		}
		var typ pb.FieldType
		for k, v := range fieldTypes {
			if v == f.Type {
				typ = k
			}
		}
		out.Fields[name] = &pb.Field{Type: typ, Required: f.Required, Values: f.Values}
	}
	if e := s.Edges; e != nil {
		out.Edges = &pb.EdgeRule{MinWeight: e.MinWeight, MaxWeight: e.MaxWeight, Directed: e.Directed}
	}
	return out
}

func fromStoreInfo(info catalog.StoreInfo) *pb.StoreInfo {
	return &pb.StoreInfo{
		Name:            info.Name,
		Engine:          fromEngine(info.Engine),
		VectorDimension: uint32(info.VectorDimension),
		VectorMetric:    pb.Metric(info.VectorMetric),
		Schema:          fromSchema(info.Schema),
	}
}

// toOps validates the operations of a batch.
func toOps(ops []*pb.Operation) ([]store.Op, error) {
	if len(ops) == 0 || len(ops) > maxBatch {
		return nil, invalid("operations: must have 1-%d operations, got %d", maxBatch, len(ops))
	}
	out := make([]store.Op, len(ops))
	for i, o := range ops {
		field := fmt.Sprintf("operations[%d]", i)
		var err error
		switch x := o.GetOp().(type) {
		case *pb.Operation_Insert:
			out[i].Kind = store.OpInsert
			out[i].Record, err = toRecord(field+".insert", x.Insert)
		case *pb.Operation_Upsert:
			out[i].Kind = store.OpUpsert
			out[i].Record, err = toRecord(field+".upsert", x.Upsert)
		case *pb.Operation_Update:
			out[i].Kind = store.OpUpdate
			out[i].Record, err = toRecord(field+".update", x.Update)
		case *pb.Operation_Delete:
			out[i] = store.Op{Kind: store.OpDelete, ID: x.Delete}
			err = required(field+".delete", x.Delete)
		case *pb.Operation_Check:
			c := x.Check
			out[i] = store.Op{Kind: store.OpCheck, ID: c.GetId(), Exists: c.GetExists(),
				MatchMetadata: c.GetMatchMetadata(), Metadata: c.GetMetadata()}
			err = required(field+".check.id", c.GetId())
		default:
			err = invalid("%s: exactly one of insert, upsert, update, delete or check is required", field)
		}
		if err != nil {
			return nil, err
		}
	}
	return out, nil
}
