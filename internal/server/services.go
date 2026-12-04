package server

import (
	"context"
	"errors"
	"maps"
	"slices"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/fredcamps/charmego/internal/catalog"
	"github.com/fredcamps/charmego/internal/olap"
	pb "github.com/fredcamps/charmego/internal/server/gen/charmego/v1"
	"github.com/fredcamps/charmego/internal/store"
)

// --- Access helpers ---

// requireSuperuser fails with PERMISSION_DENIED unless the caller is a
// superuser.
func (s *Server) requireSuperuser(ctx context.Context) error {
	if !s.auth.IsSuperuser(principal(ctx)) {
		return s.status(ErrPermissionDenied)
	}
	return nil
}

// requireOn fails with PERMISSION_DENIED unless the caller holds need on db.
// It runs before existence checks, so callers without a grant cannot probe
// which databases exist.
func (s *Server) requireOn(ctx context.Context, db string, need Privilege) error {
	if !s.auth.Allowed(principal(ctx), db, need) {
		return s.status(ErrPermissionDenied)
	}
	return nil
}

// database validates and authorizes access to a database, then opens it.
func (s *Server) database(ctx context.Context, field, name string, need Privilege) (*catalog.Database, error) {
	if err := validateName(field, "database", name); err != nil {
		return nil, err
	}
	if err := s.requireOn(ctx, name, need); err != nil {
		return nil, err
	}
	db, err := s.catalog.Database(name)
	return db, s.status(err)
}

// store validates and authorizes access to a store, then opens it.
func (s *Server) store(ctx context.Context, ref *pb.StoreRef, need Privilege) (store.Store, error) {
	if err := validateRef(ref); err != nil {
		return nil, err
	}
	db, err := s.database(ctx, "store.database", ref.GetDatabase(), need)
	if err != nil {
		return nil, err
	}
	st, err := db.Store(ref.GetStore())
	return st, s.status(err)
}

// snapshot opens an analytic snapshot of a graph-olap store.
func (s *Server) snapshot(ctx context.Context, ref *pb.StoreRef) (*olap.Snapshot, error) {
	st, err := s.store(ctx, ref, PrivilegeRead)
	if err != nil {
		return nil, err
	}
	analytical, ok := st.(store.Analytical)
	if !ok {
		return nil, status.Errorf(codes.FailedPrecondition, "store %s/%s (engine %s) has no graph analytics; use engine graph-olap",
			ref.GetDatabase(), ref.GetStore(), st.Engine())
	}
	snap, err := analytical.Snapshot()
	return snap, s.opStatus(ref, err)
}

// opStatus converts the error of an operation on the store ref. A store
// closed because it, or its database, was dropped while the operation ran
// is reported as NOT_FOUND, like a store that never existed; a store closed
// because the server is shutting down stays UNAVAILABLE.
func (s *Server) opStatus(ref *pb.StoreRef, err error) error {
	if errors.Is(err, store.ErrClosed) {
		db, lookupErr := s.catalog.Database(ref.GetDatabase())
		if lookupErr == nil {
			_, lookupErr = db.Store(ref.GetStore())
		}
		if errors.Is(lookupErr, store.ErrNotFound) {
			return s.status(lookupErr)
		}
	}
	return s.status(err)
}

// --- AuthService ---

type authService struct {
	*Server
	pb.UnimplementedAuthServiceServer
}

func (a authService) Login(ctx context.Context, req *pb.LoginRequest) (*pb.LoginResponse, error) {
	if err := required("username", req.GetUsername()); err != nil {
		return nil, err
	}
	if err := required("password", req.GetPassword()); err != nil {
		return nil, err
	}
	token, expires, err := a.auth.Login(req.GetUsername(), req.GetPassword())
	if err != nil {
		return nil, a.status(err)
	}
	return &pb.LoginResponse{Token: token, ExpiresAt: expires.Unix()}, nil
}

func (a authService) Logout(ctx context.Context, _ *pb.LogoutRequest) (*pb.LogoutResponse, error) {
	a.auth.Logout(principal(ctx))
	return &pb.LogoutResponse{}, nil
}

// --- DefinitionService (DDL) ---

type definitionService struct {
	*Server
	pb.UnimplementedDefinitionServiceServer
}

func (d definitionService) CreateDatabase(ctx context.Context, req *pb.CreateDatabaseRequest) (*pb.CreateDatabaseResponse, error) {
	if err := validateName("name", "database", req.GetName()); err != nil {
		return nil, err
	}
	if err := d.requireSuperuser(ctx); err != nil {
		return nil, err
	}
	return &pb.CreateDatabaseResponse{}, d.status(d.catalog.CreateDatabase(req.GetName()))
}

func (d definitionService) DropDatabase(ctx context.Context, req *pb.DropDatabaseRequest) (*pb.DropDatabaseResponse, error) {
	if err := validateName("name", "database", req.GetName()); err != nil {
		return nil, err
	}
	if err := d.requireSuperuser(ctx); err != nil {
		return nil, err
	}
	if req.GetName() == d.settings.DefaultDatabase {
		return nil, status.Errorf(codes.FailedPrecondition, "the default database %q cannot be dropped", req.GetName())
	}
	return &pb.DropDatabaseResponse{}, d.dropDatabase(req.GetName())
}

// dropDatabase drops name and every grant on it, so a database created
// later with the same name never inherits them.
//
// Grants are removed first: if that fails, nothing is dropped. If the drop
// then fails before taking effect, the grants are restored; a failure to
// restore them only loses access, never grants it. grantMu keeps Grant and
// Revoke from changing grants between the two steps.
func (s *Server) dropDatabase(name string) error {
	s.grantMu.Lock()
	defer s.grantMu.Unlock()
	if _, err := s.catalog.Database(name); err != nil {
		return s.status(err)
	}
	removed, err := s.auth.RevokeDatabase(name)
	if err != nil {
		return s.status(err)
	}
	dropErr := s.catalog.DropDatabase(name)
	if dropErr == nil {
		return nil
	}
	if _, err := s.catalog.Database(name); err == nil { // the drop did not happen
		if err := s.auth.RestoreGrants(name, removed); err != nil {
			s.log.Error("restore grants after failed drop", "database", name, "error", err)
		}
	}
	return s.status(dropErr)
}

func (d definitionService) ListDatabases(ctx context.Context, _ *pb.ListDatabasesRequest) (*pb.ListDatabasesResponse, error) {
	names := slices.DeleteFunc(d.catalog.Databases(), func(name string) bool {
		return !d.auth.Allowed(principal(ctx), name, PrivilegeRead)
	})
	slices.Sort(names)
	return &pb.ListDatabasesResponse{Names: names}, nil
}

func (d definitionService) CreateStore(ctx context.Context, req *pb.CreateStoreRequest) (*pb.CreateStoreResponse, error) {
	if err := validateRef(req.GetStore()); err != nil {
		return nil, err
	}
	engine, err := toEngine(req.GetEngine())
	if err != nil {
		return nil, err
	}
	metric, err := toMetric(req.GetVectorMetric())
	if err != nil {
		return nil, err
	}
	schema, err := toSchema(req.GetSchema())
	if err != nil {
		return nil, err
	}
	db, err := d.database(ctx, "store.database", req.GetStore().GetDatabase(), PrivilegeAdmin)
	if err != nil {
		return nil, err
	}
	opts := catalog.StoreOptions{Engine: engine, Schema: schema, VectorDimension: int(req.GetVectorDimension()), VectorMetric: metric}
	if _, err := db.CreateStore(req.GetStore().GetStore(), opts); err != nil {
		return nil, d.status(err)
	}
	info, err := d.storeInfo(db, req.GetStore().GetStore())
	return &pb.CreateStoreResponse{Store: info}, err
}

// storeInfo describes store name of db.
func (s *Server) storeInfo(db *catalog.Database, name string) (*pb.StoreInfo, error) {
	infos, err := db.Stores()
	if err != nil {
		return nil, s.status(err)
	}
	i := slices.IndexFunc(infos, func(info catalog.StoreInfo) bool { return info.Name == name })
	if i < 0 {
		return nil, status.Errorf(codes.NotFound, "store %s/%s not found", db.Name(), name)
	}
	return fromStoreInfo(infos[i]), nil
}

func (d definitionService) DropStore(ctx context.Context, req *pb.DropStoreRequest) (*pb.DropStoreResponse, error) {
	if err := validateRef(req.GetStore()); err != nil {
		return nil, err
	}
	db, err := d.database(ctx, "store.database", req.GetStore().GetDatabase(), PrivilegeAdmin)
	if err != nil {
		return nil, err
	}
	return &pb.DropStoreResponse{}, d.status(db.DropStore(req.GetStore().GetStore()))
}

func (d definitionService) ListStores(ctx context.Context, req *pb.ListStoresRequest) (*pb.ListStoresResponse, error) {
	db, err := d.database(ctx, "database", req.GetDatabase(), PrivilegeRead)
	if err != nil {
		return nil, err
	}
	infos, err := db.Stores()
	if err != nil {
		return nil, d.status(err)
	}
	resp := &pb.ListStoresResponse{}
	for _, info := range infos {
		resp.Stores = append(resp.Stores, fromStoreInfo(info))
	}
	return resp, nil
}

func (d definitionService) DescribeStore(ctx context.Context, req *pb.DescribeStoreRequest) (*pb.DescribeStoreResponse, error) {
	st, err := d.store(ctx, req.GetStore(), PrivilegeRead)
	if err != nil {
		return nil, err
	}
	db, err := d.catalog.Database(req.GetStore().GetDatabase())
	if err != nil {
		return nil, d.status(err)
	}
	info, err := d.storeInfo(db, req.GetStore().GetStore())
	if err != nil {
		return nil, err
	}
	return &pb.DescribeStoreResponse{Store: info, RecordCount: uint64(st.Len())}, nil
}

// --- DataService (DML) ---

type dataService struct {
	*Server
	pb.UnimplementedDataServiceServer
}

// write validates a record, authorizes WRITE and applies op.
func (d dataService) write(ctx context.Context, ref *pb.StoreRef, r *pb.Record, op func(store.Store, store.Record) error) error {
	if err := validateRef(ref); err != nil {
		return err
	}
	rec, err := toRecord("record", r)
	if err != nil {
		return err
	}
	st, err := d.store(ctx, ref, PrivilegeWrite)
	if err != nil {
		return err
	}
	return d.opStatus(ref, op(st, rec))
}

func (d dataService) Insert(ctx context.Context, req *pb.InsertRequest) (*pb.InsertResponse, error) {
	return &pb.InsertResponse{}, d.write(ctx, req.GetStore(), req.GetRecord(), store.Store.Insert)
}

func (d dataService) Upsert(ctx context.Context, req *pb.UpsertRequest) (*pb.UpsertResponse, error) {
	return &pb.UpsertResponse{}, d.write(ctx, req.GetStore(), req.GetRecord(), store.Store.Upsert)
}

func (d dataService) Update(ctx context.Context, req *pb.UpdateRequest) (*pb.UpdateResponse, error) {
	return &pb.UpdateResponse{}, d.write(ctx, req.GetStore(), req.GetRecord(), store.Store.Update)
}

func (d dataService) Delete(ctx context.Context, req *pb.DeleteRequest) (*pb.DeleteResponse, error) {
	if err := validateRef(req.GetStore()); err != nil {
		return nil, err
	}
	if err := required("id", req.GetId()); err != nil {
		return nil, err
	}
	st, err := d.store(ctx, req.GetStore(), PrivilegeWrite)
	if err != nil {
		return nil, err
	}
	return &pb.DeleteResponse{}, d.opStatus(req.GetStore(), st.Delete(req.GetId()))
}

func (d dataService) Batch(ctx context.Context, req *pb.BatchRequest) (*pb.BatchResponse, error) {
	if err := validateRef(req.GetStore()); err != nil {
		return nil, err
	}
	ops, err := toOps(req.GetOperations())
	if err != nil {
		return nil, err
	}
	st, err := d.store(ctx, req.GetStore(), PrivilegeWrite)
	if err != nil {
		return nil, err
	}
	return &pb.BatchResponse{}, d.opStatus(req.GetStore(), st.Apply(ops))
}

// --- QueryService (DQL) ---

type queryService struct {
	*Server
	pb.UnimplementedQueryServiceServer
}

func (q queryService) Get(ctx context.Context, req *pb.GetRequest) (*pb.GetResponse, error) {
	if err := validateRef(req.GetStore()); err != nil {
		return nil, err
	}
	if err := required("id", req.GetId()); err != nil {
		return nil, err
	}
	st, err := q.store(ctx, req.GetStore(), PrivilegeRead)
	if err != nil {
		return nil, err
	}
	rec, err := st.Get(req.GetId())
	if err != nil {
		return nil, q.opStatus(req.GetStore(), err)
	}
	return &pb.GetResponse{Record: fromRecord(rec)}, nil
}

func (q queryService) Search(ctx context.Context, req *pb.SearchRequest) (*pb.SearchResponse, error) {
	if err := validateRef(req.GetStore()); err != nil {
		return nil, err
	}
	if k := req.GetK(); k < 1 || k > maxK {
		return nil, invalid("k: must be 1-%d, got %d", maxK, k)
	}
	if err := validateVector("vector", req.GetVector()); err != nil {
		return nil, err
	}
	if len(req.GetVector()) > 0 && req.GetText() != "" {
		return nil, invalid("vector and text are mutually exclusive")
	}
	st, err := q.store(ctx, req.GetStore(), PrivilegeRead)
	if err != nil {
		return nil, err
	}
	hits, err := st.Search(store.Query{Vector: req.GetVector(), Text: req.GetText(), K: int(req.GetK())})
	if err != nil {
		return nil, q.opStatus(req.GetStore(), err)
	}
	resp := &pb.SearchResponse{Hits: make([]*pb.Hit, len(hits))}
	for i, h := range hits {
		resp.Hits[i] = &pb.Hit{Record: fromRecord(h.Record), Distance: h.Distance}
	}
	return resp, nil
}

func (q queryService) Count(ctx context.Context, req *pb.CountRequest) (*pb.CountResponse, error) {
	st, err := q.store(ctx, req.GetStore(), PrivilegeRead)
	if err != nil {
		return nil, err
	}
	return &pb.CountResponse{Count: uint64(st.Len())}, nil
}

func (q queryService) ShortestPath(ctx context.Context, req *pb.ShortestPathRequest) (*pb.ShortestPathResponse, error) {
	if err := validateRef(req.GetStore()); err != nil {
		return nil, err
	}
	for field, v := range map[string]string{"source": req.GetSource(), "target": req.GetTarget()} {
		if err := required(field, v); err != nil {
			return nil, err
		}
	}
	if d := req.GetDelta(); !finite(d) || d < 0 {
		return nil, invalid("delta: must be 0 or positive and finite")
	}
	if w := req.GetWorkers(); w > maxWorkers {
		return nil, invalid("workers: must be at most %d", maxWorkers)
	}
	snap, err := q.snapshot(ctx, req.GetStore())
	if err != nil {
		return nil, err
	}
	path, err := snap.ShortestPathWith(req.GetSource(), req.GetTarget(),
		olap.ShortestPathOptions{Delta: req.GetDelta(), Workers: int(req.GetWorkers())})
	if err != nil {
		return nil, q.status(err)
	}
	return &pb.ShortestPathResponse{Nodes: path.Nodes, Cost: path.Cost}, nil
}

func (q queryService) BreadthFirst(ctx context.Context, req *pb.BreadthFirstRequest) (*pb.BreadthFirstResponse, error) {
	if err := validateRef(req.GetStore()); err != nil {
		return nil, err
	}
	if err := required("source", req.GetSource()); err != nil {
		return nil, err
	}
	snap, err := q.snapshot(ctx, req.GetStore())
	if err != nil {
		return nil, err
	}
	maxDepth := -1
	if req.GetMaxDepth() > 0 {
		maxDepth = int(req.GetMaxDepth())
	}
	reached, err := snap.BFS(req.GetSource(), maxDepth)
	if err != nil {
		return nil, q.status(err)
	}
	resp := &pb.BreadthFirstResponse{Depths: make(map[string]uint32, len(reached))}
	for id, depth := range reached {
		resp.Depths[id] = uint32(depth)
	}
	return resp, nil
}

func (q queryService) PageRank(ctx context.Context, req *pb.PageRankRequest) (*pb.PageRankResponse, error) {
	if err := validateRef(req.GetStore()); err != nil {
		return nil, err
	}
	if d := req.GetDamping(); d != 0 && !(d > 0 && d < 1) {
		return nil, invalid("damping: must be in (0, 1)")
	}
	if n := req.GetMaxIterations(); n > maxPageRankIters {
		return nil, invalid("max_iterations: must be at most %d", maxPageRankIters)
	}
	if t := req.GetTolerance(); !finite(t) || t < 0 {
		return nil, invalid("tolerance: must be 0 or positive and finite")
	}
	snap, err := q.snapshot(ctx, req.GetStore())
	if err != nil {
		return nil, err
	}
	result, err := snap.PageRank(olap.PageRankOptions{
		Damping: req.GetDamping(), MaxIterations: int(req.GetMaxIterations()), Tolerance: req.GetTolerance(),
	})
	if err != nil {
		return nil, q.status(err)
	}
	scores := result.Scores
	if top := int(req.GetTop()); top > 0 && top < len(scores) {
		scores = scores[:top]
	}
	return &pb.PageRankResponse{Scores: fromScores(scores), Iterations: uint32(result.Iterations), Converged: result.Converged}, nil
}

func fromScores(scores []olap.Score) []*pb.Score {
	out := make([]*pb.Score, len(scores))
	for i, s := range scores {
		out[i] = &pb.Score{Id: s.ID, Value: s.Value}
	}
	return out
}

func (q queryService) TopByDegree(ctx context.Context, req *pb.TopByDegreeRequest) (*pb.TopByDegreeResponse, error) {
	if err := validateRef(req.GetStore()); err != nil {
		return nil, err
	}
	if k := req.GetK(); k < 1 || k > maxK {
		return nil, invalid("k: must be 1-%d, got %d", maxK, k)
	}
	var dir olap.Direction
	switch req.GetDirection() {
	case pb.Direction_DIRECTION_OUT:
		dir = olap.Out
	case pb.Direction_DIRECTION_IN:
		dir = olap.In
	default:
		return nil, invalid("direction: must be OUT or IN")
	}
	snap, err := q.snapshot(ctx, req.GetStore())
	if err != nil {
		return nil, err
	}
	scores, err := snap.TopByDegree(int(req.GetK()), dir)
	if err != nil {
		return nil, q.status(err)
	}
	return &pb.TopByDegreeResponse{Scores: fromScores(scores)}, nil
}

func (q queryService) ConnectedComponents(ctx context.Context, req *pb.ConnectedComponentsRequest) (*pb.ConnectedComponentsResponse, error) {
	snap, err := q.snapshot(ctx, req.GetStore())
	if err != nil {
		return nil, err
	}
	resp := &pb.ConnectedComponentsResponse{}
	for _, ids := range snap.ConnectedComponents() {
		resp.Components = append(resp.Components, &pb.Component{Ids: ids})
	}
	return resp, nil
}

func (q queryService) CountBy(ctx context.Context, req *pb.CountByRequest) (*pb.CountByResponse, error) {
	if err := validateRef(req.GetStore()); err != nil {
		return nil, err
	}
	if err := required("field", req.GetField()); err != nil {
		return nil, err
	}
	snap, err := q.snapshot(ctx, req.GetStore())
	if err != nil {
		return nil, err
	}
	counts := snap.CountBy(req.GetField())
	resp := &pb.CountByResponse{Counts: make(map[string]uint64, len(counts))}
	for value, n := range counts {
		resp.Counts[value] = uint64(n)
	}
	return resp, nil
}

// --- ControlService (DCL) ---

type controlService struct {
	*Server
	pb.UnimplementedControlServiceServer
}

func (c controlService) CreateUser(ctx context.Context, req *pb.CreateUserRequest) (*pb.CreateUserResponse, error) {
	if err := validateName("username", "user", req.GetUsername()); err != nil {
		return nil, err
	}
	if err := c.requireSuperuser(ctx); err != nil {
		return nil, err
	}
	return &pb.CreateUserResponse{}, c.status(c.auth.CreateUser(req.GetUsername(), req.GetPassword(), req.GetSuperuser()))
}

func (c controlService) DropUser(ctx context.Context, req *pb.DropUserRequest) (*pb.DropUserResponse, error) {
	if err := validateName("username", "user", req.GetUsername()); err != nil {
		return nil, err
	}
	if err := c.requireSuperuser(ctx); err != nil {
		return nil, err
	}
	return &pb.DropUserResponse{}, c.status(c.auth.DropUser(req.GetUsername()))
}

func (c controlService) ChangePassword(ctx context.Context, req *pb.ChangePasswordRequest) (*pb.ChangePasswordResponse, error) {
	if err := validateName("username", "user", req.GetUsername()); err != nil {
		return nil, err
	}
	caller := principal(ctx)
	if req.GetUsername() != caller.Name {
		if err := c.requireSuperuser(ctx); err != nil {
			return nil, err
		}
	}
	return &pb.ChangePasswordResponse{}, c.status(c.auth.ChangePassword(req.GetUsername(), req.GetNewPassword(), caller))
}

func (c controlService) ListUsers(ctx context.Context, _ *pb.ListUsersRequest) (*pb.ListUsersResponse, error) {
	if err := c.requireSuperuser(ctx); err != nil {
		return nil, err
	}
	resp := &pb.ListUsersResponse{}
	for _, u := range c.auth.Users() {
		user := &pb.User{Username: u.Name, Superuser: u.Superuser}
		for _, db := range slices.Sorted(maps.Keys(u.Grants)) {
			user.Grants = append(user.Grants, &pb.Grant{Database: db, Privilege: pb.Privilege(u.Grants[db])})
		}
		resp.Users = append(resp.Users, user)
	}
	return resp, nil
}

func (c controlService) Grant(ctx context.Context, req *pb.GrantRequest) (*pb.GrantResponse, error) {
	if err := validateName("username", "user", req.GetUsername()); err != nil {
		return nil, err
	}
	g := req.GetGrant()
	if g == nil {
		return nil, invalid("grant is required")
	}
	if err := validateGrantField("grant.database", g.GetDatabase()); err != nil {
		return nil, err
	}
	p, err := toPrivilege("grant.privilege", g.GetPrivilege())
	if err != nil {
		return nil, err
	}
	if err := c.requireSuperuser(ctx); err != nil {
		return nil, err
	}
	c.grantMu.RLock()
	defer c.grantMu.RUnlock()
	return &pb.GrantResponse{}, c.status(c.auth.Grant(req.GetUsername(), g.GetDatabase(), p))
}

func (c controlService) Revoke(ctx context.Context, req *pb.RevokeRequest) (*pb.RevokeResponse, error) {
	if err := validateName("username", "user", req.GetUsername()); err != nil {
		return nil, err
	}
	if err := validateGrantField("database", req.GetDatabase()); err != nil {
		return nil, err
	}
	if err := c.requireSuperuser(ctx); err != nil {
		return nil, err
	}
	c.grantMu.RLock()
	defer c.grantMu.RUnlock()
	return &pb.RevokeResponse{}, c.status(c.auth.Revoke(req.GetUsername(), req.GetDatabase()))
}

func validateGrantField(field, db string) error {
	if db == AllDatabases {
		return nil
	}
	return validateName(field, "database", db)
}
