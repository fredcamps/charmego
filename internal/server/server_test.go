package server

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"math"
	"net"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	"github.com/fredcamps/charmego/internal/catalog"
	"github.com/fredcamps/charmego/internal/config"
	pb "github.com/fredcamps/charmego/internal/server/gen/charmego/v1"
)

// client bundles the service stubs of one connection.
type client struct {
	auth    pb.AuthServiceClient
	ddl     pb.DefinitionServiceClient
	dml     pb.DataServiceClient
	dql     pb.QueryServiceClient
	dcl     pb.ControlServiceClient
	server  *Server
	authDB  *Auth
	logs    *bytes.Buffer
	session context.Context // logged in as admin
}

func newTestServer(t *testing.T, configure ...func(*config.Settings)) *client {
	t.Helper()
	settings := config.Default()
	settings.DataDirectory = t.TempDir()
	settings.VectorDimension = 3
	for _, f := range configure {
		f(&settings)
	}
	cat, err := catalog.Open(settings)
	if err != nil {
		t.Fatal(err)
	}
	auth, err := OpenAuth(settings.DataDirectory+"/users.json", adminPassword)
	if err != nil {
		t.Fatal(err)
	}
	logs := &bytes.Buffer{}
	srv := New(settings, cat, auth, slog.New(slog.NewTextHandler(logs, nil)))
	lis := bufconn.Listen(1 << 20)
	go srv.Serve(lis)
	t.Cleanup(func() {
		srv.Stop()
		cat.Close()
	})

	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	c := &client{
		auth: pb.NewAuthServiceClient(conn), ddl: pb.NewDefinitionServiceClient(conn),
		dml: pb.NewDataServiceClient(conn), dql: pb.NewQueryServiceClient(conn),
		dcl: pb.NewControlServiceClient(conn), server: srv, authDB: auth, logs: logs,
	}
	c.session = c.login(t, AdminUser, adminPassword)
	return c
}

// login returns a context carrying a session token of user.
func (c *client) login(t *testing.T, user, password string) context.Context {
	t.Helper()
	resp, err := c.auth.Login(t.Context(), &pb.LoginRequest{Username: user, Password: password})
	if err != nil {
		t.Fatalf("Login(%s): %v", user, err)
	}
	if resp.GetExpiresAt() <= time.Now().Unix() {
		t.Fatalf("token already expired: %d", resp.GetExpiresAt())
	}
	return metadata.AppendToOutgoingContext(t.Context(), "authorization", "Bearer "+resp.GetToken())
}

func wantCode(t *testing.T, err error, want codes.Code) {
	t.Helper()
	if got := status.Code(err); got != want {
		t.Fatalf("code = %v (%v), want %v", got, err, want)
	}
}

// must returns v, panicking (which fails the test) if err is set. It takes
// no *testing.T so it can wrap a call's two results directly.
func must[T any](v T, err error) T {
	if err != nil {
		panic(err)
	}
	return v
}

func ref(db, st string) *pb.StoreRef { return &pb.StoreRef{Database: db, Store: st} }

// --- End to end ---

func TestServer_graphStore(t *testing.T) {
	c := newTestServer(t)
	ctx := c.session
	must(c.ddl.CreateDatabase(ctx, &pb.CreateDatabaseRequest{Name: "shop"}))
	g := ref("shop", "g")
	minW := 0.0
	created := must(c.ddl.CreateStore(ctx, &pb.CreateStoreRequest{
		Store: g, Engine: pb.Engine_ENGINE_GRAPH_OLAP,
		Schema: &pb.Schema{
			Fields: map[string]*pb.Field{"kind": {Type: pb.FieldType_FIELD_TYPE_ENUM, Values: []string{"city", "town"}, Required: true}},
			Edges:  &pb.EdgeRule{MinWeight: &minW},
		},
	}))
	if info := created.GetStore(); info.GetEngine() != pb.Engine_ENGINE_GRAPH_OLAP || info.GetSchema().GetFields()["kind"].GetType() != pb.FieldType_FIELD_TYPE_ENUM ||
		info.GetSchema().GetEdges().GetMinWeight() != 0 || info.GetSchema().GetEdges().MinWeight == nil {
		t.Fatalf("CreateStore = %v", info)
	}

	insert := func(id, kind string, edges ...*pb.Edge) {
		t.Helper()
		must(c.dml.Insert(ctx, &pb.InsertRequest{Store: g, Record: &pb.Record{Id: id, Metadata: map[string]string{"kind": kind}, Directed: true, Edges: edges}}))
	}
	insert("c", "city")
	insert("b", "town", &pb.Edge{To: "c", Weight: 1})
	insert("a", "city", &pb.Edge{To: "b", Weight: 1}, &pb.Edge{To: "c", Weight: 5})
	insert("z", "town")

	_, err := c.dml.Insert(ctx, &pb.InsertRequest{Store: g, Record: &pb.Record{Id: "a", Metadata: map[string]string{"kind": "city"}}})
	wantCode(t, err, codes.AlreadyExists)
	_, err = c.dml.Insert(ctx, &pb.InsertRequest{Store: g, Record: &pb.Record{Id: "q", Metadata: map[string]string{"kind": "village"}}})
	wantCode(t, err, codes.InvalidArgument) // schema

	got := must(c.dql.Get(ctx, &pb.GetRequest{Store: g, Id: "a"}))
	if r := got.GetRecord(); r.GetId() != "a" || len(r.GetEdges()) != 2 || !r.GetDirected() {
		t.Fatalf("Get = %v", r)
	}
	_, err = c.dql.Get(ctx, &pb.GetRequest{Store: g, Id: "missing"})
	wantCode(t, err, codes.NotFound)

	hits := must(c.dql.Search(ctx, &pb.SearchRequest{Store: g, Text: "town", K: 10}))
	if len(hits.GetHits()) != 2 {
		t.Fatalf("Search = %v", hits)
	}
	_, err = c.dql.Search(ctx, &pb.SearchRequest{Store: g, Vector: []float32{1}, K: 1})
	wantCode(t, err, codes.FailedPrecondition) // graph stores do not search vectors

	if n := must(c.dql.Count(ctx, &pb.CountRequest{Store: g})); n.GetCount() != 4 {
		t.Fatalf("Count = %d", n.GetCount())
	}

	path := must(c.dql.ShortestPath(ctx, &pb.ShortestPathRequest{Store: g, Source: "a", Target: "c", Workers: 2}))
	if !slices.Equal(path.GetNodes(), []string{"a", "b", "c"}) || path.GetCost() != 2 {
		t.Fatalf("ShortestPath = %v", path)
	}
	_, err = c.dql.ShortestPath(ctx, &pb.ShortestPathRequest{Store: g, Source: "a", Target: "z"})
	wantCode(t, err, codes.NotFound)

	bfs := must(c.dql.BreadthFirst(ctx, &pb.BreadthFirstRequest{Store: g, Source: "a", MaxDepth: 1}))
	if len(bfs.GetDepths()) != 3 || bfs.GetDepths()["b"] != 1 {
		t.Fatalf("BreadthFirst = %v", bfs.GetDepths())
	}
	if all := must(c.dql.BreadthFirst(ctx, &pb.BreadthFirstRequest{Store: g, Source: "a"})); len(all.GetDepths()) != 3 {
		t.Fatalf("unbounded BreadthFirst = %v", all.GetDepths())
	}
	_, err = c.dql.BreadthFirst(ctx, &pb.BreadthFirstRequest{Store: g, Source: "missing"})
	wantCode(t, err, codes.NotFound)

	rank := must(c.dql.PageRank(ctx, &pb.PageRankRequest{Store: g, Top: 1}))
	if len(rank.GetScores()) != 1 || rank.GetScores()[0].GetId() != "c" || rank.GetIterations() == 0 || !rank.GetConverged() {
		t.Fatalf("PageRank = %v", rank)
	}

	top := must(c.dql.TopByDegree(ctx, &pb.TopByDegreeRequest{Store: g, K: 1, Direction: pb.Direction_DIRECTION_IN}))
	if top.GetScores()[0].GetId() != "c" || top.GetScores()[0].GetValue() != 2 {
		t.Fatalf("TopByDegree = %v", top)
	}
	if out := must(c.dql.TopByDegree(ctx, &pb.TopByDegreeRequest{Store: g, K: 1, Direction: pb.Direction_DIRECTION_OUT})); out.GetScores()[0].GetId() != "a" {
		t.Fatalf("TopByDegree out = %v", out)
	}

	comps := must(c.dql.ConnectedComponents(ctx, &pb.ConnectedComponentsRequest{Store: g}))
	if len(comps.GetComponents()) != 2 || len(comps.GetComponents()[0].GetIds()) != 3 {
		t.Fatalf("ConnectedComponents = %v", comps)
	}
	counts := must(c.dql.CountBy(ctx, &pb.CountByRequest{Store: g, Field: "kind"}))
	if counts.GetCounts()["city"] != 2 || counts.GetCounts()["town"] != 2 {
		t.Fatalf("CountBy = %v", counts.GetCounts())
	}

	// Writes invalidate the snapshot; update, upsert, delete.
	must(c.dml.Update(ctx, &pb.UpdateRequest{Store: g, Record: &pb.Record{Id: "z", Metadata: map[string]string{"kind": "city"}, Directed: true, Edges: []*pb.Edge{{To: "a", Weight: 1}}}}))
	if counts := must(c.dql.CountBy(ctx, &pb.CountByRequest{Store: g, Field: "kind"})); counts.GetCounts()["city"] != 3 {
		t.Fatalf("CountBy after update = %v", counts.GetCounts())
	}
	_, err = c.dml.Update(ctx, &pb.UpdateRequest{Store: g, Record: &pb.Record{Id: "missing", Metadata: map[string]string{"kind": "city"}}})
	wantCode(t, err, codes.NotFound)
	must(c.dml.Upsert(ctx, &pb.UpsertRequest{Store: g, Record: &pb.Record{Id: "y", Metadata: map[string]string{"kind": "town"}}}))
	must(c.dml.Delete(ctx, &pb.DeleteRequest{Store: g, Id: "y"}))
	_, err = c.dml.Delete(ctx, &pb.DeleteRequest{Store: g, Id: "y"})
	wantCode(t, err, codes.NotFound)

	desc := must(c.ddl.DescribeStore(ctx, &pb.DescribeStoreRequest{Store: g}))
	if desc.GetRecordCount() != 4 || desc.GetStore().GetName() != "g" {
		t.Fatalf("DescribeStore = %v", desc)
	}
	stores := must(c.ddl.ListStores(ctx, &pb.ListStoresRequest{Database: "shop"}))
	if len(stores.GetStores()) != 1 {
		t.Fatalf("ListStores = %v", stores)
	}
	dbs := must(c.ddl.ListDatabases(ctx, &pb.ListDatabasesRequest{}))
	if !slices.Equal(dbs.GetNames(), []string{"default", "shop"}) {
		t.Fatalf("ListDatabases = %v", dbs.GetNames())
	}

	must(c.ddl.DropStore(ctx, &pb.DropStoreRequest{Store: g}))
	_, err = c.dql.Count(ctx, &pb.CountRequest{Store: g})
	wantCode(t, err, codes.NotFound)
	_, err = c.ddl.DescribeStore(ctx, &pb.DescribeStoreRequest{Store: g})
	wantCode(t, err, codes.NotFound)
	must(c.ddl.DropDatabase(ctx, &pb.DropDatabaseRequest{Name: "shop"}))
	_, err = c.ddl.ListStores(ctx, &pb.ListStoresRequest{Database: "shop"})
	wantCode(t, err, codes.NotFound)
}

func TestServer_vectorStore(t *testing.T) {
	c := newTestServer(t)
	ctx := c.session
	v := ref("default", "v")
	info := must(c.ddl.CreateStore(ctx, &pb.CreateStoreRequest{Store: v, Engine: pb.Engine_ENGINE_DISKANN, VectorMetric: pb.Metric_METRIC_COSINE}))
	if s := info.GetStore(); s.GetVectorDimension() != 3 || s.GetVectorMetric() != pb.Metric_METRIC_COSINE || s.GetSchema() != nil {
		t.Fatalf("CreateStore = %v", s)
	}
	must(c.dml.Insert(ctx, &pb.InsertRequest{Store: v, Record: &pb.Record{Id: "1", Vector: []float32{1, 0, 0}, Metadata: map[string]string{"n": "x"}}}))
	must(c.dml.Insert(ctx, &pb.InsertRequest{Store: v, Record: &pb.Record{Id: "2", Vector: []float32{0, 1, 0}}}))
	_, err := c.dml.Insert(ctx, &pb.InsertRequest{Store: v, Record: &pb.Record{Id: "3", Vector: []float32{1}}})
	wantCode(t, err, codes.InvalidArgument) // wrong dimension
	_, err = c.dml.Insert(ctx, &pb.InsertRequest{Store: v, Record: &pb.Record{Id: "4", Vector: []float32{1, 0, 0}, Edges: []*pb.Edge{{To: "1"}}}})
	wantCode(t, err, codes.FailedPrecondition) // vector stores have no edges

	hits := must(c.dql.Search(ctx, &pb.SearchRequest{Store: v, Vector: []float32{0.9, 0.1, 0}, K: 1}))
	if len(hits.GetHits()) != 1 || hits.GetHits()[0].GetRecord().GetId() != "1" {
		t.Fatalf("Search = %v", hits)
	}
	_, err = c.dql.ShortestPath(ctx, &pb.ShortestPathRequest{Store: v, Source: "1", Target: "2"})
	wantCode(t, err, codes.FailedPrecondition) // no analytics on vector stores

	// The default engine and the graph engine without analytics.
	gi := must(c.ddl.CreateStore(ctx, &pb.CreateStoreRequest{Store: ref("default", "plain")}))
	if gi.GetStore().GetEngine() == pb.Engine_ENGINE_UNSPECIFIED {
		t.Fatalf("default engine = %v", gi.GetStore().GetEngine())
	}
	_, err = c.ddl.CreateStore(ctx, &pb.CreateStoreRequest{Store: ref("default", "plain")})
	wantCode(t, err, codes.AlreadyExists)
	_, err = c.ddl.CreateStore(ctx, &pb.CreateStoreRequest{Store: ref("default", "g2"), Engine: pb.Engine_ENGINE_GRAPH, VectorDimension: 3})
	wantCode(t, err, codes.InvalidArgument)
}

// --- Authentication and authorization ---

func TestServer_authentication(t *testing.T) {
	c := newTestServer(t)
	_, err := c.ddl.ListDatabases(t.Context(), &pb.ListDatabasesRequest{})
	wantCode(t, err, codes.Unauthenticated)
	bogus := metadata.AppendToOutgoingContext(t.Context(), "authorization", "Bearer nope")
	_, err = c.ddl.ListDatabases(bogus, &pb.ListDatabasesRequest{})
	wantCode(t, err, codes.Unauthenticated)
	basic := metadata.AppendToOutgoingContext(t.Context(), "authorization", "Basic abc")
	_, err = c.ddl.ListDatabases(basic, &pb.ListDatabasesRequest{})
	wantCode(t, err, codes.Unauthenticated)

	_, err = c.auth.Login(t.Context(), &pb.LoginRequest{Username: AdminUser, Password: "wrong-password"})
	wantCode(t, err, codes.Unauthenticated)
	_, err = c.auth.Login(t.Context(), &pb.LoginRequest{Username: AdminUser})
	wantCode(t, err, codes.InvalidArgument)
	_, err = c.auth.Login(t.Context(), &pb.LoginRequest{Password: "x"})
	wantCode(t, err, codes.InvalidArgument)

	ctx := c.login(t, AdminUser, adminPassword)
	must(c.auth.Logout(ctx, &pb.LogoutRequest{}))
	_, err = c.ddl.ListDatabases(ctx, &pb.ListDatabasesRequest{})
	wantCode(t, err, codes.Unauthenticated)
}

func TestServer_authorization(t *testing.T) {
	c := newTestServer(t)
	admin := c.session
	must(c.dcl.CreateUser(admin, &pb.CreateUserRequest{Username: "bob", Password: "bob-password"}))
	_, err := c.dcl.CreateUser(admin, &pb.CreateUserRequest{Username: "bob", Password: "bob-password"})
	wantCode(t, err, codes.AlreadyExists)
	_, err = c.dcl.CreateUser(admin, &pb.CreateUserRequest{Username: "carol", Password: "short"})
	wantCode(t, err, codes.InvalidArgument)
	bob := c.login(t, "bob", "bob-password")
	g := ref("default", "g")
	must(c.ddl.CreateStore(admin, &pb.CreateStoreRequest{Store: g, Engine: pb.Engine_ENGINE_GRAPH_OLAP}))
	rec := &pb.Record{Id: "a"}

	// No grant: everything is denied, even for missing stores.
	_, err = c.dql.Count(bob, &pb.CountRequest{Store: g})
	wantCode(t, err, codes.PermissionDenied)
	_, err = c.dql.Count(bob, &pb.CountRequest{Store: ref("secret", "x")})
	wantCode(t, err, codes.PermissionDenied)
	if dbs := must(c.ddl.ListDatabases(bob, &pb.ListDatabasesRequest{})); len(dbs.GetNames()) != 0 {
		t.Fatalf("ListDatabases without grants = %v", dbs.GetNames())
	}

	grant := func(p pb.Privilege) {
		t.Helper()
		must(c.dcl.Grant(admin, &pb.GrantRequest{Username: "bob", Grant: &pb.Grant{Database: "default", Privilege: p}}))
	}
	grant(pb.Privilege_PRIVILEGE_READ)
	must(c.dql.Count(bob, &pb.CountRequest{Store: g}))
	must(c.dql.ConnectedComponents(bob, &pb.ConnectedComponentsRequest{Store: g}))
	_, err = c.dml.Insert(bob, &pb.InsertRequest{Store: g, Record: rec})
	wantCode(t, err, codes.PermissionDenied)

	grant(pb.Privilege_PRIVILEGE_WRITE)
	must(c.dml.Insert(bob, &pb.InsertRequest{Store: g, Record: rec}))
	_, err = c.ddl.CreateStore(bob, &pb.CreateStoreRequest{Store: ref("default", "h")})
	wantCode(t, err, codes.PermissionDenied)

	grant(pb.Privilege_PRIVILEGE_ADMIN)
	must(c.ddl.CreateStore(bob, &pb.CreateStoreRequest{Store: ref("default", "h")}))
	must(c.ddl.DropStore(bob, &pb.DropStoreRequest{Store: ref("default", "h")}))

	// Superuser-only operations.
	for name, call := range map[string]func() error{
		"CreateDatabase": func() error { _, err := c.ddl.CreateDatabase(bob, &pb.CreateDatabaseRequest{Name: "x"}); return err },
		"DropDatabase":   func() error { _, err := c.ddl.DropDatabase(bob, &pb.DropDatabaseRequest{Name: "x"}); return err },
		"CreateUser": func() error {
			_, err := c.dcl.CreateUser(bob, &pb.CreateUserRequest{Username: "eve", Password: "eve-password"})
			return err
		},
		"DropUser":  func() error { _, err := c.dcl.DropUser(bob, &pb.DropUserRequest{Username: AdminUser}); return err },
		"ListUsers": func() error { _, err := c.dcl.ListUsers(bob, &pb.ListUsersRequest{}); return err },
		"Grant": func() error {
			_, err := c.dcl.Grant(bob, &pb.GrantRequest{Username: "bob", Grant: &pb.Grant{Database: "*", Privilege: pb.Privilege_PRIVILEGE_ADMIN}})
			return err
		},
		"Revoke": func() error {
			_, err := c.dcl.Revoke(bob, &pb.RevokeRequest{Username: "bob", Database: "default"})
			return err
		},
		"ChangePassword(other)": func() error {
			_, err := c.dcl.ChangePassword(bob, &pb.ChangePasswordRequest{Username: AdminUser, NewPassword: "hijacked-pw"})
			return err
		},
	} {
		if code := status.Code(call()); code != codes.PermissionDenied {
			t.Errorf("%s by bob: code %v, want PermissionDenied", name, code)
		}
	}

	// Own password.
	must(c.dcl.ChangePassword(bob, &pb.ChangePasswordRequest{Username: "bob", NewPassword: "new-bob-password"}))
	must(c.dql.Count(bob, &pb.CountRequest{Store: g})) // own session kept
	bob = c.login(t, "bob", "new-bob-password")

	users := must(c.dcl.ListUsers(admin, &pb.ListUsersRequest{}))
	if u := users.GetUsers(); len(u) != 2 || u[1].GetUsername() != "bob" || u[1].GetGrants()[0].GetPrivilege() != pb.Privilege_PRIVILEGE_ADMIN {
		t.Fatalf("ListUsers = %v", u)
	}

	must(c.dcl.Revoke(admin, &pb.RevokeRequest{Username: "bob", Database: "default"}))
	_, err = c.dql.Count(bob, &pb.CountRequest{Store: g})
	wantCode(t, err, codes.PermissionDenied)
	_, err = c.dcl.Revoke(admin, &pb.RevokeRequest{Username: "bob", Database: "default"})
	wantCode(t, err, codes.NotFound)

	// A wildcard grant covers new databases; dropping a database removes
	// grants on it.
	must(c.dcl.Grant(admin, &pb.GrantRequest{Username: "bob", Grant: &pb.Grant{Database: "*", Privilege: pb.Privilege_PRIVILEGE_READ}}))
	must(c.ddl.CreateDatabase(admin, &pb.CreateDatabaseRequest{Name: "hr"}))
	must(c.ddl.ListStores(bob, &pb.ListStoresRequest{Database: "hr"}))
	must(c.dcl.Revoke(admin, &pb.RevokeRequest{Username: "bob", Database: "*"}))
	must(c.dcl.Grant(admin, &pb.GrantRequest{Username: "bob", Grant: &pb.Grant{Database: "hr", Privilege: pb.Privilege_PRIVILEGE_READ}}))
	must(c.ddl.DropDatabase(admin, &pb.DropDatabaseRequest{Name: "hr"}))
	must(c.ddl.CreateDatabase(admin, &pb.CreateDatabaseRequest{Name: "hr"}))
	_, err = c.ddl.ListStores(bob, &pb.ListStoresRequest{Database: "hr"})
	wantCode(t, err, codes.PermissionDenied)

	// Dropping users.
	_, err = c.dcl.DropUser(admin, &pb.DropUserRequest{Username: AdminUser})
	wantCode(t, err, codes.FailedPrecondition)
	must(c.dcl.DropUser(admin, &pb.DropUserRequest{Username: "bob"}))
	_, err = c.dql.Count(bob, &pb.CountRequest{Store: g})
	wantCode(t, err, codes.Unauthenticated)
	_, err = c.dcl.DropUser(admin, &pb.DropUserRequest{Username: "bob"})
	wantCode(t, err, codes.NotFound)
	_, err = c.dcl.Grant(admin, &pb.GrantRequest{Username: "bob", Grant: &pb.Grant{Database: "hr", Privilege: pb.Privilege_PRIVILEGE_READ}})
	wantCode(t, err, codes.NotFound)
}

// --- Strict contract ---

func TestServer_validation(t *testing.T) {
	c := newTestServer(t)
	ctx := c.session
	must(c.ddl.CreateStore(ctx, &pb.CreateStoreRequest{Store: ref("default", "g"), Engine: pb.Engine_ENGINE_GRAPH_OLAP}))
	g := ref("default", "g")
	nan := math.NaN()

	for name, call := range map[string]func() error{
		"CreateDatabase bad name": func() error { _, err := c.ddl.CreateDatabase(ctx, &pb.CreateDatabaseRequest{Name: "Bad"}); return err },
		"DropDatabase empty":      func() error { _, err := c.ddl.DropDatabase(ctx, &pb.DropDatabaseRequest{}); return err },
		"CreateStore no ref":      func() error { _, err := c.ddl.CreateStore(ctx, &pb.CreateStoreRequest{}); return err },
		"CreateStore bad store name": func() error {
			_, err := c.ddl.CreateStore(ctx, &pb.CreateStoreRequest{Store: ref("default", "../x")})
			return err
		},
		"CreateStore unknown engine": func() error {
			_, err := c.ddl.CreateStore(ctx, &pb.CreateStoreRequest{Store: ref("default", "x"), Engine: 99})
			return err
		},
		"CreateStore unknown metric": func() error {
			_, err := c.ddl.CreateStore(ctx, &pb.CreateStoreRequest{Store: ref("default", "x"), VectorMetric: 99})
			return err
		},
		"CreateStore field type unset": func() error {
			_, err := c.ddl.CreateStore(ctx, &pb.CreateStoreRequest{Store: ref("default", "x"), Schema: &pb.Schema{Fields: map[string]*pb.Field{"a": {}}}})
			return err
		},
		"CreateStore empty field name": func() error {
			_, err := c.ddl.CreateStore(ctx, &pb.CreateStoreRequest{Store: ref("default", "x"), Schema: &pb.Schema{Fields: map[string]*pb.Field{"": {Type: pb.FieldType_FIELD_TYPE_INT}}}})
			return err
		},
		"CreateStore values on int": func() error {
			_, err := c.ddl.CreateStore(ctx, &pb.CreateStoreRequest{Store: ref("default", "x"), Schema: &pb.Schema{Fields: map[string]*pb.Field{"a": {Type: pb.FieldType_FIELD_TYPE_INT, Values: []string{"1"}}}}})
			return err
		},
		"CreateStore enum without values": func() error {
			_, err := c.ddl.CreateStore(ctx, &pb.CreateStoreRequest{Store: ref("default", "x"), Schema: &pb.Schema{Fields: map[string]*pb.Field{"a": {Type: pb.FieldType_FIELD_TYPE_ENUM}}}})
			return err
		},
		"CreateStore NaN edge weight": func() error {
			_, err := c.ddl.CreateStore(ctx, &pb.CreateStoreRequest{Store: ref("default", "x"), Schema: &pb.Schema{Edges: &pb.EdgeRule{MaxWeight: &nan}}})
			return err
		},
		"DropStore no ref":     func() error { _, err := c.ddl.DropStore(ctx, &pb.DropStoreRequest{}); return err },
		"DescribeStore no ref": func() error { _, err := c.ddl.DescribeStore(ctx, &pb.DescribeStoreRequest{}); return err },
		"ListStores bad db":    func() error { _, err := c.ddl.ListStores(ctx, &pb.ListStoresRequest{Database: ""}); return err },
		"Insert no record":     func() error { _, err := c.dml.Insert(ctx, &pb.InsertRequest{Store: g}); return err },
		"Insert no store":      func() error { _, err := c.dml.Insert(ctx, &pb.InsertRequest{Record: &pb.Record{Id: "a"}}); return err },
		"Insert no id": func() error {
			_, err := c.dml.Insert(ctx, &pb.InsertRequest{Store: g, Record: &pb.Record{}})
			return err
		},
		"Insert NaN vector": func() error {
			_, err := c.dml.Insert(ctx, &pb.InsertRequest{Store: g, Record: &pb.Record{Id: "a", Vector: []float32{float32(nan)}}})
			return err
		},
		"Insert empty metadata key": func() error {
			_, err := c.dml.Insert(ctx, &pb.InsertRequest{Store: g, Record: &pb.Record{Id: "a", Metadata: map[string]string{"": "x"}}})
			return err
		},
		"Insert edge without target": func() error {
			_, err := c.dml.Insert(ctx, &pb.InsertRequest{Store: g, Record: &pb.Record{Id: "a", Edges: []*pb.Edge{{Weight: 1}}}})
			return err
		},
		"Insert infinite weight": func() error {
			_, err := c.dml.Insert(ctx, &pb.InsertRequest{Store: g, Record: &pb.Record{Id: "a", Edges: []*pb.Edge{{To: "b", Weight: math.Inf(1)}}}})
			return err
		},
		"Delete no id":       func() error { _, err := c.dml.Delete(ctx, &pb.DeleteRequest{Store: g}); return err },
		"Delete no store":    func() error { _, err := c.dml.Delete(ctx, &pb.DeleteRequest{Id: "a"}); return err },
		"Get no id":          func() error { _, err := c.dql.Get(ctx, &pb.GetRequest{Store: g}); return err },
		"Get no store":       func() error { _, err := c.dql.Get(ctx, &pb.GetRequest{Id: "a"}); return err },
		"Search k 0":         func() error { _, err := c.dql.Search(ctx, &pb.SearchRequest{Store: g}); return err },
		"Search k too large": func() error { _, err := c.dql.Search(ctx, &pb.SearchRequest{Store: g, K: maxK + 1}); return err },
		"Search no store":    func() error { _, err := c.dql.Search(ctx, &pb.SearchRequest{K: 1}); return err },
		"Search NaN vector": func() error {
			_, err := c.dql.Search(ctx, &pb.SearchRequest{Store: g, K: 1, Vector: []float32{float32(nan)}})
			return err
		},
		"Search vector and text": func() error {
			_, err := c.dql.Search(ctx, &pb.SearchRequest{Store: g, K: 1, Vector: []float32{1}, Text: "x"})
			return err
		},
		"Count no store": func() error { _, err := c.dql.Count(ctx, &pb.CountRequest{}); return err },
		"ShortestPath no target": func() error {
			_, err := c.dql.ShortestPath(ctx, &pb.ShortestPathRequest{Store: g, Source: "a"})
			return err
		},
		"ShortestPath no store": func() error {
			_, err := c.dql.ShortestPath(ctx, &pb.ShortestPathRequest{Source: "a", Target: "b"})
			return err
		},
		"ShortestPath negative delta": func() error {
			_, err := c.dql.ShortestPath(ctx, &pb.ShortestPathRequest{Store: g, Source: "a", Target: "b", Delta: -1})
			return err
		},
		"ShortestPath too many workers": func() error {
			_, err := c.dql.ShortestPath(ctx, &pb.ShortestPathRequest{Store: g, Source: "a", Target: "b", Workers: maxWorkers + 1})
			return err
		},
		"BreadthFirst no source": func() error { _, err := c.dql.BreadthFirst(ctx, &pb.BreadthFirstRequest{Store: g}); return err },
		"BreadthFirst no store": func() error {
			_, err := c.dql.BreadthFirst(ctx, &pb.BreadthFirstRequest{Source: "a"})
			return err
		},
		"PageRank damping 1": func() error { _, err := c.dql.PageRank(ctx, &pb.PageRankRequest{Store: g, Damping: 1}); return err },
		"PageRank too many iterations": func() error {
			_, err := c.dql.PageRank(ctx, &pb.PageRankRequest{Store: g, MaxIterations: maxPageRankIters + 1})
			return err
		},
		"PageRank NaN tolerance": func() error { _, err := c.dql.PageRank(ctx, &pb.PageRankRequest{Store: g, Tolerance: nan}); return err },
		"PageRank no store":      func() error { _, err := c.dql.PageRank(ctx, &pb.PageRankRequest{}); return err },
		"TopByDegree no direction": func() error {
			_, err := c.dql.TopByDegree(ctx, &pb.TopByDegreeRequest{Store: g, K: 1})
			return err
		},
		"TopByDegree k 0": func() error {
			_, err := c.dql.TopByDegree(ctx, &pb.TopByDegreeRequest{Store: g, Direction: pb.Direction_DIRECTION_OUT})
			return err
		},
		"TopByDegree no store": func() error { _, err := c.dql.TopByDegree(ctx, &pb.TopByDegreeRequest{K: 1}); return err },
		"ConnectedComponents no store": func() error {
			_, err := c.dql.ConnectedComponents(ctx, &pb.ConnectedComponentsRequest{})
			return err
		},
		"CountBy no field": func() error { _, err := c.dql.CountBy(ctx, &pb.CountByRequest{Store: g}); return err },
		"CountBy no store": func() error { _, err := c.dql.CountBy(ctx, &pb.CountByRequest{Field: "x"}); return err },
		"CreateUser bad name": func() error {
			_, err := c.dcl.CreateUser(ctx, &pb.CreateUserRequest{Username: "Bad Name", Password: "long-enough"})
			return err
		},
		"DropUser empty": func() error { _, err := c.dcl.DropUser(ctx, &pb.DropUserRequest{}); return err },
		"ChangePassword short": func() error {
			_, err := c.dcl.ChangePassword(ctx, &pb.ChangePasswordRequest{Username: AdminUser, NewPassword: "x"})
			return err
		},
		"ChangePassword no user": func() error {
			_, err := c.dcl.ChangePassword(ctx, &pb.ChangePasswordRequest{NewPassword: "long-enough"})
			return err
		},
		"Grant no grant": func() error { _, err := c.dcl.Grant(ctx, &pb.GrantRequest{Username: "bob"}); return err },
		"Grant no user": func() error {
			_, err := c.dcl.Grant(ctx, &pb.GrantRequest{Grant: &pb.Grant{Database: "default", Privilege: pb.Privilege_PRIVILEGE_READ}})
			return err
		},
		"Grant unspecified privilege": func() error {
			_, err := c.dcl.Grant(ctx, &pb.GrantRequest{Username: "bob", Grant: &pb.Grant{Database: "default"}})
			return err
		},
		"Grant bad database": func() error {
			_, err := c.dcl.Grant(ctx, &pb.GrantRequest{Username: "bob", Grant: &pb.Grant{Database: "Bad", Privilege: pb.Privilege_PRIVILEGE_READ}})
			return err
		},
		"Revoke empty database": func() error { _, err := c.dcl.Revoke(ctx, &pb.RevokeRequest{Username: "bob"}); return err },
		"Revoke no user":        func() error { _, err := c.dcl.Revoke(ctx, &pb.RevokeRequest{Database: "*"}); return err },
	} {
		if code := status.Code(call()); code != codes.InvalidArgument {
			t.Errorf("%s: code %v, want InvalidArgument", name, code)
		}
	}

	// Nothing was created by the rejected requests.
	if stores := must(c.ddl.ListStores(ctx, &pb.ListStoresRequest{Database: "default"})); len(stores.GetStores()) != 1 {
		t.Fatalf("stores after rejected requests = %v", stores.GetStores())
	}
}

func TestServer_failedPreconditions(t *testing.T) {
	c := newTestServer(t)
	ctx := c.session
	_, err := c.ddl.DropDatabase(ctx, &pb.DropDatabaseRequest{Name: "default"})
	wantCode(t, err, codes.FailedPrecondition)
	_, err = c.ddl.DropDatabase(ctx, &pb.DropDatabaseRequest{Name: "missing"})
	wantCode(t, err, codes.NotFound)
	_, err = c.ddl.CreateDatabase(ctx, &pb.CreateDatabaseRequest{Name: "default"})
	wantCode(t, err, codes.AlreadyExists)

	g := ref("default", "g")
	must(c.ddl.CreateStore(ctx, &pb.CreateStoreRequest{Store: g, Engine: pb.Engine_ENGINE_GRAPH_OLAP}))
	must(c.dml.Insert(ctx, &pb.InsertRequest{Store: g, Record: &pb.Record{Id: "b", Directed: true}}))
	must(c.dml.Insert(ctx, &pb.InsertRequest{Store: g, Record: &pb.Record{Id: "a", Directed: true, Edges: []*pb.Edge{{To: "b", Weight: -1}}}}))
	_, err = c.dql.ShortestPath(ctx, &pb.ShortestPathRequest{Store: g, Source: "a", Target: "b"})
	wantCode(t, err, codes.FailedPrecondition)
}

// --- Settings and plumbing ---

func TestServer_maxReceiveMessageLength(t *testing.T) {
	c := newTestServer(t, func(s *config.Settings) { s.MaxReceiveMessageLength = 512 })
	_, err := c.ddl.CreateDatabase(c.session, &pb.CreateDatabaseRequest{Name: strings.Repeat("a", 1024)})
	wantCode(t, err, codes.ResourceExhausted)
}

func TestServer_slowQueryLog(t *testing.T) {
	c := newTestServer(t, func(s *config.Settings) { s.SlowQueryThreshold = time.Nanosecond })
	must(c.ddl.ListDatabases(c.session, &pb.ListDatabasesRequest{}))
	if logs := c.logs.String(); !strings.Contains(logs, "slow query") || !strings.Contains(logs, "ListDatabases") || !strings.Contains(logs, "user=admin") {
		t.Fatalf("logs = %q", logs)
	}
}

func TestServer_recoverPanics(t *testing.T) {
	c := newTestServer(t)
	info := &grpc.UnaryServerInfo{FullMethod: "/test/Panic"}
	_, err := c.server.recoverPanics(t.Context(), nil, info, func(context.Context, any) (any, error) { panic("boom") })
	wantCode(t, err, codes.Internal)
	if !strings.Contains(c.logs.String(), "boom") {
		t.Fatal("panic not logged")
	}
}

func TestServer_statusMapping(t *testing.T) {
	c := newTestServer(t)
	if err := c.server.status(nil); err != nil {
		t.Fatal(err)
	}
	err := c.server.status(errors.New("disk on fire"))
	wantCode(t, err, codes.Internal)
	if strings.Contains(err.Error(), "disk") || !strings.Contains(c.logs.String(), "disk on fire") {
		t.Fatalf("internal error leaked or not logged: %v", err)
	}
	already := status.Error(codes.Aborted, "x")
	if c.server.status(already) != already {
		t.Fatal("status errors must pass through")
	}
	if New(config.Default(), nil, nil, nil).log == nil {
		t.Fatal("nil logger not replaced")
	}
}

func TestLimitListener(t *testing.T) {
	inner, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	l := limitListener(inner, 1)
	defer l.Close()

	dial := func() net.Conn {
		conn, err := net.Dial("tcp", inner.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		return conn
	}
	c1 := dial()
	defer c1.Close()
	first, err := l.Accept()
	if err != nil {
		t.Fatal(err)
	}

	// A second connection waits for the first to close.
	c2 := dial()
	defer c2.Close()
	accepted := make(chan net.Conn, 1)
	go func() {
		conn, err := l.Accept()
		if err == nil {
			accepted <- conn
		}
	}()
	select {
	case <-accepted:
		t.Fatal("accepted beyond the limit")
	case <-time.After(50 * time.Millisecond):
	}
	first.Close()
	first.Close() // releases once
	select {
	case conn := <-accepted:
		conn.Close()
	case <-time.After(2 * time.Second):
		t.Fatal("slot not released")
	}

	// Close unblocks a waiting Accept; a failed Accept releases its slot.
	c3 := dial()
	defer c3.Close()
	hold, err := l.Accept() // takes the only slot
	if err != nil {
		t.Fatal(err)
	}
	defer hold.Close()
	go func() { time.Sleep(20 * time.Millisecond); l.Close() }()
	if _, err := l.Accept(); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("Accept after Close = %v", err)
	}
	l2 := limitListener(inner, 1) // inner is closed: Accept fails
	if _, err := l2.Accept(); err == nil {
		t.Fatal("Accept on a closed listener succeeded")
	}
	if len(l2.(*limitedListener).slots) != 0 {
		t.Fatal("failed Accept kept its slot")
	}
}

func TestServer_gracefulStop(t *testing.T) {
	c := newTestServer(t)
	must(c.ddl.ListDatabases(c.session, &pb.ListDatabasesRequest{}))
	c.server.GracefulStop()
	_, err := c.ddl.ListDatabases(c.session, &pb.ListDatabasesRequest{})
	wantCode(t, err, codes.Unavailable)
}
