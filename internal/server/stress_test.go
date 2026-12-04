package server

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/fredcamps/charmego/internal/catalog"
	"github.com/fredcamps/charmego/internal/config"
	pb "github.com/fredcamps/charmego/internal/server/gen/charmego/v1"
	"github.com/fredcamps/charmego/internal/store"
)

// allow fails the test unless err has one of the codes.
func allow(t *testing.T, what string, err error, want ...codes.Code) {
	t.Helper()
	if code := status.Code(err); !slices.Contains(want, code) {
		t.Errorf("%s: code %v (%v), want one of %v", what, code, err, want)
	}
}

// increment adds 1 to the "n" metadata of record id with compare-and-set
// batches, retrying on ABORTED. It returns the number of conflicts.
func increment(t *testing.T, c *client, ctx context.Context, ref *pb.StoreRef, id string, vec []float32) int {
	t.Helper()
	conflicts := 0
	for {
		cur, err := c.dql.Get(ctx, &pb.GetRequest{Store: ref, Id: id})
		if err != nil {
			t.Errorf("Get %s: %v", id, err)
			return conflicts
		}
		n, _ := strconv.Atoi(cur.GetRecord().GetMetadata()["n"])
		next := &pb.Record{Id: id, Vector: vec, Directed: vec == nil, Metadata: map[string]string{"n": strconv.Itoa(n + 1)}}
		_, err = c.dml.Batch(ctx, &pb.BatchRequest{Store: ref, Operations: []*pb.Operation{
			{Op: &pb.Operation_Check{Check: &pb.Check{Id: id, Exists: true, MatchMetadata: true, Metadata: cur.GetRecord().GetMetadata()}}},
			{Op: &pb.Operation_Update{Update: next}},
		}})
		switch status.Code(err) {
		case codes.OK:
			return conflicts
		case codes.Aborted:
			conflicts++
		default:
			t.Errorf("Batch increment %s: %v", id, err)
			return conflicts
		}
	}
}

// TestServer_stress runs many clients at once against one server: writers,
// compare-and-set counters, readers and analytics, store and database churn,
// grant churn and logins. Run it with -race. It checks that no update is
// lost, that reads never fail, that a store dropped under a writer reports
// NOT_FOUND (never UNAVAILABLE), and that no grant outlives its database.
func TestServer_stress(t *testing.T) {
	const (
		workers   = 8
		perWorker = 40
	)
	c := newTestServer(t)
	admin := c.session
	g, v := ref("load", "g"), ref("load", "v")
	must(c.ddl.CreateDatabase(admin, &pb.CreateDatabaseRequest{Name: "load"}))
	must(c.ddl.CreateStore(admin, &pb.CreateStoreRequest{Store: g, Engine: pb.Engine_ENGINE_GRAPH_OLAP}))
	must(c.ddl.CreateStore(admin, &pb.CreateStoreRequest{Store: v, Engine: pb.Engine_ENGINE_DISKANN, VectorMetric: pb.Metric_METRIC_L2}))
	must(c.dml.Insert(admin, &pb.InsertRequest{Store: g, Record: &pb.Record{Id: "counter", Directed: true, Metadata: map[string]string{"n": "0"}}}))
	must(c.dml.Insert(admin, &pb.InsertRequest{Store: v, Record: &pb.Record{Id: "0", Vector: []float32{0, 0, 1}, Metadata: map[string]string{"n": "0"}}}))
	must(c.dcl.CreateUser(admin, &pb.CreateUserRequest{Username: "bob", Password: "bob-password"}))
	must(c.dcl.Grant(admin, &pb.GrantRequest{Username: "bob", Grant: &pb.Grant{Database: "load", Privilege: pb.Privilege_PRIVILEGE_WRITE}}))
	bob := c.login(t, "bob", "bob-password")

	var wg sync.WaitGroup
	var mu sync.Mutex
	conflicts := 0
	stop := make(chan struct{})

	// Writers and counters: each worker inserts its own chain of graph
	// records and vectors, and increments both counters.
	for w := range workers {
		wg.Go(func() {
			ctx := admin
			if w%2 == 1 {
				ctx = bob
			}
			for i := range perWorker {
				id := fmt.Sprintf("w%d-%d", w, i)
				rec := &pb.Record{Id: id, Directed: true, Metadata: map[string]string{"worker": strconv.Itoa(w)}}
				if i > 0 {
					rec.Edges = []*pb.Edge{{To: fmt.Sprintf("w%d-%d", w, i-1), Weight: 1}}
				}
				_, err := c.dml.Insert(ctx, &pb.InsertRequest{Store: g, Record: rec})
				allow(t, "graph insert", err, codes.OK)
				vid := strconv.Itoa(1 + w*perWorker + i)
				_, err = c.dml.Insert(ctx, &pb.InsertRequest{Store: v, Record: &pb.Record{Id: vid, Vector: []float32{float32(w), float32(i), 1}}})
				allow(t, "vector insert", err, codes.OK)

				n := increment(t, c, ctx, g, "counter", nil) + increment(t, c, ctx, v, "0", []float32{0, 0, 1})
				mu.Lock()
				conflicts += n
				mu.Unlock()
			}
		})
	}

	// Readers and analytics run until the writers finish.
	var readers sync.WaitGroup
	for r := range 4 {
		readers.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
				}
				_, err := c.dql.Get(admin, &pb.GetRequest{Store: g, Id: "counter"})
				allow(t, "Get", err, codes.OK)
				_, err = c.dql.Count(bob, &pb.CountRequest{Store: v})
				allow(t, "Count", err, codes.OK)
				_, err = c.dql.Search(admin, &pb.SearchRequest{Store: v, Vector: []float32{1, 1, 1}, K: 5})
				allow(t, "vector Search", err, codes.OK)
				_, err = c.dql.Search(bob, &pb.SearchRequest{Store: g, Text: "worker", K: 10})
				allow(t, "text Search", err, codes.OK)
				switch r % 2 {
				case 0:
					_, err = c.dql.PageRank(admin, &pb.PageRankRequest{Store: g, Top: 3})
					allow(t, "PageRank", err, codes.OK)
				case 1:
					_, err = c.dql.ShortestPath(bob, &pb.ShortestPathRequest{Store: g, Source: "w0-3", Target: "w0-0"})
					allow(t, "ShortestPath", err, codes.OK, codes.NotFound) // the chain may not exist yet
				}
			}
		})
	}

	// Store churn: a store is created and dropped while another client
	// writes to it. Writes see OK or NOT_FOUND, never UNAVAILABLE.
	tmp := ref("load", "tmp")
	readers.Go(func() {
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			_, err := c.ddl.CreateStore(admin, &pb.CreateStoreRequest{Store: tmp, Engine: pb.Engine_ENGINE_GRAPH})
			allow(t, "CreateStore tmp", err, codes.OK)
			_, err = c.ddl.DropStore(admin, &pb.DropStoreRequest{Store: tmp})
			allow(t, "DropStore tmp", err, codes.OK)
		}
	})
	readers.Go(func() {
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			_, err := c.dml.Upsert(admin, &pb.UpsertRequest{Store: tmp, Record: &pb.Record{Id: strconv.Itoa(i)}})
			allow(t, "Upsert tmp", err, codes.OK, codes.NotFound)
			_, err = c.dql.Count(admin, &pb.CountRequest{Store: tmp})
			allow(t, "Count tmp", err, codes.OK, codes.NotFound)
		}
	})

	// Database and grant churn, plus logins.
	var churn sync.WaitGroup
	churn.Go(func() {
		for range 15 {
			_, err := c.ddl.CreateDatabase(admin, &pb.CreateDatabaseRequest{Name: "churn"})
			allow(t, "CreateDatabase churn", err, codes.OK)
			_, err = c.dcl.Grant(admin, &pb.GrantRequest{Username: "bob", Grant: &pb.Grant{Database: "churn", Privilege: pb.Privilege_PRIVILEGE_READ}})
			allow(t, "Grant churn", err, codes.OK)
			_, err = c.ddl.ListStores(bob, &pb.ListStoresRequest{Database: "churn"})
			allow(t, "ListStores churn", err, codes.OK, codes.PermissionDenied)
			_, err = c.ddl.DropDatabase(admin, &pb.DropDatabaseRequest{Name: "churn"})
			allow(t, "DropDatabase churn", err, codes.OK)
		}
	})
	churn.Go(func() {
		for range 30 {
			_, err := c.dcl.Revoke(admin, &pb.RevokeRequest{Username: "bob", Database: "churn"})
			allow(t, "Revoke churn", err, codes.OK, codes.NotFound)
		}
	})
	churn.Go(func() {
		for range 10 {
			ctx := c.login(t, "bob", "bob-password")
			_, err := c.ddl.ListDatabases(ctx, &pb.ListDatabasesRequest{})
			allow(t, "ListDatabases", err, codes.OK)
			_, err = c.auth.Logout(ctx, &pb.LogoutRequest{})
			allow(t, "Logout", err, codes.OK)
		}
	})

	wg.Wait()
	churn.Wait()
	close(stop)
	readers.Wait()

	// No update was lost.
	want := strconv.Itoa(workers * perWorker)
	for _, r := range []struct {
		store *pb.StoreRef
		id    string
	}{{g, "counter"}, {v, "0"}} {
		got := must(c.dql.Get(admin, &pb.GetRequest{Store: r.store, Id: r.id}))
		if n := got.GetRecord().GetMetadata()["n"]; n != want {
			t.Errorf("counter %s/%s = %s, want %s", r.store.GetStore(), r.id, n, want)
		}
	}
	t.Logf("compare-and-set conflicts retried: %d", conflicts)

	// Every write landed, and every chain is intact.
	for _, s := range []*pb.StoreRef{g, v} {
		if n := must(c.dql.Count(admin, &pb.CountRequest{Store: s})).GetCount(); n != workers*perWorker+1 {
			t.Errorf("Count %s = %d, want %d", s.GetStore(), n, workers*perWorker+1)
		}
	}
	for w := range workers {
		path := must(c.dql.ShortestPath(admin, &pb.ShortestPathRequest{Store: g, Source: fmt.Sprintf("w%d-%d", w, perWorker-1), Target: fmt.Sprintf("w%d-0", w)}))
		if path.GetCost() != perWorker-1 {
			t.Errorf("chain %d cost = %v", w, path.GetCost())
		}
	}

	// The database was dropped last; no grant on it survived.
	for _, u := range c.authDB.Users() {
		if _, ok := u.Grants["churn"]; ok {
			t.Errorf("grant of %s on dropped database churn survived", u.Name)
		}
	}
}

// --- Batch ---

func TestServer_batch(t *testing.T) {
	c := newTestServer(t)
	ctx := c.session
	g := ref("default", "g")
	must(c.ddl.CreateStore(ctx, &pb.CreateStoreRequest{Store: g, Engine: pb.Engine_ENGINE_GRAPH}))

	must(c.dml.Batch(ctx, &pb.BatchRequest{Store: g, Operations: []*pb.Operation{
		{Op: &pb.Operation_Check{Check: &pb.Check{Id: "a", Exists: false}}},
		{Op: &pb.Operation_Insert{Insert: &pb.Record{Id: "a", Metadata: map[string]string{"v": "1"}}}},
		{Op: &pb.Operation_Insert{Insert: &pb.Record{Id: "b", Edges: []*pb.Edge{{To: "a", Weight: 1}}}}},
		{Op: &pb.Operation_Upsert{Upsert: &pb.Record{Id: "c"}}},
		{Op: &pb.Operation_Update{Update: &pb.Record{Id: "c", Metadata: map[string]string{"v": "2"}}}},
		{Op: &pb.Operation_Delete{Delete: "c"}},
	}}))
	if n := must(c.dql.Count(ctx, &pb.CountRequest{Store: g})).GetCount(); n != 2 {
		t.Fatalf("Count = %d, want 2", n)
	}

	// A failed check aborts the whole batch.
	_, err := c.dml.Batch(ctx, &pb.BatchRequest{Store: g, Operations: []*pb.Operation{
		{Op: &pb.Operation_Delete{Delete: "b"}},
		{Op: &pb.Operation_Check{Check: &pb.Check{Id: "a", Exists: true, MatchMetadata: true, Metadata: map[string]string{"v": "old"}}}},
	}})
	wantCode(t, err, codes.Aborted)
	must(c.dql.Get(ctx, &pb.GetRequest{Store: g, Id: "b"}))

	// Other failures keep their code and name the operation.
	_, err = c.dml.Batch(ctx, &pb.BatchRequest{Store: g, Operations: []*pb.Operation{
		{Op: &pb.Operation_Delete{Delete: "b"}},
		{Op: &pb.Operation_Insert{Insert: &pb.Record{Id: "a"}}},
	}})
	wantCode(t, err, codes.AlreadyExists)
	if !strings.Contains(status.Convert(err).Message(), "operation 1") {
		t.Fatalf("message = %q", status.Convert(err).Message())
	}

	big := make([]*pb.Operation, maxBatch+1)
	for i := range big {
		big[i] = &pb.Operation{Op: &pb.Operation_Delete{Delete: "x"}}
	}
	for name, ops := range map[string][]*pb.Operation{
		"empty":            nil,
		"too many":         big,
		"no op":            {{}},
		"nil record":       {{Op: &pb.Operation_Insert{}}},
		"upsert no id":     {{Op: &pb.Operation_Upsert{Upsert: &pb.Record{}}}},
		"update bad edge":  {{Op: &pb.Operation_Update{Update: &pb.Record{Id: "a", Edges: []*pb.Edge{{}}}}}},
		"delete empty":     {{Op: &pb.Operation_Delete{}}},
		"check no id":      {{Op: &pb.Operation_Check{Check: &pb.Check{Exists: true}}}},
		"second op broken": {{Op: &pb.Operation_Delete{Delete: "a"}}, {Op: &pb.Operation_Delete{}}},
	} {
		_, err := c.dml.Batch(ctx, &pb.BatchRequest{Store: g, Operations: ops})
		if code := status.Code(err); code != codes.InvalidArgument {
			t.Errorf("%s: code %v, want InvalidArgument", name, code)
		}
	}
	_, err = c.dml.Batch(ctx, &pb.BatchRequest{Operations: []*pb.Operation{{Op: &pb.Operation_Delete{Delete: "a"}}}})
	wantCode(t, err, codes.InvalidArgument)

	// Batches need WRITE.
	must(c.dcl.CreateUser(ctx, &pb.CreateUserRequest{Username: "bob", Password: "bob-password"}))
	must(c.dcl.Grant(ctx, &pb.GrantRequest{Username: "bob", Grant: &pb.Grant{Database: "default", Privilege: pb.Privilege_PRIVILEGE_READ}}))
	_, err = c.dml.Batch(c.login(t, "bob", "bob-password"), &pb.BatchRequest{Store: g, Operations: []*pb.Operation{{Op: &pb.Operation_Delete{Delete: "a"}}}})
	wantCode(t, err, codes.PermissionDenied)
}

// --- Dropped stores ---

func TestServer_opStatus(t *testing.T) {
	c := newTestServer(t)
	g := ref("default", "g")
	must(c.ddl.CreateStore(c.session, &pb.CreateStoreRequest{Store: g}))

	// The store exists: a closed store means shutdown.
	wantCode(t, c.server.opStatus(g, store.ErrClosed), codes.Unavailable)
	// The store or its database is gone: it was dropped.
	wantCode(t, c.server.opStatus(ref("default", "gone"), store.ErrClosed), codes.NotFound)
	wantCode(t, c.server.opStatus(ref("gone", "g"), store.ErrClosed), codes.NotFound)
	// Other errors map as usual.
	wantCode(t, c.server.opStatus(g, store.ErrExists), codes.AlreadyExists)
}

// --- Dropping databases ---

// dropFixture is a server whose catalog and users file live in separate
// directories, so either can be made read-only.
func dropFixture(t *testing.T) (*Server, string, string) {
	t.Helper()
	if os.Geteuid() == 0 {
		t.Skip("root ignores directory permissions")
	}
	settings := config.Default()
	settings.DataDirectory = t.TempDir()
	usersDir := t.TempDir()
	cat, err := catalog.Open(settings)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cat.Close() })
	auth, err := OpenAuth(filepath.Join(usersDir, "users.json"), adminPassword)
	if err != nil {
		t.Fatal(err)
	}
	if err := cat.CreateDatabase("shop"); err != nil {
		t.Fatal(err)
	}
	auth.CreateUser("bob", "bob-password", false)
	auth.Grant("bob", "shop", PrivilegeWrite)
	return New(settings, cat, auth, slog.New(slog.DiscardHandler)), settings.DataDirectory, usersDir
}

func readOnly(t *testing.T, dir string) {
	t.Helper()
	os.Chmod(dir, 0o500)
	t.Cleanup(func() { os.Chmod(dir, 0o700) })
}

func TestServer_dropDatabase_restoresGrantsWhenDropFails(t *testing.T) {
	srv, dataDir, _ := dropFixture(t)
	readOnly(t, dataDir) // catalog.json cannot be replaced
	if err := srv.dropDatabase("shop"); err == nil {
		t.Fatal("drop succeeded on a read-only catalog")
	}
	if _, err := srv.catalog.Database("shop"); err != nil {
		t.Fatalf("database gone after a failed drop: %v", err)
	}
	if !srv.auth.Allowed(Principal{Name: "bob"}, "shop", PrivilegeWrite) {
		t.Fatal("grant not restored after a failed drop")
	}
}

func TestServer_dropDatabase_keepsDatabaseWhenRevokeFails(t *testing.T) {
	srv, _, usersDir := dropFixture(t)
	readOnly(t, usersDir) // users.json cannot be replaced
	if err := srv.dropDatabase("shop"); err == nil {
		t.Fatal("drop succeeded although grants could not be removed")
	}
	if _, err := srv.catalog.Database("shop"); err != nil {
		t.Fatalf("database dropped although its grants remain: %v", err)
	}
}

// If restoring grants fails after a failed drop, access is lost, never
// gained.
func TestServer_dropDatabase_failedRestoreLosesAccess(t *testing.T) {
	srv, _, usersDir := dropFixture(t)
	removed, err := srv.auth.RevokeDatabase("shop")
	if err != nil {
		t.Fatal(err)
	}
	readOnly(t, usersDir)
	if err := srv.auth.RestoreGrants("shop", removed); err == nil {
		t.Fatal("restore succeeded on a read-only users directory")
	}
	if srv.auth.Allowed(Principal{Name: "bob"}, "shop", PrivilegeRead) {
		t.Fatal("a failed restore granted access")
	}
	if err := srv.dropDatabase("missing"); status.Code(err) != codes.NotFound {
		t.Fatalf("drop missing = %v", err)
	}
}
