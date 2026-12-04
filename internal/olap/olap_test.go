package olap

import (
	"errors"
	"fmt"
	"maps"
	"math"
	"math/rand/v2"
	"slices"
	"sync"
	"testing"

	"github.com/fredcamps/charmego/internal/sssp"
)

// sample is:
//
//	a <-> b (undirected, weight 1)    a -> c (4)    b -> c (1)    c -> d (2)
//	e (isolated)
func sample(t *testing.T) *Snapshot {
	t.Helper()
	s, err := Build([]Node{
		{ID: "a", Metadata: map[string]string{"city": "Lisbon"}, Edges: []Edge{{"b", 1}, {"c", 4}}},
		{ID: "b", Metadata: map[string]string{"city": "Porto"}, Edges: []Edge{{"a", 1}, {"c", 1}}},
		{ID: "c", Metadata: map[string]string{"city": "Lisbon"}, Edges: []Edge{{"d", 2}}},
		{ID: "d"},
		{ID: "e", Metadata: map[string]string{"city": "Faro"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestBuild(t *testing.T) {
	s := sample(t)
	if s.Len() != 5 || s.EdgeCount() != 5 {
		t.Fatalf("Len = %d, EdgeCount = %d", s.Len(), s.EdgeCount())
	}
	// The reverse adjacency holds exactly the forward edges, transposed.
	targets, weights := s.in.span(s.index["c"])
	if !slices.Equal(targets, []int{0, 1}) || !slices.Equal(weights, []float64{4, 1}) {
		t.Fatalf("in-edges of c = %v %v", targets, weights)
	}

	empty, err := Build(nil)
	if err != nil || empty.Len() != 0 || empty.EdgeCount() != 0 {
		t.Fatalf("Build(nil) = (%v, %v)", empty, err)
	}
}

func TestBuild_invalid(t *testing.T) {
	for name, nodes := range map[string][]Node{
		"empty ID":       {{ID: ""}},
		"repeated ID":    {{ID: "a"}, {ID: "a"}},
		"missing target": {{ID: "a", Edges: []Edge{{"zzz", 1}}}},
		"NaN weight":     {{ID: "a", Edges: []Edge{{"a", math.NaN()}}}},
		"infinite":       {{ID: "a", Edges: []Edge{{"a", math.Inf(-1)}}}},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := Build(nodes); !errors.Is(err, ErrInvalid) {
				t.Fatalf("err = %v, want ErrInvalid", err)
			}
		})
	}
}

func TestMetadata_isCopied(t *testing.T) {
	md := map[string]string{"k": "v"}
	s, _ := Build([]Node{{ID: "a", Metadata: md}})
	md["k"] = "changed"
	got, err := s.Metadata("a")
	if err != nil || got["k"] != "v" {
		t.Fatalf("Metadata = (%v, %v): snapshot shares the input map", got, err)
	}
	got["k"] = "changed"
	if again, _ := s.Metadata("a"); again["k"] != "v" {
		t.Fatal("Metadata returned the snapshot's own map")
	}
	if _, err := s.Metadata("zzz"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("unknown node err = %v", err)
	}
}

func TestDegree(t *testing.T) {
	s := sample(t)
	for _, tc := range []struct {
		id      string
		dir     Direction
		want    int
		wantErr error
	}{
		{"a", Out, 2, nil}, {"c", In, 2, nil}, {"d", Out, 0, nil}, {"e", In, 0, nil},
		{"zzz", Out, 0, ErrNotFound}, {"a", Direction(9), 0, ErrInvalid},
	} {
		got, err := s.Degree(tc.id, tc.dir)
		if got != tc.want || !errors.Is(err, tc.wantErr) {
			t.Errorf("Degree(%s, %d) = (%d, %v), want (%d, %v)", tc.id, tc.dir, got, err, tc.want, tc.wantErr)
		}
	}
}

func TestTopByDegree(t *testing.T) {
	s := sample(t)
	top, err := s.TopByDegree(2, In)
	if err != nil {
		t.Fatal(err)
	}
	// c has in-degree 2; a, b and d have 1 (a comes first in node order).
	if want := []Score{{"c", 2}, {"a", 1}}; !slices.Equal(top, want) {
		t.Fatalf("TopByDegree(2, In) = %v, want %v", top, want)
	}
	if all, _ := s.TopByDegree(0, Out); len(all) != 5 || all[4].ID != "e" {
		t.Fatalf("TopByDegree(0) = %v", all)
	}
	if _, err := s.TopByDegree(1, Direction(-1)); !errors.Is(err, ErrInvalid) {
		t.Fatalf("bad direction err = %v", err)
	}
}

func TestBFS(t *testing.T) {
	s := sample(t)
	got, err := s.BFS("a", -1)
	if err != nil {
		t.Fatal(err)
	}
	if want := map[string]int{"a": 0, "b": 1, "c": 1, "d": 2}; !maps.Equal(got, want) {
		t.Fatalf("BFS(a) = %v, want %v", got, want)
	}
	if got, _ := s.BFS("a", 1); !maps.Equal(got, map[string]int{"a": 0, "b": 1, "c": 1}) {
		t.Fatalf("BFS(a, 1) = %v", got)
	}
	if got, _ := s.BFS("e", -1); !maps.Equal(got, map[string]int{"e": 0}) {
		t.Fatalf("BFS(e) = %v", got)
	}
	if _, err := s.BFS("zzz", -1); !errors.Is(err, ErrNotFound) {
		t.Fatalf("unknown source err = %v", err)
	}
}

func TestShortestPath(t *testing.T) {
	s := sample(t)
	// a -> c directly costs 4; a -> b -> c costs 2.
	path, err := s.ShortestPath("a", "d")
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(path.Nodes, []string{"a", "b", "c", "d"}) || path.Cost != 4 {
		t.Fatalf("ShortestPath(a, d) = %+v", path)
	}
	if self, _ := s.ShortestPath("c", "c"); !slices.Equal(self.Nodes, []string{"c"}) || self.Cost != 0 {
		t.Fatalf("ShortestPath(c, c) = %+v", self)
	}

	for _, tc := range []struct {
		from, to string
		want     error
	}{
		{"d", "a", ErrNoPath}, {"a", "e", ErrNoPath}, {"zzz", "a", ErrNotFound}, {"a", "zzz", ErrNotFound},
	} {
		if _, err := s.ShortestPath(tc.from, tc.to); !errors.Is(err, tc.want) {
			t.Errorf("ShortestPath(%s, %s) err = %v, want %v", tc.from, tc.to, err, tc.want)
		}
	}

	negative, _ := Build([]Node{{ID: "x", Edges: []Edge{{"y", -1}}}, {ID: "y"}})
	if _, err := negative.ShortestPath("x", "y"); !errors.Is(err, ErrNegativeWeight) {
		t.Fatalf("negative weight err = %v", err)
	}
}

func TestShortestPath_skipsStaleQueueEntries(t *testing.T) {
	// s reaches t first at cost 10, then at cost 2 through m: the stale
	// cost-10 entry must be skipped.
	s, _ := Build([]Node{
		{ID: "s", Edges: []Edge{{"t", 10}, {"m", 1}}},
		{ID: "m", Edges: []Edge{{"t", 1}}},
		{ID: "t", Edges: []Edge{{"u", 1}}},
		{ID: "u"},
	})
	path, err := s.ShortestPath("s", "u")
	if err != nil || path.Cost != 3 || !slices.Equal(path.Nodes, []string{"s", "m", "t", "u"}) {
		t.Fatalf("ShortestPath = (%+v, %v)", path, err)
	}
}

func TestPageRank(t *testing.T) {
	// A directed cycle ranks every node equally.
	cycle, _ := Build([]Node{
		{ID: "a", Edges: []Edge{{"b", 1}}},
		{ID: "b", Edges: []Edge{{"c", 1}}},
		{ID: "c", Edges: []Edge{{"a", 1}}},
	})
	res, err := cycle.PageRank(PageRankOptions{})
	if err != nil || !res.Converged {
		t.Fatalf("PageRank = (%+v, %v)", res, err)
	}
	for _, sc := range res.Scores {
		if math.Abs(sc.Value-1.0/3) > 1e-9 {
			t.Fatalf("cycle score %v, want 1/3", sc)
		}
	}

	// In a star, the hub outranks every leaf, and ranks sum to 1.
	nodes := []Node{{ID: "hub"}}
	for i := range 5 {
		nodes = append(nodes, Node{ID: fmt.Sprint("leaf", i), Edges: []Edge{{"hub", 1}}})
	}
	star, _ := Build(nodes)
	for _, workers := range []int{1, 3, 64} {
		res, err := star.PageRank(PageRankOptions{Workers: workers, Tolerance: 1e-12})
		if err != nil {
			t.Fatal(err)
		}
		sum := 0.0
		for _, sc := range res.Scores {
			sum += sc.Value
		}
		if res.Scores[0].ID != "hub" || res.Scores[0].Value <= res.Scores[1].Value || math.Abs(sum-1) > 1e-9 {
			t.Fatalf("workers %d: star scores %v (sum %v)", workers, res.Scores, sum)
		}
	}

	if res, _ := star.PageRank(PageRankOptions{MaxIterations: 1}); res.Iterations != 1 || res.Converged {
		t.Fatalf("MaxIterations 1 = %+v", res)
	}
	empty, _ := Build(nil)
	if res, err := empty.PageRank(PageRankOptions{}); err != nil || len(res.Scores) != 0 || !res.Converged {
		t.Fatalf("empty PageRank = (%+v, %v)", res, err)
	}
}

func TestPageRank_invalidOptions(t *testing.T) {
	s := sample(t)
	for _, opts := range []PageRankOptions{
		{Damping: 1}, {Damping: -0.5}, {Damping: math.NaN()},
		{MaxIterations: -1}, {Tolerance: -1}, {Tolerance: math.NaN()}, {Workers: -2},
	} {
		if _, err := s.PageRank(opts); !errors.Is(err, ErrInvalid) {
			t.Errorf("PageRank(%+v) err = %v, want ErrInvalid", opts, err)
		}
	}
}

func TestConnectedComponents(t *testing.T) {
	s, _ := Build([]Node{
		{ID: "x"},
		{ID: "a", Edges: []Edge{{"b", 1}}},
		{ID: "b"},
		{ID: "c", Edges: []Edge{{"b", 1}}}, // joins a's component through b
		{ID: "p", Edges: []Edge{{"q", 1}}},
		{ID: "q"},
	})
	got := s.ConnectedComponents()
	want := [][]string{{"a", "b", "c"}, {"p", "q"}, {"x"}}
	if !slices.EqualFunc(got, want, slices.Equal[[]string]) {
		t.Fatalf("ConnectedComponents = %v, want %v", got, want)
	}
	// A long chain built backwards exercises path halving.
	var chain []Node
	for i := range 50 {
		node := Node{ID: fmt.Sprint(i)}
		if i > 0 {
			node.Edges = []Edge{{fmt.Sprint(i - 1), 1}}
		}
		chain = append(chain, node)
	}
	long, _ := Build(chain)
	if comps := long.ConnectedComponents(); len(comps) != 1 || len(comps[0]) != 50 {
		t.Fatalf("chain components = %d", len(comps))
	}
}

func TestCountBy(t *testing.T) {
	s := sample(t)
	if got := s.CountBy("city"); !maps.Equal(got, map[string]int{"Lisbon": 2, "Porto": 1, "Faro": 1}) {
		t.Fatalf("CountBy(city) = %v", got)
	}
	if got := s.CountBy("missing"); len(got) != 0 {
		t.Fatalf("CountBy(missing) = %v", got)
	}
}

func TestSnapshot_concurrentQueries(t *testing.T) {
	s := sample(t)
	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			if _, err := s.PageRank(PageRankOptions{Workers: 2}); err != nil {
				t.Error(err)
			}
			if _, err := s.ShortestPath("a", "d"); err != nil {
				t.Error(err)
			}
			_ = s.ConnectedComponents()
		})
	}
	wg.Wait()
}

func BenchmarkPageRank(b *testing.B) {
	const n = 100_000
	nodes := make([]Node, n)
	for i := range nodes {
		// Every node also links to node 0, so ranks are skewed and the
		// iteration cannot stop early.
		nodes[i] = Node{ID: fmt.Sprint(i), Edges: []Edge{{fmt.Sprint((i + 1) % n), 1}, {fmt.Sprint((i * 7) % n), 1}, {"0", 1}}}
	}
	s, err := Build(nodes)
	if err != nil {
		b.Fatal(err)
	}
	for b.Loop() {
		// A tiny tolerance forces exactly MaxIterations iterations.
		if _, err := s.PageRank(PageRankOptions{MaxIterations: 20, Tolerance: 1e-300}); err != nil {
			b.Fatal(err)
		}
	}
}

// referenceDistances is a plain O(V^2) Dijkstra used to check Delta-Stepping.
func referenceDistances(s *Snapshot, source int) []float64 {
	dist := make([]float64, s.Len())
	done := make([]bool, s.Len())
	for i := range dist {
		dist[i] = math.Inf(1)
	}
	dist[source] = 0
	for range s.Len() {
		v := -1
		for u := range dist {
			if !done[u] && !math.IsInf(dist[u], 1) && (v == -1 || dist[u] < dist[v]) {
				v = u
			}
		}
		if v == -1 {
			break
		}
		done[v] = true
		targets, weights := s.out.span(v)
		for i, u := range targets {
			dist[u] = min(dist[u], dist[v]+weights[i])
		}
	}
	return dist
}

// randomGraph returns n nodes with up to maxOut random edges each, weights
// in [0, maxWeight), some of them zero.
func randomGraph(rng *rand.Rand, n, maxOut int, maxWeight float64) *Snapshot {
	nodes := make([]Node, n)
	for i := range nodes {
		nodes[i].ID = fmt.Sprint(i)
		for range rng.IntN(maxOut + 1) {
			w := math.Floor(rng.Float64()*maxWeight*4) / 4 // repeated weights create ties
			nodes[i].Edges = append(nodes[i].Edges, Edge{To: fmt.Sprint(rng.IntN(n)), Weight: w})
		}
	}
	s, err := Build(nodes)
	if err != nil {
		panic(err)
	}
	return s
}

// checkPath verifies that path is a real path of s with the given cost.
func checkPath(t *testing.T, s *Snapshot, path Path, from, to string, want float64) {
	t.Helper()
	if math.Abs(path.Cost-want) > 1e-9 || path.Nodes[0] != from || path.Nodes[len(path.Nodes)-1] != to {
		t.Fatalf("path %v cost %v, want %s -> %s cost %v", path.Nodes, path.Cost, from, to, want)
	}
	sum := 0.0
	for i := 1; i < len(path.Nodes); i++ {
		v, u := s.index[path.Nodes[i-1]], s.index[path.Nodes[i]]
		best := math.Inf(1)
		targets, weights := s.out.span(v)
		for j, x := range targets {
			if x == u {
				best = min(best, weights[j])
			}
		}
		if math.IsInf(best, 1) {
			t.Fatalf("path %v uses a missing edge %s -> %s", path.Nodes, path.Nodes[i-1], path.Nodes[i])
		}
		sum += best
	}
	if math.Abs(sum-path.Cost) > 1e-9 {
		t.Fatalf("path %v edges sum to %v, reported cost %v", path.Nodes, sum, path.Cost)
	}
}

func TestShortestPath_matchesDijkstra(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	for trial := range 20 {
		s := randomGraph(rng, 60+trial*20, 6, 10)
		source := rng.IntN(s.Len())
		want := referenceDistances(s, source)
		for _, opts := range []ShortestPathOptions{
			{},                          // default delta: mean weight
			{Delta: 0.1, Workers: 1},    // close to Dijkstra
			{Delta: 1e6, Workers: 4},    // one bucket: Bellman-Ford-like
			{Delta: 1e-300, Workers: 8}, // capped bucket indices
		} {
			for target := range s.Len() {
				path, err := s.ShortestPathWith(s.ids[source], s.ids[target], opts)
				if math.IsInf(want[target], 1) {
					if !errors.Is(err, ErrNoPath) {
						t.Fatalf("trial %d %+v: %d -> %d: err = %v, want ErrNoPath", trial, opts, source, target, err)
					}
					continue
				}
				if err != nil {
					t.Fatalf("trial %d %+v: %d -> %d: %v", trial, opts, source, target, err)
				}
				checkPath(t, s, path, s.ids[source], s.ids[target], want[target])
			}
		}
	}
}

// A hub with thousands of out-edges makes frontiers large enough to generate
// relaxations in parallel.
func TestShortestPath_parallelFrontier(t *testing.T) {
	const leaves = 3 * sssp.ParallelFrontier
	nodes := []Node{{ID: "hub"}}
	for i := range leaves {
		id := fmt.Sprint("leaf", i)
		nodes[0].Edges = append(nodes[0].Edges, Edge{To: id, Weight: 1})
		nodes = append(nodes, Node{ID: id, Edges: []Edge{{To: "sink", Weight: float64(leaves - i)}}})
	}
	nodes = append(nodes, Node{ID: "sink"})
	s, err := Build(nodes)
	if err != nil {
		t.Fatal(err)
	}
	for _, workers := range []int{1, 2, 7} {
		path, err := s.ShortestPathWith("hub", "sink", ShortestPathOptions{Delta: 1000, Workers: workers})
		if err != nil {
			t.Fatal(err)
		}
		want := []string{"hub", fmt.Sprint("leaf", leaves-1), "sink"}
		if !slices.Equal(path.Nodes, want) || path.Cost != 2 {
			t.Fatalf("workers %d: path = %+v, want %v cost 2", workers, path, want)
		}
	}

	// A negative weight found by a parallel worker is reported.
	nodes[len(nodes)-2].Edges[0].Weight = -1
	negative, _ := Build(nodes)
	if _, err := negative.ShortestPathWith("hub", "sink", ShortestPathOptions{Delta: 1000, Workers: 4}); !errors.Is(err, ErrNegativeWeight) {
		t.Fatalf("parallel negative weight err = %v", err)
	}
}

func TestShortestPath_invalidOptions(t *testing.T) {
	s := sample(t)
	for _, opts := range []ShortestPathOptions{
		{Delta: -1}, {Delta: math.NaN()}, {Delta: math.Inf(1)}, {Workers: -1},
	} {
		if _, err := s.ShortestPathWith("a", "d", opts); !errors.Is(err, ErrInvalid) {
			t.Errorf("ShortestPathWith(%+v) err = %v, want ErrInvalid", opts, err)
		}
	}
}

func TestShortestPath_zeroWeights(t *testing.T) {
	s, _ := Build([]Node{
		{ID: "a", Edges: []Edge{{"b", 0}}},
		{ID: "b", Edges: []Edge{{"a", 0}, {"c", 0}}},
		{ID: "c"},
	})
	if s.delta != 1 {
		t.Fatalf("default delta without positive weights = %v, want 1", s.delta)
	}
	path, err := s.ShortestPath("a", "c")
	if err != nil || path.Cost != 0 || !slices.Equal(path.Nodes, []string{"a", "b", "c"}) {
		t.Fatalf("ShortestPath = (%+v, %v)", path, err)
	}
}

func BenchmarkShortestPath(b *testing.B) {
	rng := rand.New(rand.NewPCG(3, 4))
	s := randomGraph(rng, 100_000, 8, 100)
	for b.Loop() {
		if _, err := s.ShortestPath("0", "99999"); err != nil && !errors.Is(err, ErrNoPath) {
			b.Fatal(err)
		}
	}
}
