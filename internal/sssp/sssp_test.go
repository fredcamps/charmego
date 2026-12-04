package sssp

import (
	"errors"
	"math"
	"slices"
	"testing"
)

// adjacency builds an Adjacency from per-node edge lists {target, weight}.
func adjacency(edges [][][2]float64) Adjacency {
	targets := make([][]int, len(edges))
	weights := make([][]float64, len(edges))
	for v, list := range edges {
		for _, e := range list {
			targets[v] = append(targets[v], int(e[0]))
			weights[v] = append(weights[v], e[1])
		}
	}
	return func(v int) ([]int, []float64) { return targets[v], weights[v] }
}

func mustNormalize(t *testing.T, o Options) Options {
	t.Helper()
	o, err := o.Normalize(1)
	if err != nil {
		t.Fatal(err)
	}
	return o
}

func TestSearch(t *testing.T) {
	// 0 -1-> 1 -1-> 3, 0 -5-> 3, 2 unreachable.
	edges := adjacency([][][2]float64{{{1, 1}, {3, 5}}, {{3, 1}}, {}, {}})
	for _, delta := range []float64{0.5, 1, 10} {
		r, err := Search(4, edges, 0, 3, mustNormalize(t, Options{Delta: delta}))
		if err != nil {
			t.Fatal(err)
		}
		if got := r.Path(3); !slices.Equal(got, []int{0, 1, 3}) || r.Dist[3] != 2 {
			t.Errorf("delta %v: path %v cost %v, want [0 1 3] cost 2", delta, got, r.Dist[3])
		}
	}
	r, err := Search(4, edges, 0, 2, mustNormalize(t, Options{}))
	if err != nil || r.Path(2) != nil {
		t.Fatalf("unreachable: path %v, err %v", r.Path(2), err)
	}
	if r, _ := Search(4, edges, 2, 2, mustNormalize(t, Options{})); !slices.Equal(r.Path(2), []int{2}) || r.Dist[2] != 0 {
		t.Fatalf("self path = %v cost %v", r.Path(2), r.Dist[2])
	}
}

func TestSearch_negativeWeight(t *testing.T) {
	edges := adjacency([][][2]float64{{{1, -1}}, {}})
	_, err := Search(2, edges, 0, 1, mustNormalize(t, Options{}))
	var negative *NegativeWeightError
	if !errors.Is(err, ErrNegativeWeight) || !errors.As(err, &negative) || negative.From != 0 || negative.To != 1 {
		t.Fatalf("err = %v", err)
	}
	if err.Error() != "sssp: negative edge weight 0 -> 1" {
		t.Fatalf("message = %q", err)
	}
}

func TestNormalize(t *testing.T) {
	o, err := Options{}.Normalize(2.5)
	if err != nil || o.Delta != 2.5 || o.Workers < 1 {
		t.Fatalf("defaults = (%+v, %v)", o, err)
	}
	for _, bad := range []Options{{Delta: -1}, {Delta: math.NaN()}, {Delta: math.Inf(1)}, {Workers: -1}} {
		if _, err := bad.Normalize(1); !errors.Is(err, ErrInvalidOptions) {
			t.Errorf("Normalize(%+v) err = %v, want ErrInvalidOptions", bad, err)
		}
	}
}

func TestMeanPositive(t *testing.T) {
	for _, tc := range []struct {
		weights []float64
		want    float64
	}{
		{nil, 1},
		{[]float64{0, -3}, 1},
		{[]float64{2, 4, 0, -1}, 3},
		{[]float64{math.MaxFloat64, math.MaxFloat64}, 1}, // sum overflows
	} {
		if got := MeanPositive(tc.weights); got != tc.want {
			t.Errorf("MeanPositive(%v) = %v, want %v", tc.weights, got, tc.want)
		}
	}
}
