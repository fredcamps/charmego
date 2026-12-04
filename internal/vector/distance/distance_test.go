package distance

import (
	"math"
	"testing"
)

func TestMetric(t *testing.T) {
	a, b := []float32{1, 2, 3}, []float32{4, 5, 6}
	tests := []struct {
		metric Metric
		name   string
		want   float32
	}{
		{L2, "l2", 27},
		{Cosine, "cosine", float32(1 - 32/math.Sqrt(14*77))},
		{InnerProduct, "inner_product", -32},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if !tt.metric.Valid() || tt.metric.String() != tt.name {
				t.Fatalf("metric %d: valid=%v name=%q", tt.metric, tt.metric.Valid(), tt.metric.String())
			}
			if got := tt.metric.Func()(a, b); math.Abs(float64(got-tt.want)) > 1e-6 {
				t.Fatalf("distance = %v, want %v", got, tt.want)
			}
		})
	}

	for _, invalid := range []Metric{0, 4} {
		if invalid.Valid() || invalid.Func() != nil || invalid.String() != "unknown" {
			t.Fatalf("metric %d should be invalid", invalid)
		}
	}
}

func TestCosineDistance(t *testing.T) {
	if got := CosineDistance([]float32{0, 0}, []float32{1, 0}); got != 1 {
		t.Fatalf("zero vector distance = %v, want 1", got)
	}
	if got := CosineDistance([]float32{1, 0}, []float32{2, 0}); got > 1e-6 {
		t.Fatalf("parallel distance = %v, want 0", got)
	}
	if got := CosineDistance([]float32{1, 0}, []float32{-1, 0}); math.Abs(float64(got-2)) > 1e-6 {
		t.Fatalf("opposite distance = %v, want 2", got)
	}
}

func TestDot(t *testing.T) {
	if got := Dot([]float32{1, -2}, []float32{3, 4}); got != -5 {
		t.Fatalf("Dot = %v, want -5", got)
	}
}
