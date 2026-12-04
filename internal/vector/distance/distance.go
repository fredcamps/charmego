// Package distance defines the similarity metrics shared by the vector
// indexes.
//
// Specification:
//   - Every metric is expressed as a distance: smaller means more similar.
//   - Distance functions require vectors of equal length; callers validate
//     dimensions before calling them.
package distance

import "math"

// Metric identifies a distance function.
type Metric uint8

// Supported metrics.
const (
	// L2 is the squared Euclidean distance.
	L2 Metric = iota + 1
	// Cosine is 1 - cosine similarity, in [0, 2].
	Cosine
	// InnerProduct is the negated dot product, for maximum inner product search.
	InnerProduct
)

// Func computes the distance between two vectors of equal length.
type Func func(a, b []float32) float32

// Valid reports whether m is a supported metric.
func (m Metric) Valid() bool { return m >= L2 && m <= InnerProduct }

// String returns the metric name.
func (m Metric) String() string {
	switch m {
	case L2:
		return "l2"
	case Cosine:
		return "cosine"
	case InnerProduct:
		return "inner_product"
	default:
		return "unknown"
	}
}

// Func returns the distance function of m.
//
// Postconditions:
//   - An invalid metric yields nil.
func (m Metric) Func() Func {
	switch m {
	case L2:
		return SquaredL2
	case Cosine:
		return CosineDistance
	case InnerProduct:
		return NegativeDot
	default:
		return nil
	}
}

// SquaredL2 returns the squared Euclidean distance between a and b.
func SquaredL2(a, b []float32) float32 {
	var sum float32
	for i := range a {
		d := a[i] - b[i]
		sum += d * d
	}
	return sum
}

// Dot returns the dot product of a and b.
func Dot(a, b []float32) float32 {
	var sum float32
	for i := range a {
		sum += a[i] * b[i]
	}
	return sum
}

// NegativeDot returns -Dot(a, b).
func NegativeDot(a, b []float32) float32 { return -Dot(a, b) }

// CosineDistance returns 1 - cos(a, b).
//
// Postconditions:
//   - If either vector has zero norm the result is 1 (no similarity).
func CosineDistance(a, b []float32) float32 {
	var dot, normA, normB float64
	for i := range a {
		dot += float64(a[i]) * float64(b[i])
		normA += float64(a[i]) * float64(a[i])
		normB += float64(b[i]) * float64(b[i])
	}
	if normA == 0 || normB == 0 {
		return 1
	}
	return float32(1 - dot/math.Sqrt(normA*normB))
}
