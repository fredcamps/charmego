// Package diskann implements a DiskANN index: a Vamana proximity graph with
// bounded degree, built in memory and stored in a single file that is searched
// from disk.
//
// Specification:
//   - An index is immutable once built. Updates are made by building a new
//     index (see the vector package's checkpoint), which keeps every file
//     consistent and lets readers search an index while its successor is
//     being built.
//   - Build writes to a temporary file, syncs it and renames it into place,
//     so a crash never leaves a partially written index at path.
//   - A CRC-32C footer covers the whole file and is verified by Open.
//   - Each file records the WAL sequence number (LSN) it contains, so a log
//     replay can skip operations already in the index.
//
// File layout (little endian):
//
//	header  64 bytes  magic, version, metric, dim, R, count, medoid, LSN, extra length
//	records count x (8-byte ID, dim float32 vector, uint32 degree, R uint32 neighbors)
//	extra   caller-defined bytes (the vector package stores metadata here)
//	footer  uint32 CRC-32C of everything before it
//
// Search reads full-precision vectors from disk on demand; there is no
// compressed in-memory copy of the vectors (product quantization) yet.
package diskann

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"sync"

	"github.com/fredcamps/charmego/internal/vector/distance"
)

// Default build parameters, from the DiskANN paper.
const (
	DefaultR     = 64
	DefaultL     = 100
	DefaultAlpha = 1.2
)

const (
	headerSize = 64
	version    = 1
)

var (
	magic    = [8]byte{'C', 'H', 'D', 'A', 'N', 'N', 0, 1}
	crcTable = crc32.MakeTable(crc32.Castagnoli)
)

var (
	// ErrDimension is returned when a vector's length differs from the index
	// dimension.
	ErrDimension = errors.New("diskann: vector dimension mismatch")
	// ErrCorrupt is returned when an index file fails validation.
	ErrCorrupt = errors.New("diskann: corrupt index file")
	// ErrClosed is returned when using a closed index.
	ErrClosed = errors.New("diskann: index is closed")
)

// Config holds the parameters of an index build.
type Config struct {
	// Dim is the vector dimension. Required.
	Dim int
	// Metric is the distance metric. Required.
	Metric distance.Metric
	// R is the maximum out-degree of the graph.
	R int
	// L is the candidate list size used while building.
	L int
	// Alpha (>= 1) trades degree for long-range links in the final pass.
	Alpha float64
	// Seed makes the build deterministic.
	Seed uint64
}

// Item is one vector to index.
type Item struct {
	ID     uint64
	Vector []float32
}

// Result is one search hit.
type Result struct {
	ID       uint64
	Distance float32
}

func (cfg *Config) normalize() error {
	if cfg.Dim <= 0 {
		return fmt.Errorf("diskann: dimension must be positive, got %d", cfg.Dim)
	}
	if !cfg.Metric.Valid() {
		return fmt.Errorf("diskann: invalid metric %d", cfg.Metric)
	}
	if cfg.R <= 0 {
		cfg.R = DefaultR
	}
	if cfg.L <= 0 {
		cfg.L = DefaultL
	}
	cfg.L = max(cfg.L, cfg.R)
	if cfg.Alpha < 1 {
		cfg.Alpha = DefaultAlpha
	}
	return nil
}

// --- Build ---

// Build constructs an index over items and atomically writes it to path.
//
// Preconditions:
//   - Item IDs are unique and every vector has length cfg.Dim.
//
// Postconditions:
//   - On success path holds a complete, synced index recording lsn and extra.
//   - On failure any existing file at path is left untouched.
//
// Errors:
//   - [ErrDimension] for a vector of the wrong length.
//   - A descriptive error for an invalid config, a duplicate ID or an I/O
//     failure.
func Build(path string, cfg Config, items []Item, lsn uint64, extra []byte) error {
	if err := cfg.normalize(); err != nil {
		return err
	}
	seen := make(map[uint64]bool, len(items))
	for _, it := range items {
		if len(it.Vector) != cfg.Dim {
			return fmt.Errorf("%w: id %d has %d, want %d", ErrDimension, it.ID, len(it.Vector), cfg.Dim)
		}
		if seen[it.ID] {
			return fmt.Errorf("diskann: duplicate id %d", it.ID)
		}
		seen[it.ID] = true
	}

	b := &builder{cfg: cfg, items: items, dist: cfg.Metric.Func()}
	medoid := b.build()
	return writeIndex(path, cfg, items, b.graph, medoid, lsn, extra)
}

type builder struct {
	cfg   Config
	items []Item
	dist  distance.Func
	graph [][]uint32
}

// build runs the two Vamana passes (alpha = 1, then cfg.Alpha) and returns
// the medoid used as search entry point.
func (b *builder) build() uint32 {
	n := len(b.items)
	if n == 0 {
		return 0
	}
	rng := rand.New(rand.NewPCG(b.cfg.Seed, b.cfg.Seed^0x9e3779b97f4a7c15))

	b.graph = make([][]uint32, n)
	degree := min(b.cfg.R, n-1)
	for i := range b.graph {
		for _, j := range rng.Perm(n) {
			if len(b.graph[i]) == degree {
				break
			}
			if j != i {
				b.graph[i] = append(b.graph[i], uint32(j))
			}
		}
	}

	medoid := b.medoid()
	for _, alpha := range []float64{1, b.cfg.Alpha} {
		for _, p := range rng.Perm(n) {
			_, visited := beamSearch(b.items[p].Vector, medoid, b.cfg.L, b.fetch, b.dist)
			b.graph[p] = b.robustPrune(uint32(p), append(visited, b.toCandidates(uint32(p), b.graph[p])...), alpha)
			for _, j := range b.graph[p] {
				if slices.Contains(b.graph[j], uint32(p)) {
					continue
				}
				if len(b.graph[j]) < b.cfg.R {
					b.graph[j] = append(b.graph[j], uint32(p))
				} else {
					b.graph[j] = b.robustPrune(j, b.toCandidates(j, append(slices.Clone(b.graph[j]), uint32(p))), alpha)
				}
			}
		}
	}
	return medoid
}

func (b *builder) fetch(i uint32) ([]float32, []uint32, error) {
	return b.items[i].Vector, b.graph[i], nil
}

// medoid returns the item closest to the centroid.
func (b *builder) medoid() uint32 {
	centroid := make([]float32, b.cfg.Dim)
	for _, it := range b.items {
		for d, v := range it.Vector {
			centroid[d] += v / float32(len(b.items))
		}
	}
	best, bestDist := uint32(0), float32(math.Inf(1))
	for i, it := range b.items {
		if d := distance.SquaredL2(centroid, it.Vector); d < bestDist {
			best, bestDist = uint32(i), d
		}
	}
	return best
}

func (b *builder) toCandidates(p uint32, ids []uint32) []candidate {
	out := make([]candidate, len(ids))
	for i, id := range ids {
		out[i] = candidate{idx: id, dist: b.dist(b.items[p].Vector, b.items[id].Vector)}
	}
	return out
}

// robustPrune selects at most R neighbors of p from candidates (Algorithm 2
// of the DiskANN paper): the closest candidate is kept and every candidate
// that it alpha-dominates is dropped, repeatedly.
func (b *builder) robustPrune(p uint32, candidates []candidate, alpha float64) []uint32 {
	sortCandidates(candidates)
	candidates = slices.CompactFunc(candidates, func(a, c candidate) bool { return a.idx == c.idx })

	var out []uint32
	for len(candidates) > 0 && len(out) < b.cfg.R {
		best := candidates[0]
		candidates = candidates[1:]
		if best.idx == p {
			continue
		}
		out = append(out, best.idx)
		kept := candidates[:0]
		for _, c := range candidates {
			if float64(alpha)*float64(b.dist(b.items[best.idx].Vector, b.items[c.idx].Vector)) > float64(c.dist) {
				kept = append(kept, c)
			}
		}
		candidates = kept
	}
	return out
}

// writeIndex writes the index to a temporary file, syncs it, and renames it
// over path.
func writeIndex(path string, cfg Config, items []Item, graph [][]uint32, medoid uint32, lsn uint64, extra []byte) (err error) {
	tmp, err := os.CreateTemp(filepath.Dir(path), filepath.Base(path)+".tmp-*")
	if err != nil {
		return fmt.Errorf("diskann: create index: %w", err)
	}
	defer func() {
		if err != nil {
			_ = tmp.Close()
			_ = os.Remove(tmp.Name())
		}
	}()

	crc := crc32.New(crcTable)
	w := bufio.NewWriter(io.MultiWriter(tmp, crc))

	var header [headerSize]byte
	copy(header[0:8], magic[:])
	binary.LittleEndian.PutUint32(header[8:], version)
	binary.LittleEndian.PutUint32(header[12:], uint32(cfg.Metric))
	binary.LittleEndian.PutUint32(header[16:], uint32(cfg.Dim))
	binary.LittleEndian.PutUint32(header[20:], uint32(cfg.R))
	binary.LittleEndian.PutUint64(header[24:], uint64(len(items)))
	binary.LittleEndian.PutUint32(header[32:], medoid)
	binary.LittleEndian.PutUint64(header[40:], lsn)
	binary.LittleEndian.PutUint64(header[48:], uint64(len(extra)))
	_, _ = w.Write(header[:])

	record := make([]byte, recordSize(cfg.Dim, cfg.R))
	for i, it := range items {
		encodeRecord(record, it.ID, it.Vector, graph[i], cfg.R)
		_, _ = w.Write(record)
	}
	_, _ = w.Write(extra)
	if err = w.Flush(); err != nil {
		return fmt.Errorf("diskann: write index: %w", err)
	}
	if err = binary.Write(tmp, binary.LittleEndian, crc.Sum32()); err != nil {
		return fmt.Errorf("diskann: write index: %w", err)
	}
	if err = tmp.Sync(); err != nil {
		return fmt.Errorf("diskann: sync index: %w", err)
	}
	if err = tmp.Close(); err != nil {
		return fmt.Errorf("diskann: close index: %w", err)
	}
	if err = os.Rename(tmp.Name(), path); err != nil {
		return fmt.Errorf("diskann: install index: %w", err)
	}
	return syncDir(filepath.Dir(path))
}

// syncDir makes a rename in dir durable.
func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return fmt.Errorf("diskann: sync directory: %w", err)
	}
	defer d.Close()
	if err := d.Sync(); err != nil {
		return fmt.Errorf("diskann: sync directory: %w", err)
	}
	return nil
}

func recordSize(dim, r int) int { return 8 + 4*dim + 4 + 4*r }

func encodeRecord(buf []byte, id uint64, vector []float32, neighbors []uint32, r int) {
	clear(buf)
	binary.LittleEndian.PutUint64(buf, id)
	off := 8
	for _, v := range vector {
		binary.LittleEndian.PutUint32(buf[off:], math.Float32bits(v))
		off += 4
	}
	binary.LittleEndian.PutUint32(buf[off:], uint32(len(neighbors)))
	off += 4
	for _, nb := range neighbors[:min(len(neighbors), r)] {
		binary.LittleEndian.PutUint32(buf[off:], nb)
		off += 4
	}
}

// --- Open and read ---

// Index is an open, read-only DiskANN index file.
//
// Concurrency: safe for concurrent use; Close waits for running searches.
type Index struct {
	mu         sync.RWMutex
	file       *os.File
	dim        int
	r          int
	metric     distance.Metric
	dist       distance.Func
	count      uint64
	medoid     uint32
	lsn        uint64
	extra      []byte
	recordSize int
	ids        map[uint64]uint32
}

// Open opens and validates the index file at path.
//
// Postconditions:
//   - The whole file has been checksummed and the ID index loaded in memory.
//
// Errors:
//   - [ErrCorrupt] if the file is truncated, has a bad header or checksum.
//   - Any I/O error.
func Open(path string) (*Index, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("diskann: open index: %w", err)
	}
	x, err := load(file)
	if err != nil {
		_ = file.Close()
		return nil, err
	}
	return x, nil
}

func load(file *os.File) (*Index, error) {
	info, err := file.Stat()
	if err != nil {
		return nil, fmt.Errorf("diskann: open index: %w", err)
	}
	size := info.Size()
	if size < headerSize+4 {
		return nil, fmt.Errorf("%w: file too small", ErrCorrupt)
	}

	crc := crc32.New(crcTable)
	if _, err := io.Copy(crc, io.NewSectionReader(file, 0, size-4)); err != nil {
		return nil, fmt.Errorf("diskann: checksum index: %w", err)
	}
	var footer [4]byte
	if _, err := file.ReadAt(footer[:], size-4); err != nil {
		return nil, fmt.Errorf("diskann: read footer: %w", err)
	}
	if binary.LittleEndian.Uint32(footer[:]) != crc.Sum32() {
		return nil, fmt.Errorf("%w: checksum mismatch", ErrCorrupt)
	}

	var header [headerSize]byte
	if _, err := file.ReadAt(header[:], 0); err != nil {
		return nil, fmt.Errorf("diskann: read header: %w", err)
	}
	if [8]byte(header[0:8]) != magic || binary.LittleEndian.Uint32(header[8:]) != version {
		return nil, fmt.Errorf("%w: unknown format", ErrCorrupt)
	}

	x := &Index{
		file:   file,
		metric: distance.Metric(binary.LittleEndian.Uint32(header[12:])),
		dim:    int(binary.LittleEndian.Uint32(header[16:])),
		r:      int(binary.LittleEndian.Uint32(header[20:])),
		count:  binary.LittleEndian.Uint64(header[24:]),
		medoid: binary.LittleEndian.Uint32(header[32:]),
		lsn:    binary.LittleEndian.Uint64(header[40:]),
	}
	extraLen := binary.LittleEndian.Uint64(header[48:])
	x.recordSize = recordSize(x.dim, x.r)
	x.dist = x.metric.Func()

	recordsEnd := uint64(headerSize) + x.count*uint64(x.recordSize)
	if x.dist == nil || x.dim <= 0 || recordsEnd+extraLen+4 != uint64(size) || (x.count > 0 && uint64(x.medoid) >= x.count) {
		return nil, fmt.Errorf("%w: inconsistent header", ErrCorrupt)
	}

	x.extra = make([]byte, extraLen)
	if _, err := file.ReadAt(x.extra, int64(recordsEnd)); err != nil {
		return nil, fmt.Errorf("diskann: read extra: %w", err)
	}

	x.ids = make(map[uint64]uint32, x.count)
	err = x.scanLocked(func(i uint32, id uint64, _ []float32) error {
		x.ids[id] = i
		return nil
	})
	if err != nil {
		return nil, err
	}
	return x, nil
}

// Close closes the index file. Closing twice is a no-op.
func (x *Index) Close() error {
	x.mu.Lock()
	defer x.mu.Unlock()
	if x.file == nil {
		return nil
	}
	err := x.file.Close()
	x.file = nil
	return err
}

// Len returns the number of indexed vectors.
func (x *Index) Len() int { return int(x.count) }

// Dim returns the vector dimension.
func (x *Index) Dim() int { return x.dim }

// Metric returns the distance metric.
func (x *Index) Metric() distance.Metric { return x.metric }

// LSN returns the log sequence number recorded at build time.
func (x *Index) LSN() uint64 { return x.lsn }

// Extra returns a copy of the caller-defined bytes stored at build time.
func (x *Index) Extra() []byte { return slices.Clone(x.extra) }

// Has reports whether id is indexed.
func (x *Index) Has(id uint64) bool {
	_, ok := x.ids[id]
	return ok
}

// Get returns the vector stored for id.
//
// Errors:
//   - [ErrClosed] if the index is closed; any read error.
func (x *Index) Get(id uint64) ([]float32, bool, error) {
	i, ok := x.ids[id]
	if !ok {
		return nil, false, nil
	}
	x.mu.RLock()
	defer x.mu.RUnlock()
	_, vector, _, err := x.readRecord(i)
	if err != nil {
		return nil, false, err
	}
	return vector, true, nil
}

// Scan calls fn for every indexed vector in file order, stopping at the
// first error.
func (x *Index) Scan(fn func(id uint64, vector []float32) error) error {
	x.mu.RLock()
	defer x.mu.RUnlock()
	if x.file == nil {
		return ErrClosed
	}
	return x.scanLocked(func(_ uint32, id uint64, vector []float32) error { return fn(id, vector) })
}

func (x *Index) scanLocked(fn func(i uint32, id uint64, vector []float32) error) error {
	r := bufio.NewReader(io.NewSectionReader(x.file, headerSize, int64(x.count)*int64(x.recordSize)))
	buf := make([]byte, x.recordSize)
	for i := range uint32(x.count) {
		if _, err := io.ReadFull(r, buf); err != nil {
			return fmt.Errorf("diskann: scan index: %w", err)
		}
		id, vector, _ := x.decodeRecord(buf)
		if err := fn(i, id, vector); err != nil {
			return err
		}
	}
	return nil
}

// Search returns up to k indexed vectors nearest to query, closest first.
//
// Preconditions:
//   - skip, when non-nil, reports IDs to exclude from the results.
//
// Postconditions:
//   - The candidate list starts at max(listSize, k) and doubles until k
//     results survive skip or every vector was considered.
//
// Errors:
//   - [ErrDimension] for a query of the wrong length.
//   - [ErrClosed] if the index is closed; any read error.
func (x *Index) Search(query []float32, k, listSize int, skip func(id uint64) bool) ([]Result, error) {
	if len(query) != x.dim {
		return nil, fmt.Errorf("%w: got %d, want %d", ErrDimension, len(query), x.dim)
	}
	if k <= 0 || x.count == 0 {
		return nil, nil
	}

	x.mu.RLock()
	defer x.mu.RUnlock()
	if x.file == nil {
		return nil, ErrClosed
	}

	cache := make(map[uint32]cachedRecord)
	fetch := func(i uint32) ([]float32, []uint32, error) {
		if rec, ok := cache[i]; ok {
			return rec.vector, rec.neighbors, nil
		}
		id, vector, neighbors, err := x.readRecord(i)
		if err != nil {
			return nil, nil, err
		}
		cache[i] = cachedRecord{id: id, vector: vector, neighbors: neighbors}
		return vector, neighbors, nil
	}

	for size := max(listSize, k); ; size *= 2 {
		list, err := beamSearchErr(query, x.medoid, size, fetch, x.dist)
		if err != nil {
			return nil, err
		}
		var results []Result
		for _, c := range list {
			id := cache[c.idx].id
			if skip != nil && skip(id) {
				continue
			}
			results = append(results, Result{ID: id, Distance: c.dist})
			if len(results) == k {
				break
			}
		}
		if len(results) == k || uint64(size) >= x.count {
			return results, nil
		}
	}
}

type cachedRecord struct {
	id        uint64
	vector    []float32
	neighbors []uint32
}

func (x *Index) readRecord(i uint32) (uint64, []float32, []uint32, error) {
	if x.file == nil {
		return 0, nil, nil, ErrClosed
	}
	buf := make([]byte, x.recordSize)
	if _, err := x.file.ReadAt(buf, headerSize+int64(i)*int64(x.recordSize)); err != nil {
		return 0, nil, nil, fmt.Errorf("diskann: read record %d: %w", i, err)
	}
	id, vector, neighbors := x.decodeRecord(buf)
	return id, vector, neighbors, nil
}

func (x *Index) decodeRecord(buf []byte) (uint64, []float32, []uint32) {
	id := binary.LittleEndian.Uint64(buf)
	off := 8
	vector := make([]float32, x.dim)
	for d := range vector {
		vector[d] = math.Float32frombits(binary.LittleEndian.Uint32(buf[off:]))
		off += 4
	}
	degree := min(int(binary.LittleEndian.Uint32(buf[off:])), x.r)
	off += 4
	neighbors := make([]uint32, 0, degree)
	for range degree {
		if nb := binary.LittleEndian.Uint32(buf[off:]); uint64(nb) < x.count {
			neighbors = append(neighbors, nb)
		}
		off += 4
	}
	return id, vector, neighbors
}

// --- Greedy beam search shared by build and query ---

type candidate struct {
	idx      uint32
	dist     float32
	expanded bool
}

type fetchFunc func(i uint32) (vector []float32, neighbors []uint32, err error)

// beamSearch is beamSearchErr for in-memory fetchers that cannot fail; it
// also returns every expanded node, as Vamana's build needs.
func beamSearch(query []float32, start uint32, size int, fetch fetchFunc, dist distance.Func) ([]candidate, []candidate) {
	var visited []candidate
	list, _ := greedySearch(query, start, size, fetch, dist, func(c candidate) { visited = append(visited, c) })
	return list, visited
}

func beamSearchErr(query []float32, start uint32, size int, fetch fetchFunc, dist distance.Func) ([]candidate, error) {
	return greedySearch(query, start, size, fetch, dist, nil)
}

// greedySearch is GreedySearch of the DiskANN paper (Algorithm 1): it keeps
// the size closest candidates, repeatedly expanding the closest unexpanded
// one, and returns them closest first.
func greedySearch(query []float32, start uint32, size int, fetch fetchFunc, dist distance.Func, onExpand func(candidate)) ([]candidate, error) {
	vector, _, err := fetch(start)
	if err != nil {
		return nil, err
	}
	list := []candidate{{idx: start, dist: dist(query, vector)}}
	seen := map[uint32]bool{start: true}

	for {
		next := slices.IndexFunc(list, func(c candidate) bool { return !c.expanded })
		if next < 0 {
			return list, nil
		}
		list[next].expanded = true
		if onExpand != nil {
			onExpand(list[next])
		}

		_, neighbors, err := fetch(list[next].idx)
		if err != nil {
			return nil, err
		}
		for _, nb := range neighbors {
			if seen[nb] {
				continue
			}
			seen[nb] = true
			vector, _, err := fetch(nb)
			if err != nil {
				return nil, err
			}
			list = append(list, candidate{idx: nb, dist: dist(query, vector)})
		}
		sortCandidates(list)
		if len(list) > size {
			list = list[:size]
		}
	}
}

func sortCandidates(c []candidate) {
	slices.SortStableFunc(c, func(a, b candidate) int {
		switch {
		case a.dist < b.dist:
			return -1
		case a.dist > b.dist:
			return 1
		default:
			return int(a.idx) - int(b.idx)
		}
	})
}
