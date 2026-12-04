# TODO list

Work that is known to be missing or unfinished. Items are grouped by area and
ordered by priority within each group: **P1** blocks real use, **P2** is
needed before production, **P3** is an improvement.

## Server (internal/server)

- [ ] **P2** TLS for client connections (credentials and tokens travel in
      clear today).
- [ ] **P2** Streaming RPCs for bulk insert and large search results.
- [ ] **P3** Rate-limit `Login` to slow down password guessing.
- [ ] **P3** A Go client package (the generated code is under `internal/`,
      so other modules cannot import it).
- [ ] **P3** Keep sessions across restarts (signed or persisted tokens);
      today a restart logs every client out.
- [ ] **P3** gRPC reflection behind a setting, so tools like grpcurl and
      Postman can discover the API without the proto file.

## Settings that are parsed but not enforced

`internal/config` validates these, but nothing uses them yet:

- [ ] **P2** `transaction_timeout`: roll back transactions running longer
      (store operations take no context, so the server cannot cancel them).
- [ ] **P2** `memory_transaction_max_limit`: cap per-transaction memory.
- [ ] **P3** `initial_size_ram`, `max_size`: reserve and cap server memory.
- [ ] **P3** `server_memory_pagecache_size`: no page cache exists yet;
      DiskANN reads go straight to the file.
- [ ] **P3** `cap_log_retention`: the server logs to stderr; nothing rotates
      or caps the log. (`slow_query_logging` is enforced by the server.)

## Transactions across the store layer

- [x] Atomic batches through `store.Store.Apply`, `store.Router.Apply` and
      `DataService/Batch`, with compare-and-set checks.
- [ ] **P3** Interactive transactions (begin, read, write, commit across
      several calls). Batches cover most uses; interactive transactions need
      server-side transaction state and timeouts (`transaction_timeout`).
- [ ] **P3** Decide whether transactions may span several stores of one
      database (needs a cross-store commit protocol).

## Catalog and multi-database

- [ ] **P1** Lock the data directory with an OS file lock, so two processes
      cannot open it at once and corrupt it.
- [ ] **P2** Change the schema of an existing store through the catalog
      (`Database.AlterSchema`). In-memory stores cannot be closed and
      reopened without losing data, so this needs an in-place path.
- [ ] **P3** Rename databases and stores.
- [ ] **P3** Remove `config.Settings.StoreConfig`, or align its layout
      (`data/<engine>/<name>`) with the catalog layout
      (`data/databases/<db>/<store>/`), so there is one way to place store
      files.

## Graph engine (internal/graph)

- [ ] **P2** Journal compaction: the journal grows forever and is replayed in
      full on every open. Write periodic snapshots and truncate the journal.
- [ ] **P2** Sync the parent directory when the journal file is created, so
      the file itself survives a crash right after creation.
- [ ] **P3** Index metadata: `FindByMetaData` and text search scan every node.
- [ ] **P3** More traversal APIs on the transactional graph (neighbors, BFS)
      without building an analytic snapshot. Shortest paths are done
      (`Graph.ShortestPath`).
- [ ] **P3** Expose shortest paths through `store.Store` / `Router` for the
      `graph` engine (today only `graph-olap` offers them, via `Snapshot()`).

## Vector engines (internal/vector)

- [ ] **P2** Automatic checkpoints: `DB.Checkpoint` only runs when called, so
      the write-ahead log and the in-memory HNSW memtable grow until then.
      Trigger it by log size or record count.
- [ ] **P3** Product quantization: DiskANN search reads full-precision
      vectors from disk; there is no compressed in-memory copy.
- [ ] **P3** Reclaim space from HNSW soft deletes in the in-memory engine
      (deleted nodes stay in the graph until it is rebuilt).
- [ ] **P3** Return vectors in search hits (hits carry ID and metadata only;
      callers use `Get` for the vector).

## Analytics (internal/olap, graph-olap engine)

- [ ] **P2** Incremental snapshots: every rebuild copies the whole graph,
      which suits read-heavy workloads only.
- [ ] **P3** Balance PageRank work by edges, not by node count: one
      high-degree node makes its worker the bottleneck.
- [ ] **P3** More algorithms as needed (triangle count, community detection,
      betweenness centrality).

## Schemas (internal/store)

- [ ] **P3** Typed metadata values (store `int64`, `float64`, `bool`, time
      instead of text). Today values are checked and normalized but stored
      as text.
- [ ] **P3** Range filters and sorting on metadata fields (needs typed
      values or parsing at query time).
- [ ] **P3** Field extras: numeric min/max, string length and pattern,
      default values.
- [ ] **P3** Edge target-kind rules (which node kinds may link), i.e. typed
      node labels.
- [ ] **P3** A `schema_directory` setting to load per-store schema files at
      startup.

## Not started

- [ ] **P2** Backup and restore of a data directory or a single database.
- [ ] **P3** Metrics and health checks.

## Repository and docs

- [ ] **P2** Commit `data/.gitignore` (it ignores `databases/` and `*.json`,
      so database files and password hashes stay out of git, but it is
      untracked itself).
- [ ] **P2** Rewrite `docs/README.md`: it documents a `core` package and
      `utils` functions that do not exist. Make it an index pointing to
      `docs/API.md` and `INTERNAL_PACKAGES.md`.
- [ ] **P3** Raise test coverage of error paths: `internal/vector/diskann`
      (92.8%) and `internal/fsutil` (79.2%), mostly I/O failures.
