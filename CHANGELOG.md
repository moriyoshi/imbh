# Changelog

All notable changes to IMBH are recorded here. The format is based on
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the project adheres to
[Semantic Versioning](https://semver.org/spec/v2.0.0/).

Every crate in the workspace shares one version and is released together under a single `vX.Y.Z`
tag (see `[workspace.metadata.release]` in the root `Cargo.toml`). On release, cargo-release closes
the `## [Unreleased]` section below into a dated version heading and opens a fresh one; write new
entries under `## [Unreleased]` as you go. The heading must stay present and multiline-anchorable —
the `pre-release-replacements` in `crates/imbh/Cargo.toml` match it with `exactly = 1`, so a
release aborts if it is missing or duplicated.

## [Unreleased]

## [0.10.0] - 2026-12-18

### Added

- **`Db::compression()` and `imbh::read_compression` / `imbh_storage::read_compression`.** The first
  reports the codec a handle resolved; the second reads the codec a database directory recorded.
- **The TUI can cancel an in-flight query.** `Ctrl-C` cancels in every mode and never quits; `Esc`
  cancels when a query holds the keyboard, and keeps its other meanings otherwise. A cancelled
  query's late result is dropped by generation, and the footer reads `q quit · esc cancel` while the
  keyboard is locked.
- **The TUI's waterfall pane has its own spinner**, without the banner or the input lock.
- **An opt-in test runs the Docker plugin against a real daemon** (`build.sh` → `plugin create` →
  `enable` → a container logging through it → `docker logs`). It is `#[ignore]`d and also requires
  `IMBH_DOCKER_DAEMON_E2E=1`, so the default test path stays daemon-free:
  `IMBH_DOCKER_DAEMON_E2E=1 cargo test -p imbh-server --test docker_plugin_daemon -- --ignored --nocapture`.
  `docker-plugin/build.sh` now honours `CARGO_TARGET_DIR` and an optional `PLUGIN_STAMP`.
- **`Db::verify_segments()`** footer-checks every sealed segment (the footer parses and holds the
  row count the manifest recorded; the `.tidx` index, if any, opens with one document per row) and
  lists the failures (`UnreadableSegment { table, path, reason }`); **`Db::verify_segments_deep()`**
  also decodes every data page, reads the page index and bloom filters, and recomputes every `.tidx`
  file's checksum — the whole database, so off the request path. **`Db::quarantine_segment(path)`**
  takes one out of service — out of the manifest, file moved to `<db>/quarantine/`
  (`QUARANTINE_DIR`) and kept — so the rest of the table can be queried again. All mirrored on
  `BlockingDb`. The `.tidx` half is `imbh_index::verify_index(dir, deep)`, which returns the index's
  document count.
- **On-disk format version gate.** A manifest checkpoint may carry a `V` record; a build refuses a
  database whose format is newer than `FORMAT_VERSION` with `OpenKind::UnsupportedFormat`, and older
  releases refuse it because they reject unknown records. The current format (1) is deliberately
  left unstamped, so databases stay openable by 0.9.x; a tripwire test (`format_tripwire`, against
  `crates/imbh-storage/src/format.golden`) pins the manifest and WAL encodings and every table's
  Arrow/Parquet schema, so the format cannot change without someone deciding whether to bump it.
- `imbh_query::exec_error` classifies a DataFusion error the same way the collect path does (for a
  streamed result's per-batch errors).

### Changed

- **The compression codec is durable database state**, like the promote set and retention: recorded
  in `db.info`, inherited when `DbBuilder::compression` is omitted, overridden (and re-recorded) when
  it is given, and always taken from disk on a read-only open. The housekeeper and in-process
  compaction write with it, so rewritten segments no longer fall back to the default codec. A
  database without the line (anything written by 0.9.0) opens with `Compression::default()`, as
  before.
- **A capped housekeeping pass takes the oldest partitions first.** `prepare_pending`'s `max_jobs`
  and `Db::compact_bounded` share one deterministic order — UTC day, then earliest segment time, then
  table order — instead of exhausting every logs partition before any spans one.
- **Equality filters on a promoted attribute compare in dictionary space**, without the
  `CAST(… AS VARCHAR)` the value expression carries (measured ~0.1–0.5 ms per 100k rows). Results
  are unchanged, including for segments sealed before the key was promoted. LogQL/PromQL `=` matchers
  on un-promoted keys now take the same bare `json_get_str(…) = $v` form as `attr_eq`, so the attrs
  index can prune them.
- **Queries read only the columns they need from Parquet.** The scan's projection is now pushed into
  each segment's reader (matched by column name, so schema-evolved segments are unaffected), so a
  narrow traces query no longer decodes the attributes/resource/events/links JSON. Measured: logs
  `count(*)` ~4.9x faster and spans `hex(trace_id) = …` ~3.1x faster at 60 segments. As a
  consequence `ScanStats::bytes_scanned` now counts only the projected columns, and reads ~0 for a
  `count(*)`.
- **A disk cap now bounds the WAL too, when a scheduler runs.** With `Retention::max_disk_bytes(cap)`
  and `Maintenance::Background`/`Runtime`, the flush policy gains a WAL-size trigger at `cap / 4`
  (a lower `at_wal_bytes` of the host's own wins; an explicit `FlushPolicy::manual()` opts out), and
  retention runs right after each seal the scheduler makes instead of on the next maintenance
  interval. Before, a long flush interval let the directory fill with WAL far past the cap, then
  sealed one segment so large that retention dropped it whole. The cap still counts sealed segments
  and still drops the newest when one alone is over it.
- **The TUI fetches a trace's waterfall once the cursor settles** (a 120 ms debounce, which `Enter`
  skips) and keeps the last 16 in an LRU, so holding down-arrow on the Traces list no longer issues
  one `traces().get()` per row.

### Fixed

- **A Docker remap script's `.resource` now reflects the container's current resource.** It was
  frozen at `StartLogging`, so after a network refresh the script saw no `container.network.*`
  attributes — and a script that set `.resource` built its override from that stale copy, silently
  dropping those attributes from every record stored afterwards.
- **A damaged manifest no longer opens as an empty database and deletes every segment.** A
  `MANIFEST-<n>` truncated to zero bytes or overwritten used to replay as zero frames, so `open()`
  succeeded with every table empty and the orphan sweep then deleted all the segment files the
  manifest no longer named. Replay is now strict: no intact checkpoint frame, a first frame that is
  not a checkpoint, or a damaged frame followed by more data fails the open
  (`OpenKind::CorruptManifest`, naming the log) before any file is touched; read-only opens refuse
  too. Only a torn tail (the shapes a crash mid-append leaves) is still tolerated.
- **The manifest writer no longer appends after a torn tail.** After a crash mid-append, the next
  edit was appended *behind* the torn frame, where replay stopped — so on the following open that
  edit was silently dropped and the segments it added swept as orphans. The writer now rolls to a
  fresh checkpoint instead (also after a failed append). Numbered logs are written temp → rename, and
  a missing `CURRENT` beside numbered logs adopts the newest intact one rather than reading as empty.
- **`BlockingDb::ingest_otlp_*` honours `WalMode::Always`.** It called the never-fsync `try_` path,
  so a blocking ingest under `WalMode::Always` was never fsynced and its receipt said
  `durable: false`. It now fsyncs before returning like the awaiting API (under `Ingest::Async` it
  stays fail-fast on a full queue). Hosts on the blocking API with `WalMode::Always` will see the
  fsync cost they asked for.
- **`close()` no longer waits up to a second for the maintenance scheduler.** With
  `Maintenance::Background`/`Runtime`, `close()` waited for the loop's current one-second slice to
  end; the sleep is now interrupted on close (and on dropping the last handle). Measured 400–1100 ms
  → ~100 ms (the final seal).
- **`DbStats::buffer_bytes` reports what the buffer holds, and one-line ingests no longer cost
  ~60 KB each.** Each ingest request became its own Arrow batch, carrying its builders' spare
  capacity (~60 KB for a one-row `logs` batch) while the gauge charged a ~140-byte row estimate. Built
  batches are now shrunk to fit, small batches are merged as they arrive (O(log n) copies per row),
  and the gauge is the buffered batches' Arrow memory size. 5000 one-line appends: process growth
  59 KB → 750 bytes per append.
- **A query that hits a damaged segment names the file.** The error was a bare
  `Invalid Parquet file. Corrupt footer`; it is now `StorageKind::UnreadableSegment { path }`
  (`Error::unreadable_segment_path()`), a server-side (non-user) error.
- **A damaged `.tidx` search index no longer fails text and attribute queries.** The index is derived
  from its segment and every predicate it serves is re-checked above the scan, so a segment whose
  index cannot be searched is now scanned instead (a `tracing` warning names it), with the same
  result. `verify_segments` reports it.

### Documentation

- `WalMode`, `Maintenance::Manual` and `DbBuilder::wal`: with the default `Manual` maintenance,
  `WalMode::Interval(d)` fsyncs (and the buffer seals) only on `flush`/`maintain`/`close`.
- `Retention::max_disk_bytes`: counts sealed segments (not the WAL or buffer), drops whole segments
  — the newest too, if one alone is over the cap — and, without a scheduler, is applied only by
  `maintain()`.
- `Query::collect`: the result is held in memory unbounded; use `LIMIT` or `stream()`.
- README FAQ: the workspace's `panic = "abort"` release profile does not apply to dependents.


## [0.9.0] - 2026-09-14

> **The archives are at [`dist-v0.9.0`](https://github.com/moriyoshi/imbh/releases/tag/dist-v0.9.0),
> not on the `v0.9.0` Release.** The Release was created and published by hand shortly before the tag
> was pushed, so when CD finished building it had nowhere to upload: an immutable release accepts no
> assets once published, and deleting it to retry would have reserved the `v0.9.0` name permanently.
> The `publish` job refused for exactly that reason. Everything else shipped normally — all 12 crates
> are on crates.io at 0.9.0, and the container image and log-driver plugin are published. The
> archives were recovered from the release run's workflow artifacts and published under a companion
> tag on the same commit; the binaries in them are byte-identical to those in the 0.9.0 image. See
> the note under the download recipe in `README.md`.

### Added

- **`Db::traces().get_many(ids, not_before)`** fetches every span of a list of trace ids in one
  query, optionally bounded below by a start time. The bound is what makes it prunable: the
  single-trace `get` carries only a raw-bytes id predicate, which a bloom probe can evaluate only by
  opening each segment's Parquet footer, so with no range predicate the manifest's `min/max_time`
  skip never fires and the cost tracks the corpus rather than the window.
- **`imbh-lgtm`: `TraceSource::fetch_traces`**, a batched counterpart to `fetch_trace`, plus
  `TRACE_FETCH_CHUNK`. It ships with a default implementation that loops over `fetch_trace`, so
  existing implementors keep working unchanged; `TracesApi` overrides it with the batched query. The
  evaluator's "peak memory is one trace" property is preserved by streaming the id list through in
  chunks rather than materialising all candidates at once. The trait contract now requires an
  implementation to return traces **in the order the ids were given** — the candidate list is ranked
  by recency, and a batched fetch that reordered it would silently change which traces a `limit`
  keeps.
- **`imbh-head`: `dto::Series::new(labels, samples)`**, so callers that built the struct literally
  have a constructor to move to.
- **The TUI pauses input while a query it issued is in flight**, and puts a centred
  `⠦ Loading… 2s` banner on screen once the wait passes two seconds — or immediately once a keystroke
  has actually been refused, since a swallowed key with no visible cause reads as a hang. The pause
  covers normal-mode operations only: the query editor, the range picker, the absolute-range form and
  the menu stay live, and `q` is never refused. Auto-refresh ticks deliberately do **not** take the
  keyboard — a background refresh the user never asked for would otherwise hold the UI for the length
  of every query. While the pause is on, every footer hint except `q quit` is greyed out.
- **`POST /api/query` accepts a JSON request body**, chosen by the request's `Content-Type`. With
  `application/json` (parameters and `+json` suffixes included) the body is a document —
  `{"query": "SELECT …"}`, or a bare JSON string; extra fields are ignored, and `query` is the only
  name for the field. With anything else, including no `Content-Type` at all, the body is **raw SQL**
  exactly as before, so `curl --data "SELECT …"` and every existing client are unaffected. The header
  alone decides; the body is never sniffed. A JSON body with no query in it is now a `400` that says
  which field was missing, instead of a SQL syntax error on the JSON braces — which is how the
  wrapped-payload mistake used to present.
- **`imbh_server::route_with_content_type`**, `route` with a request `Content-Type`, since that
  header is now what selects `POST /api/query`'s body shape and a request built without one cannot
  ask for the JSON form.

### Changed

- **BREAKING — `imbh-head`: `dto::Series` gained a public `query_index` field and is now
  `#[non_exhaustive]`.** `EvalRequest` has always accepted a list of queries, but a PromQL
  aggregation drops `__name__`, so a concatenated response was unattributable and callers had to send
  one query per request. Each series now names the sub-query it came from, which collapses a TUI
  metrics refresh from N HTTP round trips (and N catalog reads) to one. Construct with
  `Series::new` or `..Default::default()`; struct literals and exhaustive destructuring need updating.
  The Arrow-IPC encoding carries the index in schema metadata as `imbh.series.queries`, and decodes
  leniently — a payload from an older head with the key absent reads back as all-zero rather than
  failing.
- **BREAKING — `imbh-lgtm`: `execute_traceql` now requires `S: Sync`.** `TraceSource::fetch_traces`'s
  default body holds `&self` across an await, and that future is `Send` only if `Self` is `Sync`.
  Every real implementor already satisfies it.
- **BREAKING — `POST /v1/{logs,traces,metrics}` now answers the response the OTLP specification
  prescribes**, instead of this server's own `{"accepted": …}` JSON. On success that is an
  `Export<signal>ServiceResponse` — a **zero-byte body** for a full success, `partial_success`
  carrying the count when records were rejected; on `4xx`/`5xx` it is a `google.rpc.Status`; and both
  go out in the encoding the request declared (`application/x-protobuf` unless the request said
  `application/json`). Anything that parsed the old body must be updated. The receipt counters moved
  to response headers — `x-imbh-accepted`, `x-imbh-rejected`, `x-imbh-durable`, `x-imbh-queued` — so
  `curl -i` keeps all four.

  Why: a stock exporter parses that body. Against the old one,
  `@opentelemetry/exporter-logs-otlp-proto` logged *"Export succeeded but could not deserialize
  response - is the response specification compliant?"* on every batch (the export still counted as
  successful, so no data was lost), and a rejected-record count had nowhere to go — the duplicate
  signal OTLP/gRPC reports in `partial_success` was unreadable to every HTTP client. Footprint is
  unchanged at 298 crates: prost and opentelemetry-proto were already in `imbh-server`'s default
  graph through `imbh` → `imbh-otlp`; they are now named directly rather than only under the
  `grpc`/`docker` features. OTLP/**JSON** ingest remains unimplemented (a JSON request is a `400`,
  answered as a JSON `Status`).
- **BREAKING — `imbh_server::Response` carries a `headers` field** (`Vec<(HeaderName, HeaderValue)>`)
  and a `header()` accessor, which is how the ingest routes report their receipt counts. Construction
  as a struct literal needs updating.
- **`imbh_test_support::http::HttpResponse` carries `headers`** and a `header()` accessor, so a wire
  test can assert the `x-imbh-*` counters. (Dev-only crate, unpublished.)

### Fixed

- **The metrics catalog no longer rescans the whole database on every request.** `metrics().catalog()`
  ran five unbounded `SELECT DISTINCT` statements with no time predicate and no limit, `exec::promql`
  read it once per request, and the TUI sent one request per checked metric — 30 whole-corpus distinct
  scans to refresh six metrics. Sealed segments are now folded once into a cached set and only newly
  arrived segments are scanned, with the mutable buffer rescanned every time so a fresh write is never
  missed; the fold is exact for an append-only segment set, and a *removed* segment (retention or
  compaction) forces a rebuild. At 640 segments the read went from 70.34 ms to 2.77 ms, and stopped
  growing with the corpus.
- **TraceQL no longer re-queries every trace it had already fetched.** `search` pulled all spans of
  its top-N candidates, `fetch_candidates` discarded everything but the ids, and the evaluator then
  issued one full query per candidate — roughly 101 queries to answer one screen at `max_rows = 100`.
- **The TraceQL candidate search is now prunable.** Its trace-start filter compiled to a `HAVING`
  clause, which runs *after* the aggregate, so the `FROM spans` scan was unbounded no matter how
  narrow the window: at a fixed 2-segment window it grew 32× across a 64× corpus. A sound superset of
  the predicate now runs as a `WHERE` (a trace whose start falls in the window necessarily has its
  first span in the window, so no qualifying trace is dropped) with the exact test re-applied in Rust
  after the spans are assembled. The narrowed set is then ranked and limited, so the result is
  approximate in the same way the existing retry already was — over-fetching before the exact recheck
  keeps a full page.
- **The trace waterfall renders the visible rows instead of the whole trace.** Both the Traces preview
  pane and the trace detail formatted every span in the trace on every frame, into a pane showing ten
  lines, at the mascot's 100 ms redraw cadence.
- Together these take a 640-segment / 665,600-row corpus at a fixed query window from 949.14 ms to
  41.28 ms for a six-metric refresh (23×) and from 1612.96 ms to 46.25 ms for a traces refresh (35×).

## [0.8.0] - 2026-08-09

### Added

- **Queued housekeeping on `imbhd`: `POST /admin/housekeeping`.** Answers `202` with a job id rather
  than the outcome; `GET /admin/housekeeping/<id>` reports the job and `GET /admin/housekeeping` lists
  the retained ones. A pass is seal + commit pending rewrites + retention, plus compaction with
  `{"compact": true}`. It is submitted rather than performed because its cost follows the *corpus*,
  not the answer — a compaction pass over a long retention window outlasts what a proxy will hold a
  connection open for. Passes run **one at a time**, so "housekeeping is running" is a state the
  database is in rather than a race between two of them. The registry is in memory and job ids carry
  the process's start time, so an id from a previous `imbhd` is a `404` rather than somebody else's
  job; history is bounded at 32 records, evicting oldest-finished-first so a job still being polled is
  never dropped. Refused with a `400` on a read-only handle, where a pass could never do anything.
  `{"max_jobs": N}` bounds the **partitions** the compaction half rewrites — `imbh-housekeeper
  --max-jobs` for the endpoint — so a corpus too large for one call is drained a slice at a time;
  partitions past the bound are untouched rather than half-done, and the report's
  `compaction_complete` says whether anything was left. **Duplicate submissions coalesce**: a request
  matching a job still *queued* answers `200` with that job's id and `"coalesced": true` rather than
  queueing a second pass — a running job is deliberately not a match, since it snapshotted the
  database before the new request arrived.
- **Housekeeping over MCP**: `run_housekeeping` and `housekeeping_status`, driving the same queue the
  HTTP endpoint does, so an agent and an operator see one set of passes. Offered only by a host that
  runs a queue — `imbh_mcp::handle_with` takes it as a `Housekeeping` capability, and
  `imbh-tui --mcp-stdio`, which runs none, does not advertise them.
- **`Db::compact_bounded(max_partitions)`** (and `Storage::compact_bounded`), the bounded form of
  `compact()`. Additive: `compact()` is unchanged and is now `compact_bounded(usize::MAX)`.
- **`GET`/`POST /admin/promote` — change the promoted attribute keys on a running `imbhd`.** The
  measurement now has an action beside it: read the verdicts, then act on them without restarting the
  daemon with a different `DbBuilder::promote` list. On `/admin/*` beside `flush` and `compact`, *not*
  under the read-only `/api/head` prefix, because it writes — `Db::set_promote` seals the buffer and
  changes the schema every subsequent segment is written with. The body carries the whole set rather
  than a delta (promotion is a list, and its order is the column order, so a delta would ask the
  server to guess placement and would let two callers silently lose each other's change), and the
  answer is the set now in effect. `HeadClient::promoted`/`set_promoted` drive it.
- **Three MCP tools closing the loop on promotion**: `attribute_stats` (the same measurement, DB-wide
  and per table, with both verdicts), `list_promoted_attributes`, and `set_promoted_attributes`.
  The last is **the only tool on the MCP surface that writes**, and it is hidden from `tools/list`
  when the server holds the database read-only — a reader has no writer lock, so the action has
  nothing to call and an agent is never offered one that cannot succeed. `attribute_stats` defaults to
  every sealed segment rather than a recent window, since a `promote` list is chosen from the whole
  corpus; its window arguments exist to bound the scan on a large database.
- **Promote and demote from the TUI**, on the Overview's attribute pane: an `on` column showing the
  live promoted set beside the `promote` verdict, and `p` on the row under the cursor to toggle it.
  **Each section is its own Tab stop**, so a reader reaches the third table without scrolling past the
  first two, and the pane title names the section the ring is on. Within a section the cursor steps
  key-to-key, skipping titles, per-section headers and the blank lines between sections — structure
  `p` would have nothing to act on — and **hops to the next section at a section's edge**, so the
  arrows walk the whole pane while Tab jumps a section at a time. An overshoot (`PageDown` from
  mid-section) lands on that section's last key first: the edge is a pause, not a wall.
  **Only against a daemon** (`imbh-tui --url …`): a local session opened the database read-only and
  holds no writer lock, so there is no local implementation to offer — `p` says what would work
  instead of surfacing a read-only error, and the pane advertises the key only where it exists.
- **`imbh-attrstats` — attribute cardinality and per-segment selectivity, as a reusable crate**
  (ARCHITECTURE.md §10.20). The measurement that used to live inside the `attr-stats` example is now a
  library: per key, the distinct-value count, sigma (the fraction of segments a value occupies, so how
  much a segment index could prune), the cardinality curve over a ladder of window widths, the run
  structure a promoted column's index array pays for, and the two independent verdicts — *promote this
  key* and *index it, up to this window width*. Bounded memory via bottom-k sketches, so a run reports
  the same numbers whatever order it read the data in, and says so whenever a cap engaged. Reads and
  changes nothing — no writer lock, no new column, no manifest edit — so it runs against a database a
  writer has open. Adds no third-party dependency: everything it needs is already in any build with
  storage.
- **`Db::attribute_stats`** behind the facade's off-by-default `attrstats` feature, mirrored on
  `BlockingDb`. Works on read-only and read-write handles alike; an in-memory database is refused with
  a reason rather than reported as empty, since "no segments to measure" and "no attributes" are
  different answers. It is a full scan of the attribute columns in range — pass `Options::range`.
- **`POST /api/head/attributes/stats`** (ARCHITECTURE.md §10.19), so a head can measure the daemon's
  database. The request body *is* `imbh_attrstats::Options` and the response the whole `Report`, so the
  local and remote paths measure the same thing under the same caps; `imbhd` runs it under `offload`,
  which keeps a long scan off the connection's runtime.
- **Attribute statistics on the `imbh-tui` Overview**, over the selected time range: one line per key
  with both verdicts immediately after the key — where a narrow terminal cannot truncate the
  conclusion — plus the caveats no column can carry (unsealed WAL frames, skipped segments, engaged
  caps). It is measured **asynchronously**: the database gauges answer in milliseconds and the block
  fills in when the scan lands, in either arrival order. The measurement is reused across
  auto-refresh ticks and re-run only when the range changes, when it goes a minute stale, or on `r` —
  a corpus scan every few seconds would cost far more than it tells anyone.
  - It is **its own pane**, below the gauges and sized to take what they do not need — bordered,
    focusable, and the one that scrolls, since it is the long content. The keys render as a real
    column-aligned table with a styled header, the same one the Metrics panes use; the prose that
    qualifies them (the window measured, unsealed WAL frames, skipped segments) sits above it and does
    not scroll away.
  - The table is **grouped per scan unit**: the DB-wide roll-up first — the scope `promote` is decided
    at — then one section per table that has segments in range, in the same order the gauges pane above
    lists them. That is where the numbers are actually defined (sigma's denominator is a table's
    segment count, so the roll-up's sigma is a best case over the per-table ones), and it answers what
    the roll-up hides: whether a key is a log attribute, a span attribute, or a metric label. Tables
    with no segments are left out rather than shown as zeroes. Each section is its own table: a
    full-width title with that unit's totals, then its **own column header**, then its keys.
  - The pane has **its own time range**, unrelated to the query range every panel is evaluated over,
    and it defaults to **all sealed segments** — a `promote` list is chosen from everything the
    database holds, not from the last fifteen minutes. Tab to the pane and press Enter to narrow it;
    the range belongs to the pane, so it is reached through the line that displays it — its own focus
    stop, highlighted when the ring is on it, separate from the table's stop so Enter and the row
    cursor never have to guess which of the pane's two things was meant — rather than through a global
    key, and the form drops from that line rather than from the header's time indicator (which edits
    the *query* window, and no longer highlights for a form that does not). Submitting it empty
    measures all of time again — the same spelling the form shows when the range is unbounded. The
    pane always leads with the window it measured.

- **`compaction` Cargo feature (on by default) — segment rewriting is now droppable.** Turning it off
  (`--no-default-features --features ingest,query,search`) removes `Db::compact` and
  `prepare_pending`, leaving an embedded host with only `Db::commit_pending`: validate a record a
  housekeeper prepared, one manifest delta, unlink. Measured honestly — **no dependency leaves the
  graph** (381 crates either way, because seal already writes Parquet and builds the Tantivy sidecar)
  and 110,434 B of code goes, 2.5% of `libimbh.rlib` in release. The value is the API-surface
  guarantee rather than the bytes: a host that does not link the rewrite cannot start an unbounded one
  on its own thread. `housekeeper` implies `compaction`.
- **Pending housekeeping records are committed at `open()` and `close()`.** The default
  `Maintenance::Manual` means a host may never call `maintain()`, which would have left a
  housekeeper's prepared rewrites on disk indefinitely — and the preparer, seeing nothing land, would
  re-prepare the same partitions on every pass. Costs one `read_dir` of a usually-empty directory on
  paths already doing recovery work. Commit at open runs *after* the promoted set is applied, since
  records are validated against it; failure at close is swallowed, leaving the records for the next
  open.

- **Out-of-process segment housekeeping** (ARCHITECTURE.md §7.2). An embedded host
  cannot run compaction from a second process — `writer.lock` is exclusive — and has no `imbhd` to
  drive. So the work is split along its own seam instead of splitting the lock: `prepare_pending`
  does the expensive rewrite against a **read-only** view (no lock, no manifest edit, no deletion) and
  leaves a record under `<db>/pending/`; `Db::commit_pending` performs the part only the writer may —
  validate, one manifest delta, unlink the inputs. `Db::maintain` calls it automatically, and
  `MaintenanceReport` gained `pending_applied` / `pending_discarded`.
  - Records are framed like manifest edits (`len` + `xxh3` + payload), so a torn write is discarded
    rather than half-applied. Every record is validated against the live manifest, the live promoted
    key set, and the output's digest; a stale one is discarded, which is always safe because the
    inputs are untouched until the swap.
  - New `imbh-housekeeper` binary, behind the off-by-default `housekeeper` feature so a library
    consumer never builds it. `--commit` gives an offline mode (take the writer lock and commit too)
    that falls out of the same design rather than being a second implementation.
  - `cleanup_orphans` now treats a file named by a valid pending record as referenced, so a prepared
    rewrite is not destroyed by a writer restart.

- **`Db::set_promote` — change the promoted attribute keys on a live database.** Seals first, so no
  buffered batch straddles the change: batches are encoded at ingest against the set in effect then,
  and the buffer is later concatenated against the *current* schema by `concat_batches`, which takes
  columns positionally without validating them against the schema it is handed. Without the barrier a
  buffer holding both widths can panic, silently truncate, or silently concatenate two
  differently-named promoted columns into one. `Db::promote()` reports the set in effect, and
  `BlockingDb` mirrors both. Rejected on read-only handles.

- **Time-range segment pruning.** A comparison against a `Timestamp`/`Int64` column — `time`,
  `start_time`, `observed_time`, written bare or as the `CAST(col AS BIGINT)` form the typed query
  builders emit — is now claimed as an `Inexact` filter pushdown and tested against each sealed
  segment's Parquet row-group statistics. A segment whose statistics prove it holds nothing in range
  is skipped without reading a row (counted in `ScanStats`/`QueryStats` `segments_pruned`); a segment
  with several row groups is narrowed to the surviving ones. Previously `WHERE time > now() - 5m`
  read every segment in the database and discarded the out-of-range rows in the filter above the
  scan. Applies to `Db::sql` as well as the typed logs/traces/metrics APIs. Statistics can only ever
  rule a row group *out*, and the predicate is still re-checked above the scan, so results are
  unchanged.
- **Manifest-range segment skip**, layered ahead of the statistics path above. Each sealed segment now
  carries its manifest `[min, max]` event-time bounds into the query layer, so a time predicate that
  cannot intersect them skips the segment **without opening the file at all** — no `File::open`, no
  Parquet footer read, no Tantivy `.tidx` search. Measured on a 60-segment corpus, a one-segment time
  window went from 8.71 ms (before either change) to 2.09 ms (statistics only) to **0.73 ms**; the
  footer opens were the dominant remaining cost, and that fraction grows with segment count. Both
  mechanisms are kept: segments with no declared range, and row-group narrowing within a segment that
  is read, still go through the statistics path.
- **Trace search now uses its bloom filters.** `TracesApi::search`'s phase-2 fetch bound
  `hex(trace_id)` strings, a shape no bloom filter can probe, so it read every span segment in the
  database. It now binds raw `trace_id` bytes, and the provider recognizes raw-binary membership in
  three forms: `col = X'…'`, `col IN (X'…', …)`, and the `OR` chain DataFusion rewrites a short `IN`
  into before filter pushdown. A segment is skipped only when its blooms prove *every* candidate
  absent. Measured 7.26 ms → 2.23 ms for a two-id fetch across 60 segments; results are unchanged.

### Changed

- **Breaking (`imbh`, `imbh-storage`): the retention policy is now durable database state**, recorded
  in `db.info` beside the promoted key set and read at open. Omitting `DbBuilder::retention` inherits
  the database's policy instead of resetting it to "keep everything"; passing one sets it. Two handles
  on one directory could previously disagree about when data is deleted, and a housekeeper process
  applying retention had no way to learn the host's policy at all — it would have had to invent one
  from its own flags. `Db::retention()` and `Storage::retention()` report the policy in effect;
  `Retention::from_parts` reconstructs one; `Retention` gained `PartialEq`/`Eq`. `MaintenanceReport`
  also gained `pending_segments_replaced`.
  - **Retention is deliberately *not* a pending-record job.** Its scan is segment metadata plus one
    `stat()` per segment, so there is no expensive half to move off-process — the writer computes the
    drop list faster than it could read a record describing one. A "drop A" record racing a
    "merge A,B -> C" record would also add a conflict the single-record design does not have, and
    dissolve the deliberate `commit_pending()`-before-`retain()` ordering in `maintain()`. The
    housekeeper's offline `--commit` mode instead runs `maintain()`, applying the database's own
    policy.

- **Breaking (`imbh`): `CompactionReport` gains `segments_converged`, and `compact()` now rewrites a
  single-segment partition whose schema lags the promote set.** Previously a day partition holding one
  segment was skipped outright — nothing to merge — so a partition that never gains a second segment
  (an old day, a low-volume signal, a database that seals rarely) never converged after a
  `set_promote` and kept answering through the JSON fallback forever. Merging and converging are the
  same rewrite with different triggers, and are done in one pass: splitting them would rewrite the
  same bytes twice. The new counter keeps `segments_merged` literally true, since a 1 -> 1 rewrite is
  not a merge. Note the first `compact()` after promoting a key rewrites every segment lacking the new
  column — a one-off burst per segment, not a repeated cost.

- **Compaction now projects promoted columns from the retained `attributes` JSON instead of
  null-filling them.** A segment sealed before a key was promoted has no column for it, and
  normalising it to the live schema null-filled that column. Answers were correct either way — the
  query layer emits a `CASE` whose NULL arm reads the key back out of the JSON — but compaction is
  the one operation that rewrites those rows, so null-filling there made the fallback permanent and
  every query on the key kept paying a JSON parse over that data. A merged segment is now what it
  would have been had the key been promoted from the start. Only columns the *source* lacked are
  derived; a column the source had is kept as-is, since a NULL there means the row genuinely carried
  no string value. Visible change: reading such a column directly (rather than through the `CASE`)
  now returns the value instead of NULL after compaction.

- **Breaking (`imbh`, `imbh-storage`): the promoted key set is now durable database state, not
  per-handle configuration.** It is recorded in `db.info` and read at open.
  - Omitting `DbBuilder::promote` now **inherits** the database's set instead of resetting it to
    empty. Passing an explicitly empty `Promote` still demotes everything — only *omitting* the call
    inherits, which is why the builder field became `Option<Promote>` internally.
  - A **read-only** handle always adopts the durable set and ignores anything passed to its builder.
    Previously a writer opened with `promote(["k"])` and a reader opened without it disagreed about
    the column layout of the very same segments.
  - `Storage::promote()` returns an owned `Promote` rather than `&Promote`, because the set is now
    mutable at runtime; `Storage::set_promote` and `Storage::persist_promote` are new.
  Existing segments are never rewritten: ones sealed before a key was promoted are null-filled at
  read time and the query layer reads that key from the JSON blob on exactly those rows, so history
  stays queryable across a change in either direction.

- **Breaking (`imbh`)**: `Db::segment_files` returns `Result<Vec<PathBuf>>` instead of
  `Vec<PathBuf>`, and `BlockingDb` gains the mirroring `segment_files` it was missing. Callers add a
  `?`. The signature had to change because the accessor is now correct on **read-only handles**: see
  the `Fixed` entry below. A reader has to be able to report an I/O failure rather than mask it as an
  empty database, which the infallible signature could not express.
- **Breaking (`imbh-query`)**: `SegmentInput` gains a public `time_range: Option<(i64, i64)>` field,
  `TableInput` gains `time_column: Option<&'static str>`, and `SegmentTableProvider::new` takes one
  more argument. Both structs expose public fields, so struct-literal construction must be updated.
  The `imbh` facade populates them; embedders driving `imbh-query` directly are affected.
- **Unpromoted attribute access no longer parses the whole record to read one field.**
  `imbh_core::json_get` — the hot path behind the `json_get_str`/`json_get_num` UDFs, evaluated once
  per row for any attribute that is not a promoted column — built a `Vec<(String, AnyValue)>` of the
  entire blob (one allocation per key and per string value) and then linear-searched it. It now walks
  the object skipping non-matching values without allocating, borrowing keys out of the input, and
  falls back to the full parse whenever that cannot apply (an escaped key, malformed input), so the
  answer is unchanged by construction. Measured per 100k rows, filter cost above a `count(*)` floor:
  2 attributes/record 18.9 → 12.4 ms, 10 attributes 75.1 → 31.7 ms, 40 attributes **326.7 → 101.5 ms**
  (3.2x). The win grows with how many attributes a record carries, and it applies to every signal —
  including the metric tables, which have no Tantivy index and so had no other acceleration at all.

### Fixed

- **A running writer now picks up prepared segment rewrites on its own.** The background maintenance
  loop commits pending records on each maintenance tick, immediately before retention. Before this the
  only in-process triggers were `open()` and `close()`, so a long-running `imbhd` applied an external
  `imbh-housekeeper`'s work **only at restart** — and a preparer kept re-preparing partitions that
  never landed, which is the failure the open/close pickup was added to prevent, displaced from "a
  host that never calls `maintain()`" to "a host that never restarts". Costs one `read_dir` of a
  usually-empty directory per maintenance interval. The loop still decides *when* to seal by the
  flush policy — it performs `maintain()`'s order rather than calling it, since `maintain()` seals
  unconditionally and `FlushPolicy::manual` means "seal only on `/admin/flush` and shutdown".

- **`Db::segment_files` reported an empty database on read-only handles.** `Storage::open_read_only`
  deliberately leaves the in-RAM segment lists empty — a reader derives its view per call from the
  on-disk manifest — but `segment_files` read those lists, so it returned `[]` for a fully populated
  database. Nothing errored: `[]` is indistinguishable from "this table has no segments", so a host
  handing the paths to an external tool (DuckDB `read_parquet`, the documented use in
  ARCHITECTURE.md §10.11) silently got no data. It now reads a fresh `read_disk_snapshot`, the same
  source the reader's query path and `Db::stats` already used. `Db::stats` was already correct on
  readers, and `Db::snapshot` already refuses explicitly with `Error::read_only`, so this was the
  only accessor affected.

- **Promoting an attribute key no longer hides pre-promotion history.** `promote` is not retroactive:
  segments sealed before a key was added lack its column and are null-filled at read time, but the
  query layer emitted only the column form — so a filter or group-by on a newly promoted key silently
  matched **nothing** on every older segment, and `Promote`'s own documentation called this
  "backward-compatible". Any host that edited its `promote` list between runs lost history. A promoted
  key now compiles to `CASE WHEN "k" IS NOT NULL THEN CAST("k" AS VARCHAR) ELSE
  json_get_str(attributes, $k) END`, falling back to the JSON blob exactly on the rows where the column
  is absent; the numeric matchers get the same treatment via `json_get_num`. Measured cost on the
  promoted path is +0.04–0.11 ms per 100k rows: batches never span segments, so a post-promotion
  segment takes a whole-batch fast path with the JSON arm never invoked.

## [0.7.0] - 2026-08-08

### Added

- `Db::metrics().dimensions(metric)` — the distinct label names and values a metric's series carry
  (the promoted `service` axis included), for any metric kind. `metrics().series()` remains the raw
  per-series attribute sets.
- Head API: `POST /api/head/metrics/dimensions`, with `HeadClient::metric_dimensions` and
  `exec::metric_dimensions`.
- **`imbh-tui`'s text editors have a movable caret.** Both the per-screen query box and the
  absolute-range form's two datetime fields were append-only — `Backspace` popped the last byte and a
  character pushed onto the end — so fixing a typo mid-query meant deleting back to it. They now take
  `←`/`→`, `Ctrl-B`/`Ctrl-F`, `Home`/`End`, `Ctrl-A`/`Ctrl-E`, plus the deletions a mid-string caret
  implies: `Delete`/`Ctrl-D` forward and `Ctrl-K` kill-to-end-of-line (Emacs `kill-line`, because the
  query box holds newline-joined queries). Both boxes scroll horizontally to keep the caret visible,
  and completion now classifies the text *before* the caret and replaces the token there rather than
  truncating the tail. `Ctrl-`/`Alt-` chords no longer type their own letter into the buffer.

### Changed

- **The canonical-JSON codec (`imbh-core`, ARCHITECTURE.md §6.1) now rides `serde_json`** instead of
  the hand-rolled parser and string-builder emitter. The value model is unchanged — this is *not* a
  `serde_json::Value` round trip. Both halves are hand-written impls over `AnyValue`
  (`Serialize` + `collect_map` over explicitly sorted pairs on write, a `deserialize_any` `Visitor`
  on read), because a `Value` map is a `BTreeMap`: its ordering would flip to insertion order if
  anything in the graph ever enabled serde_json's `preserve_order`, breaking the byte-identity
  invariant, and it would re-sort `AnyValue::Map`, which is an ordered pair list. imbh's own
  extensions — sorted keys, base64 `bytes`, the `{"$f":"nan|inf|-inf"}` non-finite sentinel — are
  unchanged.

  **This changes the encoding of non-integral-typed doubles, and is a data-format break**:
  `Double(1.0)` now encodes as `1.0` where it used to encode as `1`, and large/small magnitudes take
  exponent form (`1e300`) instead of full decimal expansion. Segments written by an older version
  still read back fine, but a `Double` whose value is integral will compare unequal to a
  newly-written one in dictionary/term equality, and `json_get_str` returns the new spelling. The
  upside is that the round trip is now type-preserving: `Double(1.0)` used to come back as `Int(1)`.

  **On mixed-vintage data, no action is required and none is offered.** An existing database opens
  and reads normally; both spellings decode to the same `Double`, so only *exact string* matching on
  such an attribute — a dictionary/term equality filter, or comparing a `json_get_str` result — can
  see the difference, and then only for a `Double` whose value happens to be integral. There is no
  segment-rewriting tool, and compaction is not one: it concatenates already-encoded columns rather
  than re-encoding them, so old segments keep their old spelling until the data is re-ingested.

  The hand-rolled base64 encoder for `AnyValue::Bytes` went with it, replaced by the `base64` crate's
  `STANDARD` engine — the same one `imbh-mcp` was already using for the same bytes, so the workspace
  no longer carries two implementations of RFC 4648. Output is byte-identical (the existing
  `base64_matches_rfc4648` assertions pass unchanged) and it costs no crate on any graph: `base64` is
  already pulled by `arrow-cast`/`parquet`, and `arrow` is non-optional in `imbh`/`imbh-storage`.

  Footprint: `serde_json` and the `serde` traits (not the derive macro) become unconditional
  `imbh-core` dependencies. The default facade graph is unchanged at **275 crates** — both are
  already present via `arrow-json` — but the trimmed graphs pay for it: `--no-default-features`
  71 → 76, the M6c producer build (`--features ingest`) 95 → 100, and the search-off lever
  (`--features ingest,query`) 217 → 218 — one crate, `serde` itself, because serde_json depends on
  `serde_core` and so arrow's copy never pulled the traits crate in.

### Fixed

- **Canonical-JSON reads rejected any document containing an escaped non-BMP character.** The
  hand-rolled parser did not recombine `\uXXXX` surrogate pairs, so `"😀"` — what Python's
  `json.dumps` emits by default, and a legal encoding of any astral-plane character — failed the
  whole parse. At `Attributes::from_canonical_json` and in the Docker log-driver's request decoding
  that failure is swallowed by an `unwrap_or_default()`, so the symptom was a silently empty
  attribute map rather than an error. `serde_json`'s grammar handles the pairs correctly.

- **Malformed JSON is now rejected rather than silently accepted.** The hand-rolled number scanner
  and string reader admitted input that is not JSON: `+5`, leading zeros (`007`), out-of-range
  exponents (`1e400`, previously read as `inf`), and raw control characters inside string literals.

- **`imbh-tui`'s metric catalog could not filter a histogram, and collapsed it to one anonymous
  series.** Two defects with one root: the catalog tree describes a metric in PromQL, and PromQL
  cannot describe a cumulative histogram the way it describes a gauge.

  Dimension discovery evaluated the metric's *bare selector* and read the label keys/values off the
  returned series. A histogram has no bare selector — `latency_bucket` is refused, because its
  buckets are only reachable through `histogram_quantile(…)` — so discovery silently returned
  nothing, every histogram showed up in the tree as `(no dimensions)`, and there was no axis to
  filter or group by. It now reads the metric tables through a new head operation
  (`POST /api/head/metrics/dimensions`, `Db::metrics().dimensions()`), which is kind-agnostic,
  independent of the selected time range, and bounded by no evaluation cap.

  Visualizing a histogram then aggregated with `sum by (le)` alone. A quantile is only expressible
  as an aggregation, so every label not named there was summed away: a `latency` split across five
  routes plotted as a single `{}` series, and several selected histograms were indistinguishable
  rows. The grouping now names the metric's own discovered axes, so a histogram selected whole keeps
  the one-series-per-label-set split a gauge or a sum gets for free.

- **A head API result could fuse two distinct series into one.** `POST /api/head/metrics/promql`
  takes a batch of queries and concatenates their series, and PromQL drops `__name__` on aggregation
  (`sum by (…)` and `rate()` alike), so two queries answering with identical labels is ordinary. The
  Arrow IPC decoder recovered the series boundaries by grouping runs of equal labels and merged them
  — a **remote** head answering differently from a local one over the same data. The encoder now
  records each series' starting row offset in the schema metadata and the decoder splits there,
  falling back to the old grouping for a batch written before that metadata existed.

  `imbh-tui`'s series list additionally issues one query per selected metric instead of one batch, so
  it can name each metric in the row rather than showing rows nothing tells apart.

## [0.6.2] - 2026-08-07

### Fixed

- **`IMBH_LISTEN_ADDR=auto` could resolve to an address nothing can bind, and both listeners spun on
  it.** Discovery read every address `getifaddrs` reported for a Docker bridge, filtering on the
  interface name and the sysfs `bridge/` probe but never on address family. A bridge with IPv6
  enabled carries an IPv6 **link-local** (`fe80::/10`) alongside its routable address, so `auto`
  resolved to `[fe80::…]:4318` — which Linux `inet6_bind` refuses, because the `sockaddr_in6` names
  no scope, and there is nowhere in an `IpAddr` (or in the `HOST:PORT` string built from one) to
  carry the interface that would supply it. The bind could never succeed and the supervisor retried
  it on every refresh.

  Reported against a `docker plugin install` on **Docker Desktop for Mac**, whose VM carries an
  `fe80::…` on `docker0`; a Linux host with IPv6 enabled has one too. The symptom was the plugin
  pinning a core from the moment it was enabled, on both the HTTP and the OTLP/gRPC listener.

  Discovery now admits only addresses a listener can bind — link-local (v4 and v6), loopback and the
  unspecified address are dropped, in the Engine API backend as well as the interface scan. `0.0.0.0`
  and `::` matter beyond bindability: binding the unspecified address would serve every interface the
  host has, which is the exact exposure `auto` exists to avoid. A routable IPv6 gateway is still
  discovered and still bound.

- **Neither accept loop could survive a listener whose socket stopped working.** The HTTP loop
  retried a failed `accept` immediately, on the assumption that every such error is per-connection
  (`ECONNABORTED`, `EMFILE`) and transient; the OTLP/gRPC side handed the error to tonic, which treats
  it as a connection that did not happen and comes straight back for the next one. Either way a
  persistent error was a busy loop — which is why one unbindable address above pinned a core in two
  different crates.

  Both now share one exponential backoff (5 ms doubling to a 1 s cap), with the counter cleared by
  every accept that succeeds, so a healthy listener never touches the timer. After 64 consecutive
  failures — over a minute of uninterrupted failure, so nothing transient reaches it — the listener
  retires, and the multi-address supervisor rebinds its address on the next refresh. A listener that
  stopped accepting used to stay in the supervisor's map for ever, leaving the endpoint silently gone.

  No published API moved: the backoff constants and helper are crate-internal, and both accept loops
  keep their signatures.

## [0.6.1] - 2026-08-07

### Added

- **The Docker log driver discovers the daemon's bridge networks at run time.** The plugin's
  knowledge of Docker networking used to be a build-time constant: `build.sh` ran
  `docker network inspect bridge` once and applied the answer with `docker plugin set`, over a
  hard-coded `172.17.0.1:4318` in `config.json`. That literal is wrong on any daemon with a custom
  `bip` or a re-created `docker0` — and on **every registry install**, since `docker plugin install`
  cannot probe your daemon. The failure was silent in the worst way: container logging is
  filesystem-only, so logs kept flowing and the only symptom was a query/OTLP endpoint that never
  answered.

  `IMBH_LISTEN_ADDR=auto` is now the shipped default. It resolves to every bridge gateway the daemon
  has, one listener each, and re-resolves every `IMBH_DOCKER_NETWORK_REFRESH` (default `30s`), so a
  network created by a later `docker compose up` gets a listener within that window and one destroyed
  by `docker compose down` loses it the same way; `0` discovers once at startup. Both listen
  addresses accept a comma-separated list whose elements are `auto[:PORT]` or a literal `HOST:PORT`.
  A **literal** address that will not bind stays fatal, as it always has been; a **discovered** one
  only warns, because a bridge that vanished between the scan and the bind is ordinary and the next
  refresh picks it up.

  Discovery has two backends, tried in order on every refresh: the Engine API (`GET /networks` —
  names, IPAM gateways/subnets, per-network container attachments) and, when that socket is not
  reachable, `getifaddrs` in the host netns. The scan works because the plugin already runs in the
  host network namespace and Docker programs a bridge interface's address *from* its IPAM gateway —
  the same data one layer down; what it cannot do is name the Docker network, list attached
  containers, or recognise a bridge renamed with `com.docker.network.bridge.name`. The probe re-runs
  each refresh rather than once, because at `docker plugin enable` during daemon boot the API socket
  may not be serving yet. `IMBH_DOCKER_API` names the socket: a path, `off`, or `auto` (the default),
  which looks where the Docker CLI looks and in the CLI's own order — `DOCKER_HOST`, then the active
  context (`DOCKER_CONTEXT`, else `currentContext` in `$DOCKER_CONFIG`/`~/.docker/config.json`), then
  `/var/run/docker.sock` and `/run/docker.sock`. Reading the context store is what makes **rootless**
  Docker work, whose setup tool offers `export DOCKER_HOST=…` *or* `docker context use rootless`. A
  `tcp://` or `ssh://` endpoint yields no candidate on purpose: this binds gateways that exist on
  *this* host, so a remote daemon's networks would be actively wrong rather than missing.

  The shipped plugin mounts no `docker.sock` — a managed plugin's bind source must already exist, and
  under rootless Docker the socket is not at `/var/run/docker.sock` — so it runs in scan mode, which
  covers binding and the allow-list completely. A standalone `imbhd` next to a daemon gets API mode
  for free. Zero new crates: the Engine API client is HTTP/1.1 written by hand over `UnixStream` and
  CIDR matching is `std::net`, so every axis the footprint gate measures is unchanged from 0.6.0 —
  275 crates for the `imbh` facade, `imbhd` at 33.3 MiB, and 308 → 397 crates for `imbh-server` at
  `docker,grpc,tracing` → `+docker-remap`. See `docs/DOCKER_LOG_DRIVER.md` "Networking".

- **`IMBH_ALLOW_FROM`, an accept-time CIDR filter on the TCP listeners.** Defaults to `any`, which
  filters nothing, so no existing deployment changes behaviour. A comma-separated list of CIDRs
  narrows it, and the token `docker` expands to the discovered bridge subnets plus loopback,
  re-expanding as networks come and go. This is the mitigation for `/admin/*` being unauthenticated:
  binding a bridge gateway keeps the endpoint off the LAN, but it does not keep it away from other
  containers on the same box, and naming one project's subnet is the narrowest useful setting. A
  refused peer is closed on accept before a byte is read and gets no reply that would confirm
  something is listening; refusals are reported at most once a minute with a count. An
  `IMBH_ALLOW_FROM` that resolves to nothing refuses everything except loopback rather than falling
  open.

- **`container.network.names` and `container.network.<name>.ip` resource attributes**, plus
  `.info.networks` for a `docker-remap` script. Available when discovery can name the networks a
  container is on, which needs the Engine API; `IMBH_DOCKER_NETWORK_ATTRS=off` turns them off. The
  Engine API is never called from `StartLogging`: `dockerd` runs that handler synchronously while
  holding the container's lock and the API's network-inspect path resolves attached containers, so a
  call back can deadlock the daemon against its own log driver. A container's resource is therefore
  swapped by a later refresh instead — meaning a container that starts between two scans has no
  network attributes on its first lines and gains them on the rest. `encode` reads the resource
  pointer once per batch group and an unchanged refresh is a no-op, so the pointer-equality grouping
  survives.

### Changed

- **The published plugin's `IMBH_LISTEN_ADDR` / `IMBH_GRPC_LISTEN_ADDR` defaults move from
  `172.17.0.1:4318` / `:4317` to `auto`**, and `docker-plugin/build.sh` no longer probes the daemon
  at package time. On a stock daemon `auto` resolves to exactly the address the literal named, so the
  documented install is unaffected; on any other daemon it is the difference between a reachable
  endpoint and a silent one. `IMBH_BIND=<addr>` at build time still pins one address and
  `IMBH_BIND=none` still opens no port. A standalone `imbhd` is unchanged unless you ask for `auto`.
- **`imbh-server`'s `docker` and `grpc` features pull `tokio-stream`'s `net` feature**, so the
  plugin's multi-address supervisor can hand tonic a listener it bound itself. Footprint-neutral:
  `tokio-stream` is already in the default graph via `datafusion-datasource-json`, so this adds no
  crate — only a feature of one that is compiled either way.
- **The sysfs bridge probe rejects anything that is not a single ordinary path component** before it
  touches the filesystem. `is_bridge_device` interpolates an interface name into
  `/sys/class/net/{name}/bridge`; a traversal was not reachable — names come from `getifaddrs`, the
  kernel does not permit `/` in an interface name, and the caller short-circuits on a `docker0`-or-
  `br-` + 12 hex name filter — but the last of those is an ordering dependency inside a `&&`, which
  is the wrong thing to rest on when the check is free. No behaviour change for any name that can
  actually occur.

## [0.6.0] - 2026-08-06

### Added

- **The Docker log driver remaps container lines with VRL: `imbh-server`'s new `docker-remap`
  feature.** A Vector Remap Language program runs between the reassembled wire entry and the OTLP
  record. The built-in script recognises JSON, logfmt, klog/glog and `key=value`, lifting each line's
  own severity, timestamp and trace context onto the record and leaving its fields queryable in the
  body. The event a script receives carries both data models at once — Docker's log-driver fields
  (`.line`, `.source`, `.time_nano`, `.info.*`) and the OTel record the driver would have stored on
  its own. That seeding is what makes the identity script `.` byte-for-byte the previous behaviour,
  and it is why the built-in script only ever *overrides*: it never re-derives `service.name`,
  `container.*` or `log.iostream`.

  A script is operator input, so three invariants are re-asserted after every run. The resource's
  `container.id` is overwritten (`ReadLogs` filters history on it, and a wrong id would merge two
  containers' histories), `service.name` is restored when absent or empty, and `log.iostream` is
  restored if removed. A runtime error stores the line un-remapped rather than losing it; an explicit
  `abort` drops it. A parsed timestamp is accepted only within 26h of Docker's capture time, because
  `ReadLogs` pages and computes its follow watermark from that clock. Configuration is one grammar
  shared by `--log-opt imbh-remap` (per container) and `IMBH_DOCKER_REMAP` (daemon-wide): `default`,
  `off`, `@PATH`, or an inline script. See `docs/DOCKER_LOG_DRIVER.md` "Remapping".

  **Breaking for the published plugin**, which ships with the feature enabled: a recognised line's
  `body` is now the parsed fields rather than the raw text, and `docker logs` re-renders it as a
  logfmt line (`ts=… level=… k=v`) instead of replaying the original bytes — so a query reading
  `body` as text sees structured data for those lines. `--log-opt imbh-remap=off` or
  `IMBH_DOCKER_REMAP=off` restores the previous behaviour, which is also what a build without
  `docker-remap` does; a plain string body still leaves `docker logs` verbatim, so OTLP-ingested
  records are unaffected.

  This is the one feature in the workspace that adds crates on purpose: `imbh-server`'s plugin
  feature set goes 308 → 397 crates and the plugin binary 34.3 → 38.1 MiB. Neither axis the footprint
  gate enforces moves — it counts `cargo tree -p imbh` (the facade, which `imbh-server` sits *above*)
  and builds `imbhd` at default features — so `scripts/footprint-gate.sh` now also prints an
  informational, never-failing measurement of the plugin build. vrl is the graph's first MPL-2.0
  component (MPL §3.3 keeps the Larger Work Apache-2.0), and it falsifies two `ARCHITECTURE.md` §11
  statements, corrected there: C code is no longer libzstd-only (`stdlib-base` forces vrl's `datadog`
  feature, which pulls `onig_sys`), and `lz4_flex` is now a dependency. `deny.toml` and `about.toml`
  gain MIT-0 and 0BSD accordingly.

- **`LogQuery::observed_after` and `LogOrder { Time, ObservedTime }`** expose the arrival clock
  (`observed_time`, already stored on every log row) as a filter and sort axis. Additive: the `SELECT`
  projection is unchanged, and both new fields carry `#[serde(default)]` so previously serialized
  `LogQuery` JSON still deserializes.

- **`GET /stats` and the MCP `db_stats` tool report the ingest gauges, and their output parses back
  into a typed value.** Both are served by one hand-written serializer, `imbh_mcp::stats_json`, which
  reported `buffer_bytes`, `wal_bytes`, `durable_lsn` and the per-table breakdown — but none of
  `ingest_queue_depth`, `ingest_dropped`, `ingest_errors` or `ingest_rejected`. An operator watching
  `/stats` could therefore not see an async-ingest queue backing up, an `Overflow::DropOldest`
  eviction, a worker failure, or a duplicate-timestamp rejection, all of which are losses with no
  caller left to report them to.

  Rather than widen the hand-written writer, `stats_json` now converts a `DbStats` into
  `imbh_head::dto::Stats` (a new `From<&imbh::DbStats>`, which `exec::stats` also uses) and
  serializes *that* derive. `GET /stats`, `db_stats` and `GET /api/head/stats` are consequently one
  serializer with one shape, and the plain endpoint's body deserializes into `imbh_head::dto::Stats`
  like the head API's does — which is also how the `db_stats` tool's parse-back is now guaranteed to
  succeed. `imbh-mcp` gains an `imbh-head` dependency (`dto` only) to do it; the feature adds no
  third-party crate to any graph, and none of it reaches the `imbh` facade.

### Changed

- **BREAKING (Docker log-driver plugin): the database is now provisioned by the daemon, not
  bind-mounted from a host path.** `config.json` drops the settable `data` mount and declares
  `/var/lib/imbh` as the plugin's `propagatedMount`, so Docker creates the storage behind it at
  `plugin enable`.

  The old configuration could not be installed without a manual step nobody documented: a bind mount
  needs its source directory to already exist, and a missing bind *source* is the one thing the
  daemon will not create for a plugin. `docker plugin enable` failed with `error mounting
  "/var/lib/imbh" to rootfs … no such file or directory` — after a `plugin set` that had reported
  success, and with no `docker plugin logs` to consult. The plugin could not fix this itself: mounts
  are established before the entrypoint runs, so `imbhd` never got far enough to call the
  `create_dir_all` it already had. It was worst on Docker Desktop, where the path is resolved inside
  the Linux VM and `sudo mkdir` on the Mac or Windows host has no effect on it.

  Install is now a single `docker plugin install` on every daemon, Docker Desktop included, with no
  host directory to create, one fewer permission to grant, and no dependence on Desktop's host file
  sharing — a FUSE-family filesystem that imbh's advisory `flock` and memory-mapped segments have no
  business relying on.

  **Migrating from 0.5.0:** the database moves from the host path you set as `data.source` into
  `/var/lib/docker/plugins/<id>/propagated-mount`; existing logs are not carried over, and the old
  host directory is left untouched for you to keep or delete. **`docker plugin rm` now deletes the
  database with the plugin** — measured, no prompt and no undo — and the database can no longer be
  placed on a different disk, so size `Retention` against the filesystem holding `/var/lib/docker`.
  `docker plugin disable`/`enable`, including the cycle every `docker plugin set` requires, leaves it
  intact. See `docs/DOCKER_LOG_DRIVER.md` "Where the database lives" for backup and restore.
- **Breaking: `GET /stats` and the MCP `db_stats` tool spell a `None` durable LSN as `null` instead
  of `0`.** Zero is not a legal LSN — `imbh::Lsn` is a `NonZero<u64>` — so "nothing is durable yet"
  was indistinguishable from a real watermark to any typed reader, and it is the one part of this
  change a current consumer can see. A consumer that compared the number against a receipt's LSN was
  already correct by accident and stays correct; one that parsed the field as a plain integer must
  now accept `null`.
- **`imbh_head::dto::Stats::durable_lsn` and `dto::TableStats`'s `min_time_unix_nano` /
  `max_time_unix_nano` are serialized as `null` when absent** rather than omitted, now that
  `GET /stats` shares the derive and has always emitted an explicit `null` for an absent per-table
  bound. They keep `#[serde(default)]`, so a payload that omits them still deserializes and older
  peers are unaffected in that direction.

### Fixed

- **Compaction could silently corrupt a day partition whose segments were sealed under different
  promoted-key sets.** `concat_batches` takes columns **positionally** and does not validate them
  against the schema it is handed, and compaction passed it `batches[0].schema()` — the first
  segment's. Changing `DbBuilder::promote(...)` between two seals in the same UTC day therefore gave
  one of three outcomes depending on segment order: a panic (`index out of bounds`) when the first
  segment was wider, **silent** truncation of the later segments' promoted columns when it was
  narrower, or — worst — **silent** concatenation of two differently-named promoted columns into one
  when the widths matched, labelled with whichever name the first segment used. Two of the three
  failed silently and wrote the result back as the merged segment. Compaction now coerces every batch
  read off disk to the table's current canonical schema first. Note this was reachable through a
  documented-as-supported operation: `ARCHITECTURE.md` §6.1 called adding or removing promoted keys
  backward-compatible, which was true of the read path but not the compaction path.

- **The Docker log driver's `--tail 0 -f` could miss a line emitted just before the follow started.**
  The follow watermark jumped to `Timestamp::now()` on the **event** clock, but a record's timestamp
  is when the container emitted the line while ingest lands it up to one batch interval later, so
  event time is not monotone in arrival. The driver now watermarks and follows on `observed_time`,
  which for this driver is dockerd's capture stamp. `--tail N` and full history are unchanged and
  still print in event-time order. See `docs/DOCKER_LOG_DRIVER.md` for the residues this does not
  eliminate — a VRL script can overwrite `.observed_timestamp`, an exact-nanosecond tie is still
  broken once, and `--tail 0` has no uniquely correct cut against a batching store.

- **Typed `MetricsApi::range`/`instant` no longer inflate `sum`/`count` on duplicate metric points**
  under `Duplicates::LastWins`, bringing them into line with PromQL. The surviving point of a
  duplicated instant is chosen by the same total order on the **value** that §10.5.1 already
  specified — never by scan order — so the result stays a pure function of the fetched sample
  multiset. Under every other policy the emitted SQL is unchanged. `Duplicates::ErrorOnRead` (the
  default) still does not *fail* on a duplicate the way PromQL does; that asymmetry is deliberate and
  documented.

## [0.5.0] - 2026-08-05

### Added

- **A duplicate-timestamp policy for metric ingest and PromQL reads: `Duplicates`.** Two metric
  datapoints sharing a series **and** a timestamp have no PromQL meaning, and imbh said so at *read*
  time — one duplicated point made every PromQL query of that metric fail, over every window, for as
  long as the points stayed within retention, while ingest reported success. The diagnostic named no
  metric, no labels and no timestamp, and nothing could delete the offending points.

  One knob, on `DbBuilder::duplicates` and as `IMBH_DUPLICATES` on `imbhd`, with three answers.
  `ErrorOnRead` (the default) keeps the historical behavior, but the new
  `SemanticError::DuplicateTimestamp` names the metric, the label set and the instant, and reaches
  clients as a `400` carrying `dto::KIND_DUPLICATE_TIMESTAMP` — so a head can say "fix the producer"
  rather than suggest the shorter time range that will not isolate it. `LastWins` collapses the
  duplicated instant at read time, degrading one datapoint instead of the whole metric; it is the
  only remedy for points already written, since no ingest-side policy can repair stored data.
  `Reject { recent }` drops the repeat at ingest and finally gives `IngestReceipt::rejected` a
  non-zero value, reported through the HTTP ingest JSON, OTLP/gRPC
  `partial_success.rejected_data_points`, `DbStats::ingest_rejected`, and one `tracing` warning per
  rejecting export.

  The ingest guard is a bounded two-generation `(series_hash_128, timestamp)` set rather than the
  obvious per-series `last_timestamp` map. A `ts <= last_ts` rule is order-sensitive, and because the
  WAL stores the raw OTLP body and replay re-derives the unsealed tail with a guard that starts
  empty, it could reject on replay a point the writer had accepted — data loss. The set rule is
  order-commutative, so the replay guard's key set is always a subset of the writer's and **replay is
  strictly more permissive**: it can never drop a row the writer kept. That also lets the guard sit at
  the decode site rather than under the storage lock, which is the only place the async ingest path
  can report an exact rejection count, and leaves `Storage::ingest_metrics` unchanged. Out-of-order
  and late-arriving points stay accepted, as the storage engine has always allowed. Nothing is
  allocated unless `Reject` is configured; it then costs a fixed ~13 MB at the default lookback, with
  no new dependency in any build (the guard is `std`-only, so the producer-only profile that has no
  DataFusion gains nothing).

- **The Docker log-driver plugin is published, per architecture:
  `ghcr.io/moriyoshi/imbh-log-driver`.** A managed plugin cannot share a tag with an image — its
  manifest points at an `application/vnd.docker.plugin.v1+json` config, so `docker pull` refuses a
  plugin and `docker plugin install` refuses an image — so the plugin gets its own GHCR repository,
  built and pushed by a new `plugin` job in `release.yml`. Managed plugins also have no manifest-list
  support, so each architecture is its own tag (`X.Y.Z-amd64` / `X.Y.Z-arm64`, plus the floating
  `X.Y-<arch>` and `latest-<arch>`); there is deliberately no bare `X.Y.Z`, which would be silently
  wrong for half the users.

### Fixed

- **A metric recorded as both a gauge and a sum made PromQL fail on a well-formed database.** An
  instant selector queries the gauge *and* sum tables and concatenates the results, and the derived
  label set (`service` + `__name__` + the string attributes) does not distinguish the two — so one
  metric name emitted as both instrument kinds produced byte-identical label sets at one timestamp
  and tripped the duplicate-timestamp rejection. No bad producer was required.

### Changed

- **Breaking: `SemanticError` gains a `DuplicateTimestamp(String)` variant and is now
  `#[non_exhaustive]`,** so a future failure mode needing its own payload is additive; match with a
  `_` arm. The existing variants keep their `&'static str` payloads.
- **Breaking: `DbStats` gains `ingest_rejected`,** alongside the existing `ingest_dropped` /
  `ingest_errors` gauges. `imbh_head::dto::Stats` gains the same field as `#[serde(default)]`, which
  keeps the head wire format additive in both directions.

## [0.4.0] - 2026-08-02

### Added

- **The terminal explorer can drive a running `imbhd`: `imbh-tui --url http://host:4318`.** Until now
  the TUI only opened a directory, through `Db::open_read_only` — a view that cannot see the writer's
  *unsealed* buffer, i.e. the most recent telemetry of all. Pointed at a daemon it asks the process
  that owns those rows, so the newest data is on screen; as a side effect the database may now live on
  another machine. `imbh-tui <directory>` is unchanged and still opens in-process.

  The surface is a new published crate, **`imbh-head`** (ARCHITECTURE.md §10.19), sitting below both
  consumers because §12 forbids `imbh-tui` reaching into `imbh-server`. It is three layers:
  `imbh_head::dto` (the wire types — where the facade already has a `serde`-gated type for something,
  `LogQuery` / `LogPage` / `Trace` / `MetricMeta`, the wire *is* that type), `imbh_head::exec` (the
  eleven operations, executed against an open `Db`), and `imbh_head::client` (the HTTP client a remote
  head uses). The load-bearing property is that `exec` is the **single** implementation: `imbhd` calls
  it behind `/api/head/…`, the TUI's local backend calls it in-process, so the query-language
  translation, the evaluation caps, and the trace-window narrowing cannot diverge between the two
  modes. Deliberately *not* folded into `imbh-mcp`: that surface is shaped for a model and lossy by
  design (no paging cursors, no per-sample matrices, no waterfall), and reshaping it for a UI would
  change what every agent sees.

  Row-shaped results (the PromQL/LogQL matrices, the TraceQL matches, a log page, a trace) answer as
  **Arrow IPC**; scalar ones stay JSON. That is soundness, not taste — JSON has no `NaN`/`±Inf` and
  `serde_json` writes all three as `null`, which then fails to read back as an `f64`, and a PromQL
  evaluation produces all three routinely. Anything not row-shaped (paging cursor, scan counters, the
  assembled trace header, the narrowed window start) rides in the IPC schema metadata.

  New public API: the `imbh-head` crate, and `imbh_server::head` with `head::routes() -> Router<Arc<Db>>`
  so a host can mount the head surface alone — a UI's backing daemon with no ingest and no admin
  actions — or leave it out entirely. The endpoints are **read-only** (nothing below `/api/head`
  ingests, flushes, compacts, or applies retention) and, like the rest of `imbhd`, unauthenticated, so
  a real deployment gates the prefix. Footprint is untouched where it is measured: `arrow-ipc` is
  already compiled wherever DataFusion is, and everything `reqwest` pulls (hyper, tower, bytes,
  http-body-util) is already compiled for `imbh-server` — it is new only to the `imbh-tui` binary, and
  neither reaches the `imbh` facade the gate measures. The client is trimmed to plain HTTP/1.1 + JSON:
  no TLS (`imbhd` serves none, so an `https://` URL is refused rather than silently downgraded), no
  http2, no cookies.

- **TUI: Backspace walks up the current screen's drill-down chain**, a separate axis from the `←`/Esc
  visit history. Each screen owns a fixed series — `Metrics catalog → series list → series detail`,
  `Traces → TraceDetail → SpanDetail`, `Logs → LogDetail`, `Overview` alone — and Backspace moves one
  rung outward. The two axes diverge exactly where they should: a trace detail opened by the log→trace
  jump steps *up* to the Traces list, while `←` still returns to the log it came from. The step pushes
  the departed view, so one `←` undoes it.

  `SpanDetail` is the one rung whose parent is not self-contained — it holds a trace id plus a single
  span, not the trace — so the trace is recovered from the retained detail or from a `TraceDetail`
  still on the back stack, and with neither available the step lands on the Traces list rather than an
  empty rung. The waterfall cursor survives `SpanDetail → TraceDetail` so it lands back on the span
  that was open. Intents scoped to the view being left (a pending trace open, the trace focus, the
  metric exemplars) are dropped, so a late waterfall cannot yank you back into the detail you just
  stepped out of. On the Metrics screen the first rung is the **catalog**, which shares
  `Route::Metrics` with the series list and is told apart by an empty query, so the up-step is a
  query-clearing move rather than a route change; the series list used to look like a first view and
  Backspace did nothing there. All four detail hint bars gained a `bksp …` item (and the Metrics
  series list a `bksp catalog`); the global footer did not, since Backspace is inert on list routes
  and advertising a dead key is worse than not advertising it.

- **TUI: a sticky waterfall on the trace detail.** The selected span's scrolled-off ancestors are
  pinned at the top of the pane, so scrolling into a deep trace no longer strands you on a `db.query`
  with no way to see what it hangs off. `s` toggles it (on by default), and the pinned block is capped
  at a third of the viewport, keeping the innermost ancestors. The geometry is a pure function, so it
  is tested without a terminal; it anchors on the *cursor's* ancestor chain rather than the topmost
  visible row, because the latter is not monotone in the pinned count and provably cycles — which
  would flicker as the user holds Down.

  The pinned rows are de-emphasised over three channels rather than one: an explicit `DarkGray`
  foreground (error rows keep `Red`, since a failing ancestor is still worth seeing), a lighter bar
  glyph, and `DIM`. An attribute-only distinction is a bet on terminal support that does not pay off —
  many terminals draw box-drawing characters from a built-in geometry renderer that honours the cell's
  colour but not the faint attribute, so the text dimmed and the bar did not. The last pinned row
  carries an `UNDERLINED` divider, padded to the full pane width (a rule *row* would have cost a
  viewport line out of a pane whose whole problem is being too short).

- **`gen-demo-db --deep-hops N`** (default 5) emits one deep trace per step: a checkout entry chaining
  that many service hops, nested well past what the shallow fixtures reached, with names longer than
  the name column and roughly one in four failing at the innermost `db.query` so an ERROR propagates
  up the pinned ancestor chain.

### Changed

- **Breaking: `imbh_tui::cli::Mode::Tui` carries `source: Source` instead of `path: PathBuf`,** since
  the explorer now takes `--url` as well as a directory. `imbh_tui::run` takes `impl Into<Backend>`
  and still accepts an `Arc<Db>` (via `From<Arc<Db>>`). `imbh-tui`'s command line also accepts `--url`
  wherever it accepted a directory, including under `--mcp-stdio`.

- **TUI: the waterfall's 20-cell name column is flat.** Two removals. Span names are no longer
  indented by depth — nesting is already carried by the pinned ancestor block (walked from the parent
  link, never from a depth counter) and by the bars themselves, so the indent spent name cells saying
  what the pane already said twice over; at depth 8 a name had four readable cells left. And the
  column no longer scrolls horizontally to chase the cursor row: a name that fits is shown whole, one
  that does not is cut with a trailing ellipsis (`...` under `--ascii`, which stays pure ASCII). The
  pane is therefore stateless left-to-right — it renders the same wherever the cursor is, so pinned
  and scrolling rows lay out identically and nothing shifts under the eye on cursor movement. A
  truncated name's tail is one row away in the span summary. The alignment invariant is untouched:
  everything left of the first `|` still sums to a fixed cell count, so the bars line up across rows.

### Fixed

- **The release workflow published an empty, frozen GitHub Release (CD).** `release.yml` did
  `gh release create` and then `gh release upload`, which assumes a mutable Release; GitHub's
  immutable releases freeze one the moment it is *published*, so every upload failed with
  `HTTP 422: Cannot upload assets to an immutable release` — and the obvious recovery, deleting the
  Release and re-tagging, reserves the tag name permanently (see the `[0.3.0]` note below). The job
  now creates a **draft** (mutable, re-runnable, deletable), uploads every archive into it, and only
  then flips `--draft=false`, with an explicit `--latest` so a prerelease cannot displace the stable
  Release. It branches on an existing Release's state — reuse a draft, refuse a published one — and
  annotates a failed create with what a burned tag name means, each message saying plainly not to
  delete anything, because by the time an operator reads it that is the tempting move. The `meta` job
  gained a matching preflight, so an already-published Release aborts the run in seconds rather than
  after five fat-LTO build legs.

- **TUI: Enter on a log detail now opens the trace detail, not the trace list.** The log→trace jump
  (and the metric exemplar→trace jump, which shares the code path) focused the trace and switched to
  the Traces screen, but the intent to open the trace's waterfall was dropped on the way — the screen
  switch and the waterfall fetch both cleared the existing `pending_trace_open` flag — so the jump
  stopped at the correlated list. The intent now rides along with the trace focus and is consumed
  when the waterfall lands. The Traces list the jump routes through is not recorded in the history,
  so one Enter is still undone by one `←`.

## [0.3.0] - 2026-08-01

> **No GitHub Release or `v0.3.0` tag.** The CD run published the Release before uploading its
> assets, which under GitHub's immutable releases froze it empty and reserved the tag name for good;
> the tag was then deleted in an attempt to retry. Everything else shipped normally — all 12 crates
> are on crates.io at 0.3.0 and `ghcr.io/moriyoshi/imbh:0.3.0` is published — but there are no
> downloadable archives for this version, and the heading below links to the release commit rather
> than to a tag. The release workflow now uploads into a draft and publishes last, so this cannot
> recur.

### Added

- **MCP over stdio, from the `imbh-tui` binary.** `imbh-tui --mcp-stdio <db-dir>` serves the same
  Model Context Protocol on stdin/stdout — the transport MCP clients "SHOULD support whenever
  possible", and the one an agent that spawns its own server speaks. No port is bound, nothing needs
  to be running, and the pipe is the authorization:

  ```sh
  claude mcp add imbh -- imbh-tui --mcp-stdio /var/lib/imbh
  ```

  The directory is opened with `Db::open_read_only`, which takes no writer lock, so a session reads
  alongside a live `imbhd` on the same files. What a read-only opener cannot see is that writer's
  unsealed buffer — for which `imbh-tui --mcp-stdio --url 127.0.0.1:4318` forwards each message to
  the daemon's `POST /mcp` instead, synthesizing the header mirror the stateless revision requires
  from the message it is forwarding. The forwarding client is hand-written HTTP/1.1 over
  `std::net::TcpStream`, so it pulls **no HTTP client dependency** into the TUI binary.

  New crate **`imbh-mcp`**, holding the protocol dispatch, the 15 read-only tools, and the stdio
  transport. The module moved there out of `imbh-server` because both transports need it and
  `imbh-tui` may not depend on `imbh-server` (`imbh ← imbh-mcp ← {imbh-server, imbh-tui}`). The
  dispatch is now explicitly transport-aware: `handle(db, bytes, &Transport)`, where the stateless
  revision's `MCP-Protocol-Version` / `Mcp-Method` / `Mcp-Name` header agreement is enforced for
  `Transport::Http` and skipped for `Transport::Stdio`, which has no header channel to agree with.
  No footprint change — `imbh-mcp` is `imbh` plus `serde_json` and `base64`, both already compiled
  under DataFusion (the facade stays at 275 crates).

  `imbh_server::mcp` still resolves (it re-exports the crate), as do
  `imbh_server::{batches_to_json, stats_json, offload}`. `imbh-tui`'s command line also gained
  `--db` (an explicit spelling of the positional directory) and `--help`.

- **`imbhd` serves the Model Context Protocol at `POST /mcp`**, so an agent can search logs, pull
  traces, and query metrics through the same process that ingests them — no Grafana, no datasource
  proxy, no export step. Point a client at `http://127.0.0.1:4318/mcp` (e.g.
  `claude mcp add --transport http imbh http://127.0.0.1:4318/mcp`).

  The 15 tools are **read-only** — `search_logs`, `count_logs`, `log_volume`, `search_traces`,
  `get_trace`, `span_metrics`, `list_metrics`, `metric_series`, `query_metric_range`,
  `query_metric_instant`, `histogram_quantile`, `list_attribute_keys`, `list_attribute_values`,
  `db_stats`, and `query_sql`. Nothing there can ingest, flush, compact, or apply retention.

  Both protocol eras are served: the stateless `2026-07-28` revision (per-request `_meta`,
  `server/discover`, validated `MCP-Protocol-Version`/`Mcp-Method`/`Mcp-Name` header mirror) and the
  `initialize` handshake of `2025-11-25` and earlier. Nothing streams, so responses are single JSON
  bodies and no session id is minted; `GET`/`DELETE /mcp` answer `405`.

  On in the default build, and it adds **no crate** to any dependency graph: it speaks JSON-RPC
  through `serde_json` and Base64 through `base64`, both of which are already compiled under
  DataFusion (via `arrow-json` and `arrow-cast`), so the new direct edges cost nothing — measured
  275 → 275 crates on the `imbh` facade and 293 → 293 on `imbh-server`. Like the rest of `imbhd` the endpoint is
  unauthenticated, but it enforces the transport's DNS-rebinding defence: a browser `Origin` outside
  loopback is refused `403`, widened by the new `IMBH_MCP_ALLOWED_ORIGINS` (comma-separated, or `*`).
  Public API additions: `imbh_server::mcp` and `imbh_server::mcp_allowed_origins`. See
  [`docs/MCP.md`](./docs/MCP.md).

### Changed

- **`imbh-server` now serves HTTP on axum/hyper** instead of its own `std::net`, thread-per-connection
  server. This covers **both** listeners — the TCP server and the Docker logging-driver plugin's Unix
  socket — which share one request path, so body limits, phase deadlines, and `Content-Encoding`
  decoding are identical on both. The crate's hand-rolled HTTP/1.1 parser is gone.

  `imbh-server` is optional and sits *downstream* of the library, so the footprint budget is
  untouched: it is measured on `cargo tree -p imbh`, which stays at **275 crates**. The cost is ~17
  crates in `imbh-server`'s own graph and ~1.4 MiB of `imbhd` binary (31.2 → 32.6 MiB, budget 42 MB).
  `--features grpc` got *cheaper* — tonic 0.14 routes through axum, so hyper/tower/axum used to arrive
  with it; the full-feature graph is unchanged at 310 crates.

  Behaviour that changed, all of it visible to clients:

  - **Keep-alive.** Responses no longer carry `Connection: close`, so an exporter pushing a batch a
    second stops paying a TCP handshake per batch.
  - **A known path with the wrong method is `405`,** not `404`. Unknown paths are still `404`.
  - A header-phase timeout is still answered `408 Request Timeout`; hyper reports that deadline without
    answering it, so the accept loop writes the 408 itself.
  - **`LogDriver.ReadLogs` responses are now `Transfer-Encoding: chunked`** (`docker` feature). The
    plugin used to write frames raw and close the socket. Docker reads this body through Go's
    `net/http`, which un-chunks transparently, so `docker logs` and `docker logs -f` are unaffected; a
    hand-written client that read the old raw stream needs to decode chunked framing. A `docker logs -f`
    whose client stops reading is now abandoned after a bounded stall instead of held open.
  - `IMBH_MAX_CONNECTIONS` defaults to `512`, under the usual 1024 soft `RLIMIT_NOFILE`, so parquet
    and tantivy keep their share of descriptors.

  New public API, additive: `app(db) -> axum::Router` (mount imbh's endpoints in an existing axum
  application), `Limits`, `serve_with_limits_until`, `offload`, `max_body` / `max_connections`, and
  `DEFAULT_MAX_BODY` / `DEFAULT_MAX_CONNECTIONS`. `serve`, `serve_until`, `serve_with_until`, `route`,
  `IoTimeouts`, and the `Shutdown` token keep their signatures.

### Fixed

- **A chunked request body was silently read as empty (`imbh-server`).** The old parser keyed entirely
  off `Content-Length`, so a `Transfer-Encoding: chunked` upload — what Go's `http.Client` sends
  whenever the body is not a sized reader — was read as zero bytes and answered
  `200 {"accepted":0}`: a success status for dropped telemetry. hyper undoes the framing, so the body
  now arrives intact.
- **An unbounded allocation from a forged `Content-Length` (`imbh-server`).** The old parser did
  `vec![0u8; content_length]` straight from the header, before reading a byte, so
  `Content-Length: 10737418240` with no body behind it was a 10 GiB allocation. Bodies are now capped by
  `IMBH_MAX_BODY` (new; default `64MiB`) and an oversized declared length is refused with
  `413 Payload Too Large` without reading the body.
- **Connections were unbounded (`imbh-server`).** The accept loop spawned an OS thread per connection
  with no cap, on both the TCP listener and the plugin socket. Connections are tasks now, bounded by
  `IMBH_MAX_CONNECTIONS` (new; default `512`).

### Added

- **gzip request bodies (`imbh-server`).** `Content-Encoding: gzip` is accepted on every route. The
  OpenTelemetry Collector's `otlphttp` exporter sets `compression: gzip` by default, so a stock
  collector pointed at `imbhd` used to fail every export and had to be reconfigured with
  `compression: none`. The cap in `IMBH_MAX_BODY` is applied to the *inflated* size, so a compression
  bomb is refused on what it expands to rather than on its size on the wire. No new crate: `flate2` was
  already in the graph via parquet.
- **Per-connection deadlines for `imbhd` (`imbh-server`).** A client that connected and said nothing
  held a connection (and a `Db` handle) indefinitely. Two phase deadlines now bound it, with
  deliberately different rules: `IMBH_HEADER_TIMEOUT` (new; default `10s`) caps the request line +
  headers **in total**, and `IMBH_BODY_TIMEOUT` (new; default `30s`) is a **per-read** allowance for the
  body. So a large OTLP body over a slow link still succeeds — the rule is "do not stall", not "do not
  take a while" — while an idle, trickling, or stalled client is answered `408 Request Timeout` and
  disconnected, having ingested nothing. `0` disables either phase.

  New public API, additive: `IoTimeouts` (with `DISABLED`), `io_timeouts`, `DEFAULT_HEADER_TIMEOUT` /
  `DEFAULT_BODY_TIMEOUT`, and `serve_with_until` (`serve` / `serve_until` use `IoTimeouts::default()`).
  The Docker plugin endpoint applies the defaults to its own socket, which also means a `docker logs -f`
  client that vanishes without closing no longer holds its stream open.

- **Signal handling and graceful shutdown for `imbhd` (`imbh-server`).** `SIGINT`/`SIGTERM` (Ctrl-C,
  `docker stop`, systemd, `kill`) now wind the process down instead of killing it: every listener stops
  accepting, in-flight requests get `IMBH_SHUTDOWN_TIMEOUT` (new; default `5s`, `0` to not wait) to
  finish, the Docker plugin's container readers stop and its ingest queue is drained into the DB, and
  `Db::close()` seals the buffer — so `imbhd` exits 0 and the next start replays nothing instead of
  recovering everything since the last seal from the WAL. A **second** signal exits immediately with
  `128 + signum`.

  New public API on the crate, all additive: `imbh_server::Shutdown` (the token — `trigger`, `wait`,
  `is_triggered`, `on_trigger`, `install_signal_handlers`, `drain_timeout`), `serve_until`,
  `docker::serve_plugin_until` / `serve_plugin_with_until`, `grpc::serve_grpc_until` /
  `serve_grpc_blocking_until`, `shutdown_timeout`, and `docker::ingest::Ingestor::shutdown`. The
  existing `serve` / `serve_plugin` / `serve_grpc*` entry points keep their signatures and their
  "serve until the process exits" contract, so a host that drives its own lifecycle can adopt the token
  at its own pace.

  Notes on the implementation: `accept` is **woken**, not polled — each listener registers a waker on
  the token and turns it into a `oneshot` its accept loop selects on, so an idle server costs nothing
  and shutdown is observed immediately. The signal handler does only async-signal-safe work (an atomic
  store plus one byte down a self-pipe); a watcher thread does the rest. Signal handling is Unix-only
  and adds **no crate** to the footprint graph: `libc` (std cannot catch `SIGTERM`) is already there
  via DataFusion, so the gate stays at 275 crates.

## [0.2.0] - 2026-07-30

### Added

- **Prebuilt binaries and a container image on every release (CD).** `imbhd` and `imbh-tui` no longer
  have to be built from source. `.github/workflows/release.yml` now builds both in the release profile
  for five targets — `x86_64`/`aarch64-unknown-linux-gnu` (glibc 2.35 floor, built natively on
  22.04 runners), `aarch64`/`x86_64-apple-darwin`, and `x86_64-pc-windows-msvc` — with the
  `grpc,tracing` feature set (plus `docker` on Linux), smoke-tests each artifact on the runner that
  produced it, and attaches one archive per platform plus a `SHA256SUMS` to the GitHub Release for the
  tag. Each archive carries `LICENSE` and `THIRD-PARTY-NOTICES.txt`. A multi-arch
  (amd64 + arm64) image containing both binaries is published to `ghcr.io/moriyoshi/imbh` as
  `X.Y.Z`, `X.Y`, and `latest`; it copies in the already-built binaries rather than compiling, so the
  arm64 leg costs no emulated fat-LTO build. `workflow_dispatch` runs the whole path as a rehearsal
  that publishes nothing. See README.md "Install the binaries".

- **`docker/Dockerfile` + `scripts/build-image.sh`** for that image, so it is reproducible locally and
  not only in CI: run the script bare and it compiles both binaries for the host architecture with the
  release feature set and builds a single-arch image. The Dockerfile's header states the build-context
  contract that both it and the release workflow satisfy. Distinct from
  `crates/imbh-server/docker-plugin/`, which builds the logging *plugin* rootfs.

- **A flush scheduler with selectable strategies (`FlushPolicy`).** `Maintenance` already chose *who*
  runs the background loop; the new `DbBuilder::flush(FlushPolicy)` chooses *when* it seals the buffer.
  The triggers OR together and are each optional: periodic (`FlushPolicy::periodic(d)`), buffered heap
  (`.at_buffer_bytes(n)`, defaulting to the memory-budget-derived threshold), buffered rows
  (`.at_buffer_rows(n)`), on-disk WAL size (`.at_wal_bytes(n)` — sealing is what lets the WAL be
  reclaimed), and idle (`.after_idle(d)`); `.tick(d)` sets the evaluation cadence and
  `FlushPolicy::manual()` disables automatic sealing entirely. A policy also parses from a spec string
  (`"interval=5s,wal=64MiB"`, or `"manual"`) via `FromStr`. Leaving it unset preserves the previous
  behavior exactly: seal on the `Maintenance` interval and at the byte threshold. See ARCHITECTURE.md
  §5/§10.2.

- **`imbhd` now flushes on its own**, configured by `IMBH_FLUSH` (default `interval=5s`) and
  `IMBH_MAINTENANCE_INTERVAL` (default `60s`, the retention cadence). Previously the reference server
  opened the DB with the library default `Maintenance::Manual`, so **nothing ever sealed** unless an
  operator POSTed `/admin/flush`: rows stayed in the mutable buffer, the WAL was never reclaimed, and
  neither RSS nor disk use was bounded. Both variables are `settable` on the Docker log-driver plugin.
  A malformed spec fails startup rather than silently running a different cadence.

- **`WalMode::Interval(d)` is honored by that scheduler.** It previously fsynced only opportunistically
  on `flush`/`close` (no timer existed), so the default interval mode never delivered its 1s
  durability window on an otherwise idle writer. New `Storage::sync_wal` / `Storage::wal_sync_interval`
  back it; `Storage::flush_gauges` (buffered bytes/rows + idle clock) and `Storage::seal_threshold_bytes`
  expose what the policy's triggers compare against.

- **`imbh-tui`: a full-content trace detail screen, and a per-span drill-down.** The Traces screen
  drew a selected trace's waterfall into a fixed 45% slice of the results area with no scroll offset,
  so any trace deeper than that pane was partly unreachable. Enter on the trace list now opens
  `Route::TraceDetail` — the whole waterfall as a scrolling list with a span cursor, a header
  (trace id, span count, duration, start), and a summary of the cursored span when the area is tall
  enough — and Enter on a waterfall row opens `Route::SpanDetail` with that span's full fields
  (ids/parent, service, kind, status, offset into the trace, the three attribute maps, raw
  events/links). `L` from either correlates Logs by trace id *and* span id, closing the per-span
  drill-down gap. Both follow the existing non-modal detail pattern and cost no extra query: the
  list already materializes the selected trace to draw its preview. The preview pane itself still
  does not scroll, but now reports "Waterfall: N of M spans" instead of silently truncating.

- **`imbh-server`: a Docker logging-driver plugin**, behind the new optional, off-by-default
  `docker` feature (Unix only). `imbhd --features docker` serves the `docker.logdriver/1.0` plugin
  API on a Unix socket, so `docker run --log-driver imbh` writes a container's stdout/stderr
  straight into the embedded database — queryable with SQL, `matches()` full-text search, and the
  typed logs API — while `docker logs` (history, `--tail`, `--since`/`--until`, `-f`) is served back
  out of stored rows. Container identity becomes OTel resource attributes (`container.id`,
  `container.name`, `container.image.*`, `container.runtime`, plus `--log-opt labels=`/`env=`
  selections); stdout/stderr map to configurable severities and the `log.iostream` attribute; lines
  Docker splits are reassembled into one record. The endpoint is inert unless
  `IMBH_DOCKER_PLUGIN_SOCKET` names a socket. Adds **no crate** to the dependency graph. Packaging
  lives in `crates/imbh-server/docker-plugin/`; see
  [docs/DOCKER_LOG_DRIVER.md](./docs/DOCKER_LOG_DRIVER.md) and ARCHITECTURE.md §10.16.

- **`imbhd` listen addresses are configurable by environment**, and individually disableable.
  `IMBH_LISTEN_ADDR` and `IMBH_GRPC_LISTEN_ADDR` back the existing positional arguments (argument >
  environment > default); an **empty** value opens no socket for that transport. This is what lets a
  managed Docker plugin retune its endpoints with `docker plugin set` -- a plugin's entrypoint
  arguments are frozen in its `config.json` -- and what lets an operator run the log driver with no
  network port at all. `main` now runs every configured endpoint on its own thread and parks on all
  of them, so HTTP, gRPC, and the plugin socket are independently optional.

### Fixed

- **`THIRD-PARTY-NOTICES.txt` did not cover the binaries actually distributed.** It was generated for
  `imbh-server` with *default* features, so it attributed none of the tonic/hyper/h2/tower subtree
  that the `grpc` feature links, nothing from `tracing-subscriber`, and nothing of `imbh-tui`'s
  ratatui/crossterm/rand subtree -- while README.md "License" promises those notices ship with every
  binary distribution (Apache-2.0 §4(d)). `scripts/gen-notices.sh` now generates across the whole
  workspace with all features for every published target (267 Apache-2.0 / 94 MIT crates, up from
  210 / 59), and the file ships inside every release archive and in the image at
  `/usr/share/doc/imbh/`.

- **The license gate only ever vetted the host target with default features.** `deny.toml`'s `[graph]`
  now sets `all-features = true` and lists all six shipping targets, so the `grpc`/`docker` subtrees
  and target-specific dependencies (`windows-sys`, `core-foundation`, ...) are covered. This found no
  violations, but the previous configuration could not have found any.

- **Docker log driver: `docker logs -f` dropped the first line.** When the history query came back
  empty, follow mode set its watermark to the wall clock and then asked only for records newer than
  that instant -- but a record's timestamp is when the *container emitted* the line, while ingest
  lands it up to one batch interval later, so lines already emitted and not yet stored were skipped
  permanently. `docker logs -f` on a freshly started container hit this every time. The watermark now
  stays at the request's lower bound until something has actually been written (`--tail 0` still
  jumps to the present, which is that flag's defined semantic). Found by running the plugin against a
  real `dockerd`.

- **The plugin rootfs image could not be built in a working checkout.** Its Dockerfile builds from
  the repository root, so `COPY . .` pulled in `target/` and `.agents-workspace/` -- hundreds of
  gigabytes of build artifacts. Docker transfers the whole context before the first instruction, so
  the build appeared to hang rather than fail. Added a root `.dockerignore`; the context drops from
  614 GB to 4.8 MB.

## [0.1.1] - 2026-07-28

### Changed

- **Every GitHub Actions `uses:` is pinned to a 40-hex commit SHA** (with a trailing `# vX.Y.Z`
  comment) across `ci.yml`, `release.yml`, and `soak.yml`, so a moving tag can no longer change what
  CI — and therefore the release path — executes. The actions were upgraded to their current
  releases at the same time (`actions/checkout` v4 -> v7.0.1, `actions/upload-artifact` v4 -> v7.0.1,
  `Swatinem/rust-cache` v2 -> v2.9.1, `taiki-e/install-action` v2 -> v2.85.0); `dtolnay/rust-toolchain`
  has no usable version tag, so it is pinned to the `stable` branch head with an explicit
  `toolchain: stable` on every step — that freezes the action, not the toolchain.

### Fixed

- **Windows: every on-disk `Db::open` failed** with `storage error: WAL dir fsync: Access is denied.
  (os error 5)`. The durability path fsync'd a directory by opening it as a `File` — a POSIX idiom
  Windows rejects — so no on-disk database could be opened at all on that platform (in-memory was
  unaffected). Both call sites are now compiled out on Windows: the WAL segment create/rotate
  (`imbh-storage`'s `wal.rs`) and the seal/manifest rename (`imbh-storage`'s `lib.rs`), matching what
  SQLite, LMDB, and RocksDB do. File-content durability is unchanged; see ARCHITECTURE.md §7
  "Directory fsync (platform note)" for what is assumed rather than enforced on NTFS. A
  `windows-latest` CI job now guards the on-disk path. ([#3](https://github.com/moriyoshi/imbh/issues/3))

## [0.1.0] - 2026-07-24

### Added

- Initial public workspace: the `imbh` facade plus `imbh-core`, `imbh-otlp`, `imbh-storage`,
  `imbh-index`, `imbh-query`, `imbh-proto`, `imbh-server` (the `imbhd` reference server),
  `imbh-tracing`, `imbh-otel-exporter`, `imbh-lgtm`, and `imbh-tui`. Milestones M0–M6 complete.
  All 12 crates published to crates.io (`imbh-test-support` is dev-only and stays unpublished).

<!-- next-url -->
[0.10.0]: https://github.com/moriyoshi/imbh/releases/tag/v0.10.0
[0.9.0]: https://github.com/moriyoshi/imbh/releases/tag/v0.9.0
[0.8.0]: https://github.com/moriyoshi/imbh/releases/tag/v0.8.0
[0.7.0]: https://github.com/moriyoshi/imbh/releases/tag/v0.7.0
[0.6.2]: https://github.com/moriyoshi/imbh/releases/tag/v0.6.2
[0.6.1]: https://github.com/moriyoshi/imbh/releases/tag/v0.6.1
[0.6.0]: https://github.com/moriyoshi/imbh/releases/tag/v0.6.0
[0.5.0]: https://github.com/moriyoshi/imbh/releases/tag/v0.5.0
[0.4.0]: https://github.com/moriyoshi/imbh/releases/tag/v0.4.0
[0.3.0]: https://github.com/moriyoshi/imbh/commit/07b72dd7e05f2320afcf573e0ff4e4766b9f0ec0
[0.2.0]: https://github.com/moriyoshi/imbh/releases/tag/v0.2.0
[0.1.1]: https://github.com/moriyoshi/imbh/releases/tag/v0.1.1
[0.1.0]: https://github.com/moriyoshi/imbh/releases/tag/v0.1.0
