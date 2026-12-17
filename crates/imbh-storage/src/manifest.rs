//! Manifest IO (ARCHITECTURE.md §7): an **append-only delta log with a compacted checkpoint**,
//! replacing the M0 whole-file rewrite.
//!
//! On-disk layout, per DB directory:
//!
//! - `CURRENT` — a tiny text file naming the active manifest log (`MANIFEST-<NNNNNN>`). It is the
//!   single atomically-updated pointer: written temp → fsync → rename → fsync-dir, so a reader always
//!   reads a whole old or whole new name, never a torn one.
//! - `MANIFEST-<NNNNNN>` — an append-only log of **framed** records `| len(4) | xxh3(8) | payload |`.
//!   The first frame is a **checkpoint** (a `reset` edit carrying the full segment set + watermark);
//!   each later frame is a small **delta** (segments added/removed since, + an optional new
//!   watermark). Reconstructing the manifest = replay the frames in order. Frame scanning stops at the
//!   first torn/checksum-failing frame — a crash mid-append simply drops that (not-yet-durable) edit,
//!   exactly like the WAL.
//!
//! Why this shape. A seal now appends O(new segments) bytes instead of rewriting O(total segments);
//! the log is periodically folded back into a fresh single-frame checkpoint (a **roll**) once it
//! grows past [`CHECKPOINT_BYTES`], bounding both file size and reopen-replay cost. `CURRENT` +
//! per-number log files make a roll atomic to readers: a reader resolves `CURRENT`, replays that one
//! log, and — if the writer rolled and unlinked it mid-read — re-resolves `CURRENT` (the new log's
//! checkpoint already contains everything the old log held). Durability ordering is unchanged: an edit
//! is fsync'd before the writer reclaims the WAL frames or deletes the segment files it supersedes.
//!
//! **A damaged log is an error, never an empty database.** Every log the writer creates starts with a
//! checkpoint frame and is fsync'd before `CURRENT` names it, so a log with no intact first frame, a
//! first frame that is not a checkpoint, or a damaged frame *followed by more data* cannot come from a
//! crash — only from damage. Replaying such a log as "whatever frames survived" would hand open an
//! empty (or truncated) segment set, and open's orphan sweep would then delete every segment file the
//! lost edits named. So replay refuses it, and open fails before touching anything. The only tolerated
//! damage is a **torn tail**: a final frame that runs past end-of-file, ends exactly at it, or is
//! followed only by zero bytes — the shapes a crash mid-append leaves. The writer never appends after
//! a torn tail (it rolls to a fresh checkpoint instead), so later edits cannot hide behind one.
//!
//! **On-disk format version.** A checkpoint may carry a `V\t<n>` record naming the on-disk format of
//! the whole database directory (manifest, WAL, segment layout). Absent means format 1 — every
//! database written up to and including this build. A build refuses a database whose format is newer
//! than [`FORMAT_VERSION`]; builds from before the record existed refuse it too, because they reject
//! any manifest record they do not know. The record is written only once the format moves past 1, so
//! a format-1 database stays openable by older releases.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::fmt::Write as _;
use std::fs::{File, OpenOptions};
use std::io::Write as _;
use std::path::{Path, PathBuf};

use imbh_core::{Error, Result, SegmentRef, Table};

use crate::{fsync_dir, table_from_manifest_name};

/// The `CURRENT` pointer filename.
const CURRENT_FILE: &str = "CURRENT";
/// The pre-v2 whole-file manifest filename — read (and migrated) once, on the first v2 open.
const LEGACY_FILE: &str = "MANIFEST";
/// Fold the delta log into a fresh checkpoint once it reaches this size. 256 KiB (~5k segment edits at
/// ~50 B/line) keeps reopen-replay fast while making a roll rare relative to seals.
const CHECKPOINT_BYTES: u64 = 1 << 18;
/// Fixed frame header: len(4) + xxh3(8).
const HEADER: usize = 4 + 8;
/// Bound on how many times a reader re-resolves `CURRENT` when a roll unlinks the log mid-read.
const CURRENT_READ_TRIES: usize = 6;

/// The on-disk format this build writes, and the newest it will open (see the module docs). Bump it —
/// which makes every checkpoint carry a `V` record — whenever a change to the manifest, WAL, or
/// directory layout would be misread by an older build.
pub const FORMAT_VERSION: u32 = 1;

/// Reconstructed manifest state: per-table sealed-segment lists (insertion order) + the watermark.
/// The same shape the M0 whole-file manifest produced; `imbh-storage` seeds its in-RAM segment lists
/// from it on open and drives reader snapshots from it.
#[derive(Debug, Default, Clone)]
pub(crate) struct Manifest {
    pub logs: Vec<SegmentRef>,
    pub spans: Vec<SegmentRef>,
    pub metrics: BTreeMap<Table, Vec<SegmentRef>>,
    pub watermark: u64,
}

/// A borrowed view of the writer's current in-RAM state to persist — passed to [`ManifestWriter::persist`]
/// so it can diff against the last-persisted [`Manifest`] and emit only the delta.
pub(crate) struct ManifestView<'a> {
    pub logs: &'a [SegmentRef],
    pub spans: &'a [SegmentRef],
    pub metrics: &'a BTreeMap<Table, Vec<SegmentRef>>,
    pub watermark: u64,
}

impl ManifestView<'_> {
    fn to_manifest(&self) -> Manifest {
        Manifest {
            logs: self.logs.to_vec(),
            spans: self.spans.to_vec(),
            metrics: self.metrics.clone(),
            watermark: self.watermark,
        }
    }
}

/// One manifest edit. A checkpoint is `reset = true` with every current segment in `added`; a delta
/// carries just the change. Applied in order: `reset` clears, then `watermark`, then `removed`, then
/// `added` (so a compaction's source-drops precede its merged-adds).
#[derive(Default)]
struct Edit {
    /// The on-disk format a checkpoint declares (`V` record); `None` means format 1.
    format: Option<u32>,
    reset: bool,
    watermark: Option<u64>,
    added: Vec<(Table, SegmentRef)>,
    removed: Vec<(Table, String)>,
}

impl Edit {
    fn is_empty(&self) -> bool {
        self.format.is_none()
            && !self.reset
            && self.watermark.is_none()
            && self.added.is_empty()
            && self.removed.is_empty()
    }
}

fn manifest_name(num: u64) -> String {
    format!("MANIFEST-{num:06}")
}

/// `logs`/`spans`/`metrics_*` name → [`Table`] (the inverse of [`Table::as_str`]).
fn name_to_table(s: &str) -> Option<Table> {
    match s {
        "logs" => Some(Table::Logs),
        "spans" => Some(Table::Spans),
        other => table_from_manifest_name(other),
    }
}

/// `&mut` the list a table's segments live in, creating the metric entry on demand.
fn list_mut(m: &mut Manifest, table: Table) -> &mut Vec<SegmentRef> {
    match table {
        Table::Logs => &mut m.logs,
        Table::Spans => &mut m.spans,
        t => m.metrics.entry(t).or_default(),
    }
}

// ── framing ──────────────────────────────────────────────────────────────────────────────

fn frame(payload: &[u8]) -> Vec<u8> {
    let ck = xxhash_rust::xxh3::xxh3_64(payload);
    let mut f = Vec::with_capacity(HEADER + payload.len());
    f.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    f.extend_from_slice(&ck.to_le_bytes());
    f.extend_from_slice(payload);
    f
}

/// The intact frames of a manifest log, and where they end.
struct Scan<'a> {
    frames: Vec<&'a [u8]>,
    /// Byte length of the intact prefix. Less than the file length exactly when the log has a torn
    /// tail, which the writer must not append after.
    valid_len: usize,
}

/// Intact frame payloads from a manifest log's bytes, in order, stopping at a **torn tail** — a final
/// frame that runs past end-of-file, ends exactly at it with a bad checksum, or is followed only by
/// zero bytes (the shapes a crash mid-append leaves). A damaged frame with real data after it cannot
/// come from a crash, so it is reported as `Err(offset)` instead of silently dropping everything that
/// follows it.
fn scan_frames(bytes: &[u8]) -> std::result::Result<Scan<'_>, usize> {
    let mut frames = Vec::new();
    let mut pos = 0usize;
    while pos < bytes.len() {
        let torn = || bytes[pos..].iter().all(|&b| b == 0);
        if pos + HEADER > bytes.len() {
            break; // short header: torn tail
        }
        let len = u32::from_le_bytes(bytes[pos..pos + 4].try_into().unwrap()) as usize;
        let ck = u64::from_le_bytes(bytes[pos + 4..pos + 12].try_into().unwrap());
        let start = pos + HEADER;
        let end = match start.checked_add(len) {
            Some(e) if e <= bytes.len() => e,
            _ => break, // frame runs past EOF: torn tail
        };
        let payload = &bytes[start..end];
        if xxhash_rust::xxh3::xxh3_64(payload) != ck {
            if end == bytes.len() || torn() {
                break; // the last frame, or zero fill after a crash: torn tail
            }
            return Err(pos);
        }
        frames.push(payload);
        pos = end;
    }
    Ok(Scan {
        frames,
        valid_len: pos.min(bytes.len()),
    })
}

// ── edit codec (payload text) ────────────────────────────────────────────────────────────

fn encode_edit(e: &Edit) -> Vec<u8> {
    let mut s = String::new();
    // First, so a build that does not know a newer format stops here rather than on a record it
    // cannot parse further down.
    if let Some(v) = e.format {
        let _ = writeln!(s, "V\t{v}");
    }
    if e.reset {
        s.push_str("R\n");
    }
    if let Some(w) = e.watermark {
        let _ = writeln!(s, "W\t{w}");
    }
    for (t, path) in &e.removed {
        let _ = writeln!(s, "-\t{}\t{}", t.as_str(), path);
    }
    for (t, seg) in &e.added {
        let _ = writeln!(
            s,
            "+\t{}\t{}\t{}\t{}\t{}",
            t.as_str(),
            seg.relative_path,
            seg.min_time_unix_nano,
            seg.max_time_unix_nano,
            seg.rows
        );
    }
    s.into_bytes()
}

fn decode_edit(payload: &[u8]) -> Result<Edit> {
    let text = std::str::from_utf8(payload)
        .map_err(|_| Error::corrupt_manifest(None, "non-UTF-8 manifest frame"))?;
    let mut e = Edit::default();
    for (i, line) in text.lines().enumerate() {
        if line.is_empty() {
            continue;
        }
        let mut p = line.split('\t');
        let corrupt = |what: &str| Error::corrupt_manifest(Some(i + 1), what.to_owned());
        match p.next() {
            Some("V") => {
                let v = p
                    .next()
                    .and_then(|x| x.parse::<u32>().ok())
                    .ok_or_else(|| corrupt("invalid format version"))?;
                if v > FORMAT_VERSION {
                    return Err(Error::unsupported_format(v, FORMAT_VERSION));
                }
                e.format = Some(v);
            }
            Some("R") => e.reset = true,
            Some("W") => {
                let w = p
                    .next()
                    .and_then(|x| x.parse::<u64>().ok())
                    .ok_or_else(|| corrupt("invalid watermark"))?;
                e.watermark = Some(w);
            }
            Some("+") => {
                let table = p
                    .next()
                    .and_then(name_to_table)
                    .ok_or_else(|| corrupt("invalid add: table"))?;
                let path = p.next().ok_or_else(|| corrupt("invalid add: path"))?;
                let min = p
                    .next()
                    .and_then(|x| x.parse::<i64>().ok())
                    .ok_or_else(|| corrupt("invalid add: min_time"))?;
                let max = p
                    .next()
                    .and_then(|x| x.parse::<i64>().ok())
                    .ok_or_else(|| corrupt("invalid add: max_time"))?;
                let rows = p
                    .next()
                    .and_then(|x| x.parse::<u64>().ok())
                    .ok_or_else(|| corrupt("invalid add: rows"))?;
                e.added.push((
                    table,
                    SegmentRef {
                        relative_path: path.to_owned(),
                        min_time_unix_nano: min,
                        max_time_unix_nano: max,
                        rows,
                    },
                ));
            }
            Some("-") => {
                let table = p
                    .next()
                    .and_then(name_to_table)
                    .ok_or_else(|| corrupt("invalid remove: table"))?;
                let path = p.next().ok_or_else(|| corrupt("invalid remove: path"))?;
                e.removed.push((table, path.to_owned()));
            }
            _ => return Err(corrupt("unknown manifest record")),
        }
    }
    Ok(e)
}

fn apply_edit(m: &mut Manifest, e: Edit) {
    if e.reset {
        *m = Manifest::default();
    }
    if let Some(w) = e.watermark {
        m.watermark = w;
    }
    for (t, path) in e.removed {
        list_mut(m, t).retain(|s| s.relative_path != path);
        // Match the writer's pruned map: an emptied metric table carries no key.
        if let Table::Logs | Table::Spans = t {
        } else if m.metrics.get(&t).is_some_and(Vec::is_empty) {
            m.metrics.remove(&t);
        }
    }
    for (t, seg) in e.added {
        list_mut(m, t).push(seg);
    }
}

fn checkpoint_edit(state: &Manifest) -> Edit {
    let mut added = Vec::new();
    for s in &state.logs {
        added.push((Table::Logs, s.clone()));
    }
    for s in &state.spans {
        added.push((Table::Spans, s.clone()));
    }
    for (t, segs) in &state.metrics {
        for s in segs {
            added.push((*t, s.clone()));
        }
    }
    Edit {
        // Format 1 is the implicit default and is left unstamped, so older releases (which reject
        // unknown records) can still open a format-1 database.
        format: (FORMAT_VERSION > 1).then_some(FORMAT_VERSION),
        reset: true,
        watermark: Some(state.watermark),
        added,
        removed: Vec::new(),
    }
}

// ── diff (last-persisted → new) ──────────────────────────────────────────────────────────

fn diff_table(table: Table, old: &[SegmentRef], new: &[SegmentRef], edit: &mut Edit) {
    let new_paths: HashSet<&str> = new.iter().map(|s| s.relative_path.as_str()).collect();
    let old_paths: HashSet<&str> = old.iter().map(|s| s.relative_path.as_str()).collect();
    for s in old {
        if !new_paths.contains(s.relative_path.as_str()) {
            edit.removed.push((table, s.relative_path.clone()));
        }
    }
    for s in new {
        if !old_paths.contains(s.relative_path.as_str()) {
            edit.added.push((table, s.clone()));
        }
    }
}

fn diff(old: &Manifest, new: &ManifestView) -> Edit {
    let mut e = Edit::default();
    if new.watermark != old.watermark {
        e.watermark = Some(new.watermark);
    }
    diff_table(Table::Logs, &old.logs, new.logs, &mut e);
    diff_table(Table::Spans, &old.spans, new.spans, &mut e);
    let mut keys: BTreeSet<Table> = old.metrics.keys().copied().collect();
    keys.extend(new.metrics.keys().copied());
    for t in keys {
        let o = old.metrics.get(&t).map(Vec::as_slice).unwrap_or(&[]);
        let n = new.metrics.get(&t).map(Vec::as_slice).unwrap_or(&[]);
        diff_table(t, o, n, &mut e);
    }
    e
}

// ── low-level file IO ────────────────────────────────────────────────────────────────────

/// Write a manifest log file holding one frame: temp → fsync → rename, so a numbered log is only
/// ever visible complete. (A reader that finds no `CURRENT` falls back to the newest numbered log —
/// see [`newest_intact_log`] — and must not catch one half-written.) The rename is made durable by
/// the directory fsync in the [`write_current`] that always follows.
fn write_manifest_file(path: &Path, frame_bytes: &[u8]) -> Result<()> {
    let tmp = path.with_extension("tmp");
    let io = |e| Error::storage_io(Some(tmp.clone()), e);
    {
        let mut f = File::create(&tmp).map_err(io)?;
        f.write_all(frame_bytes).map_err(io)?;
        f.sync_all().map_err(io)?;
    }
    std::fs::rename(&tmp, path).map_err(|e| Error::storage_io(Some(path.to_path_buf()), e))?;
    Ok(())
}

/// Atomically point `CURRENT` at `name`: temp → fsync → rename → fsync-dir.
fn write_current(dir: &Path, name: &str) -> Result<()> {
    let tmp = dir.join(format!("{CURRENT_FILE}.tmp"));
    let final_path = dir.join(CURRENT_FILE);
    {
        let mut f = File::create(&tmp).map_err(|e| Error::storage_io(Some(tmp.clone()), e))?;
        f.write_all(format!("{name}\n").as_bytes())
            .map_err(|e| Error::storage_io(Some(tmp.clone()), e))?;
        f.sync_all()
            .map_err(|e| Error::storage_io(Some(tmp.clone()), e))?;
    }
    std::fs::rename(&tmp, &final_path)
        .map_err(|e| Error::storage_io(Some(final_path.clone()), e))?;
    fsync_dir(dir)?;
    Ok(())
}

/// Resolve `CURRENT` → the active manifest number, or `None` if there is no v2 manifest yet.
fn read_current(dir: &Path) -> Result<Option<u64>> {
    match std::fs::read_to_string(dir.join(CURRENT_FILE)) {
        Ok(s) => {
            let name = s.trim();
            let num = name
                .strip_prefix("MANIFEST-")
                .and_then(|d| d.parse::<u64>().ok())
                .ok_or_else(|| {
                    Error::corrupt_manifest(None, format!("invalid CURRENT: {name:?}"))
                })?;
            Ok(Some(num))
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(Error::open_ctx("read CURRENT", e)),
    }
}

/// A replayed manifest log.
struct Replayed {
    manifest: Manifest,
    /// The log ends in a torn frame (see [`scan_frames`]); the writer must roll rather than append.
    torn_tail: bool,
    /// File length, for the writer's roll accounting.
    file_len: u64,
}

/// Replay one manifest log into a [`Manifest`]. `Ok(None)` if the file is gone (raced a roll's unlink).
///
/// **Strict.** A log that yields no intact frame, whose first frame is not a checkpoint, or that has a
/// damaged frame followed by more data is an error ([`Error::corrupt_manifest`]), never an empty or
/// truncated manifest — see the module docs for why that distinction is the difference between a
/// failed open and a deleted database.
fn replay(dir: &Path, num: u64) -> Result<Option<Replayed>> {
    let name = manifest_name(num);
    let bytes = match std::fs::read(dir.join(&name)) {
        Ok(b) => b,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(Error::open_ctx("read manifest log", e)),
    };
    let corrupt = |detail: String| {
        Error::corrupt_manifest(
            None,
            format!("{name}: {detail}; refusing to open (no file was changed)"),
        )
    };
    let scan = scan_frames(&bytes).map_err(|off| {
        corrupt(format!(
            "damaged frame at byte {off} is followed by more data, so it is not a torn tail"
        ))
    })?;
    if scan.frames.is_empty() {
        return Err(corrupt(if bytes.is_empty() {
            "the log is empty".to_owned()
        } else {
            format!("no intact checkpoint frame in {} bytes", bytes.len())
        }));
    }
    let mut m = Manifest::default();
    for (i, payload) in scan.frames.iter().enumerate() {
        let edit = decode_edit(payload)?;
        if i == 0 && !edit.reset {
            return Err(corrupt("the first frame is not a checkpoint".to_owned()));
        }
        apply_edit(&mut m, edit);
    }
    Ok(Some(Replayed {
        manifest: m,
        torn_tail: scan.valid_len < bytes.len(),
        file_len: bytes.len() as u64,
    }))
}

/// `MANIFEST-<n>` → `n`, for exact log names only.
fn parse_manifest_name(name: &str) -> Option<u64> {
    let digits = name.strip_prefix("MANIFEST-")?;
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    digits.parse().ok()
}

/// `CURRENT` is missing but numbered logs exist: the newest one that replays cleanly, if any.
///
/// The writer creates a log, fsyncs it, and only then points `CURRENT` at it, so a missing `CURRENT`
/// beside a numbered log is either a crash between those two steps on a fresh database (the log is
/// complete and was about to be committed) or a `CURRENT` lost to damage. Either way the newest intact
/// log is the right state — and treating the database as empty instead would let open's orphan sweep
/// delete every segment that log names. `Ok(None)` when there are no numbered logs (a fresh or legacy
/// database); an error when there are some but none of them replays.
fn newest_intact_log(dir: &Path) -> Result<Option<u64>> {
    let mut nums: Vec<u64> = match std::fs::read_dir(dir) {
        Ok(entries) => entries
            .flatten()
            .filter_map(|e| parse_manifest_name(e.file_name().to_str()?))
            .collect(),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(Error::open_ctx("list manifest logs", e)),
    };
    nums.sort_unstable_by(|a, b| b.cmp(a));
    let mut first_err = None;
    for num in nums {
        match replay(dir, num) {
            Ok(Some(_)) => return Ok(Some(num)),
            Ok(None) => {}
            Err(e) => {
                first_err.get_or_insert(e);
            }
        }
    }
    match first_err {
        Some(e) => Err(e),
        None => Ok(None),
    }
}

/// The active manifest number: `CURRENT` when present, else the newest intact numbered log (see
/// [`newest_intact_log`]). The flag says whether `CURRENT` had to be recovered.
fn resolve_current(dir: &Path) -> Result<Option<(u64, bool)>> {
    if let Some(num) = read_current(dir)? {
        return Ok(Some((num, false)));
    }
    Ok(newest_intact_log(dir)?.map(|num| (num, true)))
}

// ── legacy (pre-v2 whole-file MANIFEST) ──────────────────────────────────────────────────

/// Parse the M0 whole-file manifest (`#watermark N` + `<table>\t<path>\t<min>\t<max>\t<rows>` lines).
fn load_legacy(path: &Path) -> Result<Manifest> {
    let mut m = Manifest::default();
    let text = std::fs::read_to_string(path).map_err(|e| Error::open_ctx("read manifest", e))?;
    for (lineno, line) in text.lines().enumerate() {
        if line.is_empty() {
            continue;
        }
        if let Some(rest) = line.strip_prefix("#watermark ") {
            m.watermark = rest
                .trim()
                .parse()
                .map_err(|_| Error::corrupt_manifest(Some(lineno + 1), "invalid watermark"))?;
            continue;
        }
        let parts: Vec<&str> = line.split('\t').collect();
        if parts.len() != 5 {
            return Err(Error::corrupt_manifest(
                Some(lineno + 1),
                "expected 5 fields",
            ));
        }
        let parse = |s: &str, what: &str| -> Result<i64> {
            s.parse::<i64>()
                .map_err(|_| Error::corrupt_manifest(Some(lineno + 1), format!("invalid {what}")))
        };
        let seg = SegmentRef {
            relative_path: parts[1].to_owned(),
            min_time_unix_nano: parse(parts[2], "min_time")?,
            max_time_unix_nano: parse(parts[3], "max_time")?,
            rows: parts[4]
                .parse::<u64>()
                .map_err(|_| Error::corrupt_manifest(Some(lineno + 1), "invalid rows"))?,
        };
        let table = name_to_table(parts[0]).ok_or_else(|| {
            Error::corrupt_manifest(Some(lineno + 1), format!("unknown table `{}`", parts[0]))
        })?;
        list_mut(&mut m, table).push(seg);
    }
    Ok(m)
}

// ── public entry points ──────────────────────────────────────────────────────────────────

/// Open the manifest for a **writer**: resolve `CURRENT` and replay it, migrating a legacy whole-file
/// `MANIFEST` on first sight. Returns the reconstructed state plus a [`ManifestWriter`] positioned to
/// append further edits. `active_num()` on the writer names the live log for orphan cleanup.
pub(crate) fn open(dir: &Path) -> Result<(Manifest, ManifestWriter)> {
    if let Some((num, recovered)) = resolve_current(dir)? {
        let replayed = replay(dir, num)?.ok_or_else(|| {
            Error::corrupt_manifest(None, "CURRENT names a manifest log that does not exist")
        })?;
        if recovered {
            // Restore the pointer before anything else relies on it (orphan cleanup keeps only the
            // log it names).
            write_current(dir, &manifest_name(num))?;
        }
        let manifest = replayed.manifest;
        let writer = ManifestWriter {
            dir: dir.to_path_buf(),
            current_num: num,
            log_bytes: replayed.file_len,
            // Never append after a torn tail: a later reader would stop at the torn frame and lose
            // the appended edit. Roll to a fresh checkpoint on the next persist instead.
            needs_checkpoint: replayed.torn_tail,
            last: manifest.clone(),
        };
        return Ok((manifest, writer));
    }
    // No v2 manifest. Migrate a legacy whole-file MANIFEST if present, else start empty.
    let legacy = dir.join(LEGACY_FILE);
    let mut writer = ManifestWriter {
        dir: dir.to_path_buf(),
        current_num: 0, // 0 = not yet materialized; the first persist writes MANIFEST-000001
        log_bytes: 0,
        needs_checkpoint: false,
        last: Manifest::default(),
    };
    if legacy.exists() {
        let state = load_legacy(&legacy)?;
        // Materialize v2 (durable) *before* unlinking the legacy file — a crash in between must never
        // lose the manifest.
        writer.write_checkpoint(&state, 1)?;
        let _ = std::fs::remove_file(&legacy);
        return Ok((state, writer));
    }
    Ok((Manifest::default(), writer))
}

/// Read the manifest for a **reader** (no writer state). Resolves `CURRENT` and replays it, tolerating
/// a concurrent roll: if the named log was unlinked mid-read, re-resolve `CURRENT` (the newer log's
/// checkpoint holds everything the old one did) and retry, bounded. A legacy whole-file `MANIFEST` is
/// read as-is (a reader never migrates).
pub(crate) fn read(dir: &Path) -> Result<Manifest> {
    for _ in 0..CURRENT_READ_TRIES {
        match resolve_current(dir)? {
            Some((num, _)) => match replay(dir, num)? {
                Some(r) => return Ok(r.manifest),
                None => continue, // roll unlinked it; re-resolve CURRENT
            },
            None => {
                let legacy = dir.join(LEGACY_FILE);
                if legacy.exists() {
                    return load_legacy(&legacy);
                }
                return Ok(Manifest::default());
            }
        }
    }
    Err(Error::storage_msg(
        "manifest read: CURRENT kept moving (writer rolling continuously)",
    ))
}

/// Write a fresh, self-contained v2 manifest (one checkpoint frame + `CURRENT`) into `dir` from
/// `view` — used by `Storage::snapshot` so the snapshot directory opens like any other DB.
pub(crate) fn write_fresh(dir: &Path, view: ManifestView) -> Result<()> {
    let mut w = ManifestWriter {
        dir: dir.to_path_buf(),
        current_num: 0,
        log_bytes: 0,
        needs_checkpoint: false,
        last: Manifest::default(),
    };
    w.write_checkpoint(&view.to_manifest(), 1)
}

/// Append-only writer over a DB directory's manifest. Diffs each persist against the last-persisted
/// state and appends only the delta, rolling to a fresh checkpoint once the log grows past
/// [`CHECKPOINT_BYTES`].
pub(crate) struct ManifestWriter {
    dir: PathBuf,
    /// Active `MANIFEST-<num>` (0 = none materialized yet).
    current_num: u64,
    /// Bytes in the active log (drives the roll decision).
    log_bytes: u64,
    /// The active log must not be appended to — it ends in a torn frame (found at open) or a failed
    /// append may have left a partial one — so the next persist rolls to a fresh checkpoint.
    needs_checkpoint: bool,
    /// Last-persisted state, for diffing.
    last: Manifest,
}

impl ManifestWriter {
    /// The active manifest log's number, or `None` before the first persist. Used by orphan cleanup to
    /// keep the live log and delete stray `MANIFEST-*` from an interrupted roll.
    pub(crate) fn active_num(&self) -> Option<u64> {
        (self.current_num != 0).then_some(self.current_num)
    }

    /// Persist `view` durably: a no-op if nothing changed, else append the delta (fsync), or — if the
    /// log has grown past [`CHECKPOINT_BYTES`], or none exists yet — write a fresh checkpoint and flip
    /// `CURRENT` to it. On return the edit is durable, so the caller may reclaim WAL / delete files.
    pub(crate) fn persist(&mut self, view: ManifestView) -> Result<()> {
        let edit = diff(&self.last, &view);
        if edit.is_empty() {
            return Ok(());
        }
        let new_state = view.to_manifest();
        if self.current_num == 0 {
            // First persist on a fresh DB: materialize MANIFEST-000001 as a checkpoint.
            self.write_checkpoint(&new_state, 1)?;
        } else {
            let payload = encode_edit(&edit);
            let frame_len = (HEADER + payload.len()) as u64;
            if self.needs_checkpoint || self.log_bytes + frame_len > CHECKPOINT_BYTES {
                // Fold the log into a fresh checkpoint of the full new state (a roll).
                self.write_checkpoint(&new_state, self.current_num + 1)?;
            } else if let Err(e) = self.append_frame(&frame(&payload)) {
                // The write may have landed partially; appending after it would hide the next
                // edit behind a damaged frame. Roll on the next persist instead.
                self.needs_checkpoint = true;
                return Err(e);
            } else {
                self.log_bytes += frame_len;
            }
        }
        self.last = new_state;
        Ok(())
    }

    /// Append one frame to the active log and fsync it durable.
    fn append_frame(&self, frame_bytes: &[u8]) -> Result<()> {
        let path = self.dir.join(manifest_name(self.current_num));
        let mut f = OpenOptions::new()
            .append(true)
            .open(&path)
            .map_err(|e| Error::storage_io(Some(path.clone()), e))?;
        f.write_all(frame_bytes)
            .map_err(|e| Error::storage_io(Some(path.clone()), e))?;
        f.sync_all()
            .map_err(|e| Error::storage_io(Some(path.clone()), e))?;
        Ok(())
    }

    /// Write `MANIFEST-<num>` as a single checkpoint frame, flip `CURRENT` to it, then unlink the
    /// previous log. Ordering makes every crash point recoverable: the new file is durable before
    /// `CURRENT` moves, and the old file is removed only after — a crash before the flip leaves the
    /// new file as an orphan (old still active), a crash after leaves the old file as an orphan (new
    /// active); either way `cleanup_orphans` sweeps the stray on the next open.
    fn write_checkpoint(&mut self, state: &Manifest, num: u64) -> Result<()> {
        let payload = encode_edit(&checkpoint_edit(state));
        let name = manifest_name(num);
        write_manifest_file(&self.dir.join(&name), &frame(&payload))?;
        write_current(&self.dir, &name)?;
        let prev = self.current_num;
        self.current_num = num;
        self.log_bytes = (HEADER + payload.len()) as u64;
        self.needs_checkpoint = false;
        if prev != 0 && prev != num {
            let _ = std::fs::remove_file(self.dir.join(manifest_name(prev)));
        }
        Ok(())
    }
}

/// This module's part of the on-disk format, rendered for the format tripwire test in `lib.rs`: the
/// file names, one framed checkpoint, and one delta, covering every record type.
#[cfg(test)]
pub(crate) fn format_sample() -> String {
    let seg = |path: &str| SegmentRef {
        relative_path: path.to_owned(),
        min_time_unix_nano: 1,
        max_time_unix_nano: 2,
        rows: 3,
    };
    let mut state = Manifest {
        watermark: 9,
        ..Manifest::default()
    };
    state.logs.push(seg("logs/a.parquet"));
    state
        .metrics
        .insert(Table::MetricsGauge, vec![seg("metrics_gauge/b.parquet")]);
    let delta = Edit {
        watermark: Some(10),
        removed: vec![(Table::Logs, "logs/a.parquet".to_owned())],
        added: vec![(Table::Spans, seg("spans/c.parquet"))],
        ..Edit::default()
    };
    let mut out = format!(
        "manifest pointer file: {CURRENT_FILE}\nmanifest log file: {}\n",
        manifest_name(1)
    );
    for (what, edit) in [("checkpoint", checkpoint_edit(&state)), ("delta", delta)] {
        let framed = frame(&encode_edit(&edit));
        let header: String = framed[..HEADER]
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect();
        let _ = write!(
            out,
            "manifest {what} frame header: {header}\nmanifest {what} payload:\n{}",
            String::from_utf8_lossy(&framed[HEADER..])
        );
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn seg(path: &str, min: i64, max: i64, rows: u64) -> SegmentRef {
        SegmentRef {
            relative_path: path.to_owned(),
            min_time_unix_nano: min,
            max_time_unix_nano: max,
            rows,
        }
    }

    fn view<'a>(
        logs: &'a [SegmentRef],
        spans: &'a [SegmentRef],
        metrics: &'a BTreeMap<Table, Vec<SegmentRef>>,
        watermark: u64,
    ) -> ManifestView<'a> {
        ManifestView {
            logs,
            spans,
            metrics,
            watermark,
        }
    }

    /// Assert a reader `read()` and a fresh writer `open()` both reconstruct the expected state.
    fn assert_state(dir: &Path, logs: &[SegmentRef], spans: &[SegmentRef], watermark: u64) {
        let r = read(dir).unwrap();
        assert_eq!(r.watermark, watermark);
        assert_eq!(r.logs, logs);
        assert_eq!(r.spans, spans);
        let (o, _) = open(dir).unwrap();
        assert_eq!(o.watermark, watermark);
        assert_eq!(o.logs, logs);
        assert_eq!(o.spans, spans);
    }

    #[test]
    fn checkpoint_and_deltas_round_trip() {
        let dir = tempfile::tempdir().unwrap();
        let (m0, mut w) = open(dir.path()).unwrap();
        assert!(m0.logs.is_empty() && m0.watermark == 0);
        assert_eq!(w.active_num(), None, "no manifest until the first persist");

        // Seal 1: two log segments, watermark 5.
        let logs = vec![
            seg("logs/a.parquet", 0, 9, 3),
            seg("logs/b.parquet", 10, 19, 2),
        ];
        let empty = BTreeMap::new();
        w.persist(view(&logs, &[], &empty, 5)).unwrap();
        assert_eq!(w.active_num(), Some(1));
        assert_state(dir.path(), &logs, &[], 5);

        // Seal 2 (delta append): + one span, watermark 8.
        let spans = vec![seg("spans/s.parquet", 1, 7, 4)];
        w.persist(view(&logs, &spans, &empty, 8)).unwrap();
        assert_eq!(w.active_num(), Some(1), "delta appended to the same log");
        assert_state(dir.path(), &logs, &spans, 8);

        // Retention (delta append): drop the first log segment; watermark unchanged.
        let logs2 = vec![logs[1].clone()];
        w.persist(view(&logs2, &spans, &empty, 8)).unwrap();
        assert_state(dir.path(), &logs2, &spans, 8);

        // No-op persist writes nothing (empty diff).
        let num_before = w.current_num;
        let bytes_before = w.log_bytes;
        w.persist(view(&logs2, &spans, &empty, 8)).unwrap();
        assert_eq!((w.current_num, w.log_bytes), (num_before, bytes_before));
    }

    #[test]
    fn roll_folds_log_into_fresh_checkpoint() {
        let dir = tempfile::tempdir().unwrap();
        let (_, mut w) = open(dir.path()).unwrap();
        let logs = vec![seg("logs/a.parquet", 0, 9, 3)];
        let empty = BTreeMap::new();
        w.persist(view(&logs, &[], &empty, 5)).unwrap();
        assert_eq!(w.current_num, 1);
        assert!(dir.path().join("MANIFEST-000001").exists());

        // Force the next persist over the roll threshold.
        w.log_bytes = CHECKPOINT_BYTES;
        let logs2 = vec![logs[0].clone(), seg("logs/b.parquet", 10, 19, 2)];
        w.persist(view(&logs2, &[], &empty, 9)).unwrap();
        assert_eq!(w.current_num, 2, "rolled to a fresh checkpoint");
        assert!(
            !dir.path().join("MANIFEST-000001").exists(),
            "old log unlinked"
        );
        assert!(dir.path().join("MANIFEST-000002").exists());
        // The checkpoint is self-contained: reopen reconstructs the full state.
        assert_state(dir.path(), &logs2, &[], 9);
    }

    #[test]
    fn legacy_whole_file_is_migrated_on_open() {
        let dir = tempfile::tempdir().unwrap();
        // Write an old-format whole-file MANIFEST.
        let legacy =
            "#watermark 7\nlogs\tlogs/a.parquet\t0\t9\t3\nspans\tspans/s.parquet\t1\t7\t4\n";
        std::fs::write(dir.path().join(LEGACY_FILE), legacy).unwrap();

        let (m, w) = open(dir.path()).unwrap();
        assert_eq!(m.watermark, 7);
        assert_eq!(m.logs, vec![seg("logs/a.parquet", 0, 9, 3)]);
        assert_eq!(m.spans, vec![seg("spans/s.parquet", 1, 7, 4)]);
        assert_eq!(w.active_num(), Some(1), "materialized as v2");
        assert!(
            !dir.path().join(LEGACY_FILE).exists(),
            "legacy file removed"
        );
        assert!(dir.path().join(CURRENT_FILE).exists());
        assert_state(
            dir.path(),
            &[seg("logs/a.parquet", 0, 9, 3)],
            &[seg("spans/s.parquet", 1, 7, 4)],
            7,
        );
    }

    #[test]
    fn torn_trailing_frame_is_ignored() {
        let dir = tempfile::tempdir().unwrap();
        let (_, mut w) = open(dir.path()).unwrap();
        let logs = vec![seg("logs/a.parquet", 0, 9, 3)];
        let empty = BTreeMap::new();
        w.persist(view(&logs, &[], &empty, 5)).unwrap();

        // Append a truncated frame (a header claiming more bytes than follow) — a crash mid-append.
        let path = dir.path().join(manifest_name(1));
        let mut torn = std::fs::read(&path).unwrap();
        torn.extend_from_slice(&999u32.to_le_bytes()); // len
        torn.extend_from_slice(&0u64.to_le_bytes()); // checksum
        torn.extend_from_slice(b"partial"); // < 999 bytes of payload
        std::fs::write(&path, &torn).unwrap();

        // The torn tail is skipped; the last durable state stands.
        assert_state(dir.path(), &logs, &[], 5);
    }

    /// A one-checkpoint manifest in `dir` holding `logs/a.parquet`, plus its `MANIFEST-000001` path.
    fn one_segment_db(dir: &Path) -> (Vec<SegmentRef>, PathBuf) {
        let (_, mut w) = open(dir).unwrap();
        let logs = vec![seg("logs/a.parquet", 0, 9, 3)];
        w.persist(view(&logs, &[], &BTreeMap::new(), 5)).unwrap();
        (logs, dir.join(manifest_name(1)))
    }

    fn assert_corrupt(dir: &Path) {
        for (what, r) in [
            ("open", open(dir).map(|_| ())),
            ("read", read(dir).map(|_| ())),
        ] {
            let err = r.expect_err(&format!("{what}: a damaged manifest must not open"));
            assert!(
                matches!(&err, Error::Open(e) if matches!(e.kind, imbh_core::OpenKind::CorruptManifest { .. })),
                "{what}: expected a corrupt-manifest error, got {err}"
            );
        }
    }

    /// Handoff finding 1: a manifest truncated to zero bytes used to replay as an *empty* database,
    /// and open's orphan sweep then deleted every segment file. It must be an error instead.
    #[test]
    fn empty_manifest_log_is_an_error_not_an_empty_db() {
        let dir = tempfile::tempdir().unwrap();
        let (_, path) = one_segment_db(dir.path());
        std::fs::write(&path, b"").unwrap();
        assert_corrupt(dir.path());
    }

    #[test]
    fn overwritten_manifest_log_is_an_error_not_an_empty_db() {
        let dir = tempfile::tempdir().unwrap();
        let (_, path) = one_segment_db(dir.path());
        std::fs::write(&path, b"hello, this is not a manifest\n").unwrap();
        assert_corrupt(dir.path());
    }

    #[test]
    fn a_log_that_does_not_start_with_a_checkpoint_is_an_error() {
        let dir = tempfile::tempdir().unwrap();
        let (_, path) = one_segment_db(dir.path());
        let delta = Edit {
            watermark: Some(9),
            ..Edit::default()
        };
        std::fs::write(&path, frame(&encode_edit(&delta))).unwrap();
        assert_corrupt(dir.path());
    }

    /// A damaged frame with intact frames after it is damage, not a crash: refusing is the only way
    /// not to drop (and then reclaim the segments of) the edits behind it.
    #[test]
    fn damage_in_the_middle_of_the_log_is_an_error() {
        let dir = tempfile::tempdir().unwrap();
        let (logs, path) = one_segment_db(dir.path());
        let (_, mut w) = open(dir.path()).unwrap();
        let logs2 = vec![logs[0].clone(), seg("logs/b.parquet", 10, 19, 2)];
        let empty = BTreeMap::new();
        w.persist(view(&logs2, &[], &empty, 7)).unwrap();
        w.persist(view(&logs2, &[], &empty, 8)).unwrap();
        // Flip one payload byte of the middle frame (the first delta).
        let mut bytes = std::fs::read(&path).unwrap();
        let first_len = u32::from_le_bytes(bytes[0..4].try_into().unwrap()) as usize;
        bytes[HEADER + first_len + HEADER] ^= 0xff;
        std::fs::write(&path, &bytes).unwrap();
        assert_corrupt(dir.path());
    }

    /// Zero fill after the last frame is what a crash can leave (the size grew, the data did not
    /// land): it is a torn tail, tolerated like any other.
    #[test]
    fn zero_filled_tail_is_a_torn_tail() {
        let dir = tempfile::tempdir().unwrap();
        let (logs, path) = one_segment_db(dir.path());
        let mut bytes = std::fs::read(&path).unwrap();
        bytes.extend_from_slice(&[0u8; 64]);
        std::fs::write(&path, &bytes).unwrap();
        assert_state(dir.path(), &logs, &[], 5);
    }

    /// The writer must never append after a torn tail: a reader stops at the torn frame, so the
    /// appended edit — reported durable — would vanish on the next open (and its segments with it).
    #[test]
    fn writer_rolls_instead_of_appending_after_a_torn_tail() {
        let dir = tempfile::tempdir().unwrap();
        let (logs, path) = one_segment_db(dir.path());
        let mut torn = std::fs::read(&path).unwrap();
        torn.extend_from_slice(&999u32.to_le_bytes());
        torn.extend_from_slice(&0u64.to_le_bytes());
        torn.extend_from_slice(b"partial");
        std::fs::write(&path, &torn).unwrap();

        let (m, mut w) = open(dir.path()).unwrap();
        assert_eq!(m.logs, logs);
        let logs2 = vec![logs[0].clone(), seg("logs/b.parquet", 10, 19, 2)];
        w.persist(view(&logs2, &[], &BTreeMap::new(), 9)).unwrap();
        assert_eq!(w.active_num(), Some(2), "rolled to a fresh checkpoint");
        assert_state(dir.path(), &logs2, &[], 9);
    }

    /// A lost `CURRENT` beside an intact numbered log (a crash between writing the first log and
    /// pointing `CURRENT` at it, or damage) adopts the newest intact log rather than reading as an
    /// empty database — and the writer restores the pointer.
    #[test]
    fn missing_current_adopts_the_newest_intact_log() {
        let dir = tempfile::tempdir().unwrap();
        let (logs, _) = one_segment_db(dir.path());
        std::fs::remove_file(dir.path().join(CURRENT_FILE)).unwrap();
        // A damaged newer log must not win over the intact older one.
        std::fs::write(dir.path().join(manifest_name(2)), b"garbage").unwrap();

        assert_eq!(read(dir.path()).unwrap().logs, logs, "reader adopts it");
        let (m, w) = open(dir.path()).unwrap();
        assert_eq!(m.logs, logs);
        assert_eq!(w.active_num(), Some(1));
        assert_eq!(
            std::fs::read_to_string(dir.path().join(CURRENT_FILE)).unwrap(),
            "MANIFEST-000001\n",
            "the writer restores CURRENT"
        );
    }

    #[test]
    fn missing_current_with_only_damaged_logs_is_an_error() {
        let dir = tempfile::tempdir().unwrap();
        let (_, path) = one_segment_db(dir.path());
        std::fs::remove_file(dir.path().join(CURRENT_FILE)).unwrap();
        std::fs::write(&path, b"").unwrap();
        assert_corrupt(dir.path());
    }

    /// Handoff finding 3: a database stamped with a newer on-disk format is refused with a typed
    /// error, while an explicit stamp of a supported format opens normally.
    #[test]
    fn newer_format_version_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let (logs, path) = one_segment_db(dir.path());
        let stamped = |v: u32| {
            let mut e = checkpoint_edit(&Manifest {
                logs: logs.clone(),
                watermark: 5,
                ..Manifest::default()
            });
            e.format = Some(v);
            frame(&encode_edit(&e))
        };

        std::fs::write(&path, stamped(FORMAT_VERSION)).unwrap();
        assert_state(dir.path(), &logs, &[], 5);

        std::fs::write(&path, stamped(FORMAT_VERSION + 1)).unwrap();
        for r in [open(dir.path()).map(|_| ()), read(dir.path()).map(|_| ())] {
            let err = r.expect_err("a newer format must be refused");
            assert!(
                matches!(&err, Error::Open(e) if matches!(
                    e.kind,
                    imbh_core::OpenKind::UnsupportedFormat { found, supported }
                        if found == FORMAT_VERSION + 1 && supported == FORMAT_VERSION
                )),
                "got {err}"
            );
        }
    }

    /// Format 1 is left unstamped so a release from before the `V` record can still open it.
    #[test]
    fn format_one_checkpoints_carry_no_version_record() {
        let dir = tempfile::tempdir().unwrap();
        let (_, path) = one_segment_db(dir.path());
        let bytes = std::fs::read(&path).unwrap();
        let text = String::from_utf8_lossy(&bytes[HEADER..]);
        assert_eq!(FORMAT_VERSION, 1, "update this test when the format moves");
        assert!(!text.lines().any(|l| l.starts_with("V\t")), "{text}");
    }
}
