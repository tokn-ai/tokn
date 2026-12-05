use super::{invalid_data, CaptureProgress, FIELDS, MAX_REQUEST_ID_BYTES, SESSION_WINDOW};
use crate::migrate::quote_ident;
use crate::request_files::StableFile;
use flate2::bufread::MultiGzDecoder;
use memmap2::Mmap;
use rusqlite::{types::ValueRef, Connection, ErrorCode, OpenFlags, Statement};
use serde_json::Value;
use std::collections::{HashMap, VecDeque};
use std::fs;
use std::io::{self, BufWriter, Read, Write};
use std::ops::Range;
use std::path::Path;
use tempfile::NamedTempFile;
use url::Url;

use super::objects::{MAX_BODY_BYTES, MAX_OBJECTS};

const PACK_METADATA_VERSION: u32 = 8;
const LIVE_BODY_VERSION: u32 = 9;
const DEEP_LIVE_BODY_VERSION: u32 = 10;
// Copy existing tables in their historical order to preserve SQLite page layout in packs.
const V8_COPY_ORDER: [&str; 5] = [
  "schema_migrations",
  "request_connection",
  "request_metadata",
  "request_downstream",
  "request_upstream",
];

pub(super) struct Capture {
  pub metadata_snapshot: NamedTempFile,
  pub bodies: Vec<Body>,
  candidate_ranges: Vec<Range<usize>>,
  candidate_indices: Vec<usize>,
  backing: Option<Mmap>,
}

impl Capture {
  pub fn candidates(&self, body_index: usize) -> &[usize] {
    &self.candidate_indices[self.candidate_ranges[body_index].clone()]
  }

  pub fn bytes(&self, body: &Body) -> &[u8] {
    &self.backing.as_deref().unwrap_or_default()[body.bytes.clone()]
  }

  pub fn body_bytes(&self) -> u64 {
    self.bodies.iter().map(|body| body.bytes.len() as u64).sum()
  }
}

pub(super) struct Body {
  pub request_id: String,
  pub slot: u8,
  pub flags: u8,
  bytes: Range<usize>,
}

struct Spool {
  writer: BufWriter<fs::File>,
  len: usize,
}

impl Spool {
  fn new() -> io::Result<Self> {
    Ok(Self {
      writer: BufWriter::new(tempfile::tempfile()?),
      len: 0,
    })
  }

  fn append(&mut self, bytes: &[u8]) -> io::Result<Option<Range<usize>>> {
    let start = self.len;
    let Some(end) = start.checked_add(bytes.len()).filter(|&end| end <= isize::MAX as usize) else {
      return Ok(None);
    };
    self.writer.write_all(bytes)?;
    self.len = end;
    Ok(Some(start..end))
  }

  fn finish(mut self) -> io::Result<Option<Mmap>> {
    self.writer.flush()?;
    if self.len == 0 {
      return Ok(None);
    }
    // SAFETY: the unnamed temporary file is private. After flushing, this
    // consumes its only writer and no one can truncate or change the mapping.
    unsafe { Mmap::map(self.writer.get_ref()) }.map(Some)
  }
}

pub(super) fn load(
  source: &StableFile,
  progress: &mut impl FnMut(u64) -> io::Result<()>,
  on_capture: &mut impl FnMut(CaptureProgress),
) -> io::Result<Option<Capture>> {
  progress(0)?;
  source.revalidate()?;
  let before = source.file().metadata()?;
  let path = source.path();
  check_sidecars(path)?;
  // The caller keeps the source stable and the checkpoint check rules out
  // pending writes. Immutable mode avoids creating sidecars or competing with
  // the prune guard.
  let mut uri = Url::from_file_path(path.canonicalize()?)
    .map_err(|()| io::Error::new(io::ErrorKind::InvalidInput, "invalid request database path"))?;
  uri.set_query(Some("mode=ro&immutable=1"));

  let metadata_snapshot = NamedTempFile::new()?;
  let mut snapshot_db = Connection::open(metadata_snapshot.path()).map_err(invalid_data)?;
  snapshot_db
    .execute_batch("PRAGMA trusted_schema = OFF;")
    .map_err(invalid_data)?;
  let main = snapshot_db.transaction().map_err(invalid_data)?;
  initialize_snapshot(&main, PACK_METADATA_VERSION).map_err(invalid_data)?;
  main.commit().map_err(invalid_data)?;
  match snapshot_db.execute("ATTACH DATABASE ?1 AS source", [uri.as_str()]) {
    Ok(_) => {}
    Err(error) if error.sqlite_error_code() == Some(ErrorCode::NotADatabase) => return Ok(None),
    Err(error) => return Err(invalid_data(error)),
  }
  source.revalidate()?;
  let tx = snapshot_db.transaction().map_err(invalid_data)?;
  let Some(version) = source_version(&tx).map_err(invalid_data)? else {
    return Ok(None);
  };
  let has_live_bodies = version >= LIVE_BODY_VERSION;
  for name in ["application_id", "user_version"] {
    let value: i64 = tx
      .pragma_query_value(Some("source"), name, |row| row.get(0))
      .map_err(invalid_data)?;
    tx.pragma_update(Some("main"), name, value).map_err(invalid_data)?;
  }
  // The pack has its own object stream and per-slot index. Only the metadata
  // tables belong in its embedded SQLite database, including the complete
  // migration history of the source day.
  let tables = snapshot_tables(&tx, "main").map_err(invalid_data)?;
  on_capture(CaptureProgress::Started {
    tasks: (tables.len() + FIELDS.len() + 1 + usize::from(has_live_bodies)) as u64,
  });
  if has_live_bodies {
    // The logical projection below walks indexed references. Check those
    // indexes against the source tables before using them for archival.
    let integrity: String = tx
      .query_row("PRAGMA source.integrity_check(1)", [], |row| row.get(0))
      .map_err(invalid_data)?;
    if integrity != "ok" {
      return Err(invalid_data("live request database failed SQLite integrity validation"));
    }
  }
  copy_snapshot_tables(&tx, tables, progress, on_capture)?;
  let mut spool = Spool::new()?;
  let Some(mut bodies) = read_bodies(&tx, &mut spool, progress, on_capture)? else {
    return Ok(None);
  };
  if has_live_bodies {
    if !read_live_bodies(&tx, &mut spool, &mut bodies, progress, on_capture)? {
      return Ok(None);
    }
    on_capture(CaptureProgress::TaskFinished);
  }
  bodies.sort_unstable_by(|(a, left), (b, right)| {
    (a.is_none(), a, &left.request_id, left.slot).cmp(&(b.is_none(), b, &right.request_id, right.slot))
  });
  let (candidate_ranges, candidate_indices) = find_session_candidates(&tx, &bodies, progress)?;
  progress(0)?;
  tx.commit().map_err(invalid_data)?;
  drop(snapshot_db);

  source.revalidate()?;
  check_sidecars(path)?;
  let after = source.file().metadata()?;
  if before.len() != after.len() || before.modified()? != after.modified()? {
    return Err(invalid_data("request database changed during archive capture"));
  }
  let metadata_bytes = metadata_snapshot.as_file().metadata()?.len();
  if u32::try_from(metadata_bytes).is_err() {
    return Ok(None);
  }

  let capture = Capture {
    metadata_snapshot,
    bodies: bodies.into_iter().map(|(_, body)| body).collect(),
    candidate_ranges,
    candidate_indices,
    backing: spool.finish()?,
  };
  on_capture(CaptureProgress::OutputBytes(metadata_bytes));
  on_capture(CaptureProgress::TaskFinished);
  Ok(Some(capture))
}

fn check_sidecars(path: &Path) -> io::Result<()> {
  for suffix in ["-journal", "-wal", "-shm"] {
    let mut sidecar = path.as_os_str().to_owned();
    sidecar.push(suffix);
    match fs::symlink_metadata(&sidecar) {
      Ok(info) if info.is_file() && info.len() == 0 => {}
      Ok(_) => {
        return Err(invalid_data(format!(
          "request database has an active SQLite {suffix} sidecar"
        )))
      }
      Err(error) if error.kind() == io::ErrorKind::NotFound => {}
      Err(error) => return Err(error),
    }
  }
  Ok(())
}

fn initialize_snapshot(conn: &Connection, version: u32) -> rusqlite::Result<()> {
  crate::migrate::ensure_schema_table(conn)?;
  for migration in crate::requests::MIGRATIONS
    .iter()
    .take_while(|migration| migration.version <= version)
  {
    conn.execute_batch(migration.sql)?;
  }
  Ok(())
}

fn source_version(conn: &Connection) -> rusqlite::Result<Option<u32>> {
  let actual = schema(conn, "source")?;
  let mut expected_version = (actual == schema(conn, "main")?).then_some(PACK_METADATA_VERSION);
  if expected_version.is_none() {
    let expected = Connection::open_in_memory()?;
    initialize_snapshot(&expected, LIVE_BODY_VERSION)?;
    if actual == schema(&expected, "main")? {
      expected_version = Some(LIVE_BODY_VERSION);
    } else {
      expected.execute_batch(crate::requests::MIGRATIONS[(DEEP_LIVE_BODY_VERSION - 1) as usize].sql)?;
      if actual == schema(&expected, "main")? {
        expected_version = Some(DEEP_LIVE_BODY_VERSION);
      }
    }
  }
  let Some(expected_version) = expected_version else {
    return Ok(None);
  };
  let version: Option<i64> = conn.query_row("SELECT max(version) FROM source.schema_migrations", [], |row| {
    row.get(0)
  })?;
  Ok((version == Some(i64::from(expected_version))).then_some(expected_version))
}

pub(super) fn has_snapshot_schema_with(
  conn: &Connection,
  database: &str,
  extra_schema: &str,
) -> rusqlite::Result<bool> {
  let expected = Connection::open_in_memory()?;
  initialize_snapshot(&expected, PACK_METADATA_VERSION)?;
  expected.execute_batch(extra_schema)?;
  Ok(schema(conn, database)? == schema(&expected, "main")?)
}

fn schema(conn: &Connection, db: &str) -> rusqlite::Result<Vec<String>> {
  let mut stmt = conn.prepare(&format!(
    "SELECT sql FROM {db}.sqlite_schema WHERE sql IS NOT NULL ORDER BY type, name"
  ))?;
  let definitions = stmt.query_map([], |row| {
    Ok(
      row
        .get::<_, String>(0)?
        .split_ascii_whitespace()
        .collect::<Vec<_>>()
        .join(" "),
    )
  })?;
  definitions.collect()
}

fn snapshot_tables(conn: &Connection, database: &str) -> rusqlite::Result<Vec<String>> {
  let mut stmt = conn.prepare(&format!(
    "SELECT name FROM {database}.sqlite_schema WHERE type = 'table' ORDER BY name"
  ))?;
  let names = stmt.query_map([], |row| row.get(0))?;
  names.collect()
}

fn copy_snapshot_tables(
  conn: &Connection,
  mut tables: Vec<String>,
  progress: &mut impl FnMut(u64) -> io::Result<()>,
  on_capture: &mut impl FnMut(CaptureProgress),
) -> io::Result<()> {
  tables.sort_by_key(|table| {
    V8_COPY_ORDER
      .iter()
      .position(|name| name == table)
      .unwrap_or(V8_COPY_ORDER.len())
  });
  for table in tables {
    progress(0)?;
    copy_snapshot_table(conn, &table, progress)?;
    on_capture(CaptureProgress::TaskFinished);
  }
  Ok(())
}

fn copy_snapshot_table(
  conn: &Connection,
  table: &str,
  progress: &mut impl FnMut(u64) -> io::Result<()>,
) -> io::Result<()> {
  let mut stmt = conn
    .prepare("SELECT name FROM pragma_table_xinfo(?1, 'source') ORDER BY cid")
    .map_err(invalid_data)?;
  let names = stmt
    .query_map([table], |row| row.get::<_, String>(0))
    .map_err(invalid_data)?
    .collect::<rusqlite::Result<Vec<_>>>()
    .map_err(invalid_data)?;
  let columns: Vec<_> = names.iter().map(|column| quote_ident(column)).collect();
  let values = names
    .iter()
    .zip(&columns)
    .map(|(column, quoted)| {
      if FIELDS.iter().any(|(owner, body, _)| *owner == table && *body == column) {
        format!("NULL AS {quoted}")
      } else {
        quoted.clone()
      }
    })
    .collect::<Vec<_>>()
    .join(", ");
  let table_name = quote_ident(table);
  let source_rows = format!("SELECT rowid, {values} FROM source.{table_name} NOT INDEXED ORDER BY rowid");
  conn
    .execute(
      &format!(
        "INSERT INTO main.{table_name}(rowid, {}) {source_rows}",
        columns.join(", "),
      ),
      [],
    )
    .map_err(invalid_data)?;

  // Compare every source metadata value against the complete captured table.
  // The projection leaves the separately captured bodies on disk.
  let mut source = conn.prepare(&source_rows).map_err(invalid_data)?;
  let mut captured = conn.prepare(&table_rows(&table_name)).map_err(invalid_data)?;
  if !rows_match(&mut source, &mut captured, progress)? {
    return Err(invalid_data(format!(
      "captured request metadata {table} differs from the source"
    )));
  }
  Ok(())
}

type OrderedBody = (Option<i64>, Body);

fn read_bodies(
  conn: &Connection,
  spool: &mut Spool,
  progress: &mut impl FnMut(u64) -> io::Result<()>,
  on_capture: &mut impl FnMut(CaptureProgress),
) -> io::Result<Option<Vec<OrderedBody>>> {
  let mut bodies = Vec::new();
  for (slot, (table, body, headers)) in FIELDS.iter().enumerate() {
    progress(0)?;
    let mut stmt = conn
      .prepare(&format!(
        "SELECT c.rowid, t.request_id, t.{body}, t.{headers} FROM source.{table} t
         LEFT JOIN source.request_connection c ON c.request_id = t.request_id WHERE t.{body} IS NOT NULL"
      ))
      .map_err(invalid_data)?;
    let mut rows = stmt.query([]).map_err(invalid_data)?;
    while let Some(row) = rows.next().map_err(invalid_data)? {
      let (is_text, wire) = match row.get_ref(2).map_err(invalid_data)? {
        ValueRef::Text(bytes) => (true, bytes),
        ValueRef::Blob(bytes) => (false, bytes),
        _ => return Ok(None),
      };
      if bodies.len() >= MAX_OBJECTS || wire.len() > MAX_BODY_BYTES {
        return Ok(None);
      }
      let ValueRef::Text(request_id) = row.get_ref(1).map_err(invalid_data)? else {
        return Ok(None);
      };
      let Ok(request_id) = std::str::from_utf8(request_id) else {
        return Ok(None);
      };
      if request_id.len() > MAX_REQUEST_ID_BYTES {
        return Ok(None);
      }
      progress(wire.len() as u64)?;
      let decoded = row
        .get_ref(3)
        .map_err(invalid_data)?
        .as_bytes()
        .ok()
        .and_then(|headers| decode(headers, wire));
      let Some(bytes) = spool.append(decoded.as_deref().unwrap_or(wire))? else {
        return Ok(None);
      };
      let output_bytes = bytes.len() as u64;
      let flags = u8::from(decoded.is_some()) | (u8::from(is_text) << 1);
      let rowid = row.get::<_, Option<i64>>(0).map_err(invalid_data)?;
      bodies.push((
        rowid,
        Body {
          request_id: request_id.to_string(),
          slot: slot as u8,
          flags,
          bytes,
        },
      ));
      on_capture(CaptureProgress::OutputBytes(output_bytes));
    }
    on_capture(CaptureProgress::TaskFinished);
  }
  Ok(Some(bodies))
}

/// Reconstruct each live object once and reuse its spooled bytes across captures.
/// HTTP decoding already happened at write time. The flags here describe each
/// original capture even when several slots share one content hash.
fn read_live_bodies(
  conn: &Connection,
  spool: &mut Spool,
  bodies: &mut Vec<OrderedBody>,
  progress: &mut impl FnMut(u64) -> io::Result<()>,
  on_capture: &mut impl FnMut(CaptureProgress),
) -> io::Result<bool> {
  // Live recording can accept a larger body than the indexed pack supports.
  // Let maintenance fall back to a whole SQLite snapshot before loading it.
  let oversized: bool = conn
    .query_row(
      "SELECT EXISTS(SELECT 1 FROM source.body_objects WHERE size > ?1 OR length(payload) > ?1)",
      [MAX_BODY_BYTES as i64],
      |row| row.get(0),
    )
    .map_err(invalid_data)?;
  if oversized {
    return Ok(false);
  }
  let mut offsets = HashMap::<[u8; 32], Range<usize>>::new();
  let mut stmt = conn
    .prepare(
      "SELECT c.rowid, b.request_id, b.slot, b.body_hash, b.flags,
         CASE b.slot
           WHEN 0 THEN d.request_id IS NOT NULL AND d.inbound_req_body IS NULL
           WHEN 1 THEN u.request_id IS NOT NULL AND u.outbound_req_body IS NULL
           WHEN 2 THEN u.request_id IS NOT NULL AND u.outbound_resp_body IS NULL
           WHEN 3 THEN d.request_id IS NOT NULL AND d.inbound_resp_body IS NULL
           ELSE 0
         END
       FROM source.request_bodies b
       LEFT JOIN source.request_connection c ON c.request_id = b.request_id
       LEFT JOIN source.request_downstream d ON d.request_id = b.request_id
       LEFT JOIN source.request_upstream u ON u.request_id = b.request_id",
    )
    .map_err(invalid_data)?;
  let mut rows = stmt.query([]).map_err(invalid_data)?;
  while let Some(row) = rows.next().map_err(invalid_data)? {
    progress(0)?;
    let Some(rowid) = row.get::<_, Option<i64>>(0).map_err(invalid_data)? else {
      return Ok(false);
    };
    let request_id: &str = row.get_ref(1).map_err(invalid_data)?.as_str().map_err(invalid_data)?;
    let slot: u8 = row.get(2).map_err(invalid_data)?;
    let hash: [u8; 32] = row.get(3).map_err(invalid_data)?;
    let flags: u8 = row.get(4).map_err(invalid_data)?;
    let has_exclusive_slot: bool = row.get(5).map_err(invalid_data)?;
    if !has_exclusive_slot
      || flags & !(super::BODY_IS_DECODED | super::BODY_IS_TEXT) != 0
      || bodies.len() >= MAX_OBJECTS
      || request_id.len() > MAX_REQUEST_ID_BYTES
    {
      return Ok(false);
    }
    let bytes = match offsets.entry(hash) {
      std::collections::hash_map::Entry::Occupied(entry) => entry.get().clone(),
      std::collections::hash_map::Entry::Vacant(entry) => {
        // The attached immutable source is the only database on this
        // connection with a body_objects table.
        let bytes = crate::requests::bodies::read_object(conn, &hash).map_err(invalid_data)?;
        let Some(range) = spool.append(&bytes)? else {
          return Ok(false);
        };
        progress(bytes.len() as u64)?;
        on_capture(CaptureProgress::OutputBytes(bytes.len() as u64));
        entry.insert(range).clone()
      }
    };
    bodies.push((
      Some(rowid),
      Body {
        request_id: request_id.to_owned(),
        slot,
        flags,
        bytes,
      },
    ));
  }
  // A replaced capture may still be a base for another object. Every live
  // object must belong to the closure of the verified capture references.
  // Otherwise exporting just those captures would silently discard a payload.
  crate::requests::bodies::all_objects_reachable(conn, "source").map_err(invalid_data)
}

type SessionCandidates = (Vec<Range<usize>>, Vec<usize>);

fn find_session_candidates(
  conn: &Connection,
  bodies: &[OrderedBody],
  progress: &mut impl FnMut(u64) -> io::Result<()>,
) -> io::Result<SessionCandidates> {
  let mut request_bodies = HashMap::<i64, [Option<usize>; FIELDS.len()]>::new();
  for (index, (rowid, body)) in bodies.iter().enumerate() {
    if let Some(rowid) = rowid {
      request_bodies.entry(*rowid).or_default()[usize::from(body.slot)] = Some(index);
    }
  }
  let mut statement = conn
    .prepare(
      "SELECT c.rowid, CAST(m.session_id AS BLOB)
       FROM source.request_connection c
       JOIN source.request_metadata m ON m.request_id = c.request_id
       WHERE typeof(m.session_id) = 'text' AND trim(m.session_id) <> ''
       ORDER BY m.session_id, c.rowid",
    )
    .map_err(invalid_data)?;
  let mut rows = statement.query([]).map_err(invalid_data)?;
  let empty_turn = [None; FIELDS.len()];
  let mut history = VecDeque::<[Option<usize>; FIELDS.len()]>::with_capacity(SESSION_WINDOW);
  let mut session_id = Vec::new();
  let mut ranges = vec![0..0; bodies.len()];
  let mut indices = Vec::new();
  while let Some(row) = rows.next().map_err(invalid_data)? {
    progress(0)?;
    let rowid: i64 = row.get(0).map_err(invalid_data)?;
    let id = row.get_ref(1).map_err(invalid_data)?.as_blob().map_err(invalid_data)?;
    if session_id != id {
      session_id.clear();
      session_id.extend_from_slice(id);
      history.clear();
    }
    let turn = request_bodies.get(&rowid).copied().unwrap_or(empty_turn);
    for (slot, index) in turn.into_iter().enumerate() {
      let Some(index) = index else { continue };
      let start = indices.len();
      indices.extend(history.iter().filter_map(|prior| prior[slot]));
      ranges[index] = start..indices.len();
    }
    // Requests without bodies still take a place in the turn window.
    if history.len() == SESSION_WINDOW {
      history.pop_back();
    }
    history.push_front(turn);
  }
  Ok((ranges, indices))
}

pub(super) fn verify_metadata_rows(
  expected: &Path,
  actual: &Connection,
  progress: &mut impl FnMut(u64) -> io::Result<()>,
) -> io::Result<()> {
  let expected = Connection::open_with_flags(expected, OpenFlags::SQLITE_OPEN_READ_ONLY).map_err(invalid_data)?;
  expected
    .execute_batch("PRAGMA trusted_schema = OFF;")
    .map_err(invalid_data)?;
  let integrity: String = actual
    .query_row("PRAGMA integrity_check(1)", [], |row| row.get(0))
    .map_err(invalid_data)?;
  if integrity != "ok" {
    return Err(invalid_data(
      "archive metadata snapshot failed SQLite integrity validation",
    ));
  }
  for name in ["application_id", "user_version"] {
    let value = |conn: &Connection| conn.pragma_query_value(None, name, |row| row.get::<_, i64>(0));
    if value(&expected).map_err(invalid_data)? != value(actual).map_err(invalid_data)? {
      return Err(invalid_data("archive metadata snapshot database identifier differs"));
    }
  }
  for table in snapshot_tables(&expected, "main").map_err(invalid_data)? {
    progress(0)?;
    let sql = table_rows(&quote_ident(&table));
    let mut expected_rows = expected.prepare(&sql).map_err(invalid_data)?;
    let mut actual_rows = actual.prepare(&sql).map_err(invalid_data)?;
    if !rows_match(&mut expected_rows, &mut actual_rows, progress)? {
      return Err(invalid_data(format!("archive metadata snapshot {table} rows differ")));
    }
  }
  Ok(())
}

fn table_rows(quoted_table: &str) -> String {
  format!("SELECT rowid, * FROM main.{quoted_table} NOT INDEXED ORDER BY rowid")
}

fn rows_match(
  expected: &mut Statement<'_>,
  actual: &mut Statement<'_>,
  progress: &mut impl FnMut(u64) -> io::Result<()>,
) -> io::Result<bool> {
  if expected.column_names() != actual.column_names() {
    return Ok(false);
  }
  let columns = expected.column_count();
  let mut expected_rows = expected.query([]).map_err(invalid_data)?;
  let mut actual_rows = actual.query([]).map_err(invalid_data)?;
  loop {
    progress(0)?;
    let (left, right) = match (
      expected_rows.next().map_err(invalid_data)?,
      actual_rows.next().map_err(invalid_data)?,
    ) {
      (Some(left), Some(right)) => (left, right),
      (None, None) => return Ok(true),
      _ => return Ok(false),
    };
    for column in 0..columns {
      if left.get_ref(column).map_err(invalid_data)? != right.get_ref(column).map_err(invalid_data)? {
        return Ok(false);
      }
    }
  }
}

pub(crate) fn decode(headers: &[u8], wire: &[u8]) -> Option<Vec<u8>> {
  let map = serde_json::from_slice::<serde_json::Map<String, Value>>(headers).ok()?;
  let mut encoding = None;
  let mut length = None;
  for (name, value) in &map {
    let header = if name.eq_ignore_ascii_case("content-encoding") {
      &mut encoding
    } else if name.eq_ignore_ascii_case("content-length") {
      &mut length
    } else {
      continue;
    };
    if header.replace(value.as_str()?.trim()).is_some() {
      return None;
    }
  }
  if let Some(length) = length {
    if !length.bytes().all(|byte| byte.is_ascii_digit()) || length.parse::<usize>().ok()? != wire.len() {
      return None;
    }
  }
  if wire.is_empty() {
    return None;
  }
  let encoding = encoding?;
  if encoding.eq_ignore_ascii_case("gzip") {
    bounded_decode(MultiGzDecoder::new(wire))
  } else if encoding.eq_ignore_ascii_case("zstd") {
    let mut decoder = zstd::Decoder::with_buffer(wire).ok()?;
    decoder.window_log_max(26).ok()?;
    bounded_decode(decoder)
  } else {
    None
  }
}

fn bounded_decode(reader: impl Read) -> Option<Vec<u8>> {
  let mut bytes = Vec::new();
  reader.take(MAX_BODY_BYTES as u64 + 1).read_to_end(&mut bytes).ok()?;
  (bytes.len() <= MAX_BODY_BYTES).then_some(bytes)
}

#[cfg(test)]
mod tests {
  use super::*;

  #[test]
  fn captures_v9_and_deeper_live_body_chains_after_migration() -> anyhow::Result<()> {
    use crate::migrate::{self, Bootstrap};
    use crate::request_archive::encode_body_delta;
    use sha2::{Digest, Sha256};

    let directory = tempfile::tempdir()?;
    let day = directory.path().join("day.db");
    let mut db = Connection::open(&day)?;
    db.pragma_update(None, "foreign_keys", true)?;
    initialize_snapshot(&db, LIVE_BODY_VERSION)?;
    db.execute(
      "INSERT INTO schema_migrations VALUES (?1,'body_objects',0)",
      [LIVE_BODY_VERSION],
    )?;
    db.execute_batch(
      "INSERT INTO request_connection(request_id,ts) VALUES('example',0);
       INSERT INTO request_downstream(request_id) VALUES('example');",
    )?;

    let source = StableFile::open(&day)?;
    let mut bytes = b"repeated request text ".repeat(40);
    let mut hash: [u8; 32] = Sha256::digest(&bytes).into();
    db.execute(
      "INSERT INTO body_objects(hash,depth,size,payload) VALUES(?1,0,?2,?3)",
      (&hash, bytes.len() as i64, &bytes),
    )?;
    for (version, depths) in [(LIVE_BODY_VERSION, 1..=4), (DEEP_LIVE_BODY_VERSION, 5..=16)] {
      if version == DEEP_LIVE_BODY_VERSION {
        migrate::apply(
          &mut db,
          &day,
          "requests",
          Bootstrap {
            sql: crate::requests::BOOTSTRAP,
          },
          crate::requests::MIGRATIONS,
        )?;
      }
      assert_eq!(migrate::read_current_version(&db)?, version);
      for depth in depths {
        let mut target = bytes.clone();
        target.push(b'a' + depth);
        let target_hash: [u8; 32] = Sha256::digest(&target).into();
        let delta = encode_body_delta(&bytes, &target)?.unwrap();
        db.execute(
          "INSERT INTO body_objects VALUES(?1,?2,?3,?4,?5)",
          (&target_hash, &hash, depth, target.len() as i64, delta),
        )?;
        bytes = target;
        hash = target_hash;
      }
      db.execute(
        "INSERT INTO request_bodies VALUES('example',0,?1,1)
         ON CONFLICT(request_id,slot) DO UPDATE SET body_hash=excluded.body_hash",
        [&hash],
      )?;
      assert!(!db.prepare("PRAGMA foreign_key_check")?.exists([])?);
      let capture = load(&source, &mut |_| Ok(()), &mut |_| {})?.unwrap();
      assert_eq!(capture.bodies.len(), 1);
      assert_eq!(capture.bodies[0].flags, 1);
      assert_eq!(capture.bytes(&capture.bodies[0]), bytes);
    }
    Ok(())
  }

  #[test]
  fn shared_live_delta_base_is_verified_even_after_its_original_slots_are_gone() -> anyhow::Result<()> {
    use crate::request_archive::encode_body_delta;
    use sha2::{Digest, Sha256};

    let directory = tempfile::tempdir()?;
    let day = directory.path().join("day.db");
    let db = crate::requests::open_day_db(&day)?;
    let base = "common request prefix ".repeat(100);
    let hash: [u8; 32] = Sha256::digest(base.as_bytes()).into();
    db.execute(
      "INSERT INTO body_objects(hash, depth, size, payload) VALUES(?1, 0, ?2, ?3)",
      (&hash, base.len() as i64, base.as_bytes()),
    )?;
    for id in ["left", "right"] {
      let bytes = format!("{base}{id}");
      let child: [u8; 32] = Sha256::digest(bytes.as_bytes()).into();
      let delta = encode_body_delta(base.as_bytes(), bytes.as_bytes())?.unwrap();
      db.execute(
        "INSERT INTO body_objects(hash, base, depth, size, payload) VALUES(?1, ?2, 1, ?3, ?4)",
        (&child, &hash, bytes.len() as i64, delta),
      )?;
      db.execute("INSERT INTO request_connection(request_id, ts) VALUES(?1, 0)", [id])?;
      db.execute("INSERT INTO request_downstream(request_id) VALUES(?1)", [id])?;
      db.execute("INSERT INTO request_bodies VALUES(?1, 0, ?2, 0)", (id, &child))?;
    }
    let source = StableFile::open(&day)?;
    let capture = load(&source, &mut |_| Ok(()), &mut |_| {})?.unwrap();
    assert_eq!(capture.bodies.len(), 2);
    for body in &capture.bodies {
      assert_eq!(capture.bytes(body), format!("{base}{}", body.request_id).as_bytes());
    }
    // A capture outside the indexed format limits takes the full-snapshot
    // fallback before allocation or delta reconstruction.
    db.execute(
      "UPDATE body_objects SET size=size+?1 WHERE depth=1",
      [MAX_BODY_BYTES as i64],
    )?;
    assert!(load(&source, &mut |_| Ok(()), &mut |_| {})?.is_none());
    db.execute(
      "UPDATE body_objects SET size=size-?1 WHERE depth=1",
      [MAX_BODY_BYTES as i64],
    )?;
    db.execute("UPDATE body_objects SET depth=2 WHERE base IS NOT NULL", [])?;
    assert!(load(&source, &mut |_| Ok(()), &mut |_| {}).is_err());
    db.execute("UPDATE body_objects SET depth=1 WHERE base IS NOT NULL", [])?;
    db.execute("UPDATE body_objects SET payload=zeroblob(size) WHERE base IS NULL", [])?;
    assert!(load(&source, &mut |_| Ok(()), &mut |_| {}).is_err());
    Ok(())
  }

  #[test]
  fn copies_new_tables_and_columns_without_copying_request_bodies() {
    let conn = Connection::open_in_memory().unwrap();
    conn
      .execute_batch(
        r#"
        ATTACH DATABASE ':memory:' AS source;
        CREATE TABLE main.request_downstream (
          request_id TEXT PRIMARY KEY,
          inbound_req_body BLOB,
          "annotation" TEXT
        );
        CREATE TABLE source.request_downstream (
          request_id TEXT PRIMARY KEY,
          inbound_req_body BLOB,
          "annotation" TEXT
        );
        CREATE TABLE main."future ""metadata""" (tag TEXT PRIMARY KEY, "checksum note" BLOB);
        CREATE TABLE source."future ""metadata""" (tag TEXT PRIMARY KEY, "checksum note" BLOB);
        INSERT INTO source.request_downstream VALUES ('fixture', X'616263', 'keep this field');
        INSERT INTO source."future ""metadata""" (rowid, tag, "checksum note")
          VALUES (73, 'fixture', X'0102');
        "#,
      )
      .unwrap();

    let tables = snapshot_tables(&conn, "source").unwrap();
    copy_snapshot_tables(&conn, tables, &mut |_| Ok(()), &mut |_| {}).unwrap();

    let request: (String, Option<Vec<u8>>, String) = conn
      .query_row(
        "SELECT request_id, inbound_req_body, annotation FROM main.request_downstream",
        [],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
      )
      .unwrap();
    assert_eq!(request, ("fixture".into(), None, "keep this field".into()));
    let metadata: (i64, String, Vec<u8>) = conn
      .query_row(
        r#"SELECT rowid, tag, "checksum note" FROM main."future ""metadata""""#,
        [],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
      )
      .unwrap();
    assert_eq!(metadata, (73, "fixture".into(), vec![1, 2]));
  }

  #[test]
  fn verification_checks_metadata_in_new_columns_and_tables() {
    let expected = NamedTempFile::new().unwrap();
    let actual = Connection::open_in_memory().unwrap();
    let fixture = r#"
      CREATE TABLE "future metadata" (tag TEXT PRIMARY KEY, "checksum note" BLOB);
      INSERT INTO "future metadata" VALUES ('fixture', X'0102');
    "#;
    Connection::open(expected.path())
      .unwrap()
      .execute_batch(fixture)
      .unwrap();
    actual.execute_batch(fixture).unwrap();
    verify_metadata_rows(expected.path(), &actual, &mut |_| Ok(())).unwrap();

    actual
      .execute_batch(r#"UPDATE "future metadata" SET "checksum note" = X'FF';"#)
      .unwrap();
    let error = verify_metadata_rows(expected.path(), &actual, &mut |_| Ok(())).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::InvalidData);

    actual
      .execute_batch(
        r#"UPDATE "future metadata" SET "checksum note" = X'0102';
           ALTER TABLE "future metadata" ADD COLUMN extra TEXT;"#,
      )
      .unwrap();
    let error = verify_metadata_rows(expected.path(), &actual, &mut |_| Ok(())).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::InvalidData);

    actual
      .execute_batch(
        r#"ALTER TABLE "future metadata" DROP COLUMN extra;
           ALTER TABLE "future metadata" DROP COLUMN "checksum note";"#,
      )
      .unwrap();
    let error = verify_metadata_rows(expected.path(), &actual, &mut |_| Ok(())).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::InvalidData);
  }
}
