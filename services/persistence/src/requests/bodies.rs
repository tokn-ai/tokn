//! Canonical request bodies in a daily SQLite file. The digest identifies the
//! reconstructed bytes. Each capture records its own HTTP decoding outcome.

use crate::request_archive::{
  apply_body_delta, decode_body, encode_body_delta, paired_base_slot, BODY_IS_DECODED, BODY_IS_TEXT, MAX_BODY_BYTES,
};
use crate::Result;
use rusqlite::{params, Connection, OptionalExtension, Transaction};
use sha2::{Digest, Sha256};
use std::io;

type Hash = [u8; 32];
const MAX_LIVE_DEPTH: u8 = 4;
const OBJECT_LOOKUP: &str = "SELECT base, depth, size, payload FROM body_objects WHERE hash=?1";

pub fn has_body_store(conn: &Connection) -> Result<bool> {
  Ok(
    conn
      .prepare_cached("SELECT EXISTS(SELECT 1 FROM main.sqlite_schema WHERE type='table' AND name='request_bodies')")?
      .query_row([], |r| r.get(0))?,
  )
}

/// Check the transitive closure of captured bodies before exporting their
/// logical contents. UNION visits each hash once, including in corrupt cycles.
pub(crate) fn all_objects_reachable(conn: &Connection, schema: &str) -> rusqlite::Result<bool> {
  let schema = crate::migrate::quote_ident(schema);
  conn.query_row(
    &format!(
      "WITH RECURSIVE reachable(hash) AS (
         SELECT body_hash FROM {schema}.request_bodies UNION
         SELECT o.base FROM {schema}.body_objects o JOIN reachable r ON o.hash=r.hash WHERE o.base IS NOT NULL
       ) SELECT NOT EXISTS (SELECT hash FROM {schema}.body_objects EXCEPT SELECT hash FROM reachable)"
    ),
    [],
    |r| r.get(0),
  )
}

/// Read a referenced body and its per-capture flags. An absent reference lets
/// readers fall back to the inline column in databases with older captures.
pub fn read(conn: &Connection, id: &str, slot: u8) -> Result<Option<(Vec<u8>, u8)>> {
  let mut statement =
    conn.prepare_cached("SELECT body_hash, flags FROM request_bodies WHERE request_id=?1 AND slot=?2")?;
  let mut rows = statement.query((id, slot))?;
  let Some(row) = rows.next()? else { return Ok(None) };
  let flags = row.get::<_, u8>(1)?;
  if flags & !(BODY_IS_DECODED | BODY_IS_TEXT) != 0 {
    return Err(io::Error::new(io::ErrorKind::InvalidData, "unknown live request body flags").into());
  }
  // Keep the reference cursor open during reconstruction, so every SELECT
  // sees the same SQLite read snapshot even if the writer replaces this slot.
  Ok(Some((read_object(conn, &row.get(0)?)?, flags)))
}

/// The caller pins a read snapshot (or opens an immutable source).
pub(crate) fn read_object(conn: &Connection, hash: &Hash) -> Result<Vec<u8>> {
  load_object(conn, OBJECT_LOOKUP, hash, None)
}

/// History import attaches several day databases to a single transaction.
pub(crate) fn read_attached_object(conn: &Connection, schema: &str, hash: &Hash) -> Result<Vec<u8>> {
  let schema = crate::migrate::quote_ident(schema);
  let lookup = format!("SELECT base, depth, size, payload FROM {schema}.body_objects WHERE hash=?1");
  load_object(conn, &lookup, hash, None)
}

fn load_object(conn: &Connection, lookup: &str, hash: &Hash, expected_depth: Option<u8>) -> Result<Vec<u8>> {
  let (base, depth, size, payload): (Option<Hash>, u8, u32, Vec<u8>) = conn
    .prepare_cached(lookup)?
    .query_row([hash], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)))?;
  if depth > MAX_LIVE_DEPTH || expected_depth.is_some_and(|expected| expected != depth) {
    return Err(io::Error::new(io::ErrorKind::InvalidData, "inconsistent live body delta depth").into());
  }
  let size = size as usize;
  let bytes = match (base, depth.checked_sub(1)) {
    (None, None) if payload.len() == size => payload,
    (Some(base), Some(parent_depth)) if size <= MAX_BODY_BYTES && payload.len() <= size => {
      let parent = load_object(conn, lookup, &base, Some(parent_depth))?;
      apply_body_delta(&parent, &payload, size)?
    }
    _ => return Err(io::Error::new(io::ErrorKind::InvalidData, "invalid live body object").into()),
  };
  if Hash::from(Sha256::digest(&bytes)) != *hash {
    return Err(io::Error::new(io::ErrorKind::InvalidData, "live body hash differs from its contents").into());
  }
  Ok(bytes)
}

/// Replace or clear a slot in the transaction that records its HTTP metadata.
pub(crate) fn write(
  conn: &Transaction<'_>,
  id: &str,
  slot: u8,
  headers: Option<&[u8]>,
  body: Option<&[u8]>,
) -> Result<()> {
  let old: Option<Hash> = conn
    .prepare_cached("SELECT body_hash FROM request_bodies WHERE request_id=?1 AND slot=?2")?
    .query_row((id, slot), |row| row.get(0))
    .optional()?;

  if let Some(wire) = body {
    let decoded = headers.and_then(|headers| decode_body(headers, wire));
    let bytes = decoded.as_deref().unwrap_or(wire);
    let hash: Hash = Sha256::digest(bytes).into();
    let flags = if decoded.is_some() { BODY_IS_DECODED } else { 0 };
    store_object(conn, id, slot, &hash, bytes)?;
    conn
      .prepare_cached(
        "INSERT INTO request_bodies (request_id, slot, body_hash, flags) VALUES (?1,?2,?3,?4)
         ON CONFLICT(request_id,slot) DO UPDATE SET body_hash=excluded.body_hash, flags=excluded.flags",
      )?
      .execute(params![id, slot, hash, flags])?;
    if old == Some(hash) {
      return Ok(());
    }
  } else if old.is_some() {
    conn
      .prepare_cached("DELETE FROM request_bodies WHERE request_id=?1 AND slot=?2")?
      .execute((id, slot))?;
  }
  remove_unused(conn, old)
}

fn store_object(conn: &Connection, id: &str, slot: u8, hash: &Hash, bytes: &[u8]) -> Result<()> {
  let exists: bool = conn
    .prepare_cached("SELECT EXISTS(SELECT 1 FROM body_objects WHERE hash=?1)")?
    .query_row([hash], |r| r.get(0))?;
  if exists {
    if read_object(conn, hash)? != bytes {
      return Err(io::Error::new(io::ErrorKind::InvalidData, "live body hash collision").into());
    }
    return Ok(());
  }
  let delta = if (64..=MAX_BODY_BYTES).contains(&bytes.len()) {
    choose_delta(conn, id, slot, bytes)?
  } else {
    None
  };
  let (base, depth, payload) = match &delta {
    Some(delta) => (Some(delta.base), delta.depth, delta.payload.as_slice()),
    None => (None, 0, bytes),
  };
  conn
    .prepare_cached("INSERT INTO body_objects (hash, base, depth, size, payload) VALUES (?1,?2,?3,?4,?5)")?
    .execute(params![hash, base, depth, bytes.len() as i64, payload])?;
  Ok(())
}

struct Delta {
  base: Hash,
  depth: u8,
  payload: Vec<u8>,
}

fn choose_delta(conn: &Connection, id: &str, slot: u8, target: &[u8]) -> Result<Option<Delta>> {
  // The session index also orders entries by rowid. Look up precisely the
  // preceding recorded turn, even when concurrent requests complete out of order.
  let mut statement = conn.prepare_cached(
    "WITH previous AS (
       SELECT prev.request_id FROM request_metadata now
       JOIN request_metadata prev ON prev.session_id=now.session_id AND prev.rowid<now.rowid
       WHERE now.request_id=?1 AND trim(now.session_id)<>'' ORDER BY prev.rowid DESC LIMIT 1
     ), candidates AS (
       SELECT body_hash FROM request_bodies WHERE request_id=?1 AND slot=?3
       UNION SELECT body_hash FROM request_bodies WHERE request_id=(SELECT request_id FROM previous) AND slot=?2
     )
     SELECT obj.hash, obj.depth FROM candidates JOIN body_objects obj ON obj.hash=candidates.body_hash
     WHERE obj.depth<?4 AND obj.size BETWEEN 16 AND ?5",
  )?;
  let mut candidates = statement.query(params![
    id,
    slot,
    paired_base_slot(slot),
    MAX_LIVE_DEPTH,
    MAX_BODY_BYTES as i64
  ])?;
  let mut best: Option<Delta> = None;
  while let Some(candidate) = candidates.next()? {
    let base: Hash = candidate.get(0)?;
    let base_depth: u8 = candidate.get(1)?;
    if let Some(payload) = encode_body_delta(&load_object(conn, OBJECT_LOOKUP, &base, Some(base_depth))?, target)? {
      let depth = base_depth + 1;
      if best
        .as_ref()
        .is_none_or(|best| (payload.len(), depth) < (best.payload.len(), best.depth))
      {
        best = Some(Delta { base, depth, payload });
      }
    }
  }
  Ok(best)
}

/// Replacing a stage capture can orphan its previous object, then its base.
/// Both reverse lookups are indexed; shared objects and delta bases stay live.
fn remove_unused(conn: &Connection, mut hash: Option<Hash>) -> Result<()> {
  let mut stmt = conn.prepare_cached(
    "DELETE FROM body_objects WHERE hash=?1
     AND NOT EXISTS (SELECT 1 FROM request_bodies WHERE body_hash=?1)
     AND NOT EXISTS (SELECT 1 FROM body_objects WHERE base=?1)
     RETURNING base",
  )?;
  while let Some(key) = hash {
    hash = stmt
      .query_row([key], |r| r.get::<_, Option<Hash>>(0))
      .optional()?
      .flatten();
  }
  Ok(())
}

#[cfg(test)]
mod tests {
  use super::*;
  use crate::request_archive::{INBOUND_REQUEST_SLOT, OUTBOUND_REQUEST_SLOT};
  use flate2::{write::GzEncoder, Compression};
  use std::io::Write;

  fn add_request(conn: &Connection, id: &str, session: &str) -> Result<()> {
    conn.execute("INSERT INTO request_connection(request_id, ts) VALUES (?1, 1)", [id])?;
    conn.execute(
      "INSERT INTO request_metadata(request_id, session_id) VALUES (?1,?2)",
      (id, session),
    )?;
    Ok(())
  }

  #[test]
  fn identical_bodies_keep_distinct_capture_flags_and_missing_slots() -> anyhow::Result<()> {
    let mut conn = Connection::open_in_memory()?;
    conn.execute_batch(super::super::BOOTSTRAP)?;
    let tx = conn.transaction()?;
    for id in ["A", "B", "C", "D"] {
      add_request(&tx, id, "session")?;
    }
    let mut encoder = GzEncoder::new(Vec::new(), Compression::fast());
    encoder.write_all(b"hello")?;
    let compressed = encoder.finish()?;
    let headers = Some(br#"{"content-encoding":"gzip"}"#.as_slice());
    write(&tx, "A", INBOUND_REQUEST_SLOT, headers, Some(&compressed))?;
    write(&tx, "B", INBOUND_REQUEST_SLOT, None, Some(b"hello"))?;
    write(&tx, "C", INBOUND_REQUEST_SLOT, headers, Some(b"hello"))?;
    write(&tx, "D", INBOUND_REQUEST_SLOT, None, Some(&compressed))?;
    tx.commit()?;
    let objects: i64 = conn.query_row("SELECT count(*) FROM body_objects", [], |r| r.get(0))?;
    assert_eq!(objects, 2);
    assert_eq!(read(&conn, "A", 0)?, Some((b"hello".to_vec(), BODY_IS_DECODED)));
    assert_eq!(read(&conn, "B", 0)?, Some((b"hello".to_vec(), 0)));
    assert_eq!(read(&conn, "C", 0)?, Some((b"hello".to_vec(), 0)));
    assert_eq!(read(&conn, "D", 0)?, Some((compressed, 0)));

    let tx = conn.transaction()?;
    write(&tx, "A", 0, headers, Some(b"hello"))?;
    write(&tx, "A", 1, None, Some(b""))?;
    assert_eq!(read(&tx, "A", 0)?, Some((b"hello".to_vec(), 0)));
    assert_eq!(read(&tx, "A", 1)?, Some((Vec::new(), 0)));
    assert!(read(&tx, "A", 2)?.is_none());
    write(&tx, "A", 1, None, None)?;
    tx.rollback()?;
    assert_eq!(read(&conn, "A", 0)?, Some((b"hello".to_vec(), BODY_IS_DECODED)));
    Ok(())
  }

  #[test]
  fn interleaved_turns_use_bounded_bases_and_collect_only_unused_objects() -> anyhow::Result<()> {
    let mut conn = Connection::open_in_memory()?;
    conn.execute_batch(super::super::BOOTSTRAP)?;
    let tx = conn.transaction()?;
    let source: Vec<_> = (0..8192).map(|i| (i * 7 % 251) as u8).collect();
    let mut turn = source.clone();
    let mut last_id = String::new();
    for i in 0..7 {
      let id = format!("r{i}");
      add_request(&tx, &id, "session")?;
      add_request(&tx, &format!("other{i}"), "unrelated")?;
      turn[1500 + i * 37] ^= 0x7f;
      write(&tx, &id, INBOUND_REQUEST_SLOT, None, Some(&turn))?;
      let depth: u8 = tx.query_row(
        "SELECT depth FROM body_objects JOIN request_bodies ON hash=body_hash WHERE request_id=?1",
        [&id],
        |r| r.get(0),
      )?;
      assert_eq!(depth as usize, i % (usize::from(MAX_LIVE_DEPTH) + 1));
      assert_eq!(read(&tx, &id, INBOUND_REQUEST_SLOT)?, Some((turn.clone(), 0)));
      last_id = id;
    }
    let mut paired = turn.clone();
    paired.extend_from_slice(b"forwarded");
    write(&tx, &last_id, OUTBOUND_REQUEST_SLOT, None, Some(&paired))?;
    let base: Hash = tx.query_row(
      "SELECT base FROM request_bodies JOIN body_objects ON hash=body_hash WHERE request_id=?1 AND slot=?2",
      (&last_id, OUTBOUND_REQUEST_SLOT),
      |r| r.get(0),
    )?;
    assert_eq!(base, Hash::from(Sha256::digest(&turn)));
    for i in 0..7 {
      write(&tx, &format!("r{i}"), INBOUND_REQUEST_SLOT, None, None)?;
    }
    assert_eq!(read(&tx, &last_id, OUTBOUND_REQUEST_SLOT)?, Some((paired.clone(), 0)));
    let objects: i64 = tx.query_row("SELECT count(*) FROM body_objects", [], |r| r.get(0))?;
    assert_eq!(objects, 3);
    let corrupt = vec![0; source.len()];
    tx.execute("UPDATE body_objects SET payload=?1 WHERE depth=0", [&corrupt])?;
    assert!(read(&tx, &last_id, OUTBOUND_REQUEST_SLOT).is_err());
    write(&tx, &last_id, OUTBOUND_REQUEST_SLOT, None, None)?;
    let objects: i64 = tx.query_row("SELECT count(*) FROM body_objects", [], |r| r.get(0))?;
    assert_eq!(objects, 0);
    tx.commit()?;
    Ok(())
  }
}
