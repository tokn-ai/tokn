//! Canonical request bodies in a daily SQLite file. The digest identifies the
//! reconstructed bytes. Each capture records its own HTTP decoding outcome.

use crate::request_archive::{
  apply_body_delta, decode_body, encode_body_delta, paired_base_slot, BODY_IS_DECODED, BODY_IS_TEXT, MAX_BODY_BYTES,
};
use crate::Result;
use rusqlite::{params, Connection, OptionalExtension, Transaction};
use sha2::{Digest, Sha256};
use std::borrow::Cow;
use std::io;
use std::ops::Deref;
use tokn_core::request_body_storage::MAX_DELTA_DEPTH;

mod cache;

pub(super) use cache::BodyCache;
use cache::{Turn, Update};

type Hash = [u8; 32];
const PAYLOAD_LOOKUP: &str = "SELECT payload FROM body_objects WHERE hash=?1";

macro_rules! object_lookup {
  ($table:literal) => {
    concat!(
      "SELECT base, depth, size, length(payload),\n",
      "       CASE WHEN base IS NULL AND length(payload) = size THEN payload END\n",
      "FROM ",
      $table,
      " WHERE hash=?1"
    )
  };
}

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
  load_object(conn, object_lookup!("body_objects"), PAYLOAD_LOOKUP, hash)
}

/// History import attaches several day databases to a single transaction.
pub(crate) fn read_attached_object(conn: &Connection, schema: &str, hash: &Hash) -> Result<Vec<u8>> {
  let schema = crate::migrate::quote_ident(schema);
  let lookup = format!(object_lookup!("{schema}.body_objects"), schema = schema);
  let payload = format!("SELECT payload FROM {schema}.body_objects WHERE hash=?1");
  load_object(conn, &lookup, &payload, hash)
}

struct Object {
  base: Option<Hash>,
  depth: u8,
  size: u32,
  payload_len: u32,
  full: Option<Vec<u8>>,
}

fn load_object(conn: &Connection, lookup: &str, payload_lookup: &str, hash: &Hash) -> Result<Vec<u8>> {
  let mut objects = conn.prepare_cached(lookup)?;
  let mut current = *hash;
  let mut expected_depth = None;
  let mut chain = Vec::new();
  let mut bytes = loop {
    let Object {
      base,
      depth,
      size,
      payload_len,
      full,
    } = objects.query_row([current], |row| {
      Ok(Object {
        base: row.get(0)?,
        depth: row.get(1)?,
        size: row.get(2)?,
        payload_len: row.get(3)?,
        full: row.get(4)?,
      })
    })?;
    if depth > MAX_DELTA_DEPTH || expected_depth.is_some_and(|expected| expected != depth) {
      return Err(io::Error::new(io::ErrorKind::InvalidData, "inconsistent live body delta depth").into());
    }
    match (base, depth.checked_sub(1), full) {
      (None, None, Some(full)) => {
        validate_hash(&full, &current)?;
        break full;
      }
      (Some(base), Some(parent_depth), None) if size as usize <= MAX_BODY_BYTES && payload_len <= size => {
        chain.push((current, size as usize));
        current = base;
        expected_depth = Some(parent_depth);
      }
      _ => return Err(io::Error::new(io::ErrorKind::InvalidData, "invalid live body object").into()),
    }
  };

  // Keep at most one patch and the adjacent reconstructed bodies in memory,
  // even when reading the longest supported chain.
  if !chain.is_empty() {
    let mut payloads = conn.prepare_cached(payload_lookup)?;
    for (hash, size) in chain.into_iter().rev() {
      let payload: Vec<u8> = payloads.query_row([hash], |row| row.get(0))?;
      bytes = apply_body_delta(&bytes, &payload, size)?;
      validate_hash(&bytes, &hash)?;
    }
  }
  Ok(bytes)
}

fn validate_hash(bytes: &[u8], hash: &Hash) -> Result<()> {
  if Hash::from(Sha256::digest(bytes)) != *hash {
    return Err(io::Error::new(io::ErrorKind::InvalidData, "live body hash differs from its contents").into());
  }
  Ok(())
}

/// Publish cache changes only after the body and its HTTP metadata commit.
pub(super) struct Writer<'conn, 'cache> {
  tx: Transaction<'conn>,
  cache: Option<&'cache mut BodyCache>,
  depth: u8,
  window: u8,
  updates: Vec<Update>,
}

struct Delta {
  base: Hash,
  depth: u8,
  payload: Vec<u8>,
}

impl<'conn, 'cache> Writer<'conn, 'cache> {
  pub(super) fn new(tx: Transaction<'conn>, cache: Option<&'cache mut BodyCache>, depth: u8, window: u8) -> Self {
    Self {
      tx,
      cache,
      depth,
      window,
      updates: Vec::new(),
    }
  }

  pub(super) fn commit(self) -> Result<()> {
    self.tx.commit()?;
    if let Some(cache) = self.cache {
      for update in self.updates {
        cache.record(update, usize::from(self.window));
      }
    }
    Ok(())
  }

  /// Replace or clear a slot in the transaction that records its HTTP metadata.
  pub(super) fn write(&mut self, id: &str, slot: u8, headers: Option<&[u8]>, body: Option<&[u8]>) -> Result<()> {
    let old: Option<Hash> = self
      .tx
      .prepare_cached("SELECT body_hash FROM request_bodies WHERE request_id=?1 AND slot=?2")?
      .query_row((id, slot), |row| row.get(0))
      .optional()?;
    if body.is_none() && old.is_none() {
      return Ok(());
    }
    let turn: Option<Turn> = self
      .tx
      .prepare_cached("SELECT session_id, rowid FROM request_metadata WHERE request_id=?1 AND trim(session_id)<>''")?
      .query_row([id], |row| Ok(Turn::new(row.get(0)?, row.get(1)?)))
      .optional()?;

    let stored = if let Some(wire) = body {
      let decoded = headers.and_then(|headers| decode_body(headers, wire));
      let flags = if decoded.is_some() { BODY_IS_DECODED } else { 0 };
      let bytes = decoded.map_or(Cow::Borrowed(wire), Cow::Owned);
      let hash: Hash = Sha256::digest(&bytes).into();
      self.store_object(id, slot, turn.as_ref(), &hash, &bytes)?;
      self
        .tx
        .prepare_cached(
          "INSERT INTO request_bodies (request_id, slot, body_hash, flags) VALUES (?1,?2,?3,?4)
           ON CONFLICT(request_id,slot) DO UPDATE SET body_hash=excluded.body_hash, flags=excluded.flags",
        )?
        .execute(params![id, slot, hash, flags])?;
      if old != Some(hash) {
        remove_unused(&self.tx, old)?;
      }
      Some((hash, bytes))
    } else {
      self
        .tx
        .prepare_cached("DELETE FROM request_bodies WHERE request_id=?1 AND slot=?2")?
        .execute((id, slot))?;
      remove_unused(&self.tx, old)?;
      None
    };
    if let (Some(_), Some(turn)) = (&self.cache, turn) {
      self.updates.push(Update {
        turn,
        slot,
        body: stored
          .filter(|(_, bytes)| BodyCache::can_retain(bytes.len()))
          .map(|(hash, bytes)| (hash, bytes.into_owned().into_boxed_slice())),
      });
    }
    Ok(())
  }

  fn object(&self, turn: Option<&Turn>, hash: &Hash) -> Result<Cow<'_, [u8]>> {
    if let (Some(cache), Some(turn)) = (&self.cache, turn) {
      if let Some(bytes) = cache.get(turn, hash) {
        return Ok(Cow::Borrowed(bytes));
      }
    }
    Ok(Cow::Owned(read_object(&self.tx, hash)?))
  }

  fn store_object(&self, id: &str, slot: u8, turn: Option<&Turn>, hash: &Hash, bytes: &[u8]) -> Result<()> {
    let exists: bool = self
      .tx
      .prepare_cached("SELECT EXISTS(SELECT 1 FROM body_objects WHERE hash=?1)")?
      .query_row([hash], |r| r.get(0))?;
    if exists {
      if self.object(turn, hash)?.as_ref() != bytes {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "live body hash collision").into());
      }
      return Ok(());
    }
    let delta = if self.depth > 0 && (64..=MAX_BODY_BYTES).contains(&bytes.len()) {
      self.choose_delta(id, slot, turn, bytes)?
    } else {
      None
    };
    let (base, depth, payload) = match &delta {
      Some(delta) => (Some(delta.base), delta.depth, delta.payload.as_slice()),
      None => (None, 0, bytes),
    };
    self
      .tx
      .prepare_cached("INSERT INTO body_objects (hash, base, depth, size, payload) VALUES (?1,?2,?3,?4,?5)")?
      .execute(params![hash, base, depth, bytes.len() as i64, payload])?;
    Ok(())
  }

  fn choose_delta(&self, id: &str, slot: u8, turn: Option<&Turn>, target: &[u8]) -> Result<Option<Delta>> {
    // Select recorded turns before joining body slots. Completion order can
    // differ from recording order, and some turns never capture this slot.
    let mut statement = self.tx.prepare_cached(
      "WITH previous AS (
       SELECT request_id FROM request_metadata
       WHERE session_id=?6 AND rowid<?7 ORDER BY rowid DESC LIMIT ?8
     ), candidates AS (
       SELECT body_hash FROM request_bodies WHERE request_id=?1 AND slot=?3
       UNION SELECT body_hash FROM request_bodies WHERE request_id IN (SELECT request_id FROM previous) AND slot=?2
     )
     SELECT obj.hash, obj.depth FROM candidates JOIN body_objects obj ON obj.hash=candidates.body_hash
     WHERE obj.depth<?4 AND obj.size BETWEEN 16 AND ?5",
    )?;
    let mut candidates = statement.query(params![
      id,
      slot,
      paired_base_slot(slot),
      self.depth,
      MAX_BODY_BYTES as i64,
      turn.map(|turn| turn.session.as_str()),
      turn.map(|turn| turn.rowid),
      self.window
    ])?;
    let mut best: Option<Delta> = None;
    while let Some(candidate) = candidates.next()? {
      let base: Hash = candidate.get(0)?;
      let depth = candidate.get::<_, u8>(1)? + 1;
      if let Some(payload) = encode_body_delta(&self.object(turn, &base)?, target)? {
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
}

impl<'conn> Deref for Writer<'conn, '_> {
  type Target = Transaction<'conn>;

  fn deref(&self) -> &Self::Target {
    &self.tx
  }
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
    let mut tx = Writer::new(conn.transaction()?, None, 4, 1);
    for id in ["A", "B", "C", "D"] {
      add_request(&tx, id, "session")?;
    }
    let mut encoder = GzEncoder::new(Vec::new(), Compression::fast());
    encoder.write_all(b"hello")?;
    let compressed = encoder.finish()?;
    let headers = Some(br#"{"content-encoding":"gzip"}"#.as_slice());
    tx.write("A", INBOUND_REQUEST_SLOT, headers, Some(&compressed))?;
    tx.write("B", INBOUND_REQUEST_SLOT, None, Some(b"hello"))?;
    tx.write("C", INBOUND_REQUEST_SLOT, headers, Some(b"hello"))?;
    tx.write("D", INBOUND_REQUEST_SLOT, None, Some(&compressed))?;
    tx.commit()?;
    let objects: i64 = conn.query_row("SELECT count(*) FROM body_objects", [], |r| r.get(0))?;
    assert_eq!(objects, 2);
    assert_eq!(read(&conn, "A", 0)?, Some((b"hello".to_vec(), BODY_IS_DECODED)));
    assert_eq!(read(&conn, "B", 0)?, Some((b"hello".to_vec(), 0)));
    assert_eq!(read(&conn, "C", 0)?, Some((b"hello".to_vec(), 0)));
    assert_eq!(read(&conn, "D", 0)?, Some((compressed, 0)));

    let mut tx = Writer::new(conn.transaction()?, None, 4, 1);
    tx.write("A", 0, headers, Some(b"hello"))?;
    tx.write("A", 1, None, Some(b""))?;
    assert_eq!(read(&tx, "A", 0)?, Some((b"hello".to_vec(), 0)));
    assert_eq!(read(&tx, "A", 1)?, Some((Vec::new(), 0)));
    assert!(read(&tx, "A", 2)?.is_none());
    tx.write("A", 1, None, None)?;
    drop(tx);
    assert_eq!(read(&conn, "A", 0)?, Some((b"hello".to_vec(), BODY_IS_DECODED)));
    Ok(())
  }

  #[test]
  fn interleaved_turns_use_bounded_bases_and_collect_only_unused_objects() -> anyhow::Result<()> {
    let mut conn = Connection::open_in_memory()?;
    conn.execute_batch(super::super::BOOTSTRAP)?;
    let mut tx = Writer::new(conn.transaction()?, None, 4, 1);
    let source: Vec<_> = (0..8192).map(|i| (i * 7 % 251) as u8).collect();
    let mut turn = source.clone();
    let mut last_id = String::new();
    for i in 0..7 {
      let id = format!("r{i}");
      add_request(&tx, &id, "session")?;
      add_request(&tx, &format!("other{i}"), "unrelated")?;
      turn[1500 + i * 37] ^= 0x7f;
      tx.write(&id, INBOUND_REQUEST_SLOT, None, Some(&turn))?;
      let depth: u8 = tx.query_row(
        "SELECT depth FROM body_objects JOIN request_bodies ON hash=body_hash WHERE request_id=?1",
        [&id],
        |r| r.get(0),
      )?;
      assert_eq!(depth as usize, i % 5);
      assert_eq!(read(&tx, &id, INBOUND_REQUEST_SLOT)?, Some((turn.clone(), 0)));
      last_id = id;
    }
    let mut paired = turn.clone();
    paired.extend_from_slice(b"forwarded");
    tx.write(&last_id, OUTBOUND_REQUEST_SLOT, None, Some(&paired))?;
    let base: Hash = tx.query_row(
      "SELECT base FROM request_bodies JOIN body_objects ON hash=body_hash WHERE request_id=?1 AND slot=?2",
      (&last_id, OUTBOUND_REQUEST_SLOT),
      |r| r.get(0),
    )?;
    assert_eq!(base, Hash::from(Sha256::digest(&turn)));
    for i in 0..7 {
      tx.write(&format!("r{i}"), INBOUND_REQUEST_SLOT, None, None)?;
    }
    assert_eq!(read(&tx, &last_id, OUTBOUND_REQUEST_SLOT)?, Some((paired.clone(), 0)));
    let objects: i64 = tx.query_row("SELECT count(*) FROM body_objects", [], |r| r.get(0))?;
    assert_eq!(objects, 3);
    let corrupt = vec![0; source.len()];
    tx.execute("UPDATE body_objects SET payload=?1 WHERE depth=0", [&corrupt])?;
    assert!(read(&tx, &last_id, OUTBOUND_REQUEST_SLOT).is_err());
    tx.write(&last_id, OUTBOUND_REQUEST_SLOT, None, None)?;
    let objects: i64 = tx.query_row("SELECT count(*) FROM body_objects", [], |r| r.get(0))?;
    assert_eq!(objects, 0);
    tx.commit()?;
    Ok(())
  }

  #[test]
  fn search_window_counts_recorded_turns_before_looking_up_slots() -> anyhow::Result<()> {
    let mut conn = Connection::open_in_memory()?;
    conn.execute_batch(super::super::BOOTSTRAP)?;
    let mut tx = Writer::new(conn.transaction()?, None, 16, 4);
    let base: Vec<_> = (0..8192).map(|i| (i * 7 % 251) as u8).collect();
    for id in ["base", "missing-1", "missing-2", "missing-3", "edge", "outside"] {
      add_request(&tx, id, "session")?;
    }
    tx.write("base", INBOUND_REQUEST_SLOT, None, Some(&base))?;
    let mut target = base.clone();
    target[27] ^= 0xff;
    tx.write("outside", INBOUND_REQUEST_SLOT, None, Some(&target))?;
    target[27] ^= 0x7f;
    tx.write("edge", INBOUND_REQUEST_SLOT, None, Some(&target))?;
    let depth = |id: &str| -> rusqlite::Result<u8> {
      tx.query_row(
        "SELECT depth FROM body_objects JOIN request_bodies ON hash=body_hash WHERE request_id=?1",
        [id],
        |row| row.get(0),
      )
    };
    assert_eq!(depth("outside")?, 0);
    assert_eq!(depth("edge")?, 1);
    assert_eq!(read(&tx, "edge", INBOUND_REQUEST_SLOT)?, Some((target, 0)));
    Ok(())
  }

  #[test]
  fn cache_publishes_only_committed_bodies() -> anyhow::Result<()> {
    let mut conn = Connection::open_in_memory()?;
    conn.execute_batch(super::super::BOOTSTRAP)?;
    add_request(&conn, "request", "session")?;
    let turn = Turn::new("session".into(), 1);
    let mut cache = BodyCache::default();
    let hash = Sha256::digest(b"body").into();
    {
      let mut tx = Writer::new(conn.transaction()?, Some(&mut cache), 16, 4);
      tx.write("request", INBOUND_REQUEST_SLOT, None, Some(b"body"))?;
    }
    assert_eq!(cache.get(&turn, &hash), None);
    assert_eq!(read(&conn, "request", INBOUND_REQUEST_SLOT)?, None);
    let mut tx = Writer::new(conn.transaction()?, Some(&mut cache), 16, 4);
    tx.write("request", INBOUND_REQUEST_SLOT, None, Some(b"body"))?;
    tx.commit()?;
    assert_eq!(cache.get(&turn, &hash), Some(b"body".as_slice()));
    Ok(())
  }
}
