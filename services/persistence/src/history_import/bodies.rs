use super::{invalid, qualified, Result, TableImportReport};
use crate::requests::bodies::{read_attached_object, read_object};
use rusqlite::{params, Connection, OptionalExtension};
use std::collections::HashMap;

type Hash = [u8; 32];

pub(super) fn import(source: &Connection, target: &Connection, alias: &str) -> Result<TableImportReport> {
  let table = qualified(alias, "body_objects");
  let mut importer = BodyImport {
    source,
    target,
    alias,
    find: format!("SELECT depth FROM {table} WHERE hash=?1"),
    insert: format!("INSERT INTO {table} (hash,base,depth,size,payload) VALUES (?1,?2,?3,?4,?5)"),
    depths: HashMap::new(),
    report: TableImportReport {
      table: "body_objects".into(),
      inserted: 0,
      identical_skipped: 0,
    },
  };
  // Follow only the bases needed by the chosen target representations. A
  // shared hash might already be stored there with an entirely different base.
  let mut stmt = source.prepare("SELECT DISTINCT body_hash FROM request_bodies")?;
  let mut roots = stmt.query([])?;
  while let Some(row) = roots.next()? {
    importer.copy(&row.get(0)?)?;
  }
  Ok(importer.report)
}

struct BodyImport<'a> {
  source: &'a Connection,
  target: &'a Connection,
  alias: &'a str,
  find: String,
  insert: String,
  depths: HashMap<Hash, u8>,
  report: TableImportReport,
}

impl BodyImport<'_> {
  fn copy(&mut self, hash: &Hash) -> Result<u8> {
    if let Some(&depth) = self.depths.get(hash) {
      return Ok(depth);
    }
    // Validate the whole source chain, even when a target object supersedes it.
    let bytes = read_object(self.source, hash)?;
    let existing: Option<u8> = self
      .target
      .prepare_cached(&self.find)?
      .query_row([hash], |r| r.get(0))
      .optional()?;
    let depth = if let Some(depth) = existing {
      if read_attached_object(self.target, self.alias, hash)? != bytes {
        return Err(invalid("Nonidentical collision for a request body hash"));
      }
      self.report.identical_skipped += 1;
      depth
    } else {
      let (base, depth): (Option<Hash>, u8) = self
        .source
        .prepare_cached("SELECT base,depth FROM body_objects WHERE hash=?1")?
        .query_row([hash], |r| Ok((r.get(0)?, r.get(1)?)))?;
      let mut representation = None;
      if let Some(base) = base {
        let parent_depth = self.copy(&base)?;
        // A deeper existing base would lengthen the chain. Store this child
        // full instead. A shallower base safely shortens the original delta.
        if parent_depth < depth {
          let patch = self
            .source
            .prepare_cached("SELECT payload FROM body_objects WHERE hash=?1")?
            .query_row([hash], |r| r.get::<_, Vec<u8>>(0))?;
          representation = Some((base, parent_depth + 1, patch));
        }
      }
      let size = bytes.len() as i64;
      let (base, depth, payload) = match representation {
        Some((base, depth, patch)) => (Some(base), depth, patch),
        None => (None, 0, bytes),
      };
      self
        .target
        .prepare_cached(&self.insert)?
        .execute(params![hash, base, depth, size, payload])?;
      self.report.inserted += 1;
      depth
    };
    self.depths.insert(*hash, depth);
    Ok(depth)
  }
}
