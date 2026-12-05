use super::Hash;
use sha2::{Digest, Sha256};
use std::collections::HashMap;

const CACHE_BYTES: usize = 128 * 1024 * 1024;
const CACHE_ENTRIES: usize = 2_048;

pub(super) struct Turn {
  pub session: String,
  pub rowid: i64,
  cache_key: Hash,
}

impl Turn {
  pub(super) fn new(session: String, rowid: i64) -> Self {
    let cache_key = Sha256::digest(session.as_bytes()).into();
    Self {
      session,
      rowid,
      cache_key,
    }
  }
}

pub(super) struct Update {
  pub turn: Turn,
  pub slot: u8,
  pub body: Option<(Hash, Box<[u8]>)>,
}

struct Entry {
  rowid: i64,
  hash: Hash,
  bytes: Box<[u8]>,
  sequence: u64,
}

#[derive(Default)]
pub(in crate::requests) struct BodyCache {
  scope: Option<u64>,
  // Keep a fixed-size key for each session regardless of the input ID length.
  sessions: HashMap<Hash, [Vec<Entry>; 4]>,
  bytes: usize,
  entries: usize,
  sequence: u64,
}

impl BodyCache {
  pub(super) fn can_retain(size: usize) -> bool {
    (1..=CACHE_BYTES).contains(&size)
  }

  pub(in crate::requests) fn set_scope(&mut self, scope: u64) {
    if self.scope != Some(scope) {
      *self = Self {
        scope: Some(scope),
        ..Self::default()
      };
    }
  }

  pub(super) fn get(&self, turn: &Turn, hash: &Hash) -> Option<&[u8]> {
    self
      .sessions
      .get(&turn.cache_key)?
      .iter()
      .flatten()
      .find(|entry| &entry.hash == hash)
      .map(|entry| entry.bytes.as_ref())
  }

  pub(super) fn record(&mut self, update: Update, window: usize) {
    let Update { turn, slot, body } = update;
    let slots = match body {
      Some(_) => self.sessions.entry(turn.cache_key).or_default(),
      None => match self.sessions.get_mut(&turn.cache_key) {
        Some(slots) => slots,
        None => return,
      },
    };
    let entries = &mut slots[usize::from(slot)];
    let pos = entries.partition_point(|entry| entry.rowid < turn.rowid);
    if entries.get(pos).is_some_and(|entry| entry.rowid == turn.rowid) {
      self.bytes -= entries.remove(pos).bytes.len();
      self.entries -= 1;
    }
    if let Some((hash, bytes)) = body {
      self.sequence += 1;
      self.bytes += bytes.len();
      self.entries += 1;
      entries.insert(
        pos,
        Entry {
          rowid: turn.rowid,
          hash,
          bytes,
          sequence: self.sequence,
        },
      );
      if entries.len() > window {
        self.bytes -= entries.remove(0).bytes.len();
        self.entries -= 1;
      }
    }
    if slots.iter().all(Vec::is_empty) {
      self.sessions.remove(&turn.cache_key);
    }
    while self.bytes > CACHE_BYTES || self.entries > CACHE_ENTRIES {
      self.evict_oldest();
    }
  }

  fn evict_oldest(&mut self) {
    let (session, slot, index) = self
      .sessions
      .iter()
      .flat_map(|(session, slots)| {
        slots.iter().enumerate().flat_map(move |(slot, entries)| {
          entries
            .iter()
            .enumerate()
            .map(move |(index, entry)| (session, slot, index, entry.sequence))
        })
      })
      .min_by_key(|&(_, _, _, sequence)| sequence)
      .map(|(&session, slot, index, _)| (session, slot, index))
      .expect("cache above its limit contains entries");
    let slots = self.sessions.get_mut(&session).expect("cached session");
    self.bytes -= slots[slot].remove(index).bytes.len();
    self.entries -= 1;
    if slots.iter().all(Vec::is_empty) {
      self.sessions.remove(&session);
    }
  }
}

#[cfg(test)]
mod tests {
  use super::*;

  #[test]
  fn keeps_newest_turns_and_replaces_or_clears_slots() {
    let mut cache = BodyCache::default();
    for rowid in [2, 4, 5, 6, 3, 1, 4] {
      let byte = rowid as u8;
      cache.record(
        Update {
          turn: Turn::new("session".into(), rowid),
          slot: 0,
          body: Some(([byte; 32], Box::new([byte]))),
        },
        4,
      );
    }
    let turn = Turn::new("session".into(), 7);
    assert_eq!(cache.get(&turn, &[2; 32]), None);
    assert_eq!(cache.get(&turn, &[3; 32]), Some(&[3][..]));
    assert_eq!(cache.entries, 4);
    cache.record(
      Update {
        turn: Turn::new("session".into(), 4),
        slot: 0,
        body: None,
      },
      4,
    );
    assert_eq!(cache.get(&turn, &[4; 32]), None);
    assert_eq!(cache.bytes, 3);
    cache.set_scope(1);
    assert_eq!(cache.entries, 0);
  }
}
