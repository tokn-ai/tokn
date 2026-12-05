//! Configuration models and compilation of shared execution rules.
//!
//! File loading and gateway service settings are available with `std`.
#![cfg_attr(not(feature = "std"), no_std)]

#[macro_use]
extern crate alloc;

#[cfg(feature = "std")]
pub mod error;
#[cfg(feature = "std")]
mod file_identity;
#[cfg(feature = "std")]
pub mod files;
#[cfg(feature = "std")]
pub mod paths;
#[cfg(feature = "std")]
mod schema;
#[cfg(feature = "std")]
mod standard;
pub mod v2;
#[cfg(feature = "std")]
pub use standard::*;

pub const DEFAULT_SESSION_TTL_SECS: u64 = 18_000;

const fn default_body_delta_depth() -> u8 {
  tokn_core::request_body_storage::DEFAULT_DELTA_DEPTH
}

const fn default_body_delta_window() -> u8 {
  tokn_core::request_body_storage::DEFAULT_DELTA_WINDOW
}

#[cfg(feature = "std")]
fn body_delta_settings_error(depth: u8, window: u8) -> Option<(&'static str, String)> {
  use tokn_core::request_body_storage::{MAX_DELTA_DEPTH, MAX_DELTA_WINDOW};

  if depth > MAX_DELTA_DEPTH {
    return Some(("body_delta_depth", format!("must be between 0 and {MAX_DELTA_DEPTH}")));
  }
  if !(1..=MAX_DELTA_WINDOW).contains(&window) {
    return Some(("body_delta_window", format!("must be between 1 and {MAX_DELTA_WINDOW}")));
  }
  None
}

pub(crate) fn model_score_pattern_error(pattern: &str) -> Option<&'static str> {
  if pattern.trim().is_empty() || pattern.trim() != pattern {
    return Some("model score patterns must be non-empty and have no surrounding whitespace");
  }
  let wildcard_count = pattern.bytes().filter(|byte| *byte == b'*').count();
  if wildcard_count > 1 || wildcard_count == 1 && !pattern.ends_with('*') {
    return Some("model score patterns may contain only one wildcard, at the end");
  }
  None
}
