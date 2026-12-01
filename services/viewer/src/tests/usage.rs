use rusqlite::params;
use time::{Date, Month};
use tokn_persistence::usage::UsageDb;

use super::support::tempdir;
use crate::{daily_activity, get_session_usage, usage::daily_activity_at};

#[test]
fn reporting_empty_usage_keeps_storage_unmodified() {
  let root = tempfile::tempdir().unwrap();
  let db = root.path().join("not-created").join("usage.db");
  assert!(
    crate::usage_summary(&db, std::time::Duration::from_secs(3600), None, None)
      .unwrap()
      .is_empty()
  );
  assert!(!db.parent().unwrap().exists());
}

#[test]
fn daily_activity_counts_complete_utc_date_buckets() {
  const DAY_MS: i64 = 86_400_000;
  let dir = tempdir();
  let usage_db = dir.join("usage.db");
  drop(UsageDb::open(&usage_db).unwrap());
  let conn = rusqlite::Connection::open(&usage_db).unwrap();
  let today = Date::from_calendar_date(2024, Month::March, 1)
    .unwrap()
    .midnight()
    .assume_utc()
    .unix_timestamp()
    * 1_000;
  let first_day = today - 364 * DAY_MS;
  for ts in [
    first_day - 1,
    first_day,
    first_day + DAY_MS - 1,
    today - DAY_MS,
    today - 1,
    today,
    today + DAY_MS - 1,
    today + DAY_MS,
  ] {
    conn
      .execute("INSERT INTO requests (ts, model) VALUES (?1, 'test-model')", [ts])
      .unwrap();
  }
  drop(conn);

  let activity = daily_activity_at(&usage_db, today + 12 * 60 * 60 * 1_000).unwrap();
  assert_eq!(activity.len(), 365);
  assert_eq!(activity[0].day, "2023-03-03");
  assert_eq!(activity[0].requests, 2);
  assert_eq!(activity[1].day, "2023-03-04");
  assert_eq!(activity[1].requests, 0);
  assert_eq!(activity[363].day, "2024-02-29");
  assert_eq!(activity[363].requests, 2);
  assert_eq!(activity[364].day, "2024-03-01");
  assert_eq!(activity[364].requests, 2);
  assert_eq!(activity.iter().map(|day| day.requests).sum::<u64>(), 6);
}

#[test]
fn daily_activity_distinguishes_missing_and_unreadable_usage_storage() {
  let dir = tempdir();
  let usage_db = dir.join("usage.db");
  assert!(daily_activity(&usage_db).unwrap().is_empty());
  assert!(!usage_db.exists());

  std::fs::write(&usage_db, "invalid database").unwrap();
  assert!(daily_activity(&usage_db).is_err());
}

#[test]
fn missing_usage_database_has_no_session_usage_and_is_not_created() {
  let dir = tempdir();
  let usage_db = dir.join("usage.db");

  assert_eq!(get_session_usage(&usage_db, "session-1").unwrap(), None);
  assert!(!usage_db.exists());
}

#[test]
fn session_usage_aggregates_only_matching_usage_database_rows() {
  let dir = tempdir();
  let usage_db = dir.join("usage.db");
  drop(UsageDb::open(&usage_db).unwrap());
  let conn = rusqlite::Connection::open(&usage_db).unwrap();
  for (request_id, session_id, usage_json) in [
    (
      "request-1",
      "session-1",
      Some(r#"{"input":100,"output":20,"total":120,"cache_read":80,"reasoning":5}"#),
    ),
    (
      "request-2",
      "session-1",
      Some(r#"{"input":200,"output":30,"cache_read":120,"cache_write":10,"reasoning":7}"#),
    ),
    ("request-3", "session-1", None),
    ("request-other", "session-2", Some(r#"{"input":999}"#)),
  ] {
    conn
      .execute(
        "INSERT INTO requests (ts, session_id, request_id, model, usage_json)
         VALUES (1784444800000, ?1, ?2, 'gpt-test', ?3)",
        params![session_id, request_id, usage_json],
      )
      .unwrap();
  }
  drop(conn);

  let usage = get_session_usage(&usage_db, "session-1").unwrap().unwrap();
  assert_eq!(usage.request_count, 3);
  assert_eq!(usage.requests_with_usage, 2);
  assert_eq!(usage.input_tokens, Some(300));
  assert_eq!(usage.output_tokens, Some(50));
  assert_eq!(usage.total_tokens, Some(350));
  assert_eq!(usage.cache_read_tokens, Some(200));
  assert_eq!(usage.cache_write_tokens, Some(10));
  assert_eq!(usage.reasoning_tokens, Some(12));
  assert_eq!(usage.requests.len(), 3);
  let request_1 = usage
    .requests
    .iter()
    .find(|request| request.request_id == "request-1")
    .unwrap();
  assert_eq!(request_1.context_tokens, Some(100));
  assert_eq!(request_1.input_delta_tokens, Some(20));
  assert_eq!(request_1.output_tokens, Some(20));
  let request_2 = usage
    .requests
    .iter()
    .find(|request| request.request_id == "request-2")
    .unwrap();
  assert_eq!(request_2.context_tokens, Some(200));
  assert_eq!(request_2.input_delta_tokens, Some(80));
  assert_eq!(request_2.output_tokens, Some(30));
  assert_eq!(get_session_usage(&usage_db, "missing").unwrap(), None);
}
