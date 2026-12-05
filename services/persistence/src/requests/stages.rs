//! Requests stage-event persistence.
//!
//! Subscribes to `Event::Requests(RequestEvent { request_id, attempt, payload })`
//! and writes one row per `(request_id, attempt)` into the per-day
//! `requests/<YYYY-MM-DD>.db` files. Mirrors the incremental pattern of
//! the legacy lifecycle writer ([`super::legacy`]): a single INSERT in
//! [`RequestEventHandler::on_started`] and one UPDATE per subsequent stage.
//!
//! `RequestEventHandler` owns the stage-event persistence semantics while
//! [`RequestsDb`] stays the low-level day-rotated connection cache and
//! `request_id → day` index used to route updates to the correct file.

use super::{bodies, composite_request_id, DayConnection, RequestsDb};
use crate::request_archive::{
  FIELDS, INBOUND_REQUEST_SLOT, INBOUND_RESPONSE_SLOT, OUTBOUND_REQUEST_SLOT, OUTBOUND_RESPONSE_SLOT,
};
use crate::{headers_json, Result};
use rusqlite::{params, OptionalExtension};
use serde_json::{Map, Value};
use std::path::PathBuf;
use tokn_core::event::{Event, EventHandler};
use tokn_core::request_body_storage::{DEFAULT_DELTA_DEPTH, DEFAULT_DELTA_WINDOW, MAX_DELTA_DEPTH, MAX_DELTA_WINDOW};
use tokn_core::request_classification::RequestClassification;
use tokn_core::request_event::{
  IngressRejection, RecordEvent, RequestEndpoint, RequestEventPayload, Stage, StageEvent,
};

/// `EventHandler` that persists requests stage events into the requests DB.
/// Construct once and register with `spawn_event_loop`; its dedicated worker
/// preserves event order while this handler maintains its per-day connection
/// cache.
pub struct RequestEventHandler {
  db: RequestsDb,
  body_cache: bodies::BodyCache,
  body_delta: BodyDeltaOptions,
  options: RequestPersistenceOptions,
}

/// Independent safety policy for projecting event bodies into SQLite.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RequestPersistenceOptions {
  pub record_request_bodies: bool,
  /// Save a body in full only when its byte length does not exceed this limit.
  /// Oversized bodies are omitted while the request metadata remains recorded.
  pub body_max_bytes: usize,
}

impl Default for RequestPersistenceOptions {
  fn default() -> Self {
    Self {
      record_request_bodies: true,
      body_max_bytes: 10 * 1024 * 1024,
    }
  }
}

#[derive(Clone, Copy)]
struct BodyDeltaOptions {
  depth: u8,
  window: u8,
}

pub struct InboundConnectionUpdate<'a> {
  user: Option<&'a str>,
  api_key_id: Option<&'a str>,
  local_addr: Option<&'a str>,
  peer_addr: Option<&'a str>,
  mode: &'a str,
  method: &'a str,
  inbound_method: &'a str,
  url: Option<&'a str>,
}

struct RecordWriter<'a> {
  id: &'a str,
  conn: &'a mut DayConnection,
  body_cache: &'a mut bodies::BodyCache,
  body_delta: BodyDeltaOptions,
  options: RequestPersistenceOptions,
}

impl RequestEventHandler {
  pub fn new(requests_dir: PathBuf) -> Result<Self> {
    Self::with_options(requests_dir, RequestPersistenceOptions::default())
  }

  pub fn with_options(requests_dir: PathBuf, options: RequestPersistenceOptions) -> Result<Self> {
    Self::with_body_delta_options(requests_dir, options, DEFAULT_DELTA_DEPTH, DEFAULT_DELTA_WINDOW)
  }

  /// Set the maximum delta depth and the number of preceding session turns to search.
  /// A depth of zero keeps deduplication and disables delta encoding.
  pub fn with_body_delta_options(
    requests_dir: PathBuf,
    options: RequestPersistenceOptions,
    depth: u8,
    window: u8,
  ) -> Result<Self> {
    if depth > MAX_DELTA_DEPTH || !(1..=MAX_DELTA_WINDOW).contains(&window) {
      return Err(
        std::io::Error::new(
          std::io::ErrorKind::InvalidInput,
          "invalid request body delta depth or window",
        )
        .into(),
      );
    }
    Ok(Self {
      db: RequestsDb::new(requests_dir)?,
      body_cache: bodies::BodyCache::default(),
      body_delta: BodyDeltaOptions { depth, window },
      options,
    })
  }
}

impl DayConnection {
  fn body_writer<'conn, 'cache>(
    &'conn mut self,
    cache: &'cache mut bodies::BodyCache,
    options: BodyDeltaOptions,
  ) -> Result<bodies::Writer<'conn, 'cache>> {
    let tx = self.connection.transaction()?;
    if self.schema_version <= 9 {
      return Ok(bodies::Writer::new(tx, None, options.depth.min(4), 1));
    }
    cache.set_scope(self.cache_scope);
    Ok(bodies::Writer::new(tx, Some(cache), options.depth, options.window))
  }
}

impl EventHandler for RequestEventHandler {
  fn handle(&mut self, event: &Event) {
    let Event::Requests(r2) = event else {
      return;
    };
    if matches!(r2.payload, RequestEventPayload::Custom(_)) {
      return;
    }
    let request_id = r2.request_id.as_str();
    let attempt = r2.attempt;
    let result = match &r2.payload {
      RequestEventPayload::Custom(_) => unreachable!("custom request events were filtered before locking"),
      RequestEventPayload::Stage(stage) => match stage {
        StageEvent::Started { request_endpoint } => self.on_started(request_id, attempt, r2.ts, Some(request_endpoint)),
        StageEvent::Extract(s) => self.on_extract(
          request_id,
          attempt,
          s.model.as_str(),
          s.stream,
          s.session_id.as_deref(),
          s.initiator.as_deref(),
          s.request_classification,
          &s.headers,
          &s.raw_body,
        ),
        StageEvent::Resolve(s) => self.on_resolve(
          request_id,
          attempt,
          s.account_id.as_str(),
          s.provider_id.as_str(),
          s.upstream_endpoint.map(RequestEndpoint::from).as_ref(),
        ),
        StageEvent::BuildHeaders(s) => self.on_build_headers(request_id, attempt, &s.headers),
        StageEvent::ConvertRequest(s) => self.on_convert_request(request_id, attempt, &s.upstream_wire_body),
        StageEvent::Send(s) => self.on_send(request_id, attempt, r2.ts, s.status, &s.headers),
        StageEvent::ConvertResponse(s) => {
          let body_bytes = s
            .body
            .as_ref()
            .map(|v| bytes::Bytes::from(serde_json::to_vec(v.as_ref()).unwrap_or_default()));
          self.write_converted_response(request_id, attempt, s.status, &s.headers, body_bytes.as_ref())
        }
        StageEvent::Error { stage, message, .. } => self.on_error(request_id, attempt, *stage, message.as_str()),
        StageEvent::Completed { .. } => self.on_completed(request_id, attempt, r2.ts),
      },
      // Record events capture transport-adjacent facts that live alongside
      // the stage lifecycle. Some of them overlap with stage summaries, but
      // they may still be the only persistence signal on error paths.
      RequestEventPayload::Record(RecordEvent::IngressRejected(rejection)) => {
        self.on_ingress_rejected(request_id, attempt, r2.ts, rejection)
      }
      RequestEventPayload::Record(record) => self.on_record(request_id, attempt, r2.ts, record),
    };
    if let Err(e) = result {
      tracing::warn!(error = %e, request_id, attempt, "requests persistence write failed");
    }
  }
}

impl RequestEventHandler {
  fn on_record(&mut self, request_id: &str, attempt: u32, ts: i64, record: &RecordEvent) -> Result<()> {
    let id = composite_request_id(request_id, attempt);
    let day = self.db.request_day_or_ts(&id, ts);
    let _lock = self.db.lock_day(&day)?;
    if self.db.pinned_day(&id).is_none() {
      if let Err(error) = self.write_started(&id, day.clone(), ts, None) {
        tracing::warn!(%error, request_id, attempt, "requests record bootstrap failed");
        return Ok(());
      }
    }
    let latency_header_ms = if matches!(record, RecordEvent::UpstreamResp { .. }) {
      self.db.latency_since_start(&id, ts)
    } else {
      0
    };
    let Ok(conn) = self.db.conn_for_day(&day) else {
      tracing::warn!(request_id = %id, "requests record connection unavailable");
      return Ok(());
    };
    let writer = RecordWriter {
      id: &id,
      conn,
      body_cache: &mut self.body_cache,
      body_delta: self.body_delta,
      options: self.options,
    };
    match record {
      RecordEvent::IngressRejected(_) => unreachable!("ingress rejections have their own bootstrap timestamp"),
      RecordEvent::InboundConnection {
        user,
        api_key_id,
        local_addr,
        peer_addr,
        mode,
        method,
        inbound_method,
        url,
      } => writer.inbound_connection(InboundConnectionUpdate {
        user: user.as_deref(),
        api_key_id: api_key_id.as_deref(),
        local_addr: local_addr.as_deref(),
        peer_addr: peer_addr.as_deref(),
        mode: mode.as_str(),
        method: method.as_str(),
        inbound_method: inbound_method.as_str(),
        url: url.as_deref(),
      }),
      RecordEvent::UpstreamReq {
        method,
        url,
        headers,
        body,
      } => writer.upstream_req(method, url, headers, body),
      RecordEvent::UpstreamResp { status, headers } => writer.upstream_resp(latency_header_ms, *status, headers),
      RecordEvent::UpstreamBody { body, .. } => writer.upstream_body(body),
      RecordEvent::ConvertedBody { body, .. } => writer.converted_body(body),
      RecordEvent::Usage(usage) => writer.usage(usage),
    }
  }

  fn with_record_writer(
    &mut self,
    id: &str,
    missing_message: &str,
    write: impl FnOnce(RecordWriter<'_>) -> Result<()>,
  ) -> Result<()> {
    let Some((_lock, conn)) = self.db.locked_conn_for_request(id)? else {
      tracing::warn!(request_id = %id, "{missing_message}");
      return Ok(());
    };
    write(RecordWriter {
      id,
      conn,
      body_cache: &mut self.body_cache,
      body_delta: self.body_delta,
      options: self.options,
    })
  }

  /// Admission failures have no pipeline stages or body capture. Persist their
  /// complete diagnostic record independently of a subsequent `Started` event.
  pub fn on_ingress_rejected(
    &mut self,
    request_id: &str,
    attempt: u32,
    ts: i64,
    rejection: &IngressRejection,
  ) -> Result<()> {
    let id = composite_request_id(request_id, attempt);
    let day = self.db.request_day_or_ts(&id, rejection.started_ts);
    let _lock = self.db.lock_day(&day)?;
    let conn = self.db.conn_for_day(&day)?;
    let mut transaction = conn.body_writer(&mut self.body_cache, self.body_delta)?;
    let error = format!("ingress: {}", rejection.error);
    transaction.execute(
      "INSERT INTO request_connection (request_id, ts, ver, endpoint, status, request_error, user)
       VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
       ON CONFLICT(request_id) DO UPDATE SET
         ts = excluded.ts,
         endpoint = excluded.endpoint,
         status = excluded.status,
         request_error = excluded.request_error,
         user = COALESCE(excluded.user, request_connection.user)",
      params![
        id,
        rejection.started_ts,
        tokn_core::util::version::full(),
        rejection.request_endpoint.as_str(),
        i64::from(rejection.status),
        error,
        rejection.user.as_deref(),
      ],
    )?;
    let mut ctx = Map::new();
    ctx.insert("mode".into(), Value::String(rejection.mode.to_string()));
    ctx.insert("pipeline_id".into(), Value::String(rejection.pipeline_id.to_string()));
    ctx.insert("failure_stage".into(), Value::String("ingress".into()));
    ctx.insert("request_body_omitted".into(), Value::Bool(true));
    ctx.insert(
      "latency_ms".into(),
      Value::from(ts.saturating_sub(rejection.started_ts).max(0)),
    );
    for (key, value) in [
      ("api_key_id", rejection.api_key_id.as_deref()),
      ("local_addr", rejection.local_addr.as_deref()),
      ("peer_addr", rejection.peer_addr.as_deref()),
    ] {
      if let Some(value) = value {
        ctx.insert(key.into(), Value::String(value.into()));
      }
    }
    patch_ctx_json(&transaction, &id, ctx)?;
    transaction.execute(
      "INSERT INTO request_metadata (request_id) VALUES (?1)
       ON CONFLICT(request_id) DO NOTHING",
      params![id],
    )?;
    let headers = headers_json(&rejection.headers);
    if bodies::has_body_store(&transaction)? {
      transaction.write(&id, INBOUND_REQUEST_SLOT, None, None)?;
      transaction.write(&id, INBOUND_RESPONSE_SLOT, None, None)?;
    }
    transaction.execute(
      "INSERT INTO request_downstream (
         request_id, inbound_req_method, inbound_req_url, inbound_req_headers,
         inbound_req_body, inbound_resp_status, inbound_resp_body
       ) VALUES (?1, ?2, ?3, ?4, NULL, ?5, NULL)
       ON CONFLICT(request_id) DO UPDATE SET
         inbound_req_method = excluded.inbound_req_method,
         inbound_req_url = excluded.inbound_req_url,
         inbound_req_headers = excluded.inbound_req_headers,
         inbound_req_body = NULL,
         inbound_resp_status = excluded.inbound_resp_status,
         inbound_resp_body = NULL",
      params![
        id,
        rejection.method.as_str(),
        rejection.url.as_deref(),
        headers.as_ref(),
        i64::from(rejection.status),
      ],
    )?;
    transaction.commit()?;
    self.db.clear_request(&id);
    Ok(())
  }

  pub fn on_inbound_connection(
    &mut self,
    request_id: &str,
    attempt: u32,
    update: InboundConnectionUpdate<'_>,
  ) -> Result<()> {
    let id = composite_request_id(request_id, attempt);
    self.with_record_writer(&id, "requests InboundConnection bootstrap failed", |writer| {
      writer.inbound_connection(update)
    })
  }

  /// Single anchor INSERT for a fresh request. Later handlers lazily upsert
  /// metadata and wire payload rows as those facts become available.
  pub fn on_started(
    &mut self,
    request_id: &str,
    attempt: u32,
    ts: i64,
    endpoint: Option<&RequestEndpoint>,
  ) -> Result<()> {
    let id = composite_request_id(request_id, attempt);
    let day = self.db.request_day_or_ts(&id, ts);
    let _lock = self.db.lock_day(&day)?;
    self.write_started(&id, day, ts, endpoint)
  }

  fn write_started(&mut self, id: &str, day: String, ts: i64, endpoint: Option<&RequestEndpoint>) -> Result<()> {
    let conn = self.db.conn_for_day(&day)?;
    conn.connection.execute(
      "INSERT INTO request_connection (request_id, ts, ver, endpoint)
       VALUES (?1, ?2, ?3, ?4)
       ON CONFLICT(request_id) DO UPDATE SET
         ver = COALESCE(request_connection.ver, excluded.ver),
         endpoint = CASE
           WHEN request_connection.endpoint IS NULL OR request_connection.endpoint = '' THEN excluded.endpoint
           ELSE request_connection.endpoint
         END",
      params![
        id,
        ts,
        tokn_core::util::version::full(),
        endpoint.map(RequestEndpoint::as_str)
      ],
    )?;
    self.db.pin_request(id, day, ts);
    Ok(())
  }

  #[allow(clippy::too_many_arguments)]
  pub fn on_extract(
    &mut self,
    request_id: &str,
    attempt: u32,
    model: &str,
    stream: bool,
    session_id: Option<&str>,
    initiator: Option<&str>,
    request_classification: Option<RequestClassification>,
    inbound_req_headers: &tokn_headers::HeaderMap,
    inbound_req_body: &bytes::Bytes,
  ) -> Result<()> {
    let id = composite_request_id(request_id, attempt);
    let hdr_json = headers_json(inbound_req_headers);
    let persisted_body = persisted_body(self.options, inbound_req_body);
    let Some((_lock, conn)) = self.db.locked_conn_for_request(&id)? else {
      tracing::warn!(request_id = %id, "requests Extract without prior Started");
      return Ok(());
    };
    let mut tx = conn.body_writer(&mut self.body_cache, self.body_delta)?;
    tx.execute(
      "INSERT INTO request_metadata (request_id, model, session_id)
       VALUES (?1, ?2, ?3)
       ON CONFLICT(request_id) DO UPDATE SET
         model = excluded.model,
         session_id = COALESCE(excluded.session_id, request_metadata.session_id)",
      params![id, model, session_id],
    )?;
    patch_params_json(&tx, &id, params_patch(initiator, stream, request_classification))?;
    let inline = write_body(&mut tx, &id, INBOUND_REQUEST_SLOT, Some(&hdr_json), persisted_body)?;
    tx.execute(
      "INSERT INTO request_downstream (request_id, inbound_req_headers, inbound_req_body)
       VALUES (?1, ?2, ?3)
       ON CONFLICT(request_id) DO UPDATE SET
         inbound_req_headers = excluded.inbound_req_headers,
         inbound_req_body = excluded.inbound_req_body",
      params![id, hdr_json.as_ref(), inline],
    )?;
    tx.commit()?;
    Ok(())
  }

  pub fn on_resolve(
    &mut self,
    request_id: &str,
    attempt: u32,
    account_id: &str,
    provider_id: &str,
    _upstream_endpoint: Option<&RequestEndpoint>,
  ) -> Result<()> {
    let id = composite_request_id(request_id, attempt);
    let Some((_lock, conn)) = self.db.locked_conn_for_request(&id)? else {
      tracing::warn!(request_id = %id, "requests Resolve without prior Started");
      return Ok(());
    };
    conn.connection.execute(
      "INSERT INTO request_metadata (request_id, account_id, provider_id)
       VALUES (?1, ?2, ?3)
       ON CONFLICT(request_id) DO UPDATE SET
         account_id = excluded.account_id,
         provider_id = excluded.provider_id",
      params![id, account_id, provider_id],
    )?;
    Ok(())
  }

  pub fn on_build_headers(
    &mut self,
    request_id: &str,
    attempt: u32,
    outbound_req_headers: &tokn_headers::HeaderMap,
  ) -> Result<()> {
    let id = composite_request_id(request_id, attempt);
    let hdr_json = headers_json(outbound_req_headers);
    let Some((_lock, conn)) = self.db.locked_conn_for_request(&id)? else {
      tracing::warn!(request_id = %id, "requests BuildHeaders without prior Started");
      return Ok(());
    };
    let mut tx = conn.body_writer(&mut self.body_cache, self.body_delta)?;
    normalize_pending_body(&mut tx, &id, OUTBOUND_REQUEST_SLOT, outbound_req_headers, &hdr_json)?;
    tx.execute(
      "INSERT INTO request_upstream (request_id, outbound_req_headers)
       VALUES (?1, ?2)
       ON CONFLICT(request_id) DO UPDATE SET
         outbound_req_headers = excluded.outbound_req_headers",
      params![id, hdr_json.as_ref()],
    )?;
    tx.commit()?;
    Ok(())
  }

  pub fn on_convert_request(&mut self, request_id: &str, attempt: u32, outbound_req_body: &bytes::Bytes) -> Result<()> {
    let id = composite_request_id(request_id, attempt);
    let persisted_body = persisted_body(self.options, outbound_req_body);
    let Some((_lock, conn)) = self.db.locked_conn_for_request(&id)? else {
      tracing::warn!(request_id = %id, "requests ConvertRequest without prior Started");
      return Ok(());
    };
    let mut tx = conn.body_writer(&mut self.body_cache, self.body_delta)?;
    let inline = write_body(&mut tx, &id, OUTBOUND_REQUEST_SLOT, None, persisted_body)?;
    tx.execute(
      "INSERT INTO request_upstream (request_id, outbound_req_body)
       VALUES (?1, ?2)
       ON CONFLICT(request_id) DO UPDATE SET
         outbound_req_body = excluded.outbound_req_body",
      params![id, inline],
    )?;
    tx.commit()?;
    Ok(())
  }

  pub fn on_send(
    &mut self,
    request_id: &str,
    attempt: u32,
    ts: i64,
    status: u16,
    outbound_resp_headers: &tokn_headers::HeaderMap,
  ) -> Result<()> {
    let id = composite_request_id(request_id, attempt);
    let latency_header_ms = self.db.latency_since_start(&id, ts);
    self.with_record_writer(&id, "requests Send without prior Started", |writer| {
      writer.upstream_resp(latency_header_ms, status, outbound_resp_headers)
    })
  }

  pub fn on_convert_response(
    &mut self,
    request_id: &str,
    attempt: u32,
    status: u16,
    inbound_resp_headers: &tokn_headers::HeaderMap,
    inbound_resp_body: &bytes::Bytes,
  ) -> Result<()> {
    self.write_converted_response(
      request_id,
      attempt,
      status,
      inbound_resp_headers,
      Some(inbound_resp_body),
    )
  }

  fn write_converted_response(
    &mut self,
    request_id: &str,
    attempt: u32,
    status: u16,
    inbound_resp_headers: &tokn_headers::HeaderMap,
    inbound_resp_body: Option<&bytes::Bytes>,
  ) -> Result<()> {
    let id = composite_request_id(request_id, attempt);
    let hdr_json = headers_json(inbound_resp_headers);
    let Some((_lock, conn)) = self.db.locked_conn_for_request(&id)? else {
      tracing::warn!(request_id = %id, "requests ConvertResponse without prior Started");
      return Ok(());
    };
    let mut tx = conn.body_writer(&mut self.body_cache, self.body_delta)?;
    let inline = match inbound_resp_body {
      Some(body) => write_body(
        &mut tx,
        &id,
        INBOUND_RESPONSE_SLOT,
        Some(&hdr_json),
        persisted_body(self.options, body),
      )?,
      None => {
        // Streaming and opaque responses report headers separately from their
        // captured body. Preserve an earlier transport record if it arrived first.
        normalize_pending_body(&mut tx, &id, INBOUND_RESPONSE_SLOT, inbound_resp_headers, &hdr_json)?;
        None
      }
    };
    tx.execute(
      "INSERT INTO request_downstream (request_id, inbound_resp_status, inbound_resp_headers, inbound_resp_body)
       VALUES (?1, ?2, ?3, ?4)
       ON CONFLICT(request_id) DO UPDATE SET
         inbound_resp_status = excluded.inbound_resp_status,
         inbound_resp_headers = excluded.inbound_resp_headers,
         inbound_resp_body = CASE WHEN ?5 THEN excluded.inbound_resp_body ELSE request_downstream.inbound_resp_body END",
      params![id, status as i64, hdr_json.as_ref(), inline, inbound_resp_body.is_some()],
    )?;
    tx.execute(
      "UPDATE request_connection SET status = ?2 WHERE request_id = ?1",
      params![id, status as i64],
    )?;
    tx.commit()?;
    Ok(())
  }

  pub fn on_error(&mut self, request_id: &str, attempt: u32, stage: Stage, message: &str) -> Result<()> {
    let id = composite_request_id(request_id, attempt);
    let formatted = format!("{}: {message}", stage.as_str());
    let Some((_lock, conn)) = self.db.locked_conn_for_request(&id)? else {
      tracing::warn!(request_id = %id, "requests Error without prior Started");
      return Ok(());
    };
    conn.connection.execute(
      "UPDATE request_connection SET request_error = ?2 WHERE request_id = ?1",
      params![id, formatted],
    )?;
    Ok(())
  }

  pub fn on_completed(&mut self, request_id: &str, attempt: u32, ts: i64) -> Result<()> {
    let id = composite_request_id(request_id, attempt);
    let latency_ms = self.db.latency_since_start(&id, ts);
    let Some((_lock, conn)) = self.db.locked_conn_for_request(&id)? else {
      tracing::warn!(request_id = %id, "requests Completed without prior Started");
      return Ok(());
    };
    patch_ctx_json(&conn.connection, &id, one_i64("latency_ms", latency_ms))?;
    self.db.clear_request(&id);
    Ok(())
  }

  /// Wire-truth upstream-request record. Overwrites the intent-time values
  /// written by `on_build_headers` / `on_convert_request` with what
  /// actually went on the wire (post auth injection, post Host /
  /// Content-Length strip, post body-bytes finalization). Also fills the
  /// previously-empty `outbound_req_method` and `outbound_req_url`
  /// columns that no stage event populated before `Record::UpstreamReq`
  /// existed.
  pub fn on_upstream_req(
    &mut self,
    request_id: &str,
    attempt: u32,
    method: &str,
    url: &str,
    headers: &tokn_headers::HeaderMap,
    body: &bytes::Bytes,
  ) -> Result<()> {
    let id = composite_request_id(request_id, attempt);
    self.with_record_writer(&id, "requests UpstreamReq without prior Started", |writer| {
      writer.upstream_req(method, url, headers, body)
    })
  }

  /// Wire-truth upstream-response status + headers. This overlaps with
  /// `StageEvent::Send` on successful requests, but error responses can fail
  /// before the Send stage completes, making this record the only place where
  /// we still learn the upstream status line.
  pub fn on_upstream_resp(
    &mut self,
    request_id: &str,
    attempt: u32,
    ts: i64,
    status: u16,
    headers: &tokn_headers::HeaderMap,
  ) -> Result<()> {
    let id = composite_request_id(request_id, attempt);
    let latency_header_ms = self.db.latency_since_start(&id, ts);
    self.with_record_writer(&id, "requests UpstreamResp without prior Started", |writer| {
      writer.upstream_resp(latency_header_ms, status, headers)
    })
  }

  /// Wire-truth upstream-response body, emitted immediately for buffered flows
  /// or after accumulation for streams. The `Send` stage already wrote status
  /// and response headers, so this update touches only the body column.
  pub fn on_upstream_body(&mut self, request_id: &str, attempt: u32, body: &bytes::Bytes) -> Result<()> {
    let id = composite_request_id(request_id, attempt);
    self.with_record_writer(&id, "requests UpstreamBody without prior Started", |writer| {
      writer.upstream_body(body)
    })
  }

  /// Wire-truth client-facing response body after any stream translation.
  /// Buffered flows still write `inbound_resp_body` from `StageEvent::ConvertResponse`;
  /// this record backfills the same column for streaming flows once the full
  /// SSE output has been accumulated.
  pub fn on_converted_body(&mut self, request_id: &str, attempt: u32, body: &bytes::Bytes) -> Result<()> {
    let id = composite_request_id(request_id, attempt);
    self.with_record_writer(&id, "requests ConvertedBody without prior Started", |writer| {
      writer.converted_body(body)
    })
  }

  pub fn on_usage(&mut self, request_id: &str, attempt: u32, usage: &tokn_core::db::Usage) -> Result<()> {
    let id = composite_request_id(request_id, attempt);
    self.with_record_writer(&id, "requests Usage without prior Started", |writer| {
      writer.usage(usage)
    })
  }
}

impl RecordWriter<'_> {
  fn inbound_connection(self, update: InboundConnectionUpdate<'_>) -> Result<()> {
    let id = self.id;
    let conn = &self.conn.connection;
    let mut ctx = Map::new();
    if let Some(local_addr) = update.local_addr {
      ctx.insert("local_addr".to_string(), Value::String(local_addr.to_string()));
    }
    if let Some(peer_addr) = update.peer_addr {
      ctx.insert("peer_addr".to_string(), Value::String(peer_addr.to_string()));
    }
    if let Some(api_key_id) = update.api_key_id {
      ctx.insert("api_key_id".to_string(), Value::String(api_key_id.to_string()));
    }
    ctx.insert("mode".to_string(), Value::String(update.mode.to_string()));
    ctx.insert("pipeline_id".to_string(), Value::String(update.method.to_string()));
    patch_ctx_json(conn, id, ctx)?;
    conn.execute(
      "UPDATE request_connection SET user = COALESCE(user, ?2) WHERE request_id = ?1",
      params![id, update.user],
    )?;
    conn.execute(
      "INSERT INTO request_downstream (request_id, inbound_req_method, inbound_req_url)
       VALUES (?1, ?2, ?3)
       ON CONFLICT(request_id) DO UPDATE SET
         inbound_req_method = COALESCE(excluded.inbound_req_method, request_downstream.inbound_req_method),
         inbound_req_url = COALESCE(excluded.inbound_req_url, request_downstream.inbound_req_url)",
      params![id, update.inbound_method, update.url],
    )?;
    Ok(())
  }

  fn upstream_req(self, method: &str, url: &str, headers: &tokn_headers::HeaderMap, body: &bytes::Bytes) -> Result<()> {
    let id = self.id;
    let conn = self.conn;
    let hdr_json = headers_json(headers);
    let persisted_body = persisted_body(self.options, body);
    let mut tx = conn.body_writer(self.body_cache, self.body_delta)?;
    let inline = write_body(&mut tx, id, OUTBOUND_REQUEST_SLOT, Some(&hdr_json), persisted_body)?;
    tx.execute(
      "INSERT INTO request_upstream (
         request_id,
         outbound_req_method,
         outbound_req_url,
         outbound_req_headers,
         outbound_req_body
       )
       VALUES (?1, ?2, ?3, ?4, ?5)
       ON CONFLICT(request_id) DO UPDATE SET
         outbound_req_method = excluded.outbound_req_method,
         outbound_req_url = excluded.outbound_req_url,
         outbound_req_headers = excluded.outbound_req_headers,
         outbound_req_body = excluded.outbound_req_body",
      params![id, method, url, hdr_json.as_ref(), inline],
    )?;
    tx.commit()?;
    Ok(())
  }

  fn upstream_resp(self, latency_header_ms: i64, status: u16, headers: &tokn_headers::HeaderMap) -> Result<()> {
    let id = self.id;
    let conn = self.conn;
    let hdr_json = headers_json(headers);
    let mut tx = conn.body_writer(self.body_cache, self.body_delta)?;
    normalize_pending_body(&mut tx, id, OUTBOUND_RESPONSE_SLOT, headers, &hdr_json)?;
    tx.execute(
      "INSERT INTO request_upstream (request_id, outbound_resp_status, outbound_resp_headers)
       VALUES (?1, ?2, ?3)
       ON CONFLICT(request_id) DO UPDATE SET
         outbound_resp_status = excluded.outbound_resp_status,
         outbound_resp_headers = excluded.outbound_resp_headers",
      params![id, status as i64, hdr_json.as_ref()],
    )?;
    patch_ctx_json(&tx, id, one_i64("latency_header_ms", latency_header_ms))?;
    tx.commit()?;
    Ok(())
  }

  fn upstream_body(self, body: &bytes::Bytes) -> Result<()> {
    let id = self.id;
    let conn = self.conn;
    let persisted_body = persisted_body(self.options, body);
    let mut tx = conn.body_writer(self.body_cache, self.body_delta)?;
    let inline = write_body(&mut tx, id, OUTBOUND_RESPONSE_SLOT, None, persisted_body)?;
    tx.execute(
      "INSERT INTO request_upstream (request_id, outbound_resp_body)
       VALUES (?1, ?2)
       ON CONFLICT(request_id) DO UPDATE SET
         outbound_resp_body = excluded.outbound_resp_body",
      params![id, inline],
    )?;
    tx.commit()?;
    Ok(())
  }

  fn converted_body(self, body: &bytes::Bytes) -> Result<()> {
    let id = self.id;
    let conn = self.conn;
    let persisted_body = persisted_body(self.options, body);
    let mut tx = conn.body_writer(self.body_cache, self.body_delta)?;
    let inline = write_body(&mut tx, id, INBOUND_RESPONSE_SLOT, None, persisted_body)?;
    tx.execute(
      "INSERT INTO request_downstream (request_id, inbound_resp_body)
       VALUES (?1, ?2)
       ON CONFLICT(request_id) DO UPDATE SET
         inbound_resp_body = excluded.inbound_resp_body",
      params![id, inline],
    )?;
    tx.commit()?;
    Ok(())
  }

  fn usage(self, usage: &tokn_core::db::Usage) -> Result<()> {
    let id = self.id;
    let conn = &self.conn.connection;
    let usage_json = usage_json(usage);
    conn.execute(
      "INSERT INTO request_metadata (request_id, usage_json)
       VALUES (?1, ?2)
       ON CONFLICT(request_id) DO UPDATE SET
         usage_json = excluded.usage_json",
      params![id, usage_json],
    )?;
    Ok(())
  }
}

/// Header-only events can supply or correct the encoding after a body arrived.
/// An undecoded capture still has its original bytes, so try the updated headers.
fn normalize_pending_body(
  tx: &mut bodies::Writer<'_, '_>,
  id: &str,
  slot: u8,
  headers: &tokn_headers::HeaderMap,
  hdr_json: &[u8],
) -> Result<()> {
  if headers.contains_key("content-encoding") && bodies::has_body_store(tx)? {
    let (table, _, column) = FIELDS[usize::from(slot)];
    let query = format!(
      "SELECT body_hash FROM {table} JOIN request_bodies USING(request_id)
       WHERE request_id = ?1 AND slot = ?2 AND flags = 0 AND CAST({column} AS BLOB) IS NOT ?3"
    );
    let raw_hash: Option<[u8; 32]> = tx
      .prepare_cached(&query)?
      .query_row((id, slot, hdr_json), |row| row.get(0))
      .optional()?;
    if let Some(raw_hash) = raw_hash {
      let wire = bodies::read_object(tx, &raw_hash)?;
      tx.write(id, slot, Some(hdr_json), Some(&wire))?;
    }
  }
  Ok(())
}

/// Store the body and its capture flags together, returning the value to bind to
/// the inline column. Days opened under the older schema still use that column.
fn write_body<'a>(
  tx: &mut bodies::Writer<'_, '_>,
  id: &str,
  slot: u8,
  headers: Option<&[u8]>,
  body: Option<&'a [u8]>,
) -> Result<Option<&'a [u8]>> {
  if !bodies::has_body_store(tx)? {
    return Ok(body);
  }
  // Body-only events follow the event that saved their headers. Read those
  // headers in the same transaction as the replacement of the slot reference.
  let saved_headers: Option<Vec<u8>>;
  let headers = if headers.is_none() && body.is_some() {
    let (table, _, column) = FIELDS[usize::from(slot)];
    let query = format!("SELECT CAST({column} AS BLOB) FROM {table} WHERE request_id = ?1");
    saved_headers = tx
      .prepare_cached(&query)?
      .query_row([id], |row| row.get(0))
      .optional()?
      .flatten();
    saved_headers.as_deref()
  } else {
    headers
  };
  tx.write(id, slot, headers, body)?;
  Ok(None)
}

fn persisted_body(options: RequestPersistenceOptions, body: &bytes::Bytes) -> Option<&[u8]> {
  (options.record_request_bodies && body.len() <= options.body_max_bytes).then_some(body.as_ref())
}

fn params_patch(
  initiator: Option<&str>,
  stream: bool,
  request_classification: Option<RequestClassification>,
) -> Map<String, Value> {
  let mut out = Map::new();
  if let Some(initiator) = initiator {
    out.insert("initiator".to_string(), Value::String(initiator.to_string()));
  }
  out.insert("stream".to_string(), Value::Bool(stream));
  if let Some(classification) = request_classification {
    out.insert("request_classification".to_string(), serde_json::json!(classification));
  }
  out
}

fn one_i64(key: &str, value: i64) -> Map<String, Value> {
  let mut out = Map::new();
  out.insert(key.to_string(), Value::from(value));
  out
}

fn patch_ctx_json(conn: &rusqlite::Connection, request_id: &str, patch: Map<String, Value>) -> Result<()> {
  patch_json_column(
    conn,
    request_id,
    patch,
    "UPDATE request_connection
     SET ctx_json = json_set(COALESCE(ctx_json, '{}'), ?2, json(?3))
     WHERE request_id = ?1",
  )
}

fn patch_params_json(conn: &rusqlite::Connection, request_id: &str, patch: Map<String, Value>) -> Result<()> {
  patch_json_column(
    conn,
    request_id,
    patch,
    "UPDATE request_metadata
     SET params_json = json_set(COALESCE(params_json, '{}'), ?2, json(?3))
     WHERE request_id = ?1",
  )
}

fn patch_json_column(
  conn: &rusqlite::Connection,
  request_id: &str,
  patch: Map<String, Value>,
  update_sql: &str,
) -> Result<()> {
  if patch.is_empty() {
    return Ok(());
  }
  for (key, value) in patch {
    let path = format!("$.{key}");
    conn.execute(update_sql, params![request_id, path, value.to_string()])?;
  }
  Ok(())
}

fn usage_json(usage: &tokn_core::db::Usage) -> Option<String> {
  let mut out = Map::new();
  if let Some(v) = usage.usage_type {
    out.insert("kind".to_string(), Value::from(v.as_str()));
  }
  if let Some(v) = usage.input_tokens {
    out.insert("input".to_string(), Value::from(v));
  }
  if let Some(v) = usage.output_tokens {
    out.insert("output".to_string(), Value::from(v));
  }
  if let Some(v) = usage.total_tokens {
    out.insert("total".to_string(), Value::from(v));
  }
  if let Some(v) = usage.details.cache_read {
    out.insert("cache_read".to_string(), Value::from(v));
  }
  if let Some(v) = usage.details.cache_write {
    out.insert("cache_write".to_string(), Value::from(v));
  }
  if let Some(v) = usage.details.reasoning {
    out.insert("reasoning".to_string(), Value::from(v));
  }
  (!out.is_empty()).then(|| Value::Object(out).to_string())
}

#[cfg(test)]
mod tests {
  use super::*;
  use rusqlite::Connection;

  #[test]
  fn a_record_before_midnight_keeps_later_stages_on_its_original_day() {
    let dir = tempfile::tempdir().unwrap();
    let mut handler = RequestEventHandler::new(dir.path().to_path_buf()).unwrap();
    let before_midnight = time::macros::datetime!(2026-05-01 23:59:59 UTC).unix_timestamp() * 1_000;
    let after_midnight = before_midnight + 1_000;

    handler
      .on_record(
        "request",
        0,
        before_midnight,
        &RecordEvent::UpstreamBody {
          body: bytes::Bytes::from_static(b"response"),
          error: None,
        },
      )
      .unwrap();
    let endpoint = RequestEndpoint::custom("/example");
    handler
      .on_started("request", 0, after_midnight, Some(&endpoint))
      .unwrap();
    handler.on_completed("request", 0, after_midnight + 50).unwrap();

    assert!(!dir.path().join("2026-05-02.db").exists());
    let db = Connection::open(dir.path().join("2026-05-01.db")).unwrap();
    let actual: (i64, String, i64) = db
      .query_row(
        "SELECT ts, endpoint, json_extract(ctx_json, '$.latency_ms')
         FROM requests WHERE request_id = 'request'",
        [],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
      )
      .unwrap();
    assert_eq!(actual, (before_midnight, "/example".to_owned(), 50));
    assert_eq!(
      bodies::read(&db, "request", OUTBOUND_RESPONSE_SLOT).unwrap(),
      Some((b"response".to_vec(), 0))
    );
  }

  #[test]
  fn zero_body_limit_preserves_only_empty_bodies() {
    let options = RequestPersistenceOptions {
      record_request_bodies: true,
      body_max_bytes: 0,
    };
    assert_eq!(persisted_body(options, &bytes::Bytes::new()), Some(&[][..]));
    assert!(persisted_body(options, &bytes::Bytes::from_static(b"x")).is_none());
  }
}
