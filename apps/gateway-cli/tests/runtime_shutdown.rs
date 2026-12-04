//! Real process signals, isolated config/auth homes, and real persistence.
#![cfg(unix)]

use std::fs;
use std::net::SocketAddr;
use std::path::Path;
use std::process::Stdio;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::process::{Child, Command};
use tokio::sync::oneshot;
use tokn_config::v2;

const WAIT: Duration = Duration::from_secs(10);

fn free_address() -> SocketAddr {
  std::net::TcpListener::bind("127.0.0.1:0")
    .unwrap()
    .local_addr()
    .unwrap()
}

fn start_command(home: &Path, config: &Path, command: &[&str], log: &str) -> Child {
  let stderr = fs::File::create(home.join(log)).unwrap();
  Command::new(env!("CARGO_BIN_EXE_tokn-gateway"))
    .arg("--config")
    .arg(config)
    .args(command)
    // Only the child gets an isolated home; never read or mutate user auth.
    .env("HOME", home)
    .env_remove("RUST_LOG")
    .env_remove("HTTP_PROXY")
    .env_remove("HTTPS_PROXY")
    .env_remove("ALL_PROXY")
    .stdout(Stdio::null())
    .stderr(stderr)
    .kill_on_drop(true)
    .spawn()
    .unwrap()
}

fn start(home: &Path, config: &Path) -> Child {
  start_command(home, config, &["worker", "start"], "stderr.log")
}

fn frontend(home: &Path, config: &Path) -> Child {
  start_command(home, config, &["frontend"], "frontend-stderr.log")
}

#[tokio::test]
async fn gateway_maintains_history_across_worker_lifetimes_and_viewer_reads_it_offline() {
  let home = tempfile::tempdir().unwrap();
  let address = free_address();
  let day = "2001-01-01";
  let history = |name: &str| {
    let root = home.path().join(name);
    let requests = root.join("requests");
    fs::create_dir_all(&requests).unwrap();
    let db = tokn_persistence::requests::open_day_db(&requests.join(format!("{day}.db"))).unwrap();
    db.execute(
      "INSERT INTO request_connection (request_id, ts, endpoint, status) VALUES (?1, 978307200000, 'responses', 200)",
      [name],
    )
    .unwrap();
    let path = root.join("config.toml");
    let source = format!(
      "schema_version = 2\n[defaults]\n[listeners.api]\nkind = 'llm_api'\nbind = '{address}'\nclient_auth = 'none'\n"
    );
    let mut raw = v2::decode(&source, &path).unwrap();
    raw.service.logging.target = tokn_config::LogTarget::Stderr;
    raw.service.persistence.requests_dir = Some(requests.clone());
    raw.service.persistence.usage_db_path = Some(root.join("usage.db"));
    raw.service.persistence.sessions_db_path = Some(root.join("sessions.db"));
    raw.service.persistence.archive_extension = Some("zstd".into());
    raw.service.models.enabled = false;
    fs::write(&path, toml::to_string(&raw).unwrap()).unwrap();
    (path, requests)
  };
  let wait_for_prune = |dir: std::path::PathBuf, log: std::path::PathBuf| async move {
    tokio::time::timeout(WAIT, async {
      while dir.join(format!("{day}.db")).exists() {
        tokio::time::sleep(Duration::from_millis(20)).await;
      }
    })
    .await
    .unwrap_or_else(|_| {
      panic!(
        "maintenance did not prune the archived day: {}",
        fs::read_to_string(log).unwrap()
      )
    });
    assert!(dir.join(format!("{day}.db.zstd")).is_file());
  };

  let (config, gateway_db) = history("gateway");
  let mut frontend = frontend(home.path(), &config);
  ready_frontend(&mut frontend, address, home.path()).await;
  wait_for_prune(gateway_db.clone(), home.path().join("frontend-stderr.log")).await;
  assert_eq!(workers(address).await["workers"].as_array().unwrap().len(), 0);

  let (candidate, worker_db) = history("worker");
  let mut worker = start_command(
    home.path(),
    &candidate,
    &["worker", "start", "--frontend-config", config.to_str().unwrap()],
    "stderr.log",
  );
  ready(&mut worker, address, home.path()).await;
  wait_for_prune(worker_db.clone(), home.path().join("stderr.log")).await;
  signal(&frontend, "-TERM");
  assert!(tokio::time::timeout(WAIT, frontend.wait())
    .await
    .unwrap()
    .unwrap()
    .success());
  assert_clean_exit(&mut worker, home.path()).await;

  for (dir, id) in [(gateway_db, "gateway"), (worker_db, "worker")] {
    let options = tokn_viewer::RequestListOptions {
      day: Some(day.into()),
      ..Default::default()
    };
    let page = tokn_viewer::list_requests(&dir, &options).unwrap();
    assert_eq!(page.requests.len(), 1);
    assert_eq!(page.requests[0].request_id, id);
    assert!(!dir.join(format!("{day}.db")).exists());
  }
}

#[tokio::test]
async fn shared_frontend_reloads_routes_and_accepts_replacement_workers() {
  let home = tempfile::tempdir().unwrap();
  let path = home.path().join("config.toml");
  let address = free_address();
  let original = format!(
    "schema_version = 2\n[defaults]\n[listeners.api]\nkind = 'llm_api'\nbind = '{address}'\nclient_auth = 'none'\n[service.persistence]\nenabled = false\n[service.models]\nenabled = false\n"
  );
  fs::write(&path, &original).unwrap();
  let mut frontend = frontend(home.path(), &path);
  ready_frontend(&mut frontend, address, home.path()).await;
  let mut worker = start(home.path(), &path);
  ready(&mut worker, address, home.path()).await;
  let client = reqwest::Client::builder().no_proxy().timeout(WAIT).build().unwrap();
  let reload = || client.post(format!("http://{address}/admin/config/reload"));
  let new_profile = || client.get(format!("http://{address}/team/v1/providers"));

  assert_eq!(reload().send().await.unwrap().status(), 403);
  assert_eq!(new_profile().send().await.unwrap().status(), 404);
  let updated = format!("{original}\n[profiles.team]\nroute = 'default'\n");
  fs::write(&path, &updated).unwrap();
  let response = reload().header("x-tokn-admin", "reload").send().await.unwrap();
  let status = response.status();
  let report: serde_json::Value = response.json().await.unwrap();
  assert_eq!(status, 200, "{report}");
  assert_eq!(report["status"], "reloaded");
  assert_eq!(new_profile().send().await.unwrap().status(), 200);

  fs::write(&path, "[malformed").unwrap();
  assert_eq!(
    reload().header("x-tokn-admin", "reload").send().await.unwrap().status(),
    422
  );
  fs::write(
    &path,
    updated.replace("client_auth = 'none'", "client_auth = 'local_keys'"),
  )
  .unwrap();
  assert_eq!(
    reload().header("x-tokn-admin", "reload").send().await.unwrap().status(),
    409
  );
  assert_eq!(new_profile().send().await.unwrap().status(), 200);

  fs::write(&path, &updated).unwrap();
  let mut replacement = start_command(home.path(), &path, &["worker", "start"], "replacement.log");
  assert_clean_exit(&mut worker, home.path()).await;
  assert_eq!(new_profile().send().await.unwrap().status(), 200);
  signal(&frontend, "-TERM");
  assert!(tokio::time::timeout(WAIT, frontend.wait())
    .await
    .unwrap()
    .unwrap()
    .success());
  assert!(tokio::time::timeout(WAIT, replacement.wait())
    .await
    .unwrap()
    .unwrap()
    .success());
}

#[tokio::test]
async fn reload_command_updates_connect_rules_on_a_proxy_only_frontend() {
  const GREETING: &[u8] = b"local tunnel fixture";
  let home = tempfile::tempdir().unwrap();
  let path = home.path().join("config.toml");
  let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
  let upstream_addr = upstream.local_addr().unwrap();
  let proxy = free_address();
  let original = format!(
    r#"
schema_version = 2
[listeners.proxy]
kind = "forward_proxy"
bind = "{proxy}"
client_auth = "none"
default_http_action = {{ kind = "reject" }}
default_connect = "reject"
[service.persistence]
enabled = false
[service.models]
enabled = false
[service.logging]
target = "stderr"
level = "info"
"#
  );
  fs::write(&path, &original).unwrap();
  let runtime_status = || async {
    let output = tokio::time::timeout(
      WAIT,
      Command::new(env!("CARGO_BIN_EXE_tokn-gateway"))
        .arg("--config")
        .arg(&path)
        .arg("runtime-status")
        .kill_on_drop(true)
        .output(),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    serde_json::from_slice::<serde_json::Value>(&output.stdout).unwrap()
  };
  assert!(runtime_status().await.is_null());

  let mut frontend = frontend(home.path(), &path);
  ready_frontend(&mut frontend, proxy, home.path()).await;
  let frontend_pid = frontend.id().unwrap();
  tokio::time::timeout(WAIT, async {
    loop {
      let report = runtime_status().await;
      if !report.is_null() {
        assert_eq!(
          report,
          serde_json::json!({"frontend_pid": frontend_pid, "main_worker_id": null, "workers": []})
        );
        break;
      }
      tokio::time::sleep(Duration::from_millis(10)).await;
    }
  })
  .await
  .unwrap();
  let mut worker = start(home.path(), &path);
  tokio::time::timeout(WAIT, async {
    loop {
      let log = fs::read_to_string(home.path().join("stderr.log")).unwrap();
      assert!(worker.try_wait().unwrap().is_none(), "{log}");
      if log.contains("worker started; frontend owns traffic assignment") {
        break;
      }
      tokio::time::sleep(Duration::from_millis(10)).await;
    }
  })
  .await
  .unwrap();

  let report = runtime_status().await;
  assert_eq!(report["frontend_pid"], frontend_pid);
  let workers = report["workers"].as_array().unwrap();
  assert_eq!(workers.len(), 1);
  assert_eq!(workers[0]["worker_id"], report["main_worker_id"]);
  assert!(workers[0]["version"].is_string());
  assert_eq!(workers[0]["state"], "current");
  assert!(workers[0]["weight"].as_u64().unwrap() > 0);
  assert_eq!(workers[0]["in_flight"], 0);

  let upstream_task = tokio::spawn(async move {
    for _ in 0..2 {
      let (mut stream, _) = upstream.accept().await.unwrap();
      stream.write_all(GREETING).await.unwrap();
    }
  });
  let connect = |status: u16| async move {
    tokio::time::timeout(WAIT, async {
      let mut stream = TcpStream::connect(proxy).await.unwrap();
      stream
        .write_all(format!("CONNECT {upstream_addr} HTTP/1.1\r\nHost: {upstream_addr}\r\n\r\n").as_bytes())
        .await
        .unwrap();
      let mut head = Vec::new();
      while !head.ends_with(b"\r\n\r\n") {
        head.push(stream.read_u8().await.unwrap());
      }
      let head = String::from_utf8(head).unwrap();
      assert!(head.starts_with(&format!("HTTP/1.1 {status} ")), "{head}");
      if status == 200 {
        let mut actual = vec![0; GREETING.len()];
        stream.read_exact(&mut actual).await.unwrap();
        assert_eq!(actual, GREETING);
      }
    })
    .await
    .unwrap();
  };
  let reload = || async {
    let mut command = start_command(home.path(), &path, &["reload"], "reload-stderr.log");
    let status = tokio::time::timeout(WAIT, command.wait()).await.unwrap().unwrap();
    (
      status.success(),
      fs::read_to_string(home.path().join("reload-stderr.log")).unwrap(),
    )
  };

  connect(403).await;
  fs::write(
    &path,
    format!(
      r#"{original}
[[connect_rules]]
id = "local-fixture"
listener = "proxy"
action = "tunnel"
hosts = ["127.0.0.1"]
ports = [{}]
"#,
      upstream_addr.port()
    ),
  )
  .unwrap();
  let (success, log) = reload().await;
  assert!(success, "{log}");
  connect(200).await;
  assert!(frontend.try_wait().unwrap().is_none());
  assert!(worker.try_wait().unwrap().is_none());

  fs::write(&path, "[malformed").unwrap();
  assert_eq!(runtime_status().await["frontend_pid"], frontend_pid);
  let (success, log) = reload().await;
  assert!(!success, "{log}");
  connect(200).await;

  upstream_task.await.unwrap();
  signal(&frontend, "-TERM");
  assert!(tokio::time::timeout(WAIT, frontend.wait())
    .await
    .unwrap()
    .unwrap()
    .success());
  assert_clean_exit(&mut worker, home.path()).await;
  assert!(runtime_status().await.is_null());
}

async fn ready_frontend(child: &mut Child, address: SocketAddr, home: &Path) {
  tokio::time::timeout(WAIT, async {
    while TcpStream::connect(address).await.is_err() {
      assert!(
        child.try_wait().unwrap().is_none(),
        "{}",
        fs::read_to_string(home.join("frontend-stderr.log")).unwrap()
      );
      tokio::time::sleep(Duration::from_millis(10)).await;
    }
  })
  .await
  .unwrap();
}

async fn workers(address: SocketAddr) -> serde_json::Value {
  reqwest::Client::builder()
    .no_proxy()
    .build()
    .unwrap()
    .get(format!("http://{address}/admin/workers"))
    .header("x-tokn-admin", "workers")
    .send()
    .await
    .unwrap()
    .json()
    .await
    .unwrap()
}

async fn wait_for_exiting_worker(address: SocketAddr) {
  tokio::time::timeout(WAIT, async {
    while workers(address).await["workers"][0]["state"] != "exiting" {
      tokio::time::sleep(Duration::from_millis(10)).await;
    }
  })
  .await
  .unwrap();
}

async fn ready(child: &mut Child, address: SocketAddr, home: &Path) {
  let client = reqwest::Client::builder().no_proxy().build().unwrap();
  tokio::time::timeout(WAIT, async {
    loop {
      assert!(
        child.try_wait().unwrap().is_none(),
        "gateway exited: {}",
        fs::read_to_string(home.join("stderr.log")).unwrap()
      );
      if client.get(format!("http://{address}/health")).send().await.is_ok()
        && workers(address).await["workers"]
          .as_array()
          .is_some_and(|values| values.iter().any(|value| value["weight"].as_u64().unwrap() > 0))
      {
        return;
      }
      tokio::time::sleep(Duration::from_millis(20)).await;
    }
  })
  .await
  .expect("gateway ready deadline");
}

fn signal(child: &Child, signal: &str) {
  assert!(std::process::Command::new("kill")
    .arg(signal)
    .arg(child.id().expect("running child").to_string())
    .status()
    .unwrap()
    .success());
}

async fn wait_for_closed_listener(address: SocketAddr) {
  tokio::time::timeout(WAIT, async {
    while TcpStream::connect(address).await.is_ok() {
      tokio::time::sleep(Duration::from_millis(10)).await;
    }
  })
  .await
  .expect("accept socket must close before streams finish");
}

async fn assert_clean_exit(child: &mut Child, home: &Path) {
  let status = tokio::time::timeout(WAIT, child.wait())
    .await
    .expect("shutdown deadline")
    .unwrap();
  let log = fs::read_to_string(home.join("stderr.log")).unwrap();
  assert!(status.success(), "{status}: {log}");
  assert!(log.contains("shutdown persistence cleanup complete"), "{log}");
}

#[tokio::test]
async fn sigint_and_sigterm_drain_streams_and_flush_request_records() {
  for (signal_name, force) in [("-INT", false), ("-TERM", false), ("-INT", true)] {
    let home = tempfile::tempdir().unwrap();
    let config_path = home.path().join("config.toml");
    let requests_dir = home.path().join("requests");
    let address = free_address();
    let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let upstream_address = upstream.local_addr().unwrap();
    let (release, released) = oneshot::channel();
    let upstream_task = tokio::spawn(async move {
      let (mut stream, _) = upstream.accept().await.unwrap();
      let mut header = Vec::new();
      while !header.ends_with(b"\r\n\r\n") {
        header.push(stream.read_u8().await.unwrap());
      }
      let header = String::from_utf8(header).unwrap();
      let length = header
        .lines()
        .find_map(|line| {
          let (name, value) = line.split_once(':')?;
          name
            .eq_ignore_ascii_case("content-length")
            .then(|| value.trim().parse::<usize>().unwrap())
        })
        .unwrap_or(0);
      stream.read_exact(&mut vec![0; length]).await.unwrap();
      let first = "data: {\"id\":\"fixture\",\"choices\":[{\"delta\":{\"content\":\"hello\"}}]}\n\n";
      let last = "data: [DONE]\n\n";
      stream
        .write_all(
          format!(
        "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{first}",
        first.len() + last.len()
      )
          .as_bytes(),
        )
        .await
        .unwrap();
      released.await.unwrap();
      stream.write_all(last.as_bytes()).await.unwrap();
    });
    let source = format!(
      r#"
schema_version = 2
[listeners.api]
kind = "llm_api"
bind = "{address}"
client_auth = "none"
[profiles.default]
route = "relay"
[routes.relay]
kind = "relay"
destination = {{ kind = "fixed_provider", provider = "local" }}
credentials = {{ kind = "client" }}
[providers.local]
driver = "openai"
base_url = "http://{upstream_address}/v1"
"#
    );
    let mut raw = v2::decode(&source, &config_path).unwrap();
    raw.service.logging.target = tokn_config::LogTarget::Stderr;
    raw.service.persistence.requests_dir = Some(requests_dir.clone());
    raw.service.persistence.usage_db_path = Some(home.path().join("usage.db"));
    raw.service.persistence.sessions_db_path = Some(home.path().join("sessions.db"));
    fs::write(&config_path, toml::to_string(&raw).unwrap()).unwrap();
    let mut frontend = frontend(home.path(), &config_path);
    ready_frontend(&mut frontend, address, home.path()).await;
    let mut child = start(home.path(), &config_path);
    ready(&mut child, address, home.path()).await;
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let mut response = tokio::time::timeout(
      WAIT,
      client
        .post(format!("http://{address}/v1/chat/completions"))
        .header("x-request-id", "shutdown-fixture")
        .json(&serde_json::json!({"model": "fixture", "messages": [], "stream": true}))
        .send(),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(response.status(), 200);
    assert!(tokio::time::timeout(WAIT, response.chunk())
      .await
      .unwrap()
      .unwrap()
      .is_some());
    signal(&child, signal_name);
    wait_for_exiting_worker(address).await;
    assert!(
      TcpStream::connect(address).await.is_ok(),
      "worker signals must preserve the frontend listener"
    );
    assert!(child.try_wait().unwrap().is_none(), "must wait for the admitted stream");
    if force {
      signal(&child, "-INT");
      let status = tokio::time::timeout(Duration::from_secs(2), child.wait())
        .await
        .unwrap()
        .unwrap();
      assert_eq!(status.code(), Some(130));
      drop(response);
      upstream_task.abort();
      let _ = upstream_task.await;
      signal(&frontend, "-TERM");
      assert!(tokio::time::timeout(WAIT, frontend.wait())
        .await
        .unwrap()
        .unwrap()
        .success());
      continue;
    }
    release.send(()).unwrap();
    let remaining = tokio::time::timeout(WAIT, response.bytes()).await.unwrap().unwrap();
    assert!(remaining.ends_with(b"data: [DONE]\n\n"));
    upstream_task.await.unwrap();
    assert_clean_exit(&mut child, home.path()).await;
    signal(&frontend, "-TERM");
    assert!(tokio::time::timeout(WAIT, frontend.wait())
      .await
      .unwrap()
      .unwrap()
      .success());
    wait_for_closed_listener(address).await;
    let row = tokn_persistence::read_request_row(&requests_dir, "shutdown-fixture")
      .unwrap()
      .expect("flushed request row");
    assert_eq!(row["inbound_req_method"], "POST");
    assert!(row["ctx_json"]["latency_ms"].is_number(), "{row:?}");
  }
}

#[tokio::test]
async fn projected_v1_also_shuts_down_cleanly_on_sigterm() {
  let home = tempfile::tempdir().unwrap();
  let path = home.path().join("config.toml");
  let address = free_address();
  let source = format!(
    r#"
[server]
host = "127.0.0.1"
port = {}
[logging]
target = "stderr"
[db]
enabled = false
"#,
    address.port()
  );
  fs::write(&path, source).unwrap();
  let auth_path = home.path().join(".tokn/router/auth.yaml");
  let mut auth = tokn_auth::AuthStore::load(Some(&auth_path), None).unwrap();
  auth.upsert(toml::from_str("id = 'fixture'\nprovider = 'openai'\napi_key = 'not-a-real-key'").unwrap());
  auth.save().unwrap();
  let mut frontend = frontend(home.path(), &path);
  ready_frontend(&mut frontend, address, home.path()).await;
  let mut child = start(home.path(), &path);
  ready(&mut child, address, home.path()).await;
  signal(&child, "-TERM");
  assert_clean_exit(&mut child, home.path()).await;
  signal(&frontend, "-TERM");
  assert!(tokio::time::timeout(WAIT, frontend.wait())
    .await
    .unwrap()
    .unwrap()
    .success());
}

#[tokio::test]
async fn frontend_bind_failure_closes_sibling_listener_before_exiting() {
  let home = tempfile::tempdir().unwrap();
  let path = home.path().join("config.toml");
  let occupied = TcpListener::bind("127.0.0.1:0").await.unwrap();
  let occupied_address = occupied.local_addr().unwrap();
  let sibling = free_address();
  let source = format!(
    r#"
schema_version = 2
[service.logging]
target = "stderr"
[service.persistence]
enabled = false
[listeners.a]
kind = "llm_api"
bind = "{sibling}"
client_auth = "none"
[listeners.z]
kind = "llm_api"
bind = "{occupied_address}"
client_auth = "none"
"#
  );
  fs::write(&path, source).unwrap();
  let mut child = frontend(home.path(), &path);
  let status = tokio::time::timeout(WAIT, child.wait()).await.unwrap().unwrap();
  assert!(!status.success());
  assert!(TcpStream::connect(sibling).await.is_err());
}

#[tokio::test]
async fn serve_interrupt_promotes_busy_stale_worker_and_preserves_its_stream() {
  let home = tempfile::tempdir().unwrap();
  let path = home.path().join("config.toml");
  let address = free_address();
  let old_upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
  let old_address = old_upstream.local_addr().unwrap();
  let new_upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
  let new_address = new_upstream.local_addr().unwrap();
  let (release, released) = oneshot::channel();
  let old_task = tokio::spawn(async move {
    let (mut stream, _) = old_upstream.accept().await.unwrap();
    read_request(&mut stream).await;
    let first = "data: {\"id\":\"old\",\"choices\":[{\"delta\":{\"content\":\"old\"}}]}\n\n";
    let last = "data: [DONE]\n\n";
    stream.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{first}", first.len() + last.len()).as_bytes()).await.unwrap();
    let recovery = tokio::spawn(async move {
      let (mut stream, _) = old_upstream.accept().await.unwrap();
      read_request(&mut stream).await;
      let body = r#"{"id":"old-takeover","choices":[]}"#;
      stream.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).as_bytes()).await.unwrap();
    });
    released.await.unwrap();
    stream.write_all(last.as_bytes()).await.unwrap();
    recovery.await.unwrap();
  });
  let new_task = tokio::spawn(async move {
    let (mut stream, _) = new_upstream.accept().await.unwrap();
    read_request(&mut stream).await;
    let body = r#"{"id":"new","choices":[]}"#;
    stream
      .write_all(
        format!(
          "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
          body.len()
        )
        .as_bytes(),
      )
      .await
      .unwrap();
  });
  let source = format!(
    r#"
schema_version = 2
[service.logging]
target = "stderr"
[service.persistence]
enabled = false
[listeners.api]
kind = "llm_api"
bind = "{address}"
client_auth = "none"
[profiles.default]
route = "relay"
[routes.relay]
kind = "relay"
destination = {{ kind = "fixed_provider", provider = "local" }}
credentials = {{ kind = "client" }}
[providers.local]
driver = "openai"
base_url = "http://{old_address}/v1"
"#
  );
  fs::write(&path, &source).unwrap();
  let mut frontend = frontend(home.path(), &path);
  ready_frontend(&mut frontend, address, home.path()).await;
  let mut old = start(home.path(), &path);
  ready(&mut old, address, home.path()).await;
  let client = reqwest::Client::builder().no_proxy().build().unwrap();
  let mut response = client
    .post(format!("http://{address}/v1/chat/completions"))
    .json(&serde_json::json!({"model":"fixture", "messages":[], "stream":true}))
    .send()
    .await
    .unwrap();
  assert_eq!(response.status(), 200);
  let first = response.chunk().await.unwrap().unwrap();
  assert!(std::str::from_utf8(&first).unwrap().contains("old"));
  fs::write(
    &path,
    source.replace(&old_address.to_string(), &new_address.to_string()),
  )
  .unwrap();
  let mut new = start_command(home.path(), &path, &["serve"], "new-stderr.log");
  tokio::time::timeout(WAIT, async {
    while workers(address).await["workers"].as_array().unwrap().len() != 2 {
      assert!(
        new.try_wait().unwrap().is_none(),
        "{}",
        fs::read_to_string(home.path().join("new-stderr.log")).unwrap()
      );
      tokio::time::sleep(Duration::from_millis(10)).await;
    }
  })
  .await
  .unwrap();
  assert!(frontend.try_wait().unwrap().is_none());
  assert!(
    old.try_wait().unwrap().is_none(),
    "retired worker must retain its stream"
  );
  let report = workers(address).await;
  assert_eq!(report["workers"][0]["weight"], 0);
  assert_eq!(report["workers"][0]["in_flight"], 1);
  assert_eq!(report["workers"][1]["weight"], 1);
  let next = client
    .post(format!("http://{address}/v1/chat/completions"))
    .json(&serde_json::json!({"model":"fixture", "messages":[]}))
    .send()
    .await
    .unwrap();
  assert_eq!(next.status(), 200);
  assert_eq!(next.json::<serde_json::Value>().await.unwrap()["id"], "new");
  assert_eq!(report["workers"][0]["state"], "stale");
  assert_eq!(report["workers"][1]["state"], "current");
  signal(&new, "-INT");
  assert!(tokio::time::timeout(WAIT, new.wait()).await.unwrap().unwrap().success());
  let promoted = workers(address).await;
  assert_eq!(promoted["main_worker_id"], report["workers"][0]["worker_id"]);
  assert_eq!(promoted["workers"][0]["state"], "current");
  assert_eq!(promoted["workers"][0]["weight"], 1);
  let next = client
    .post(format!("http://{address}/v1/chat/completions"))
    .json(&serde_json::json!({"model":"fixture", "messages":[]}))
    .send()
    .await
    .unwrap();
  assert_eq!(next.json::<serde_json::Value>().await.unwrap()["id"], "old-takeover");
  release.send(()).unwrap();
  assert!(response.bytes().await.unwrap().ends_with(b"data: [DONE]\n\n"));
  assert!(
    old.try_wait().unwrap().is_none(),
    "promoted worker must remain available after draining"
  );
  signal(&old, "-INT");
  assert_clean_exit(&mut old, home.path()).await;
  assert!(frontend.try_wait().unwrap().is_none());
  signal(&frontend, "-TERM");
  assert!(tokio::time::timeout(WAIT, frontend.wait())
    .await
    .unwrap()
    .unwrap()
    .success());
  old_task.await.unwrap();
  new_task.await.unwrap();
}

#[tokio::test]
async fn ab_test_flags_keep_idle_baseline_available_and_interrupt_cancels_the_ramp() {
  for custom_policy in [false, true] {
    let home = tempfile::tempdir().unwrap();
    let path = home.path().join("config.toml");
    let policy_path = home.path().join("rollout.toml");
    let policy_source =
      "initial_percent = 10\ncompletion_percent = 100\n[[stages]]\nduration_seconds = 259200\ntraffic_percent = 90\n";
    fs::write(&policy_path, policy_source).unwrap();
    let command = if custom_policy {
      vec![
        "worker",
        "start",
        "--ab-test",
        "--ab-test-policy",
        policy_path.to_str().unwrap(),
      ]
    } else {
      vec!["serve", "--ab-test", "--ab-test-duration", "72h"]
    };
    let address = free_address();
    fs::write(
      &path,
      format!(
        r#"
schema_version = 2
[service.logging]
target = "stderr"
[service.persistence]
enabled = false
[listeners.api]
kind = "llm_api"
bind = "{address}"
client_auth = "none"
"#
      ),
    )
    .unwrap();
    let mut frontend = frontend(home.path(), &path);
    ready_frontend(&mut frontend, address, home.path()).await;
    let mut baseline = start(home.path(), &path);
    ready(&mut baseline, address, home.path()).await;
    let baseline_id = workers(address).await["main_worker_id"].clone();
    let mut candidate = start_command(home.path(), &path, &command, "ab-stderr.log");
    tokio::time::timeout(WAIT, async {
      while !workers(address).await["ab_test"].is_object() {
        assert!(
          candidate.try_wait().unwrap().is_none(),
          "{}",
          fs::read_to_string(home.path().join("ab-stderr.log")).unwrap()
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
      }
    })
    .await
    .unwrap();
    let report = workers(address).await;
    assert_eq!(report["ab_test"]["baseline_worker_id"], baseline_id);
    assert_eq!(report["ab_test"]["traffic_percent"], 10);
    assert_eq!(report["ab_test"]["duration_seconds"], 72 * 3600);
    assert_eq!(
      report["ab_test"]["rollout_policy"]["stages"][0]["duration_seconds"],
      72 * 3600
    );
    assert_eq!(report["workers"][0]["weight"], 90);
    assert_eq!(report["workers"][1]["weight"], 10);
    if custom_policy {
      fs::write(&policy_path, policy_source.replace("259200", "129600")).unwrap();
      assert_eq!(
        workers(address).await["ab_test"]["rollout_policy"],
        report["ab_test"]["rollout_policy"]
      );
    }
    assert!(
      baseline.try_wait().unwrap().is_none(),
      "idle baseline must survive the experiment"
    );
    signal(&candidate, "-INT");
    assert!(tokio::time::timeout(WAIT, candidate.wait())
      .await
      .unwrap()
      .unwrap()
      .success());
    let report = workers(address).await;
    assert!(report["ab_test"].is_null());
    assert_eq!(report["main_worker_id"], baseline_id);
    signal(&baseline, "-INT");
    assert_clean_exit(&mut baseline, home.path()).await;
    signal(&frontend, "-TERM");
    assert!(tokio::time::timeout(WAIT, frontend.wait())
      .await
      .unwrap()
      .unwrap()
      .success());
  }
}

async fn read_request(stream: &mut TcpStream) {
  let mut header = Vec::new();
  while !header.ends_with(b"\r\n\r\n") {
    header.push(stream.read_u8().await.unwrap());
  }
  let header = String::from_utf8(header).unwrap();
  let length = header
    .lines()
    .find_map(|line| {
      let (name, value) = line.split_once(':')?;
      name
        .eq_ignore_ascii_case("content-length")
        .then(|| value.trim().parse::<usize>().unwrap())
    })
    .unwrap_or(0);
  stream.read_exact(&mut vec![0; length]).await.unwrap();
}

struct IndependentFrontend(u32);
impl Drop for IndependentFrontend {
  fn drop(&mut self) {
    let _ = std::process::Command::new("kill")
      .arg("-TERM")
      .arg(self.0.to_string())
      .stdout(Stdio::null())
      .stderr(Stdio::null())
      .status();
  }
}

#[tokio::test]
async fn serve_starts_and_reloads_with_no_primary_config() {
  let home = tempfile::tempdir().unwrap();
  let path = home.path().join(".tokn/router/config.toml");
  let auth_path = path.with_file_name("auth.yaml");
  let mut auth = tokn_auth::AuthStore::load(Some(&auth_path), None).unwrap();
  auth.upsert(toml::from_str("id = 'fixture'\nprovider = 'openai'\napi_key = 'not-a-real-key'").unwrap());
  auth.save().unwrap();
  let address = free_address();
  let command = || {
    let mut command = Command::new(env!("CARGO_BIN_EXE_tokn-gateway"));
    command
      .env("HOME", home.path())
      .env("XDG_CONFIG_HOME", home.path())
      .env_remove("RUST_LOG")
      .kill_on_drop(true);
    command
  };

  let mut gateway = command();
  gateway
    .args(["serve", "--port", &address.port().to_string(), "--no-proxy"])
    .stderr(fs::File::create(home.path().join("stderr.log")).unwrap());
  tokn_gateway::supervision::supervise(&mut gateway);
  let mut child = gateway.spawn().unwrap();
  ready(&mut child, address, home.path()).await;

  let reload = || async {
    let output = tokio::time::timeout(WAIT, command().arg("reload").output())
      .await
      .unwrap()
      .unwrap();
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
  };
  reload().await;
  assert!(!path.exists());
  fs::write(&path, "").unwrap();
  reload().await;

  drop(child.stdin.take());
  assert_clean_exit(&mut child, home.path()).await;
  wait_for_closed_listener(address).await;
}

#[tokio::test]
async fn serve_bootstraps_proxy_frontend_and_worker_start_inherits_proxy_settings() {
  let home = tempfile::tempdir().unwrap();
  let path = home.path().join("config.toml");
  let address = free_address();
  let proxy = free_address();
  fs::write(
    &path,
    format!(
      r#"
[server]
host = "127.0.0.1"
port = {}
[proxy_mode]
host = "127.0.0.1"
port = {}
[logging]
target = "stderr"
ansi = false
[db]
enabled = false
"#,
      address.port(),
      proxy.port()
    ),
  )
  .unwrap();
  let auth_path = home.path().join(".tokn/router/auth.yaml");
  let mut auth = tokn_auth::AuthStore::load(Some(&auth_path), None).unwrap();
  auth.upsert(toml::from_str("id = 'fixture'\nprovider = 'openai'\napi_key = 'not-a-real-key'").unwrap());
  auth.save().unwrap();
  let mut old = start_command(home.path(), &path, &["serve", "--with-proxy"], "stderr.log");
  let frontend_pid = tokio::time::timeout(WAIT, async {
    loop {
      let log = fs::read_to_string(home.path().join("stderr.log")).unwrap();
      if let Some(pid) = log
        .lines()
        .find(|line| line.contains("started independent frontend"))
        .and_then(|line| line.split("frontend_pid=").nth(1))
        .and_then(|field| field.split_whitespace().next())
        .and_then(|pid| pid.parse::<u32>().ok())
      {
        break pid;
      }
      assert!(old.try_wait().unwrap().is_none(), "{log}");
      tokio::time::sleep(Duration::from_millis(10)).await;
    }
  })
  .await
  .unwrap();
  let frontend = IndependentFrontend(frontend_pid);
  ready(&mut old, address, home.path()).await;
  assert!(TcpStream::connect(proxy).await.is_ok());
  auth.upsert(toml::from_str("id = 'second-fixture'\nprovider = 'openai'\napi_key = 'test-only'").unwrap());
  auth.save().unwrap();
  let reload = reqwest::Client::builder()
    .no_proxy()
    .timeout(WAIT)
    .build()
    .unwrap()
    .post(format!("http://{address}/admin/config/reload"))
    .header("x-tokn-admin", "reload")
    .send()
    .await
    .unwrap();
  let status = reload.status();
  let report: serde_json::Value = reload.json().await.unwrap();
  assert_eq!(status, 200, "{report}");
  assert_eq!(report["accounts"], 2);
  let old_id = workers(address).await["workers"][0]["worker_id"]
    .as_str()
    .unwrap()
    .to_string();
  let mut new = start_command(home.path(), &path, &["worker", "start"], "new-stderr.log");
  assert_clean_exit(&mut old, home.path()).await;
  let report = workers(address).await;
  assert_eq!(report["workers"].as_array().unwrap().len(), 1);
  assert_ne!(report["workers"][0]["worker_id"], old_id);
  assert!(new.try_wait().unwrap().is_none());
  assert!(
    TcpStream::connect(proxy).await.is_ok(),
    "worker replacement must preserve proxy listener"
  );
  drop(frontend);
  assert!(tokio::time::timeout(WAIT, new.wait()).await.unwrap().unwrap().success());
  wait_for_closed_listener(address).await;
  wait_for_closed_listener(proxy).await;
}

#[tokio::test]
async fn frontend_stop_drains_and_flushes_with_malformed_config() {
  exercise_frontend_shutdown_with_admitted_upload(false).await;
}

#[tokio::test]
async fn supervised_frontend_shutdown_finishes_admitted_upload_before_retiring_worker() {
  exercise_frontend_shutdown_with_admitted_upload(true).await;
}

async fn exercise_frontend_shutdown_with_admitted_upload(supervised: bool) {
  let home = tempfile::tempdir().unwrap();
  let path = home.path().join("config.toml");
  let requests_dir = home.path().join("requests");
  let address = free_address();
  let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
  let upstream_address = upstream.local_addr().unwrap();
  fs::write(
    &path,
    format!(
      r#"
schema_version = 2
[listeners.api]
kind = "llm_api"
bind = "{address}"
client_auth = "none"
[profiles.default]
route = "relay"
[routes.relay]
kind = "relay"
destination = {{ kind = "fixed_provider", provider = "local" }}
credentials = {{ kind = "client" }}
[providers.local]
driver = "openai"
base_url = "http://{upstream_address}/v1"
[service.persistence]
requests_dir = {requests_dir:?}
[service.models]
enabled = false
[service.logging]
target = "stderr"
"#
    ),
  )
  .unwrap();

  let upstream_task = tokio::spawn(async move {
    let (mut stream, _) = upstream.accept().await.unwrap();
    read_request(&mut stream).await;
    let body = r#"{"id":"fixture","object":"chat.completion","choices":[{"index":0,"message":{"role":"assistant","content":"drained"},"finish_reason":"stop"}]}"#;
    stream
      .write_all(
        format!(
          "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
          body.len()
        )
        .as_bytes(),
      )
      .await
      .unwrap();
  });
  let (mut gateway, mut separate_worker) = if supervised {
    let mut command = Command::new(env!("CARGO_BIN_EXE_tokn-gateway"));
    command
      .arg("--config")
      .arg(&path)
      .arg("serve")
      .env("HOME", home.path())
      .stderr(fs::File::create(home.path().join("stderr.log")).unwrap())
      .kill_on_drop(true);
    tokn_gateway::supervision::supervise(&mut command);
    let mut child = command.spawn().unwrap();
    tokio::time::timeout(
      WAIT,
      tokn_gateway::supervision::wait_ready(child.stdout.as_mut().unwrap()),
    )
    .await
    .unwrap()
    .unwrap();
    (child, None)
  } else {
    let mut gateway = frontend(home.path(), &path);
    ready_frontend(&mut gateway, address, home.path()).await;
    let mut worker = start(home.path(), &path);
    ready(&mut worker, address, home.path()).await;
    (gateway, Some(worker))
  };

  let mut stream = TcpStream::connect(address).await.unwrap();
  let body = r#"{"model":"fixture","messages":[]}"#;
  stream
    .write_all(
      format!(
        "POST /v1/chat/completions HTTP/1.1\r\nHost: {address}\r\nX-Request-Id: stop-fixture\r\nContent-Type: application/json\r\nContent-Length: {}\r\nExpect: 100-continue\r\nConnection: close\r\n\r\n",
        body.len()
      )
      .as_bytes(),
    )
    .await
    .unwrap();
  // Hyper acknowledges Expect when the ingress handler starts reading the
  // body. That request still needs its first IPC dispatch after shutdown.
  let expected = b"HTTP/1.1 100 Continue\r\n\r\n";
  let mut interim = vec![0; expected.len()];
  tokio::time::timeout(WAIT, stream.read_exact(&mut interim))
    .await
    .unwrap()
    .unwrap();
  assert!(interim.eq_ignore_ascii_case(expected));

  let mut stop = if supervised {
    drop(gateway.stdin.take());
    None
  } else {
    fs::write(&path, "[malformed").unwrap();
    Some(start_command(home.path(), &path, &["frontend", "stop"], "stop.log"))
  };
  wait_for_closed_listener(address).await;
  if let Some(stop) = &mut stop {
    assert!(
      stop.try_wait().unwrap().is_none(),
      "stop must wait for the admitted upload"
    );
  }
  if let Some(worker) = &mut separate_worker {
    assert!(
      worker.try_wait().unwrap().is_none(),
      "the upload still needs worker dispatch"
    );
  }

  stream.write_all(body.as_bytes()).await.unwrap();
  let mut response = String::new();
  tokio::time::timeout(WAIT, stream.read_to_string(&mut response))
    .await
    .unwrap()
    .unwrap();
  assert!(response.starts_with("HTTP/1.1 200"), "{response}");
  assert!(response.contains("drained"), "{response}");
  upstream_task.await.unwrap();

  let gateway_status = tokio::time::timeout(WAIT, async {
    if let Some(stop) = &mut stop {
      tokio::select! {
        biased;
        status = gateway.wait() => status.unwrap(),
        _ = stop.wait() => gateway.try_wait().unwrap().expect("stop returned before the frontend exited"),
      }
    } else {
      gateway.wait().await.unwrap()
    }
  })
  .await
  .unwrap();
  assert!(gateway_status.success());
  if let Some(worker) = &mut separate_worker {
    assert_clean_exit(worker, home.path()).await;
  }
  let row = tokn_persistence::read_request_row(&requests_dir, "stop-fixture")
    .unwrap()
    .expect("flushed request");
  assert_eq!(row["inbound_req_method"], "POST");
  assert!(row["ctx_json"]["latency_ms"].is_number());

  if let Some(mut stop) = stop {
    let status = tokio::time::timeout(WAIT, stop.wait()).await.unwrap().unwrap();
    assert!(
      status.success(),
      "{}",
      fs::read_to_string(home.path().join("stop.log")).unwrap()
    );
    let mut stop_again = start_command(home.path(), &path, &["frontend", "stop"], "stop-again.log");
    let status = tokio::time::timeout(WAIT, stop_again.wait()).await.unwrap().unwrap();
    assert!(
      status.success(),
      "{}",
      fs::read_to_string(home.path().join("stop-again.log")).unwrap()
    );
  }
}

#[tokio::test]
async fn frontend_restart_preflights_config_and_preserves_legacy_proxy_listener() {
  let home = tempfile::tempdir().unwrap();
  let path = home.path().join("config.toml");
  let address = free_address();
  let proxy = free_address();
  let source = format!(
    r#"
[server]
host = "127.0.0.1"
port = {}
[proxy_mode]
host = "127.0.0.1"
port = {}
[logging]
target = "stderr"
ansi = false
[db]
enabled = false
"#,
    address.port(),
    proxy.port()
  );
  fs::write(&path, &source).unwrap();
  let auth_path = home.path().join(".tokn/router/auth.yaml");
  let mut auth = tokn_auth::AuthStore::load(Some(&auth_path), None).unwrap();
  auth.upsert(toml::from_str("id = 'fixture'\nprovider = 'openai'\napi_key = 'not-a-real-key'").unwrap());
  auth.save().unwrap();
  let mut frontend = start_command(home.path(), &path, &["frontend", "--with-proxy"], "frontend-stderr.log");
  ready_frontend(&mut frontend, address, home.path()).await;
  let mut worker = start(home.path(), &path);
  ready(&mut worker, address, home.path()).await;
  let old_frontend_pid = frontend.id().unwrap();
  let old_worker_id = workers(address).await["main_worker_id"].clone();
  assert!(old_worker_id.is_string());

  fs::write(&path, "[malformed").unwrap();
  let mut invalid = start_command(home.path(), &path, &["frontend", "restart"], "invalid-restart.log");
  assert!(!tokio::time::timeout(WAIT, invalid.wait())
    .await
    .unwrap()
    .unwrap()
    .success());
  assert!(
    frontend.try_wait().unwrap().is_none(),
    "bad config must preserve the frontend"
  );
  assert_eq!(workers(address).await["main_worker_id"], old_worker_id);
  assert!(TcpStream::connect(proxy).await.is_ok());

  fs::write(&path, &source).unwrap();
  let mut replacement = start_command(home.path(), &path, &["frontend", "restart"], "restart.log");
  assert!(tokio::time::timeout(WAIT, frontend.wait())
    .await
    .unwrap()
    .unwrap()
    .success());
  assert_clean_exit(&mut worker, home.path()).await;

  let replacement_frontend = tokio::time::timeout(WAIT, async {
    loop {
      let log = fs::read_to_string(home.path().join("restart.log")).unwrap();
      assert!(replacement.try_wait().unwrap().is_none(), "{log}");
      if let Ok(Some(status)) = tokn_gateway::control::runtime_status(&path).await {
        assert_ne!(status.frontend_pid, old_frontend_pid);
        return IndependentFrontend(status.frontend_pid);
      }
      tokio::time::sleep(Duration::from_millis(20)).await;
    }
  })
  .await
  .unwrap();
  ready(&mut replacement, address, home.path()).await;
  let report = workers(address).await;
  assert_eq!(report["workers"].as_array().unwrap().len(), 1);
  assert_ne!(report["main_worker_id"], old_worker_id);
  assert!(
    TcpStream::connect(proxy).await.is_ok(),
    "restart must preserve --with-proxy"
  );

  drop(replacement_frontend);
  assert!(tokio::time::timeout(WAIT, replacement.wait())
    .await
    .unwrap()
    .unwrap()
    .success());
  wait_for_closed_listener(address).await;
  wait_for_closed_listener(proxy).await;
}
