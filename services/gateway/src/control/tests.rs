use super::*;

#[tokio::test]
async fn runtime_status_distinguishes_missing_and_stale_sockets() {
  let directory = tempfile::tempdir().unwrap();
  let path = control_socket_path(directory.path());
  assert!(read_runtime_status(&path).await.unwrap().is_none());

  std::fs::write(&path, b"not a socket").unwrap();
  let error = read_runtime_status(&path).await.unwrap_err();
  assert!(error.to_string().contains("not a Unix socket"));
  std::fs::remove_file(&path).unwrap();

  drop(UnixListener::bind(&path).unwrap());
  let error = read_runtime_status(&path).await.unwrap_err();
  assert!(error.to_string().contains("connect to the frontend control socket"));
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[tokio::test]
async fn runtime_status_checks_the_frontend_pid_against_the_socket_peer() {
  let directory = tempfile::tempdir().unwrap();
  let path = control_socket_path(directory.path());
  let listener = UnixListener::bind(&path).unwrap();
  let server = tokio::spawn(async move {
    let (stream, _) = listener.accept().await.unwrap();
    let mut stream = BufReader::new(stream);
    assert!(matches!(
      read_message::<ControlRequest>(&mut stream).await.unwrap(),
      ControlRequest::RuntimeStatus
    ));
    write_message(
      stream.get_mut(),
      &ControlReply::RuntimeStatus {
        report: RuntimeStatus {
          frontend_pid: std::process::id() + 1,
          main_worker_id: None,
          workers: Vec::new(),
        },
      },
    )
    .await
    .unwrap();
  });
  let error = read_runtime_status(&path).await.unwrap_err();
  assert!(error.to_string().contains("PID does not match its control socket peer"));
  server.await.unwrap();
}

#[tokio::test]
async fn reload_reports_generation_and_sanitizes_invalid_config_errors() {
  let directory = tempfile::tempdir().unwrap();
  let path = control_socket_path(directory.path());
  let listener = UnixListener::bind(&path).unwrap();
  let compiled = tokn_config::v2::parse_config(
    "schema_version = 2\n[defaults]\n[listeners.api]\nkind = 'llm_api'\nbind = '127.0.0.1:4141'\nclient_auth = 'none'",
    Path::new("config.toml"),
  )
  .unwrap();
  let pool = Arc::new(WorkerPool::empty(compiled.gateway()).unwrap());
  let attempts = std::sync::atomic::AtomicUsize::new(0);
  let reloader = AdminReloader::new(move || {
    let attempt = attempts.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    async move {
      if attempt == 0 {
        Ok(ReloadReport {
          status: "reloaded",
          generation: 8,
          accounts: 3,
        })
      } else {
        Err(ReloadError::Invalid("private invalid configuration details".into()))
      }
    }
  });
  let host = ControlHost::new(
    (),
    pool,
    None,
    RolloutPolicy {
      initial_percent: 10,
      stages: vec![tokn_router::routing::RolloutStage {
        duration_seconds: 60,
        traffic_percent: 50,
      }],
      completion_percent: 100,
    },
    None,
    reloader,
  )
  .unwrap();
  let (stop, shutdown) = watch::channel(false);
  let server = tokio::spawn(host.serve(listener, shutdown));

  assert_eq!(
    reload(&path).await.unwrap(),
    ReloadReport {
      status: "reloaded",
      generation: 8,
      accounts: 3,
    }
  );
  let error = reload(&path).await.unwrap_err();
  assert_eq!(error.to_string(), "configuration reload failed. See frontend logs");
  stop.send(true).unwrap();
  server.await.unwrap().unwrap();
}

#[tokio::test]
async fn reload_requires_a_running_frontend_that_advertises_support() {
  let directory = tempfile::tempdir().unwrap();
  let path = control_socket_path(directory.path());
  let missing = reload(&path).await.unwrap_err();
  assert!(missing.to_string().contains("Start it with `tokn-gateway serve`"));

  let listener = UnixListener::bind(&path).unwrap();
  let server = tokio::spawn(async move {
    let (stream, _) = listener.accept().await.unwrap();
    let mut stream = BufReader::new(stream);
    assert!(matches!(
      read_message::<ControlRequest>(&mut stream).await.unwrap(),
      ControlRequest::Inspect
    ));
    write_message(
      stream.get_mut(),
      &ControlReply::Info {
        info: serde_json::json!({"protocol_version": CONTROL_PROTOCOL_VERSION, "frontend_pid": 42, "args": {}}),
      },
    )
    .await
    .unwrap();
  });

  let unsupported = reload(&path).await.unwrap_err();
  assert!(unsupported.to_string().contains("Upgrade and restart the frontend"));
  server.await.unwrap();
}

#[tokio::test]
async fn reload_reports_unknown_outcome_when_the_response_is_lost_or_unexpected() {
  let directory = tempfile::tempdir().unwrap();
  let path = control_socket_path(directory.path());
  let listener = UnixListener::bind(&path).unwrap();
  let server = tokio::spawn(async move {
    for reply in [None, Some(ControlReply::Registered)] {
      let (stream, _) = listener.accept().await.unwrap();
      let mut stream = BufReader::new(stream);
      assert!(matches!(
        read_message::<ControlRequest>(&mut stream).await.unwrap(),
        ControlRequest::Inspect
      ));
      write_message(
        stream.get_mut(),
        &ControlReply::Info {
          info: serde_json::json!({
            "protocol_version": CONTROL_PROTOCOL_VERSION,
            "frontend_pid": 42,
            "capabilities": [RELOAD_CAPABILITY],
            "args": {}
          }),
        },
      )
      .await
      .unwrap();
      let (stream, _) = listener.accept().await.unwrap();
      let mut stream = BufReader::new(stream);
      assert!(matches!(
        read_message::<ControlRequest>(&mut stream).await.unwrap(),
        ControlRequest::Reload
      ));
      if let Some(reply) = reply {
        write_message(stream.get_mut(), &reply).await.unwrap();
      }
    }
  });

  for _ in 0..2 {
    let error = reload(&path).await.unwrap_err();
    assert!(error.to_string().contains("The frontend may have applied the reload"));
  }
  server.await.unwrap();
}

#[tokio::test]
async fn banner_status_reads_active_and_cancelled_experiments_over_control_socket() {
  let directory = tempfile::tempdir().unwrap();
  let path = directory.path().join("frontend.sock");
  let listener = UnixListener::bind(&path).unwrap();
  let server = tokio::spawn(async move {
    for ab_test in [
      Some(AbTestStatus {
        baseline_worker_id: "old".into(),
        worker_id: "new".into(),
        elapsed_seconds: 12 * 3600,
        duration_seconds: 24 * 3600,
        traffic_percent: 50,
        rollout_policy: None,
      }),
      None,
    ] {
      let (stream, _) = listener.accept().await.unwrap();
      let mut stream = BufReader::new(stream);
      assert!(matches!(
        read_message::<ControlRequest>(&mut stream).await.unwrap(),
        ControlRequest::AbTestStatus
      ));
      write_message(stream.get_mut(), &ControlReply::AbTest { ab_test })
        .await
        .unwrap();
    }
  });
  let status = read_ab_test_status(&path).await.unwrap().unwrap();
  assert_eq!(status.traffic_percent, 50);
  assert_eq!(status.elapsed_seconds, 12 * 3600);
  assert!(read_ab_test_status(&path).await.unwrap().is_none());
  server.await.unwrap();
}

#[test]
fn optional_ab_capability_preserves_control_v2_compatibility() {
  let info = FrontendInfo {
    protocol_version: CONTROL_PROTOCOL_VERSION,
    supports_ab_test: true,
    supports_ab_test_status: true,
    capabilities: vec!["rollout_policy_v1".into()],
    frontend_pid: 123,
    maintenance_requests_dir: None,
    args: serde_json::json!({"ab_test": false}),
  };
  let mut legacy_info = serde_json::to_value(info).unwrap();
  legacy_info.as_object_mut().unwrap().remove("supports_ab_test");
  legacy_info.as_object_mut().unwrap().remove("supports_ab_test_status");
  legacy_info.as_object_mut().unwrap().remove("capabilities");
  legacy_info["args"].as_object_mut().unwrap().remove("ab_test");
  let decoded: FrontendInfo<serde_json::Value> = serde_json::from_value(legacy_info).unwrap();
  assert!(!decoded.supports_ab_test);
  assert!(!decoded.supports_ab_test_status);
  assert!(decoded.args.get("ab_test").is_none());
  assert!(decoded.capabilities.is_empty());
  assert!(decoded.maintenance_requests_dir.is_none());
  let register = ControlRequest::Register {
    worker_id: "fixture".into(),
    socket_path: "/tmp/fixture.sock".into(),
    candidate: false,
    ab_test: false,
    rollout_policy: None,
  };
  let legacy_message = serde_json::to_value(register).unwrap();
  assert!(
    legacy_message.get("ab_test").is_none(),
    "normal registration must stay readable by v2 frontends"
  );
  let ControlRequest::Register { ab_test, .. } = serde_json::from_value(legacy_message).unwrap() else {
    panic!("registration");
  };
  assert!(!ab_test, "new frontends must accept older worker registration messages");
}

#[test]
fn discovery_advertises_storage_only_when_the_frontend_manages_it() {
  let mut info = FrontendInfo {
    protocol_version: CONTROL_PROTOCOL_VERSION,
    supports_ab_test: true,
    supports_ab_test_status: true,
    capabilities: Vec::new(),
    frontend_pid: 42,
    maintenance_requests_dir: None,
    args: (),
  };
  let without_maintenance = serde_json::to_value(&info).unwrap();
  assert!(without_maintenance.get("maintenance_requests_dir").is_none());
  info.maintenance_requests_dir = Some(PathBuf::from("/tmp/gateway-fixture/requests"));
  let advertised = serde_json::to_value(&info).unwrap();
  let received: FrontendInfo<()> = serde_json::from_value(advertised).unwrap();
  assert_eq!(received.maintenance_requests_dir, info.maintenance_requests_dir);
}
