#![cfg(unix)]

use serde_json::Value;
use std::fs;
use std::process::Command;

#[test]
fn smoke_send_selects_a_provider_from_the_flag_or_model() {
  let home = tempfile::tempdir().unwrap();
  let config = home.path().join("config.toml");
  fs::write(
    &config,
    r#"
schema_version = 2
[defaults]
[service.persistence]
enabled = false
[service.models]
enabled = false
[listeners.api]
kind = "llm_api"
bind = "127.0.0.1:4141"
client_auth = "none"
[providers.alternate]
driver = "openai"
base_url = "https://example.invalid/v1"
[profiles.qualified]
route = "qualified"
binding = { path = "/qualified" }
[routes.qualified]
kind = "managed"
provider = { kind = "any" }
model = { kind = "qualified", namespace = "driver" }
operation = "translate_compatible"
"#,
  )
  .unwrap();
  let auth_path = home.path().join(".tokn/router/auth.yaml");
  let mut auth = tokn_auth::AuthStore::load(Some(&auth_path), None).unwrap();
  for provider in ["alternate", "deepseek"] {
    auth.upsert(
      toml::from_str(&format!(
        "id = '{provider}-account'\nprovider = '{provider}'\napi_key = 'fixture'"
      ))
      .unwrap(),
    );
  }
  auth.save().unwrap();

  let run = |args: &[&str]| {
    Command::new(env!("CARGO_BIN_EXE_tokn-gateway"))
      .env("HOME", home.path())
      .arg("--config")
      .arg(&config)
      .args(["smoke", "send", "--dry-run", "--format", "json"])
      .args(args)
      .output()
      .unwrap()
  };

  let body = home.path().join("request.json");
  fs::write(
    &body,
    r#"{"model":"alternate/local-model","messages":[{"role":"user","content":"hello"}]}"#,
  )
  .unwrap();
  for (args, provider, model) in [
    (&["--model", "deepseek-chat", "hello"][..], "deepseek", "deepseek-chat"),
    (
      &["--provider", "alternate", "--model", "deepseek-chat", "hello"][..],
      "alternate",
      "deepseek-chat",
    ),
    (
      &[
        "--profile",
        "qualified",
        "--provider",
        "alternate",
        "--model",
        "local-model",
        "hello",
      ][..],
      "alternate",
      "local-model",
    ),
    (&["--body-file", body.to_str().unwrap()][..], "alternate", "local-model"),
  ] {
    let output = run(args);
    assert!(
      output.status.success(),
      "{args:?}: {}",
      String::from_utf8_lossy(&output.stderr)
    );
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(report["provider"], provider);
    assert_eq!(report["upstream_model"], model);
  }

  let unknown = run(&["--provider", "missing", "--model", "deepseek-chat", "hello"]);
  assert!(!unknown.status.success());
  assert!(String::from_utf8_lossy(&unknown.stderr).contains("unknown configured provider 'missing'"));
}
