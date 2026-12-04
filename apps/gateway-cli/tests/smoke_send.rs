#![cfg(unix)]

use serde_json::Value;
use std::fs;
use std::process::Command;

#[test]
fn smoke_send_selects_a_provider_and_compatible_endpoint() {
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
  for provider in ["alternate", "deepseek", "openai"] {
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

  let mut request = serde_json::json!({
    "model": "gpt-6-luna",
    "messages": [{"role": "user", "content": "Hello"}],
    "tools": [{"type": "function", "function": {"name": "lookup", "parameters": {"type": "object"}}}],
    "stream": true,
    "stream_options": {"include_usage": true},
    "reasoning_effort": "high",
    "reasoning": {"effort": "high"},
    "thinking": {"type": "enabled"},
    "enable_thinking": true,
    "max_completion_tokens": 128
  });
  let args = ["--provider", "openai", "--body-file", body.to_str().unwrap()];
  for model in ["gpt-6-luna", "gpt-6-sol", "gpt-6.2-sol", "gpt-6.2-astra"] {
    request["model"] = Value::String(model.into());
    fs::write(&body, serde_json::to_vec(&request).unwrap()).unwrap();
    let output = run(&args);
    assert!(
      output.status.success(),
      "{model}: {}",
      String::from_utf8_lossy(&output.stderr)
    );
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(report["upstream_endpoint"], "responses", "{model}");
    let upstream = &report["body"];
    assert_eq!(upstream["reasoning"]["effort"], "high");
    assert_eq!(upstream["max_output_tokens"], 128);
    assert_eq!(upstream["tools"][0]["name"], "lookup");
    assert_eq!(upstream["tools"][0]["strict"], false);
    assert_eq!(upstream["stream"], true);
    for field in ["thinking", "enable_thinking", "reasoning_effort", "stream_options"] {
      assert!(
        upstream.get(field).is_none(),
        "{model} received unexpected Responses field {field}"
      );
    }
  }

  request["reasoning_effort"] = Value::String("none".into());
  request["reasoning"]["effort"] = Value::String("none".into());
  for (model, endpoint) in [("gpt-6-luna", "chat_completions"), ("gpt-6.1-terra", "responses")] {
    request["model"] = Value::String(model.into());
    fs::write(&body, serde_json::to_vec(&request).unwrap()).unwrap();
    let output = run(&args);
    assert!(
      output.status.success(),
      "{model}: {}",
      String::from_utf8_lossy(&output.stderr)
    );
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(report["upstream_endpoint"], endpoint, "{model}");
    assert_eq!(report["body"]["tools"][0]["type"], "function");
  }
}
