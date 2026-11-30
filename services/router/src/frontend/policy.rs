//! Effective request admission supplied by a prepared worker generation.
use super::connect_policy::ConnectPolicy;
use crate::v2::mounts::{canonical_path, ApiMounts};
use anyhow::{ensure, Result};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::num::NonZeroUsize;
use tokn_policy::{CorsPlan, CredentialPolicy, ForwardProxyListenerPlan, GatewayPlan, ListenerId, ListenerPlan};

/// What the frontend must know about an exact API path before dispatch.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ApiAdmission {
  pub path: String,
  pub enabled: bool,
  pub client_credentials: bool,
}

impl ApiAdmission {
  pub(crate) fn from_plan(plan: &GatewayPlan) -> Result<Vec<Self>> {
    let mounts = ApiMounts::new(plan)?;
    if !plan
      .listeners()
      .values()
      .any(|listener| matches!(listener, ListenerPlan::LlmApi(_)))
    {
      return Ok(Vec::new());
    }
    Ok(mounts.admission(|id| {
      plan
        .profile(id)
        .and_then(|profile| plan.route(profile.route()))
        .is_some_and(|route| route.credential_policy() == CredentialPolicy::Client)
    }))
  }
}

pub(super) struct AdmissionTable(Vec<ApiAdmission>);

impl AdmissionTable {
  fn new(mut entries: Vec<ApiAdmission>) -> Result<Self> {
    for entry in &entries {
      ensure!(
        tokn_config::v2::canonical_api_path(&entry.path, "worker API admission")? == entry.path,
        "worker API admission path must be canonical"
      );
      ensure!(
        !entry.client_credentials || !(entry.path.ends_with("/models") || entry.path.ends_with("/providers")),
        "discovery paths cannot use client credentials"
      );
    }
    entries.sort_unstable_by(|a, b| a.path.cmp(&b.path));
    ensure!(
      entries.windows(2).all(|pair| pair[0].path != pair[1].path),
      "duplicate worker API admission path"
    );
    Ok(Self(entries))
  }

  pub(super) fn get(&self, path: &str) -> Option<&ApiAdmission> {
    let path = canonical_path(path);
    self
      .0
      .binary_search_by(|entry| entry.path.as_str().cmp(path.as_ref()))
      .ok()
      .map(|index| &self.0[index])
  }
}

/// A full response has all its fields on the wire. Only the legacy handshake can
/// supply a CONNECT-only response, which keeps other admission settings local.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "format", deny_unknown_fields)]
pub(crate) enum FrontendPolicy {
  #[serde(rename = "frontend_policy_v1")]
  Full(FullPolicy),
  #[cfg(any(unix, test))]
  #[serde(skip)]
  ConnectOnly(ConnectPolicy),
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct FullPolicy {
  connect: ConnectPolicy,
  api_admission: Vec<ApiAdmission>,
  api_listeners: Vec<ApiCors>,
  proxy_listeners: Vec<ProxyLimit>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ApiCors {
  id: String,
  allow_localhost: bool,
  allowed_origins: Vec<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ProxyLimit {
  id: String,
  request_body_max_bytes: NonZeroUsize,
}

impl FrontendPolicy {
  #[cfg(any(unix, test))]
  pub(crate) fn from_listeners<'a>(
    api_admission: Vec<ApiAdmission>,
    api: impl IntoIterator<Item = (&'a ListenerId, &'a tokn_policy::LlmApiListenerPlan)>,
    proxy: impl IntoIterator<Item = (&'a ListenerId, &'a ForwardProxyListenerPlan)>,
  ) -> Self {
    let proxy: Vec<_> = proxy.into_iter().collect();
    Self::Full(FullPolicy {
      connect: ConnectPolicy::from_listeners(proxy.iter().copied()),
      api_admission,
      api_listeners: api
        .into_iter()
        .map(|(id, listener)| ApiCors {
          id: id.to_string(),
          allow_localhost: listener.cors().allow_localhost(),
          allowed_origins: listener.cors().allowed_origins().iter().cloned().collect(),
        })
        .collect(),
      proxy_listeners: proxy
        .into_iter()
        .map(|(id, listener)| ProxyLimit {
          id: id.to_string(),
          request_body_max_bytes: NonZeroUsize::new(listener.request_body_max_bytes())
            .expect("nonzero plan body limit"),
        })
        .collect(),
    })
  }

  #[cfg(any(unix, test))]
  pub(crate) fn from_connect_only(connect: ConnectPolicy) -> Self {
    Self::ConnectOnly(connect)
  }

  #[cfg(any(unix, test))]
  pub(crate) fn api_admission(&self) -> Option<&[ApiAdmission]> {
    match self {
      Self::Full(full) => Some(&full.api_admission),
      Self::ConnectOnly(_) => None,
    }
  }
}

pub(super) struct AppliedPolicy {
  pub(super) admission: AdmissionTable,
  pub(super) cors: BTreeMap<ListenerId, CorsPlan>,
  pub(super) proxy_listeners: BTreeMap<ListenerId, ForwardProxyListenerPlan>,
}

impl ApiCors {
  fn plan(&self) -> Result<CorsPlan> {
    let config = tokn_config::CorsConfig {
      allowed_origins: self.allowed_origins.clone(),
      allow_localhost: self.allow_localhost,
      ..Default::default()
    };
    let origins = config
      .canonical_allowed_origins()
      .map_err(|_| anyhow::anyhow!("invalid worker CORS origin"))?;
    ensure!(
      origins.len() == self.allowed_origins.len() && self.allowed_origins.iter().all(|origin| origins.contains(origin)),
      "worker CORS origins must be unique and canonical"
    );
    Ok(CorsPlan::new(origins, self.allow_localhost))
  }
}

impl AppliedPolicy {
  pub(super) fn build(plan: &GatewayPlan, policy: Option<&FrontendPolicy>) -> Result<Self> {
    let proxy_listeners = match policy {
      Some(FrontendPolicy::Full(full)) => return full.apply(plan),
      #[cfg(any(unix, test))]
      Some(FrontendPolicy::ConnectOnly(connect)) => connect.apply(plan)?,
      None => BTreeMap::new(),
    };
    Ok(Self {
      admission: AdmissionTable::new(ApiAdmission::from_plan(plan)?)?,
      cors: BTreeMap::new(),
      proxy_listeners,
    })
  }
}

impl FullPolicy {
  fn apply(&self, plan: &GatewayPlan) -> Result<AppliedPolicy> {
    let mut remaining_proxies = self.connect.apply(plan)?;
    let mut cors = BTreeMap::new();
    for row in &self.api_listeners {
      let Some((id, ListenerPlan::LlmApi(_))) = plan.listeners().get_key_value(row.id.as_str()) else {
        anyhow::bail!("worker CORS policy references an unknown API listener");
      };
      ensure!(
        cors.insert(id.clone(), row.plan()?).is_none(),
        "duplicate worker API listener"
      );
    }
    ensure!(
      cors.len() + remaining_proxies.len() == plan.listeners().len(),
      "worker CORS policy omits an API listener"
    );
    ensure!(
      !cors.is_empty() || self.api_admission.is_empty(),
      "worker supplied API paths without an API listener"
    );
    let mut proxy_listeners = BTreeMap::new();
    for row in &self.proxy_listeners {
      let Some((id, listener)) = remaining_proxies.remove_entry(row.id.as_str()) else {
        anyhow::bail!("worker body policy references an unknown or duplicate forward-proxy listener");
      };
      proxy_listeners.insert(id, listener.with_request_body_max_bytes(row.request_body_max_bytes));
    }
    ensure!(
      remaining_proxies.is_empty(),
      "worker body policy omits a forward-proxy listener"
    );
    Ok(AppliedPolicy {
      admission: AdmissionTable::new(self.api_admission.clone())?,
      cors,
      proxy_listeners,
    })
  }
}

#[cfg(test)]
mod tests {
  use super::*;
  use serde_json::json;
  use std::path::Path;

  fn fixture() -> (GatewayPlan, FrontendPolicy) {
    let plan = tokn_config::v2::parse_config(
      r#"
schema_version = 2
[listeners.api]
kind = "llm_api"
bind = "127.0.0.1:4141"
client_auth = "local_keys"
[listeners.proxy]
kind = "forward_proxy"
bind = "127.0.0.1:4142"
client_auth = "none"
default_http_action = { kind = "reject" }
default_connect = "reject"
request_body_max_bytes = 512
"#,
      Path::new("config.toml"),
    )
    .unwrap()
    .into_parts()
    .0;
    let (api, ListenerPlan::LlmApi(listener)) = plan.listeners().get_key_value("api").unwrap() else {
      unreachable!()
    };
    let (proxy, ListenerPlan::ForwardProxy(forward)) = plan.listeners().get_key_value("proxy").unwrap() else {
      unreachable!()
    };
    let api_worker = listener
      .clone()
      .with_cors(CorsPlan::new(["https://ui.example".into()].into(), true));
    let proxy_worker = forward
      .clone()
      .with_request_body_max_bytes(NonZeroUsize::new(128).unwrap());
    let admission = vec![ApiAdmission {
      path: "/v1%2Fbeta/responses".into(),
      enabled: true,
      client_credentials: true,
    }];
    let policy = FrontendPolicy::from_listeners(admission, [(api, &api_worker)], [(proxy, &proxy_worker)]);
    (plan, policy)
  }

  #[test]
  fn full_wire_policy_applies_exact_mounts_cors_and_body_limits() {
    let (plan, policy) = fixture();
    let wire = serde_json::to_vec(&policy).unwrap();
    let decoded = serde_json::from_slice(&wire).unwrap();
    let current = AppliedPolicy::build(&plan, Some(&decoded)).unwrap();
    let entry = current.admission.get("/v1%2fbeta/responses").unwrap();
    assert!(entry.enabled && entry.client_credentials);
    assert!(current.admission.get("/v1/beta/responses").is_none());
    assert!(current.cors["api"].allow_localhost());
    assert!(current.cors["api"].allowed_origins().contains("https://ui.example"));
    assert_eq!(current.proxy_listeners["proxy"].request_body_max_bytes(), 128);

    let FrontendPolicy::Full(worker) = policy else {
      unreachable!()
    };
    let legacy = FrontendPolicy::from_connect_only(worker.connect);
    assert!(legacy.api_admission().is_none());
    let previous = AppliedPolicy::build(&plan, Some(&legacy)).unwrap();
    assert!(previous.admission.get("/v1%2fbeta/responses").is_none());
    assert!(previous.cors.is_empty());
    assert_eq!(previous.proxy_listeners["proxy"].request_body_max_bytes(), 512);
  }

  #[test]
  fn incomplete_or_invalid_wire_admission_is_rejected() {
    let (plan, policy) = fixture();
    let wire = serde_json::to_value(policy).unwrap();
    for key in ["format", "connect", "api_admission", "api_listeners", "proxy_listeners"] {
      let mut value = wire.clone();
      value.as_object_mut().unwrap().remove(key);
      assert!(serde_json::from_value::<FrontendPolicy>(value).is_err(), "{key}");
    }

    for (pointer, value) in [
      ("/api_admission/0/path", json!("/v1%2fbeta/responses")),
      ("/api_admission/0/path", json!("/admin/workers")),
      ("/api_admission/0/path", json!("/v1/providers")),
      (
        "/api_admission",
        json!([wire["api_admission"][0], wire["api_admission"][0]]),
      ),
      ("/api_listeners", json!([])),
      ("/api_listeners/0/id", json!("proxy")),
      ("/api_listeners/0/allowed_origins", json!(["https://ui.example/bad"])),
      ("/api_listeners/0/allowed_origins", json!(["https://UI.example"])),
      ("/proxy_listeners", json!([])),
      ("/proxy_listeners/0/id", json!("api")),
      ("/proxy_listeners/0/request_body_max_bytes", json!(0)),
    ] {
      let mut invalid = wire.clone();
      *invalid.pointer_mut(pointer).unwrap() = value;
      let result = serde_json::from_value::<FrontendPolicy>(invalid)
        .map_err(anyhow::Error::from)
        .and_then(|decoded| AppliedPolicy::build(&plan, Some(&decoded)));
      assert!(result.is_err(), "{pointer}");
    }
  }
}
