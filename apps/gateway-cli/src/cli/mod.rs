use clap::{Parser, Subcommand};
use std::path::Path;
use std::path::PathBuf;

use crate::logging::{self, RunMode};

mod account;
mod agent;
mod api_key;
mod config_cmd;
mod config_context;
mod error;
mod headers;
mod history;
mod import;
mod lan_bootstrap;
#[cfg(unix)]
mod lifecycle;
mod login;
mod migration;
mod onboarding;
mod proxy;
mod requests;
mod rollout;
mod serve;
mod sessions;
mod smoke;
mod update;
mod usage;
mod v2_projection;

pub use error::{Error, Result};

#[derive(Parser, Debug)]
#[command(name = "tokn-router", about = "GitHub Copilot -> OpenAI-compatible API")]
pub struct Cli {
  /// Path to config file (default: ~/.tokn/router/config.toml)
  #[arg(long, global = true)]
  pub config: Option<PathBuf>,

  #[command(subcommand)]
  pub cmd: Cmd,
}

#[derive(Subcommand, Debug)]
pub enum Cmd {
  /// Manage stored accounts (add / login / import / list / switch / refresh / status / show / remove)
  #[command(subcommand)]
  Account(account::AccountCmd),
  /// Manage agent account imports and gateway bindings
  #[command(subcommand)]
  Agent(agent::AgentCmd),
  /// Manage client API keys and their allowed providers
  #[command(name = "api-key", subcommand)]
  ApiKey(api_key::ApiKeyCmd),
  /// Show the Copilot identity headers that will be sent upstream
  Headers(headers::HeadersArgs),
  /// Serve the configured API and proxy listeners
  Serve(serve::ServeArgs),
  /// Reload the running gateway configuration
  #[cfg(unix)]
  Reload,
  /// Print the current frontend and workers for Tokn Desktop.
  #[cfg(unix)]
  #[command(hide = true)]
  RuntimeStatus,
  /// Start, stop, or restart the Unix frontend.
  #[cfg(unix)]
  Frontend(lifecycle::FrontendArgs),
  /// Manage request execution workers.
  #[cfg(unix)]
  #[command(subcommand)]
  Worker(lifecycle::WorkerCmd),
  /// Run the local MITM forward proxy or print proxy env exports
  Proxy(proxy::ProxyArgs),
  /// Query usage statistics from the local SQLite log
  Usage(usage::UsageArgs),
  /// Manage archived per-day request databases using the effective configuration.
  #[command(subcommand)]
  Requests(requests::RequestsCmd),
  /// Import captured request, usage, and session history from private storage
  #[command(subcommand)]
  History(history::HistoryCmd),
  /// Inspect and build semantic session views
  #[command(subcommand)]
  Sessions(sessions::SessionsCmd),
  /// Get/set/list config values (git-style); preserves comments
  Config(config_cmd::ConfigArgs),
  /// Refresh the on-disk models.dev catalogue cache
  Update(update::UpdateArgs),
  /// Apply pending DB migrations (or restore from `.bak` with --rollback)
  Migration(migration::MigrationArgs),
  /// Smoke-test the effective request runtime or inspect catalogue metadata
  #[command(subcommand)]
  Smoke(smoke::SmokeCmd),
}

impl Cli {
  pub async fn run(self) -> Result<()> {
    let cfg_path = self.config.clone();
    if let Cmd::History(command) = self.cmd {
      // History previews must not migrate configuration or create log files.
      // An explicit destination also works without a valid host configuration.
      logging::init_basic();
      return history::run(cfg_path, command).map_err(Error::from);
    }
    #[cfg(unix)]
    match &self.cmd {
      // Only the running frontend needs to read and validate the edited configuration.
      Cmd::Reload => return lifecycle::reload(cfg_path.as_deref()).await.map_err(Error::from),
      Cmd::RuntimeStatus => {
        return lifecycle::runtime_status(cfg_path.as_deref())
          .await
          .map_err(Error::from)
      }
      Cmd::Frontend(lifecycle::FrontendArgs {
        command: Some(lifecycle::FrontendCmd::Stop),
        ..
      }) => return lifecycle::stop_frontend(cfg_path.as_deref()).await.map_err(Error::from),
      _ => {}
    }
    if matches!(&self.cmd, Cmd::Config(args) if args.requires_pristine_startup()) {
      let Cmd::Config(args) = self.cmd else {
        unreachable!("the pristine startup predicate only matches config commands")
      };
      return config_cmd::run(cfg_path, args).await.map_err(Error::from);
    }
    prepare_default_config_home(cfg_path.as_deref())?;

    // Initialize logging *before* dispatching with the schema-aware settings:
    // legacy [logging] or native-v2 [service.logging]. If
    // config loading fails we fall back to a stderr-only emergency
    // subscriber so the resulting error still gets logged sanely.
    let mode = run_mode_for(&self.cmd);
    let _guard = match config_context::ConfigContext::load(cfg_path.as_deref()) {
      Ok(context) => Some(logging::init(context.logging(), mode)),
      Err(_) => {
        logging::init_basic();
        None
      }
    };

    let r: anyhow::Result<()> = match self.cmd {
      Cmd::Account(c) => account::run(cfg_path, c).await,
      Cmd::Agent(c) => agent::run(cfg_path, c).await,
      Cmd::ApiKey(c) => api_key::run(c).await,
      Cmd::Headers(a) => headers::run(cfg_path, a).await,
      Cmd::Serve(args) => serve_gateway(cfg_path, args).await,
      #[cfg(unix)]
      Cmd::Reload | Cmd::RuntimeStatus => unreachable!("runtime control is dispatched before configuration startup"),
      #[cfg(unix)]
      Cmd::Frontend(args) => match args.command {
        None => lifecycle::frontend(cfg_path, args.serve).await,
        Some(lifecycle::FrontendCmd::Restart) => lifecycle::restart_frontend(cfg_path.as_deref()).await,
        Some(lifecycle::FrontendCmd::Stop) => unreachable!("stop is dispatched before configuration startup"),
      },
      #[cfg(unix)]
      Cmd::Worker(c) => lifecycle::worker(cfg_path, c).await,
      Cmd::Proxy(a) => proxy::run(cfg_path, a).await,
      Cmd::Usage(a) => usage::run(cfg_path, a).await,
      Cmd::Requests(c) => requests::run(cfg_path, c).await,
      Cmd::History(_) => unreachable!("history commands are dispatched before configuration startup"),
      Cmd::Sessions(c) => sessions::run(c).await,
      Cmd::Config(a) => config_cmd::run(cfg_path, a).await,
      Cmd::Update(a) => update::run(a).await,
      Cmd::Migration(a) => migration::run(cfg_path, a).await,
      Cmd::Smoke(c) => smoke::run_cmd(cfg_path, c).await,
    };
    r.map_err(Error::from)
  }
}

async fn serve_gateway(config: Option<PathBuf>, args: serve::ServeArgs) -> anyhow::Result<()> {
  tokn_gateway::serve(
    serve::run_direct(config.clone(), args.clone()),
    #[cfg(unix)]
    args.worker_socket.is_some(),
    #[cfg(unix)]
    lifecycle::serve(config, args),
  )
  .await
}

fn prepare_default_config_home(cfg_path: Option<&Path>) -> anyhow::Result<()> {
  if cfg_path.is_some() {
    return Ok(());
  }
  let Some(home) = tokn_core::util::paths::router_home() else {
    return Ok(());
  };
  let report = tokn_router_legacy_config::ensure_latest_home(&home)?;
  if !report.is_empty() {
    eprintln!("migrated legacy tokn-router config into {}", home.display());
  }
  Ok(())
}

/// Read-only subcommands keep stdout uncluttered by suppressing
/// info-level chatter from `tokn_router`. Mutating commands surface
/// progress at info; the long-running server gets full info logging.
fn run_mode_for(cmd: &Cmd) -> RunMode {
  use account::AccountCmd;
  use config_cmd::ConfigCmd::*;
  match cmd {
    Cmd::Serve(_) | Cmd::Proxy(_) => RunMode::Server,
    #[cfg(unix)]
    Cmd::Frontend(_) | Cmd::Worker(_) => RunMode::Server,
    Cmd::Requests(requests::RequestsCmd::Prune(requests::PruneArgs { commit: false })) => RunMode::ReadOnlyCli,
    Cmd::Requests(requests::RequestsCmd::Prune(requests::PruneArgs { commit: true })) => RunMode::MutatingCli,
    Cmd::Update(_) | Cmd::Migration(_) => RunMode::MutatingCli,
    Cmd::Sessions(_) => RunMode::MutatingCli,
    Cmd::ApiKey(api_key::ApiKeyCmd::List) => RunMode::ReadOnlyCli,
    Cmd::ApiKey(api_key::ApiKeyCmd::Create(_) | api_key::ApiKeyCmd::Revoke { .. }) => RunMode::MutatingCli,
    Cmd::Agent(c) => match c {
      agent::AgentCmd::List | agent::AgentCmd::Show(_) => RunMode::ReadOnlyCli,
      agent::AgentCmd::Import(_) | agent::AgentCmd::Link(_) | agent::AgentCmd::Sync(_) | agent::AgentCmd::Unlink(_) => {
        RunMode::MutatingCli
      }
    },
    Cmd::Account(c) => match c {
      AccountCmd::List(_) | AccountCmd::Show(_) | AccountCmd::Status(_) => RunMode::ReadOnlyCli,
      AccountCmd::Add(_)
      | AccountCmd::Login(_)
      | AccountCmd::Import(_)
      | AccountCmd::Refresh { .. }
      | AccountCmd::Remove { .. }
      | AccountCmd::Switch(_) => RunMode::MutatingCli,
    },
    Cmd::Config(args) => match args.cmd {
      Set(_) | Unset(_) | Edit | Init(_) => RunMode::MutatingCli,
      _ => RunMode::ReadOnlyCli,
    },
    _ => RunMode::ReadOnlyCli,
  }
}
