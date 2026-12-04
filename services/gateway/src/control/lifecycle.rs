//! Stop an inspected frontend through its existing signal-driven drain.

mod process;

use super::{control_socket_path, discovery::inspect_connection, FrontendInfo};
use anyhow::{ensure, Context, Result};
use process::FrontendProcess;
use serde::de::DeserializeOwned;
use std::io::ErrorKind;
use std::os::unix::fs::FileTypeExt;
use std::path::Path;
use std::time::Duration;
use tokio::net::UnixStream;

const STOP_TIMEOUT: Duration = Duration::from_secs(45);

/// Settings and an exit handle for one specific frontend process.
pub struct RunningFrontend<S> {
  pub info: FrontendInfo<S>,
  process: FrontendProcess,
}

impl<S> RunningFrontend<S> {
  /// Signal this frontend once and wait for it to finish draining and exit.
  pub async fn stop(self) -> Result<()> {
    tokio::time::timeout(STOP_TIMEOUT, self.process.terminate_and_wait())
      .await
      .context("timed out waiting for the frontend to exit. It may still be draining")?
      .context("stop the frontend")
  }
}

/// Inspect a frontend using its private runtime socket. Only the configuration
/// file's path is needed, so stopping still works when its contents are invalid.
pub async fn running_frontend<S: DeserializeOwned>(config_path: &Path) -> Result<Option<RunningFrontend<S>>> {
  let Some(dir) = crate::supervision::find_runtime_dir(config_path).context("locate the frontend runtime directory")?
  else {
    return Ok(None);
  };
  let path = control_socket_path(&dir);
  let metadata = match tokio::fs::symlink_metadata(&path).await {
    Ok(metadata) => metadata,
    Err(error) if error.kind() == ErrorKind::NotFound => return Ok(None),
    Err(error) => return Err(error).context("inspect the frontend control socket"),
  };
  ensure!(
    metadata.file_type().is_socket(),
    "frontend control path is not a Unix socket"
  );

  tokio::time::timeout(Duration::from_secs(2), async {
    let stream = match UnixStream::connect(&path).await {
      Ok(stream) => stream,
      Err(error) if error.kind() == ErrorKind::NotFound => return Ok(None),
      Err(error) => return Err(error).context("connect to the frontend control socket"),
    };
    let peer = stream
      .peer_cred()
      .context("identify the frontend control socket peer")?;
    // SAFETY: geteuid has no preconditions and does not modify process state.
    ensure!(
      peer.uid() == unsafe { libc::geteuid() },
      "frontend control socket has a different owner"
    );
    let pid = peer
      .pid()
      .filter(|&pid| pid > 0)
      .context("frontend control socket peer PID is unavailable")?;
    // Begin observing this process before sending Inspect. The response ties the
    // PID named by the socket and the exit handle to the frontend we contacted.
    let process = FrontendProcess::watch(pid).context("observe the frontend process")?;
    let info = inspect_connection(stream).await?;
    ensure!(
      u32::try_from(pid) == Ok(info.frontend_pid),
      "frontend PID does not match its control socket peer"
    );
    ensure!(
      info.frontend_pid != std::process::id(),
      "cannot stop the current process as a frontend"
    );
    Ok(Some(RunningFrontend { info, process }))
  })
  .await
  .context("frontend discovery timed out")?
}

#[cfg(all(test, any(target_os = "linux", target_os = "macos")))]
mod tests {
  use super::*;
  use crate::control::{read_message, write_message, ControlReply, ControlRequest, CONTROL_PROTOCOL_VERSION};
  use tokio::io::BufReader;
  use tokio::net::UnixListener;

  #[tokio::test]
  async fn stop_discovery_rejects_a_reported_pid_that_differs_from_the_peer() {
    let temp = tempfile::tempdir().unwrap();
    let config = temp.path().join("config.toml");
    std::fs::write(&config, "intentionally not valid TOML").unwrap();
    let runtime = crate::supervision::runtime_dir(&config).unwrap();
    let listener = UnixListener::bind(control_socket_path(&runtime)).unwrap();
    let server = tokio::spawn(async move {
      let (stream, _) = listener.accept().await.unwrap();
      let mut stream = BufReader::new(stream);
      assert!(matches!(
        read_message(&mut stream).await.unwrap(),
        ControlRequest::Inspect
      ));
      write_message(
        stream.get_mut(),
        &ControlReply::Info {
          info: serde_json::json!({
            "protocol_version": CONTROL_PROTOCOL_VERSION,
            "frontend_pid": std::process::id() + 1,
            "args": {}
          }),
        },
      )
      .await
      .unwrap();
    });
    let result = running_frontend::<serde_json::Value>(&config).await;
    server.await.unwrap();
    std::fs::remove_dir_all(runtime).unwrap();
    assert!(matches!(result, Err(error) if error.to_string().contains("PID does not match")));
  }
}
