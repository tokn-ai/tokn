//! Observe frontend exit even when its original launcher has yet to reap it.

use std::io;

#[cfg(any(target_os = "linux", target_os = "macos"))]
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
#[cfg(target_os = "macos")]
use std::time::Duration;
#[cfg(target_os = "linux")]
use tokio::io::{unix::AsyncFd, Interest};

pub(super) struct FrontendProcess {
  #[cfg(target_os = "macos")]
  pid: libc::pid_t,
  #[cfg(target_os = "macos")]
  exit: OwnedFd,
  #[cfg(target_os = "linux")]
  exit: AsyncFd<OwnedFd>,
}

#[cfg(target_os = "linux")]
impl FrontendProcess {
  pub(super) fn watch(pid: libc::pid_t) -> io::Result<Self> {
    // SAFETY: pidfd_open takes a positive process ID and zero flags.
    let result = unsafe { libc::syscall(libc::SYS_pidfd_open, pid, 0) };
    if result == -1 {
      return Err(io::Error::last_os_error());
    }
    // SAFETY: a successful pidfd_open returns a newly owned file descriptor.
    let fd = unsafe { OwnedFd::from_raw_fd(result as libc::c_int) };
    Ok(Self {
      exit: AsyncFd::with_interest(fd, Interest::READABLE)?,
    })
  }

  pub(super) async fn terminate_and_wait(self) -> io::Result<()> {
    // SAFETY: the pidfd identifies the inspected process without PID reuse.
    // A null siginfo with zero flags uses ordinary SIGTERM semantics.
    let result = unsafe {
      libc::syscall(
        libc::SYS_pidfd_send_signal,
        self.exit.as_raw_fd(),
        libc::SIGTERM,
        std::ptr::null::<libc::siginfo_t>(),
        0,
      )
    };
    check_signal_result(result == -1)?;
    let _exited = self.exit.readable().await?;
    Ok(())
  }
}

#[cfg(target_os = "macos")]
impl FrontendProcess {
  pub(super) fn watch(pid: libc::pid_t) -> io::Result<Self> {
    // SAFETY: kqueue returns a newly owned file descriptor on success.
    let fd = unsafe {
      let fd = libc::kqueue();
      if fd == -1 {
        return Err(io::Error::last_os_error());
      }
      OwnedFd::from_raw_fd(fd)
    };
    let change = libc::kevent {
      ident: pid as libc::uintptr_t,
      filter: libc::EVFILT_PROC,
      flags: libc::EV_ADD | libc::EV_ONESHOT,
      fflags: libc::NOTE_EXIT,
      data: 0,
      udata: std::ptr::null_mut(),
    };
    // SAFETY: fd is owned, and the change list points to one initialized event.
    unsafe {
      if libc::fcntl(fd.as_raw_fd(), libc::F_SETFD, libc::FD_CLOEXEC) == -1
        || libc::kevent(fd.as_raw_fd(), &change, 1, std::ptr::null_mut(), 0, std::ptr::null()) == -1
      {
        return Err(io::Error::last_os_error());
      }
    }
    Ok(Self { pid, exit: fd })
  }

  pub(super) async fn terminate_and_wait(self) -> io::Result<()> {
    // The exit watch was attached before Inspect. Check it immediately before
    // signaling to avoid using a PID whose inspected process already exited.
    if self.has_exited()? {
      return Ok(());
    }
    // SAFETY: this positive PID came from the verified Unix socket peer.
    check_signal_result(unsafe { libc::kill(self.pid, libc::SIGTERM) } == -1)?;
    // Keep the exit wait cancelable by polling the queue without blocking.
    while !self.has_exited()? {
      tokio::time::sleep(Duration::from_millis(20)).await;
    }
    Ok(())
  }

  fn has_exited(&self) -> io::Result<bool> {
    match read_exit(self.exit.as_raw_fd()) {
      Ok(()) => Ok(true),
      Err(error) if error.kind() == io::ErrorKind::WouldBlock => Ok(false),
      Err(error) => Err(error),
    }
  }
}

#[cfg(target_os = "macos")]
fn read_exit(fd: libc::c_int) -> io::Result<()> {
  let mut event = std::mem::MaybeUninit::<libc::kevent>::uninit();
  let immediately = libc::timespec { tv_sec: 0, tv_nsec: 0 };
  // SAFETY: the output points to storage for one event and the timeout is valid.
  match unsafe { libc::kevent(fd, std::ptr::null(), 0, event.as_mut_ptr(), 1, &immediately) } {
    1 => Ok(()),
    0 => Err(io::ErrorKind::WouldBlock.into()),
    _ => Err(io::Error::last_os_error()),
  }
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn check_signal_result(failed: bool) -> io::Result<()> {
  if failed {
    let error = io::Error::last_os_error();
    if error.raw_os_error() != Some(libc::ESRCH) {
      return Err(error);
    }
  }
  Ok(())
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
impl FrontendProcess {
  pub(super) fn watch(_pid: libc::pid_t) -> io::Result<Self> {
    Err(io::Error::new(
      io::ErrorKind::Unsupported,
      "frontend process tracking is unavailable on this platform",
    ))
  }

  pub(super) async fn terminate_and_wait(self) -> io::Result<()> {
    Err(io::ErrorKind::Unsupported.into())
  }
}

#[cfg(all(test, any(target_os = "linux", target_os = "macos")))]
mod tests {
  use super::*;
  use std::process::Stdio;
  use std::time::Duration;
  use tokio::io::{AsyncBufReadExt, BufReader};
  use tokio::process::Command;

  #[tokio::test]
  async fn waits_for_frontend_exit_before_its_launcher_reaps_it() {
    let mut child = Command::new("sh")
      .arg("-c")
      .arg("trap 'sleep 0.1; echo drained; exit 0' TERM; echo ready; while :; do sleep 0.1; done")
      .stdout(Stdio::piped())
      .kill_on_drop(true)
      .spawn()
      .unwrap();
    let mut output = BufReader::new(child.stdout.take().unwrap()).lines();
    assert_eq!(output.next_line().await.unwrap().as_deref(), Some("ready"));
    let process = FrontendProcess::watch(child.id().unwrap().try_into().unwrap()).unwrap();
    tokio::time::timeout(Duration::from_secs(5), process.terminate_and_wait())
      .await
      .unwrap()
      .unwrap();
    assert_eq!(output.next_line().await.unwrap().as_deref(), Some("drained"));
    assert!(child.try_wait().unwrap().unwrap().success());
  }
}
