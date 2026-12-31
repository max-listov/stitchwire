use std::io;
use std::os::fd::RawFd;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

type CancelCallback = Box<dyn FnOnce() + Send + 'static>;

struct CancelPipe {
    cancelled: AtomicBool,
    read_fd: RawFd,
    write_fd: RawFd,
    callbacks: Mutex<Vec<CancelCallback>>,
}

impl CancelPipe {
    fn new() -> io::Result<Self> {
        let mut fds = [0 as libc::c_int; 2];
        // SAFETY: `fds` is a valid 2-element array for `pipe(2)`.
        let rc = unsafe { libc::pipe(fds.as_mut_ptr()) };
        if rc != 0 {
            return Err(io::Error::last_os_error());
        }
        let read_fd = fds[0];
        let write_fd = fds[1];
        for fd in [read_fd, write_fd] {
            if let Err(err) = set_nonblocking_cloexec(fd) {
                // SAFETY: closing descriptors owned by this struct on initialization failure.
                unsafe {
                    libc::close(read_fd);
                    libc::close(write_fd);
                }
                return Err(err);
            }
        }
        Ok(Self {
            cancelled: AtomicBool::new(false),
            read_fd,
            write_fd,
            callbacks: Mutex::new(Vec::new()),
        })
    }

    fn cancel(&self) {
        let pending = {
            let mut guard = self
                .callbacks
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if self.cancelled.swap(true, Ordering::AcqRel) {
                return;
            }
            let byte: u8 = 1;
            // SAFETY: `write_fd` is a valid non-blocking pipe write end owned by `CancelPipe`.
            let _ = unsafe {
                libc::write(
                    self.write_fd,
                    (&byte as *const u8).cast::<libc::c_void>(),
                    1,
                )
            };
            std::mem::take(&mut *guard)
        };
        for cb in pending {
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(cb));
        }
    }

    fn on_cancel(&self, cb: CancelCallback) {
        let run_now = {
            let mut guard = self
                .callbacks
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if self.cancelled.load(Ordering::Acquire) {
                true
            } else {
                guard.push(cb);
                return;
            }
        };
        if run_now {
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(cb));
        }
    }
}

impl Drop for CancelPipe {
    fn drop(&mut self) {
        // SAFETY: `read_fd` and `write_fd` are exclusively owned by `CancelPipe`.
        unsafe {
            libc::close(self.read_fd);
            libc::close(self.write_fd);
        }
    }
}

pub(crate) fn set_nonblocking_cloexec(fd: RawFd) -> io::Result<()> {
    // SAFETY: `fd` is an open file descriptor.
    let flags = unsafe { libc::fcntl(fd, libc::F_GETFL) };
    if flags < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: setting O_NONBLOCK on an open file descriptor.
    if unsafe { libc::fcntl(fd, libc::F_SETFL, flags | libc::O_NONBLOCK) } < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: reading FD flags on an open file descriptor.
    let fd_flags = unsafe { libc::fcntl(fd, libc::F_GETFD) };
    if fd_flags < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: setting FD_CLOEXEC so child processes do not inherit the wakeup pipe.
    if unsafe { libc::fcntl(fd, libc::F_SETFD, fd_flags | libc::FD_CLOEXEC) } < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

/// Cross-thread cancellation token backed by a non-blocking POSIX wakeup pipe.
///
/// Calling [`CancelToken::cancel`] from any thread wakes every blocking socket read, write,
/// accept, or backoff sleep waiting on this token immediately via `poll(2)`.
#[derive(Clone)]
pub struct CancelToken {
    inner: Arc<CancelPipe>,
}

impl CancelToken {
    /// Creates a new uncancelled token.
    pub fn new() -> io::Result<Self> {
        Ok(Self {
            inner: Arc::new(CancelPipe::new()?),
        })
    }

    /// Signals cancellation and wakes all threads currently waiting in `poll(2)`.
    pub fn cancel(&self) {
        self.inner.cancel();
    }

    /// Returns `true` once [`CancelToken::cancel`] has been called.
    pub fn is_cancelled(&self) -> bool {
        self.inner.cancelled.load(Ordering::Acquire)
    }

    /// Registers a callback invoked immediately if already cancelled, or synchronously when
    /// [`CancelToken::cancel`] fires. Panics inside the callback are caught so cancellation
    /// never aborts other listeners.
    pub fn on_cancel<F>(&self, cb: F)
    where
        F: FnOnce() + Send + 'static,
    {
        self.inner.on_cancel(Box::new(cb));
    }

    /// Blocks up to `timeout` until this token is cancelled. Returns `true` if cancelled,
    /// `false` if `timeout` elapsed first.
    pub fn wait_timeout(&self, timeout: Duration) -> bool {
        !sleep_cancellable(timeout, Some(self))
    }

    pub(crate) fn wake_fd(&self) -> RawFd {
        self.inner.read_fd
    }
}

/// Outcome of a cancellable `poll(2)` wait.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WaitOutcome {
    Ready,
    Cancelled,
    TimedOut,
}

fn remaining_ms(deadline: Option<Instant>) -> Option<libc::c_int> {
    let Some(end) = deadline else {
        return Some(-1);
    };
    let now = Instant::now();
    if now >= end {
        return None;
    }
    let ms = end.saturating_duration_since(now).as_millis();
    let clamped = ms.min(i32::MAX as u128).max(1) as libc::c_int;
    Some(clamped)
}

pub(crate) fn poll_fd(
    fd: RawFd,
    events: libc::c_short,
    cancel: Option<&CancelToken>,
    deadline: Option<Instant>,
) -> io::Result<WaitOutcome> {
    loop {
        if cancel.is_some_and(CancelToken::is_cancelled) {
            return Ok(WaitOutcome::Cancelled);
        }
        let Some(timeout_ms) = remaining_ms(deadline) else {
            return Ok(WaitOutcome::TimedOut);
        };
        let mut fds = [
            libc::pollfd {
                fd,
                events,
                revents: 0,
            },
            libc::pollfd {
                fd: cancel.map_or(-1, CancelToken::wake_fd),
                events: libc::POLLIN,
                revents: 0,
            },
        ];
        let nfds: libc::nfds_t = if cancel.is_some() { 2 } else { 1 };
        // SAFETY: `fds` holds `nfds` valid `pollfd` entries.
        let rc = unsafe { libc::poll(fds.as_mut_ptr(), nfds, timeout_ms) };
        if rc < 0 {
            let err = io::Error::last_os_error();
            if err.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            return Err(err);
        }
        if rc == 0 {
            return Ok(WaitOutcome::TimedOut);
        }
        if cancel.is_some_and(CancelToken::is_cancelled) || (fds[1].revents & libc::POLLIN) != 0 {
            return Ok(WaitOutcome::Cancelled);
        }
        if fds[0].revents != 0 {
            return Ok(WaitOutcome::Ready);
        }
    }
}

/// Sleeps for up to `duration`, returning `false` immediately if `cancel` fires.
pub(crate) fn sleep_cancellable(duration: Duration, cancel: Option<&CancelToken>) -> bool {
    if duration.is_zero() {
        return !cancel.is_some_and(CancelToken::is_cancelled);
    }
    let deadline = Instant::now() + duration;
    loop {
        if cancel.is_some_and(CancelToken::is_cancelled) {
            return false;
        }
        let Some(timeout_ms) = remaining_ms(Some(deadline)) else {
            return !cancel.is_some_and(CancelToken::is_cancelled);
        };
        let Some(token) = cancel else {
            std::thread::sleep(Duration::from_millis(timeout_ms as u64));
            return true;
        };
        let mut pfd = libc::pollfd {
            fd: token.wake_fd(),
            events: libc::POLLIN,
            revents: 0,
        };
        // SAFETY: `pfd` is a valid single `pollfd` entry for the wakeup pipe.
        let rc = unsafe { libc::poll(&mut pfd, 1, timeout_ms) };
        if rc < 0 {
            let err = io::Error::last_os_error();
            if err.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            return !token.is_cancelled();
        }
        if rc == 0 {
            return !token.is_cancelled();
        }
        if token.is_cancelled() || (pfd.revents & libc::POLLIN) != 0 {
            return false;
        }
    }
}
