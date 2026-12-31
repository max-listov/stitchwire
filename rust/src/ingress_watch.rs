use std::io;
use std::os::fd::RawFd;
use std::sync::{Arc, Condvar, Mutex};

use crate::cancel::{set_nonblocking_cloexec, CancelToken};

struct PeerWatchEntry {
    id: u64,
    fd: RawFd,
    cancel: CancelToken,
}

struct PeerWatchState {
    entries: Vec<PeerWatchEntry>,
    next_id: u64,
    epoch: u64,
    stopped: bool,
}

/// Single-thread `poll(2)` watcher that cancels per-request [`CancelToken`]s immediately when
/// either the calling socket disconnects or the server stops.
pub(crate) struct PeerWatch {
    state: Mutex<PeerWatchState>,
    cond: Condvar,
    wake_read: RawFd,
    wake_write: RawFd,
}

impl PeerWatch {
    pub(crate) fn new() -> io::Result<Self> {
        let mut fds = [0 as libc::c_int; 2];
        // SAFETY: `fds` is a valid 2-element array for `pipe(2)`.
        if unsafe { libc::pipe(fds.as_mut_ptr()) } != 0 {
            return Err(io::Error::last_os_error());
        }
        let wake_read = fds[0];
        let wake_write = fds[1];
        for fd in [wake_read, wake_write] {
            if let Err(err) = set_nonblocking_cloexec(fd) {
                // SAFETY: closing owned descriptors on init failure.
                unsafe {
                    libc::close(wake_read);
                    libc::close(wake_write);
                }
                return Err(err);
            }
        }
        Ok(Self {
            state: Mutex::new(PeerWatchState {
                entries: Vec::new(),
                next_id: 1,
                epoch: 0,
                stopped: false,
            }),
            cond: Condvar::new(),
            wake_read,
            wake_write,
        })
    }

    fn wake(&self) {
        let byte: u8 = 1;
        // SAFETY: writing 1 byte to owned non-blocking pipe write end.
        let _ = unsafe {
            libc::write(
                self.wake_write,
                (&byte as *const u8).cast::<libc::c_void>(),
                1,
            )
        };
    }

    fn drain_wake(&self) {
        let mut buf = [0u8; 64];
        loop {
            // SAFETY: reading from owned non-blocking pipe read end.
            let n = unsafe {
                libc::read(
                    self.wake_read,
                    buf.as_mut_ptr().cast::<libc::c_void>(),
                    buf.len(),
                )
            };
            if n <= 0 {
                break;
            }
        }
    }

    pub(crate) fn register(
        self: &Arc<Self>,
        fd: RawFd,
        cancel: CancelToken,
        server_stop: &CancelToken,
    ) -> PeerWatchGuard {
        let id = {
            let mut st = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if st.stopped || server_stop.is_cancelled() {
                drop(st);
                cancel.cancel();
                return PeerWatchGuard {
                    watch: Arc::clone(self),
                    id: None,
                };
            }
            let id = st.next_id;
            st.next_id = st.next_id.saturating_add(1);
            st.entries.push(PeerWatchEntry { id, fd, cancel });
            id
        };
        self.wake();
        PeerWatchGuard {
            watch: Arc::clone(self),
            id: Some(id),
        }
    }

    fn unregister_and_sync(&self, id: u64) {
        let mut st = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let before_len = st.entries.len();
        st.entries.retain(|e| e.id != id);
        if st.entries.len() == before_len || st.stopped {
            return;
        }
        let target_epoch = st.epoch.saturating_add(1);
        self.wake();
        while !st.stopped && st.epoch < target_epoch {
            match self.cond.wait(st) {
                Ok(g) => st = g,
                Err(poisoned) => st = poisoned.into_inner(),
            }
        }
    }

    pub(crate) fn mark_stopped(&self) {
        let to_cancel: Vec<CancelToken> = {
            let mut st = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            st.stopped = true;
            st.epoch = st.epoch.saturating_add(1);
            let tokens = st.entries.drain(..).map(|e| e.cancel).collect();
            self.cond.notify_all();
            tokens
        };
        self.wake();
        for tok in to_cancel {
            tok.cancel();
        }
    }
}

impl Drop for PeerWatch {
    fn drop(&mut self) {
        // SAFETY: owned wakeup pipe descriptors.
        unsafe {
            libc::close(self.wake_read);
            libc::close(self.wake_write);
        }
    }
}

pub(crate) struct PeerWatchGuard {
    watch: Arc<PeerWatch>,
    id: Option<u64>,
}

impl Drop for PeerWatchGuard {
    fn drop(&mut self) {
        if let Some(id) = self.id.take() {
            self.watch.unregister_and_sync(id);
        }
    }
}

/// On Linux `events = 0` wakes `poll(2)` on peer close (`POLLHUP`) without spurious wakeups on
/// half-close (`SHUT_WR`). On macOS `AF_UNIX`, `poll(2)` requires `POLLIN` to wake on peer close.
#[cfg(target_os = "linux")]
const PEER_WATCH_EVENTS: libc::c_short = 0;
#[cfg(not(target_os = "linux"))]
const PEER_WATCH_EVENTS: libc::c_short = libc::POLLIN;

pub(crate) fn peer_watch_loop(watch: Arc<PeerWatch>, stop: CancelToken) {
    let mut pollfds: Vec<libc::pollfd> = Vec::new();
    let mut snapshot: Vec<(u64, RawFd, CancelToken)> = Vec::new();
    let mut drain_buf = [0u8; 4096];
    loop {
        watch.drain_wake();
        snapshot.clear();
        {
            let mut st = watch
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            st.epoch = st.epoch.saturating_add(1);
            watch.cond.notify_all();
            if st.stopped || stop.is_cancelled() {
                st.stopped = true;
                let all: Vec<CancelToken> = st.entries.drain(..).map(|e| e.cancel).collect();
                drop(st);
                for tok in all {
                    tok.cancel();
                }
                return;
            }
            for e in &st.entries {
                snapshot.push((e.id, e.fd, e.cancel.clone()));
            }
        }

        pollfds.clear();
        pollfds.push(libc::pollfd {
            fd: stop.wake_fd(),
            events: libc::POLLIN,
            revents: 0,
        });
        pollfds.push(libc::pollfd {
            fd: watch.wake_read,
            events: libc::POLLIN,
            revents: 0,
        });
        for &(_, fd, _) in &snapshot {
            pollfds.push(libc::pollfd {
                fd,
                events: PEER_WATCH_EVENTS,
                revents: 0,
            });
        }

        // SAFETY: `pollfds` holds valid open descriptors synchronized via `PeerWatchGuard`.
        let rc = unsafe { libc::poll(pollfds.as_mut_ptr(), pollfds.len() as libc::nfds_t, -1) };
        if rc < 0 {
            let err = io::Error::last_os_error();
            if err.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            break;
        }
        if stop.is_cancelled()
            || pollfds
                .first()
                .is_some_and(|p| (p.revents & libc::POLLIN) != 0)
        {
            watch.mark_stopped();
            return;
        }

        let mut disconnected_ids: Vec<(u64, CancelToken)> = Vec::new();
        for (pfd, (id, fd, tok)) in pollfds.iter().skip(2).zip(snapshot.iter()) {
            if (pfd.revents & (libc::POLLHUP | libc::POLLERR | libc::POLLNVAL)) != 0 {
                disconnected_ids.push((*id, tok.clone()));
            } else if (pfd.revents & libc::POLLIN) != 0 {
                // On macOS (`PEER_WATCH_EVENTS = POLLIN`), drain unexpected trailing bytes so
                // `poll(2)` sleeps instead of spinning at 100% CPU while the handler runs.
                let mut eof = false;
                for _ in 0..256 {
                    // SAFETY: `*fd` is open and synchronized via `PeerWatchGuard`.
                    let n = unsafe {
                        libc::recv(
                            *fd,
                            drain_buf.as_mut_ptr().cast::<libc::c_void>(),
                            drain_buf.len(),
                            libc::MSG_DONTWAIT,
                        )
                    };
                    if n == 0 {
                        eof = true;
                        break;
                    }
                    if n < 0 {
                        let errno = io::Error::last_os_error().raw_os_error().unwrap_or(0);
                        if errno == libc::EINTR {
                            continue;
                        }
                        if errno != libc::EAGAIN && errno != libc::EWOULDBLOCK {
                            eof = true;
                        }
                        break;
                    }
                }
                if eof {
                    disconnected_ids.push((*id, tok.clone()));
                }
            }
        }
        if !disconnected_ids.is_empty() {
            {
                let mut st = watch
                    .state
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                st.entries
                    .retain(|e| !disconnected_ids.iter().any(|(gone, _)| *gone == e.id));
            }
            for (_, tok) in disconnected_ids {
                tok.cancel();
            }
        }
    }
    watch.mark_stopped();
}
