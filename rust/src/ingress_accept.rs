use std::collections::VecDeque;
use std::io;
use std::os::fd::AsRawFd;
use std::os::unix::net::{UnixListener, UnixStream};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use crate::cancel::{sleep_cancellable, CancelToken};
use crate::ingress_socket::BusySocket;

const EMFILE_BACKOFF: Duration = Duration::from_millis(50);
const MAX_PENDING_BUSY_SOCKETS: usize = 64;

pub(crate) struct QueueState {
    pub(crate) queue: VecDeque<UnixStream>,
    pub(crate) stopped: bool,
}

pub(crate) struct WorkQueue {
    pub(crate) state: Mutex<QueueState>,
    pub(crate) cond: Condvar,
    pub(crate) active: AtomicUsize,
    pub(crate) max_inflight: usize,
}

impl WorkQueue {
    pub(crate) fn new(max_inflight: usize) -> Self {
        Self {
            state: Mutex::new(QueueState {
                queue: VecDeque::with_capacity(max_inflight),
                stopped: false,
            }),
            cond: Condvar::new(),
            active: AtomicUsize::new(0),
            max_inflight,
        }
    }

    pub(crate) fn mark_stopped(&self) {
        let mut guard = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.stopped = true;
        guard.queue.clear();
        self.cond.notify_all();
    }
}

pub(crate) struct SlotGuard {
    pub(crate) active: Arc<WorkQueue>,
}

impl Drop for SlotGuard {
    fn drop(&mut self) {
        self.active.active.fetch_sub(1, Ordering::AcqRel);
    }
}

fn try_reserve_slot(active: &AtomicUsize, max: usize) -> bool {
    let mut cur = active.load(Ordering::Acquire);
    loop {
        if cur >= max {
            return false;
        }
        match active.compare_exchange_weak(cur, cur + 1, Ordering::AcqRel, Ordering::Acquire) {
            Ok(_) => return true,
            Err(observed) => cur = observed,
        }
    }
}

pub(crate) fn accept_loop(listener: UnixListener, work: Arc<WorkQueue>, stop: CancelToken) {
    let listener_fd = listener.as_raw_fd();
    let mut busy: Vec<BusySocket> = Vec::new();
    let mut pollfds: Vec<libc::pollfd> = Vec::new();
    let mut drain_buf = [0u8; 16 * 1024];
    let mut emfile_until: Option<Instant> = None;

    while !stop.is_cancelled() {
        let now = Instant::now();
        if emfile_until.is_some_and(|t| now >= t) {
            emfile_until = None;
        }
        busy.retain(|b| now < b.deadline);

        pollfds.clear();
        pollfds.push(libc::pollfd {
            fd: stop.wake_fd(),
            events: libc::POLLIN,
            revents: 0,
        });
        let accept_idx = if emfile_until.is_none() {
            pollfds.push(libc::pollfd {
                fd: listener_fd,
                events: libc::POLLIN,
                revents: 0,
            });
            Some(1usize)
        } else {
            None
        };
        let busy_start = pollfds.len();
        for b in &busy {
            let mut ev = libc::POLLIN;
            if b.want_write() {
                ev |= libc::POLLOUT;
            }
            pollfds.push(libc::pollfd {
                fd: b.stream.as_raw_fd(),
                events: ev,
                revents: 0,
            });
        }

        let mut next_deadline: Option<Instant> = emfile_until;
        for b in &busy {
            next_deadline = Some(match next_deadline {
                Some(cur) => cur.min(b.deadline),
                None => b.deadline,
            });
        }
        let timeout_ms: libc::c_int = match next_deadline {
            None => -1,
            Some(d) => {
                let rem = d.saturating_duration_since(Instant::now()).as_millis();
                rem.min(i32::MAX as u128).max(1) as libc::c_int
            }
        };

        // SAFETY: `pollfds` contains valid open descriptors owned by this thread.
        let rc = unsafe {
            libc::poll(
                pollfds.as_mut_ptr(),
                pollfds.len() as libc::nfds_t,
                timeout_ms,
            )
        };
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
            break;
        }

        let mut idx = 0;
        let mut poll_idx = busy_start;
        while idx < busy.len() {
            let ready = pollfds.get(poll_idx).is_some_and(|p| p.revents != 0);
            poll_idx = poll_idx.saturating_add(1);
            let keep = if let Some(b) = busy.get_mut(idx) {
                if ready {
                    b.step(&mut drain_buf)
                } else {
                    Instant::now() < b.deadline
                }
            } else {
                false
            };
            if keep {
                idx = idx.saturating_add(1);
            } else {
                busy.swap_remove(idx);
            }
        }

        let listener_ready = accept_idx
            .and_then(|i| pollfds.get(i))
            .is_some_and(|p| (p.revents & libc::POLLIN) != 0);
        if listener_ready {
            loop {
                match listener.accept() {
                    Ok((stream, _)) => {
                        let _ = stream.set_nonblocking(true);
                        if !try_reserve_slot(&work.active, work.max_inflight) {
                            let mut bs = BusySocket::new(stream);
                            if bs.step(&mut drain_buf) {
                                if busy.len() >= MAX_PENDING_BUSY_SOCKETS {
                                    busy.swap_remove(0);
                                }
                                busy.push(bs);
                            }
                            continue;
                        }
                        let mut guard = work
                            .state
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner);
                        if guard.stopped {
                            work.active.fetch_sub(1, Ordering::AcqRel);
                            break;
                        }
                        guard.queue.push_back(stream);
                        work.cond.notify_one();
                    }
                    Err(err) if err.kind() == io::ErrorKind::WouldBlock => break,
                    Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
                    Err(_) => {
                        emfile_until = Some(Instant::now() + EMFILE_BACKOFF);
                        if busy.is_empty() {
                            let _ = sleep_cancellable(EMFILE_BACKOFF, Some(&stop));
                        }
                        break;
                    }
                }
            }
        }
    }
}
