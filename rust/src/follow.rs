use std::collections::VecDeque;
use std::time::{Duration, Instant};

use crate::cancel::{sleep_cancellable, CancelToken};
use crate::client::{EventFeed, WireClient};
use crate::error::{
    classify_client_error, classify_event_error, ClientErrorCode, DeliveryCertainty,
    WireClientError, WireFailureClassification, WireFailurePermanence,
};
use crate::types::{
    EventErrorFrame, EventFrame, EventGapFrame, EventItem, EventResume, EventSubscribeRequest,
};

const DEFAULT_MIN_PAUSE_MS: u64 = 500;
const DEFAULT_MAX_PAUSE_MS: u64 = 15_000;

/// Continuity validator for a single `/wire/events/subscribe` stream, matching TypeScript `eventSequence`.
pub(crate) struct EventSequence {
    topic: String,
    subscription_id: Option<String>,
    producer: Option<String>,
    boot_id: Option<String>,
    successor: Option<String>,
    next_seq: Option<u64>,
    initial: bool,
}

impl EventSequence {
    pub(crate) fn new(topic: String, resume: Option<&EventResume>) -> Self {
        Self {
            topic,
            subscription_id: None,
            producer: None,
            boot_id: resume.map(|r| r.boot_id.clone()),
            successor: None,
            next_seq: resume.map(|r| r.after_seq.saturating_add(1)),
            initial: true,
        }
    }

    fn invalid() -> WireClientError {
        WireClientError::new(
            ClientErrorCode::InvalidResponse,
            "Inconsistent Wire event sequence or identity",
            DeliveryCertainty::Unknown,
        )
    }

    pub(crate) fn check(&mut self, item: EventItem) -> Result<EventItem, WireClientError> {
        let (topic, sub_id) = match &item {
            EventItem::Subscription(f) => (f.topic.as_str(), Some(f.subscription_id.as_str())),
            EventItem::Event { frame, .. } => {
                (frame.topic.as_str(), Some(frame.subscription_id.as_str()))
            }
            EventItem::Gap(f) => (f.topic.as_str(), Some(f.subscription_id.as_str())),
            EventItem::Error(f) => (f.topic.as_str(), f.subscription_id.as_deref()),
        };
        if topic != self.topic {
            return Err(Self::invalid());
        }
        match sub_id {
            None => {
                if !self.initial {
                    return Err(Self::invalid());
                }
            }
            Some(id) => match &self.subscription_id {
                None => self.subscription_id = Some(id.to_string()),
                Some(existing) if existing != id => return Err(Self::invalid()),
                Some(_) => {}
            },
        }
        if matches!(item, EventItem::Error(_)) {
            return Ok(item);
        }
        if matches!(item, EventItem::Subscription(_)) {
            self.initial = false;
            return Ok(item);
        }

        let (producer, boot_id) = match &item {
            EventItem::Event { frame, .. } => (frame.producer.as_str(), frame.boot_id.as_str()),
            EventItem::Gap(f) => (f.producer.as_str(), f.boot_id.as_str()),
            EventItem::Subscription(_) | EventItem::Error(_) => return Ok(item),
        };
        match &self.producer {
            None => self.producer = Some(producer.to_string()),
            Some(existing) if existing != producer => return Err(Self::invalid()),
            Some(_) => {}
        }
        match &self.boot_id {
            None => self.boot_id = Some(boot_id.to_string()),
            Some(existing) if existing != boot_id => {
                if self.successor.as_deref() != Some(boot_id) {
                    return Err(Self::invalid());
                }
                self.boot_id = Some(boot_id.to_string());
                self.successor = None;
                self.next_seq = None;
            }
            Some(_) => {}
        }

        match &item {
            EventItem::Event { frame, .. } => {
                if let Some(expected) = self.next_seq {
                    if frame.seq != expected {
                        return Err(Self::invalid());
                    }
                }
                self.next_seq = Some(frame.seq.saturating_add(1));
            }
            EventItem::Gap(gap) => {
                if gap.reason == "boot-change" {
                    if self.successor.is_some() {
                        return Err(Self::invalid());
                    }
                    self.successor = gap.next_boot_id.clone();
                } else if gap.reason == "resume"
                    && self.next_seq.is_some_and(|next| gap.to_seq < next)
                {
                    // Behind/empty reconnecting lane cannot advance or rewind continuity.
                } else {
                    if let Some(expected) = self.next_seq {
                        if gap.from_seq != expected {
                            return Err(Self::invalid());
                        }
                    }
                    self.next_seq = Some(gap.to_seq.saturating_add(1));
                }
            }
            EventItem::Subscription(_) | EventItem::Error(_) => {}
        }
        self.initial = false;
        Ok(item)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FollowPosition {
    pub boot_id: String,
    pub seq: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FollowProblemCause {
    ClientError(WireClientError),
    EventError(EventErrorFrame),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FollowProblem {
    pub detail: String,
    pub cause: FollowProblemCause,
    pub silence: bool,
    pub classification: Option<WireFailureClassification>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FollowState {
    Opening,
    Ready,
    Waiting {
        problem: Box<FollowProblem>,
        retry_in: Duration,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FollowItem {
    State(FollowState),
    Missed {
        after: FollowPosition,
        next: FollowPosition,
    },
    Event {
        frame: EventFrame,
        data: Vec<u8>,
    },
    Gap(EventGapFrame),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum FollowPermanentFailurePolicy {
    #[default]
    Wait,
    Stop,
}

#[derive(Clone)]
pub struct FollowOptions {
    pub producer: Option<String>,
    pub min_pause: Duration,
    pub max_pause: Duration,
    pub silence_timeout: Option<Duration>,
    pub on_permanent_failure: FollowPermanentFailurePolicy,
    pub cancel: Option<CancelToken>,
}

impl Default for FollowOptions {
    fn default() -> Self {
        Self {
            producer: None,
            min_pause: Duration::from_millis(DEFAULT_MIN_PAUSE_MS),
            max_pause: Duration::from_millis(DEFAULT_MAX_PAUSE_MS),
            silence_timeout: None,
            on_permanent_failure: FollowPermanentFailurePolicy::Wait,
            cancel: None,
        }
    }
}

struct Continuity {
    last: Option<FollowPosition>,
    fresh: bool,
}

impl Continuity {
    fn new() -> Self {
        Self {
            last: None,
            fresh: true,
        }
    }

    fn begin(&mut self) {
        self.fresh = true;
    }

    fn take_event(&mut self, frame: EventFrame, data: Vec<u8>, out: &mut VecDeque<FollowItem>) {
        let first = frame.seq;
        let end = frame.seq;
        let same = self
            .last
            .as_ref()
            .is_some_and(|l| l.boot_id == frame.boot_id);
        if self.fresh && same && self.last.as_ref().is_some_and(|l| end <= l.seq) {
            return;
        }
        if self.fresh {
            if let Some(last) = &self.last {
                if !same || first > last.seq.saturating_add(1) {
                    out.push_back(FollowItem::Missed {
                        after: last.clone(),
                        next: FollowPosition {
                            boot_id: frame.boot_id.clone(),
                            seq: first,
                        },
                    });
                }
            }
        }
        self.fresh = false;
        if !same || self.last.as_ref().is_none_or(|l| end > l.seq) {
            self.last = Some(FollowPosition {
                boot_id: frame.boot_id.clone(),
                seq: end,
            });
        }
        out.push_back(FollowItem::Event { frame, data });
    }

    fn take_gap(&mut self, gap: EventGapFrame, out: &mut VecDeque<FollowItem>) {
        if gap.reason == "boot-change" {
            self.fresh = false;
            self.last = None;
            out.push_back(FollowItem::Gap(gap));
            return;
        }
        let first = gap.from_seq;
        let end = gap.to_seq;
        let same = self.last.as_ref().is_some_and(|l| l.boot_id == gap.boot_id);
        if self.fresh && same && self.last.as_ref().is_some_and(|l| end <= l.seq) {
            return;
        }
        if self.fresh {
            if let Some(last) = &self.last {
                if !same || first > last.seq.saturating_add(1) {
                    out.push_back(FollowItem::Missed {
                        after: last.clone(),
                        next: FollowPosition {
                            boot_id: gap.boot_id.clone(),
                            seq: first,
                        },
                    });
                }
            }
        }
        self.fresh = false;
        if !same || self.last.as_ref().is_none_or(|l| end > l.seq) {
            self.last = Some(FollowPosition {
                boot_id: gap.boot_id.clone(),
                seq: end,
            });
        }
        out.push_back(FollowItem::Gap(gap));
    }
}

fn compute_backoff(
    failures: u32,
    min_pause: Duration,
    max_pause: Duration,
    retry_after_ms: Option<u64>,
) -> Duration {
    let shift = failures.saturating_sub(1).min(30);
    let factor = 1u128 << shift;
    let pause_ms = min_pause
        .as_millis()
        .saturating_mul(factor)
        .min(max_pause.as_millis());
    // 50-100% jitter matching TypeScript `computeBackoffMs`, using OS entropy via `uuid::Uuid::new_v4`.
    let entropy = uuid::Uuid::new_v4();
    let sample = u64::from_le_bytes(*entropy.as_bytes().first_chunk::<8>().unwrap_or(&[0u8; 8]));
    let unit = (sample as f64) / (u64::MAX as f64);
    let jittered = ((pause_ms as f64) * (0.5 + unit * 0.5)).round() as u128;
    // Honor an explicit `retryAfterMs` even when larger than `max_pause` (matches TypeScript).
    let final_ms = match retry_after_ms {
        Some(hint) if hint > 0 => jittered.max(u128::from(hint)),
        _ => jittered,
    };
    Duration::from_millis(final_ms.min(u64::MAX as u128) as u64)
}

fn permanent_event_error(frame: &EventErrorFrame) -> WireClientError {
    let code = if frame.refusal == "policy" || frame.failure == "denied" {
        ClientErrorCode::Permission
    } else if frame.refusal == "request" || frame.failure == "rejected" {
        ClientErrorCode::InvalidRequest
    } else {
        ClientErrorCode::Unavailable
    };
    let delivery = if frame.refusal == "policy" || frame.refusal == "request" {
        DeliveryCertainty::NotSent
    } else {
        DeliveryCertainty::Unknown
    };
    WireClientError::new(code, frame.detail.clone(), delivery)
}

enum Phase {
    NeedOpen,
    Reading {
        feed: Box<EventFeed>,
        state: &'static str,
        ready_at: Option<Instant>,
    },
    Sleeping {
        duration: Duration,
    },
    Done,
}

/// Reconnecting event subscription iterator with immediate cross-thread cancellation.
pub struct FollowFeed {
    client: WireClient,
    topic: String,
    options: FollowOptions,
    cancel: CancelToken,
    continuity: Continuity,
    failures: u32,
    phase: Phase,
    pending: VecDeque<FollowItem>,
}

impl FollowFeed {
    pub(crate) fn new(
        client: WireClient,
        topic: String,
        options: FollowOptions,
    ) -> Result<Self, WireClientError> {
        if options.min_pause.is_zero() || options.max_pause < options.min_pause {
            return Err(WireClientError::new(
                ClientErrorCode::InvalidRequest,
                "Invalid follow pause bounds",
                DeliveryCertainty::NotSent,
            ));
        }
        if let Some(s) = options.silence_timeout {
            if s.is_zero() {
                return Err(WireClientError::new(
                    ClientErrorCode::InvalidRequest,
                    "silence_timeout must be non-zero",
                    DeliveryCertainty::NotSent,
                ));
            }
        }
        let cancel = match &options.cancel {
            Some(c) => c.clone(),
            None => CancelToken::new().map_err(|err| {
                WireClientError::new(
                    ClientErrorCode::Transport,
                    format!("Cannot create cancellation pipe: {err}"),
                    DeliveryCertainty::NotSent,
                )
            })?,
        };
        Ok(Self {
            client,
            topic,
            options,
            cancel,
            continuity: Continuity::new(),
            failures: 0,
            phase: Phase::NeedOpen,
            pending: VecDeque::new(),
        })
    }

    /// Returns a cloneable [`CancelToken`] that stops this follower immediately from any thread.
    pub fn cancel_token(&self) -> CancelToken {
        self.cancel.clone()
    }

    /// Signals immediate shutdown of this follower.
    pub fn close(&self) {
        self.cancel.cancel();
    }

    fn handle_problem(
        &mut self,
        problem: FollowProblem,
        ready_at: Option<Instant>,
    ) -> Result<Option<FollowItem>, WireClientError> {
        let is_permanent = problem
            .classification
            .as_ref()
            .is_some_and(|c| c.permanence == WireFailurePermanence::Permanent);
        let retry_after_ms = problem
            .classification
            .as_ref()
            .and_then(|c| c.retry_after_ms);
        if is_permanent && self.options.on_permanent_failure == FollowPermanentFailurePolicy::Stop {
            self.phase = Phase::Done;
            return Err(match problem.cause {
                FollowProblemCause::ClientError(err) => err,
                FollowProblemCause::EventError(frame) => permanent_event_error(&frame),
            });
        }
        self.failures = if ready_at.is_some_and(|t| t.elapsed() > self.options.max_pause) {
            1
        } else {
            self.failures.saturating_add(1)
        };
        let retry_in = compute_backoff(
            self.failures,
            self.options.min_pause,
            self.options.max_pause,
            retry_after_ms,
        );
        self.phase = Phase::Sleeping { duration: retry_in };
        Ok(Some(FollowItem::State(FollowState::Waiting {
            problem: Box::new(problem),
            retry_in,
        })))
    }

    /// Pulls the next [`FollowItem`]. Returns `Ok(None)` cleanly once cancelled.
    pub fn next_item(&mut self) -> Result<Option<FollowItem>, WireClientError> {
        loop {
            if let Some(item) = self.pending.pop_front() {
                return Ok(Some(item));
            }
            if self.cancel.is_cancelled() {
                self.phase = Phase::Done;
                return Ok(None);
            }

            let phase = std::mem::replace(&mut self.phase, Phase::Done);
            match phase {
                Phase::Done => return Ok(None),
                Phase::Sleeping { duration } => {
                    if !sleep_cancellable(duration, Some(&self.cancel)) {
                        self.phase = Phase::Done;
                        return Ok(None);
                    }
                    self.phase = Phase::NeedOpen;
                }
                Phase::NeedOpen => {
                    self.continuity.begin();
                    let req = EventSubscribeRequest {
                        topic: self.topic.clone(),
                        resume: None,
                        lifecycle: Some(true),
                    };
                    match self.client.subscribe(&req, Some(&self.cancel)) {
                        Ok(feed) => {
                            self.phase = Phase::Reading {
                                feed: Box::new(feed),
                                state: "opening",
                                ready_at: None,
                            };
                            return Ok(Some(FollowItem::State(FollowState::Opening)));
                        }
                        Err(err) => {
                            if self.cancel.is_cancelled() || err.code == ClientErrorCode::Cancelled
                            {
                                self.phase = Phase::Done;
                                return Ok(None);
                            }
                            if err.code == ClientErrorCode::Closed {
                                self.phase = Phase::Done;
                                return Err(err);
                            }
                            let classification = Some(classify_client_error(&err));
                            let problem = FollowProblem {
                                detail: err.message.clone(),
                                cause: FollowProblemCause::ClientError(err),
                                silence: false,
                                classification,
                            };
                            let waiting = self.handle_problem(problem, None)?;
                            self.pending
                                .push_back(FollowItem::State(FollowState::Opening));
                            if let Some(w) = waiting {
                                self.pending.push_back(w);
                            }
                        }
                    }
                }
                Phase::Reading {
                    mut feed,
                    mut state,
                    mut ready_at,
                } => {
                    let deadline = self.options.silence_timeout.map(|d| Instant::now() + d);
                    match feed.next_item(Some(&self.cancel), deadline) {
                        Ok(Some(EventItem::Subscription(sub))) => {
                            if sub.subscription_state == state {
                                self.phase = Phase::Reading {
                                    feed,
                                    state,
                                    ready_at,
                                };
                                continue;
                            }
                            let next_state = if sub.subscription_state == "ready" {
                                state = "ready";
                                if ready_at.is_none() {
                                    ready_at = Some(Instant::now());
                                }
                                FollowState::Ready
                            } else {
                                state = "opening";
                                FollowState::Opening
                            };
                            self.phase = Phase::Reading {
                                feed,
                                state,
                                ready_at,
                            };
                            return Ok(Some(FollowItem::State(next_state)));
                        }
                        Ok(Some(EventItem::Event { frame, data })) => {
                            if let Some(expected_producer) = &self.options.producer {
                                if frame.producer != *expected_producer {
                                    let err = WireClientError::new(
                                        ClientErrorCode::InvalidResponse,
                                        format!(
                                            "Events of {} arrived on a topic followed for {expected_producer}",
                                            frame.producer
                                        ),
                                        DeliveryCertainty::Unknown,
                                    );
                                    let classification = Some(classify_client_error(&err));
                                    let problem = FollowProblem {
                                        detail: err.message.clone(),
                                        cause: FollowProblemCause::ClientError(err),
                                        silence: false,
                                        classification,
                                    };
                                    return self.handle_problem(problem, ready_at);
                                }
                            }
                            self.continuity.take_event(frame, data, &mut self.pending);
                            self.phase = Phase::Reading {
                                feed,
                                state,
                                ready_at,
                            };
                        }
                        Ok(Some(EventItem::Gap(gap))) => {
                            if let Some(expected_producer) = &self.options.producer {
                                if gap.producer != *expected_producer {
                                    let err = WireClientError::new(
                                        ClientErrorCode::InvalidResponse,
                                        format!(
                                            "Events of {} arrived on a topic followed for {expected_producer}",
                                            gap.producer
                                        ),
                                        DeliveryCertainty::Unknown,
                                    );
                                    let classification = Some(classify_client_error(&err));
                                    let problem = FollowProblem {
                                        detail: err.message.clone(),
                                        cause: FollowProblemCause::ClientError(err),
                                        silence: false,
                                        classification,
                                    };
                                    return self.handle_problem(problem, ready_at);
                                }
                            }
                            self.continuity.take_gap(gap, &mut self.pending);
                            self.phase = Phase::Reading {
                                feed,
                                state,
                                ready_at,
                            };
                        }
                        Ok(Some(EventItem::Error(frame))) => {
                            let classification = classify_event_error(&frame);
                            let problem = FollowProblem {
                                detail: frame.detail.clone(),
                                cause: FollowProblemCause::EventError(frame),
                                silence: false,
                                classification,
                            };
                            return self.handle_problem(problem, ready_at);
                        }
                        Ok(None) => {
                            let eof = WireClientError::new(
                                ClientErrorCode::UnexpectedEof,
                                "The subscription ended without a reason",
                                DeliveryCertainty::Unknown,
                            );
                            let classification = Some(classify_client_error(&eof));
                            let problem = FollowProblem {
                                detail: eof.message.clone(),
                                cause: FollowProblemCause::ClientError(eof),
                                silence: false,
                                classification,
                            };
                            return self.handle_problem(problem, ready_at);
                        }
                        Err(err) => {
                            if self.cancel.is_cancelled() || err.code == ClientErrorCode::Cancelled
                            {
                                self.phase = Phase::Done;
                                return Ok(None);
                            }
                            let silence = err.code == ClientErrorCode::Timeout
                                && self.options.silence_timeout.is_some();
                            let effective = if silence {
                                let ms = self.options.silence_timeout.map_or(0, |d| d.as_millis());
                                WireClientError::new(
                                    ClientErrorCode::Timeout,
                                    format!("Wire subscription silent for {ms} ms"),
                                    DeliveryCertainty::Unknown,
                                )
                            } else {
                                err
                            };
                            let classification = Some(classify_client_error(&effective));
                            let problem = FollowProblem {
                                detail: effective.message.clone(),
                                cause: FollowProblemCause::ClientError(effective),
                                silence,
                                classification,
                            };
                            return self.handle_problem(problem, ready_at);
                        }
                    }
                }
            }
        }
    }
}

impl Iterator for FollowFeed {
    type Item = Result<FollowItem, WireClientError>;

    fn next(&mut self) -> Option<Self::Item> {
        match self.next_item() {
            Ok(Some(item)) => Some(Ok(item)),
            Ok(None) => None,
            Err(err) => Some(Err(err)),
        }
    }
}
