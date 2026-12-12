use crate::{
    store::LearningCandidateDraft,
    types::{GroupEventKind, GroupRole, OfficialGroupEvent, now},
};
use chrono::{DateTime, Utc};
use std::{
    collections::{HashMap, VecDeque},
    mem::size_of,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

const GROUP_MESSAGES: usize = 50;
const GROUP_BYTES: usize = 32 * 1024 * 1024;
const ACTIVE_GROUPS: usize = 100;
const MESSAGE_BYTES: usize = 4 * 1024;
const ID_BYTES: usize = 512;
const WINDOW_TTL: Duration = Duration::from_secs(300);
const EXTRACTION_LEASE_TTL: Duration = Duration::from_secs(300);
const WINDOW_MESSAGES: usize = 30;
const RECEIPT_INTERVAL: Duration = Duration::from_secs(3600);
const MAX_READY_GROUPS: usize = 100;
const GROUP_ENTRY_OVERHEAD: usize = 128;
const MESSAGE_ENTRY_OVERHEAD: usize = size_of::<ObservedMessage>() + 64;
const WINDOW_ENTRY_OVERHEAD: usize = size_of::<UnknownWindow>() + 64;
const ANSWER_ENTRY_OVERHEAD: usize = size_of::<LearningAnswerSource>() + 32;

#[derive(Debug, Clone)]
struct ObservedMessage {
    id: Arc<str>,
    member: Arc<str>,
    role: GroupRole,
    text: Arc<str>,
    timestamp: i64,
    at: Instant,
}

/// A bounded answer source passed to the model's candidate extractor.
///
/// The text is still ordinary user content and must be treated as untrusted
/// model input. It is retained only while the corresponding in-memory window
/// is active.
#[derive(Debug, Clone)]
pub struct LearningAnswerSource {
    pub message_id: Arc<str>,
    pub member_openid: Arc<str>,
    pub role: GroupRole,
    pub timestamp: i64,
    pub text: Arc<str>,
}

/// A ready window leased to one extractor. The lease prevents a scheduler tick
/// and an incoming full message from extracting the same window concurrently.
#[derive(Debug, Clone)]
pub struct ReadyLearningWindow {
    pub window_id: u64,
    pub group_openid: Arc<str>,
    pub questioner_openid: Arc<str>,
    pub question: Arc<str>,
    pub question_message_id: Arc<str>,
    pub answers: Arc<Vec<LearningAnswerSource>>,
    pub latest_source: Option<LearningAnswerSource>,
}

#[derive(Debug, Clone)]
struct UnknownWindow {
    window_id: u64,
    group: Arc<str>,
    question: Arc<str>,
    questioner: Arc<str>,
    question_id: Arc<str>,
    opened_at: Instant,
    opened_wall_at: DateTime<Utc>,
    prompt_delivered: bool,
    answers: Arc<Vec<LearningAnswerSource>>,
    extracting: bool,
    extraction_started_at: Option<Instant>,
}

impl UnknownWindow {
    fn is_ready(&self, at: Instant) -> bool {
        let age = at.duration_since(self.opened_at);
        let lease_available = !self.extracting
            || self
                .extraction_started_at
                .is_some_and(|started| at.duration_since(started) >= EXTRACTION_LEASE_TTL);
        self.prompt_delivered
            && lease_available
            && age < WINDOW_TTL + EXTRACTION_LEASE_TTL
            && (self.answers.len() >= WINDOW_MESSAGES || age >= WINDOW_TTL)
    }
}

#[derive(Default)]
struct LearningState {
    groups: HashMap<String, VecDeque<ObservedMessage>>,
    windows: HashMap<String, UnknownWindow>,
    last_active: HashMap<String, Instant>,
    /// Logical payload bytes owned by both the ring buffers and the active
    /// windows. Counting both copies keeps the limit conservative even though
    /// Rust may share allocator pages internally.
    bytes: usize,
    next_window_id: u64,
    last_receipt_cleanup: Option<Instant>,
}

impl LearningState {
    fn next_generation(&mut self) -> Option<u64> {
        self.next_window_id = self.next_window_id.checked_add(1)?;
        Some(self.next_window_id)
    }
}

#[derive(Default)]
pub struct GroupLearning(Mutex<LearningState>);

impl GroupLearning {
    /// Stores only full, human-authored group events. The caller is expected to
    /// claim the `(group, message, event kind)` receipt before calling this;
    /// this local ID check protects against duplicate receipts within retention.
    pub fn observe(&self, event: &OfficialGroupEvent) -> bool {
        let text = event.text.trim();
        if event.event_kind != GroupEventKind::GroupMessageCreate
            || text.is_empty()
            || text.as_bytes().len() > MESSAGE_BYTES
            || event.message_id.is_empty()
            || event.message_id.len() > ID_BYTES
            || event.member_openid.is_empty()
            || event.member_openid.len() > ID_BYTES
            || event.group_openid.is_empty()
            || event.group_openid.len() > ID_BYTES
            || text.starts_with("/dfybot")
        {
            return false;
        }

        let observed_at = Instant::now();
        let message = ObservedMessage {
            id: Arc::from(event.message_id.as_str()),
            member: Arc::from(event.member_openid.as_str()),
            role: event.role,
            text: Arc::from(text),
            timestamp: event.timestamp,
            at: observed_at,
        };
        let mut state = self
            .0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        prune_expired(&mut state, observed_at);
        if state
            .groups
            .get(&event.group_openid)
            .is_some_and(|messages| {
                messages
                    .iter()
                    .any(|message| message.id.as_ref() == event.message_id)
            })
            || state
                .windows
                .get(&event.group_openid)
                .is_some_and(|window| {
                    window
                        .answers
                        .iter()
                        .any(|source| source.message_id.as_ref() == event.message_id)
                })
        {
            return false;
        }
        let ring_cost = message_bytes(&message) + MESSAGE_ENTRY_OVERHEAD;
        let window_accepts = state
            .windows
            .get(&event.group_openid)
            .is_some_and(|window| {
                !window.extracting
                    && observed_at
                        .checked_duration_since(window.opened_at)
                        .is_some_and(|age| age < WINDOW_TTL)
                    && event.timing.is_some_and(|timing| {
                        // Queue delay cannot turn an already received message
                        // into an answer. Late platform delivery also needs to
                        // prove it was sent after the prompt window opened;
                        // a seconds-only value from that same second cannot.
                        timing.received_at >= window.opened_at
                            && timing.sent_at > window.opened_wall_at
                    })
                    && window.answers.len() < WINDOW_MESSAGES
                    && window.question_id.as_ref() != event.message_id
            });
        let source_payload_cost = if window_accepts {
            message_bytes(&message)
        } else {
            0
        };
        let required = ring_cost.saturating_add(source_payload_cost);
        let ring_key_cost = if state.groups.contains_key(&event.group_openid) {
            0
        } else {
            ring_group_bytes(&event.group_openid)
        };
        if required.saturating_add(ring_key_cost) > GROUP_BYTES {
            return false;
        }
        ensure_group_capacity(&mut state, &event.group_openid);

        // The per-group ring cap is enforced before the global byte eviction.
        let removed_from_group = {
            let mut removed = Vec::new();
            if let Some(queue) = state.groups.get_mut(&event.group_openid) {
                while queue.len() >= GROUP_MESSAGES {
                    let Some(item) = queue.pop_front() else { break };
                    removed.push(item);
                }
            }
            removed
        };
        for removed in removed_from_group {
            state.bytes = state
                .bytes
                .saturating_sub(message_bytes(&removed) + MESSAGE_ENTRY_OVERHEAD);
        }

        while state.bytes.saturating_add(required).saturating_add(
            if state.groups.contains_key(&event.group_openid) {
                0
            } else {
                ring_group_bytes(&event.group_openid)
            },
        ) > GROUP_BYTES
        {
            if !evict_oldest_ring_message(&mut state) {
                return false;
            }
        }

        if !state.groups.contains_key(&event.group_openid) {
            state.bytes = state
                .bytes
                .saturating_add(ring_group_bytes(&event.group_openid));
        }

        state
            .groups
            .entry(event.group_openid.clone())
            .or_default()
            .push_back(message.clone());
        state.bytes = state.bytes.saturating_add(ring_cost);

        if window_accepts {
            let mut retained = false;
            if let Some(window) = state.windows.get_mut(&event.group_openid) {
                Arc::make_mut(&mut window.answers).push(source_from_message(&message));
                retained = true;
            }
            if retained {
                state.bytes = state.bytes.saturating_add(source_payload_cost);
            }
        }
        touch_group(&mut state, &event.group_openid, observed_at);
        true
    }

    pub fn clear_group(&self, group: &str) {
        let mut state = self
            .0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        remove_group(&mut state, group);
    }

    /// Compatibility helper for tests and already-delivered synthetic prompts.
    pub fn open_unknown_window(&self, event: &OfficialGroupEvent, question: &str) -> bool {
        let Some(prompt_id) = self.begin_unknown_prompt(event, question) else {
            return false;
        };
        self.finish_unknown_prompt(&event.group_openid, prompt_id, true);
        true
    }

    /// Allows replies during the QQ send but gates extraction on its outcome.
    pub fn begin_unknown_prompt(&self, event: &OfficialGroupEvent, question: &str) -> Option<u64> {
        let question = question.trim();
        if question.is_empty()
            || event.event_kind != GroupEventKind::GroupAtMessageCreate
            || event.group_openid.is_empty()
            || event.group_openid.len() > ID_BYTES
            || event.member_openid.is_empty()
            || event.member_openid.len() > ID_BYTES
            || event.message_id.is_empty()
            || event.message_id.len() > ID_BYTES
        {
            return None;
        }
        let question = question.chars().take(1000).collect::<String>();
        let at = Instant::now();
        let mut state = self
            .0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        prune_expired(&mut state, at);
        if state.windows.contains_key(&event.group_openid) {
            return None;
        }
        let metadata_cost = question.len()
            + event.member_openid.len()
            + event.message_id.len()
            + event.group_openid.len()
            + WINDOW_ENTRY_OVERHEAD
            + WINDOW_MESSAGES * ANSWER_ENTRY_OVERHEAD;
        // The ring and window maps each own a separate key, even when both
        // entries share the same logical group.
        if metadata_cost > GROUP_BYTES {
            return None;
        }
        ensure_group_capacity(&mut state, &event.group_openid);
        let window_group_cost = ring_group_bytes(&event.group_openid);
        while state
            .bytes
            .saturating_add(metadata_cost)
            .saturating_add(window_group_cost)
            > GROUP_BYTES
        {
            if !evict_oldest_ring_message(&mut state) {
                return None;
            }
        }
        let prompt_id = state.next_generation()?;
        let opened_at = Instant::now();
        let opened_wall_at = Utc::now();
        let window = UnknownWindow {
            window_id: prompt_id,
            group: Arc::from(event.group_openid.as_str()),
            question: Arc::from(question),
            questioner: Arc::from(event.member_openid.as_str()),
            question_id: Arc::from(event.message_id.as_str()),
            opened_at,
            opened_wall_at,
            prompt_delivered: false,
            answers: Arc::new(Vec::with_capacity(WINDOW_MESSAGES)),
            extracting: false,
            extraction_started_at: None,
        };
        state.bytes = state
            .bytes
            .saturating_add(metadata_cost)
            .saturating_add(window_group_cost);
        state.windows.insert(event.group_openid.clone(), window);
        touch_group(&mut state, &event.group_openid, opened_at);
        Some(prompt_id)
    }

    /// Resolves only the matching, still-pending prompt. On failure the ring
    /// remains intact for the group's ordinary bounded observation.
    pub fn finish_unknown_prompt(&self, group: &str, prompt_id: u64, delivered: bool) {
        let mut state = self
            .0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let Some(window) = state.windows.get_mut(group) else {
            return;
        };
        if window.window_id != prompt_id || window.prompt_delivered {
            return;
        }
        if delivered {
            window.prompt_delivered = true;
        } else {
            remove_window(&mut state, group);
        }
    }

    /// Leases a completed window to one candidate extractor. An empty answer
    /// list is still returned at TTL so the caller can close the no-answer
    /// window explicitly.
    pub fn ready_extraction(&self, group: &str) -> Option<ReadyLearningWindow> {
        let mut state = self
            .0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let at = Instant::now();
        prune_expired(&mut state, at);
        if !state.windows.get(group)?.is_ready(at) {
            return None;
        }
        let window_id = state.next_generation()?;
        let window = state.windows.get_mut(group)?;
        window.extracting = true;
        window.extraction_started_at = Some(at);
        window.window_id = window_id;
        let answers = window.answers.clone();
        Some(ReadyLearningWindow {
            window_id,
            group_openid: window.group.clone(),
            questioner_openid: window.questioner.clone(),
            question: window.question.clone(),
            question_message_id: window.question_id.clone(),
            latest_source: answers.last().cloned(),
            answers,
        })
    }

    /// Builds a candidate from one extractor-selected answer source. This does
    /// not consume the window; call `finish_window` only after the Store action
    /// succeeds.
    pub fn candidate_from_extraction(
        &self,
        group: &str,
        window_id: u64,
        source_index: usize,
    ) -> Option<LearningCandidateDraft> {
        let state = self
            .0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let window = state.windows.get(group)?;
        if window.window_id != window_id
            || !window.prompt_delivered
            || !window.extracting
            || source_index >= window.answers.len()
        {
            return None;
        }
        let source = &window.answers[source_index];
        let answer = source.text.trim();
        if answer.is_empty() {
            return None;
        }
        Some(LearningCandidateDraft {
            group_openid: group.to_owned(),
            questioner_openid: window.questioner.to_string(),
            question: window.question.to_string(),
            answer: answer.chars().take(2000).collect(),
            question_message_id: window.question_id.to_string(),
            answer_message_ids: vec![source.message_id.to_string()],
            answerer_openids: vec![source.member_openid.to_string()],
        })
    }

    /// Closes a leased or no-answer ready window after the caller has completed
    /// its Store action. A mismatched lease cannot close another window.
    pub fn finish_window(&self, group: &str, window_id: u64) -> bool {
        let mut state = self
            .0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if state
            .windows
            .get(group)
            .is_some_and(|window| window.window_id == window_id && window.extracting)
        {
            remove_window(&mut state, group);
            true
        } else {
            false
        }
    }

    /// Releases an extraction lease after a transient model/Store error while
    /// retaining all sources for a later bounded retry.
    pub fn abort_extraction(&self, group: &str, window_id: u64) -> bool {
        let mut state = self
            .0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let Some(window) = state.windows.get_mut(group) else {
            return false;
        };
        if window.window_id != window_id || !window.extracting {
            return false;
        }
        window.extracting = false;
        window.extraction_started_at = None;
        true
    }

    pub fn has_live_window(&self, group: &str) -> bool {
        self.0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .windows
            .get(group)
            .is_some_and(|window| {
                !window.extracting
                    && window.opened_at.elapsed() < WINDOW_TTL
                    && window.answers.len() < WINDOW_MESSAGES
            })
    }

    /// True while any active, ready, or extracting window exists for the group.
    pub fn has_window(&self, group: &str) -> bool {
        let mut state = self
            .0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        prune_expired(&mut state, Instant::now());
        state.windows.contains_key(group)
    }

    pub fn is_candidate_ready(&self, group: &str) -> bool {
        let mut state = self
            .0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let at = Instant::now();
        prune_expired(&mut state, at);
        state
            .windows
            .get(group)
            .is_some_and(|window| window.is_ready(at))
    }

    /// Returns at most 100 ready groups so scheduler work cannot grow without
    /// bound when many groups expire at once.
    pub fn ready_groups(&self) -> Vec<String> {
        let state = self
            .0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let at = Instant::now();
        let mut groups = state
            .windows
            .iter()
            .filter(|(_, window)| window.is_ready(at))
            .map(|(group, _)| group.clone())
            .collect::<Vec<_>>();
        groups.sort_unstable();
        groups.truncate(MAX_READY_GROUPS);
        groups
    }

    pub fn group_bytes(&self) -> usize {
        self.0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .bytes
    }

    pub fn should_cleanup_receipts(&self) -> bool {
        let mut state = self
            .0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let at = Instant::now();
        if state
            .last_receipt_cleanup
            .is_some_and(|last| at.duration_since(last) < RECEIPT_INTERVAL)
        {
            return false;
        }
        state.last_receipt_cleanup = Some(at);
        true
    }

    /// Drop expired ring messages and stale windows even when the group is idle.
    /// A stalled extraction lease is released after the window TTL so a later
    /// scheduled retry can resume without extending source retention.
    pub fn prune(&self) {
        let mut state = self
            .0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let at = Instant::now();
        prune_expired(&mut state, at);
        for window in state.windows.values_mut() {
            if window.extracting
                && window
                    .extraction_started_at
                    .is_some_and(|started| at.duration_since(started) >= EXTRACTION_LEASE_TTL)
            {
                window.extracting = false;
                window.extraction_started_at = None;
            }
        }
        let expired_windows = state
            .windows
            .iter()
            .filter(|(_, window)| {
                at.duration_since(window.opened_at) >= WINDOW_TTL + EXTRACTION_LEASE_TTL
            })
            .map(|(group, _)| group.clone())
            .collect::<Vec<_>>();
        for group in expired_windows {
            remove_window(&mut state, &group);
        }
    }

    /// Clears every ephemeral observer item after an in-process store restore.
    pub fn clear(&self) {
        let mut state = self
            .0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        state.groups.clear();
        state.windows.clear();
        state.last_active.clear();
        state.bytes = 0;
        state.last_receipt_cleanup = None;
    }
}

fn source_from_message(message: &ObservedMessage) -> LearningAnswerSource {
    LearningAnswerSource {
        message_id: message.id.clone(),
        member_openid: message.member.clone(),
        role: message.role,
        timestamp: message.timestamp,
        text: message.text.clone(),
    }
}

fn message_bytes(message: &ObservedMessage) -> usize {
    message.id.len() + message.member.len() + message.text.len()
}

fn ring_group_bytes(group: &str) -> usize {
    group.len() + GROUP_ENTRY_OVERHEAD
}

fn window_bytes(window: &UnknownWindow) -> usize {
    window.question.len()
        + window.questioner.len()
        + window.question_id.len()
        + window.group.len()
        + WINDOW_ENTRY_OVERHEAD
        + WINDOW_MESSAGES * ANSWER_ENTRY_OVERHEAD
        + window
            .answers
            .iter()
            .map(|source| source.message_id.len() + source.member_openid.len() + source.text.len())
            .sum::<usize>()
}

fn ensure_group_capacity(state: &mut LearningState, group: &str) {
    if state.groups.contains_key(group) || state.windows.contains_key(group) {
        return;
    }
    if active_groups(state) < ACTIVE_GROUPS {
        return;
    }
    let oldest = state
        .last_active
        .iter()
        .min_by(|(group_a, at_a), (group_b, at_b)| {
            at_a.cmp(at_b).then_with(|| group_a.cmp(group_b))
        })
        .map(|(group, _)| group.clone());
    if let Some(oldest) = oldest {
        remove_group(state, &oldest);
    }
}

fn touch_group(state: &mut LearningState, group: &str, at: Instant) {
    let last_active = state.last_active.entry(group.to_owned()).or_insert(at);
    *last_active = (*last_active).max(at);
}

fn remove_last_active_if_inactive(state: &mut LearningState, group: &str) {
    if !state.groups.contains_key(group) && !state.windows.contains_key(group) {
        state.last_active.remove(group);
    }
}

fn active_groups(state: &LearningState) -> usize {
    state.windows.len()
        + state
            .groups
            .keys()
            .filter(|group| !state.windows.contains_key(*group))
            .count()
}

fn prune_expired(state: &mut LearningState, at: Instant) {
    let groups = state.groups.keys().cloned().collect::<Vec<_>>();
    for group in groups {
        loop {
            let expired = state
                .groups
                .get(&group)
                .and_then(|messages| messages.front())
                .is_some_and(|message| at.duration_since(message.at) > Duration::from_secs(600));
            if !expired {
                break;
            }
            let removed = state.groups.get_mut(&group).and_then(VecDeque::pop_front);
            if let Some(removed) = removed {
                state.bytes = state
                    .bytes
                    .saturating_sub(message_bytes(&removed) + MESSAGE_ENTRY_OVERHEAD);
            }
        }
        let empty = state.groups.get(&group).is_some_and(VecDeque::is_empty);
        if empty {
            state.groups.remove(&group);
            state.bytes = state.bytes.saturating_sub(ring_group_bytes(&group));
            remove_last_active_if_inactive(state, &group);
        }
    }
}

fn evict_oldest_ring_message(state: &mut LearningState) -> bool {
    let oldest_group = state
        .groups
        .iter()
        .filter_map(|(group, messages)| messages.front().map(|message| (message.at, group.clone())))
        .min_by_key(|(at, _)| *at)
        .map(|(_, group)| group);
    let Some(group) = oldest_group else {
        return false;
    };
    let removed = state.groups.get_mut(&group).and_then(VecDeque::pop_front);
    if let Some(removed) = removed {
        state.bytes = state
            .bytes
            .saturating_sub(message_bytes(&removed) + MESSAGE_ENTRY_OVERHEAD);
    }
    if state.groups.get(&group).is_some_and(VecDeque::is_empty) {
        state.groups.remove(&group);
        state.bytes = state.bytes.saturating_sub(ring_group_bytes(&group));
        remove_last_active_if_inactive(state, &group);
    }
    true
}

fn remove_group(state: &mut LearningState, group: &str) {
    if let Some(messages) = state.groups.remove(group) {
        state.bytes = state.bytes.saturating_sub(
            messages
                .iter()
                .map(|message| message_bytes(message) + MESSAGE_ENTRY_OVERHEAD)
                .sum::<usize>(),
        );
        state.bytes = state.bytes.saturating_sub(ring_group_bytes(group));
    }
    remove_window(state, group);
    remove_last_active_if_inactive(state, group);
}

fn remove_window(state: &mut LearningState, group: &str) {
    if let Some(window) = state.windows.remove(group) {
        state.bytes = state.bytes.saturating_sub(window_bytes(&window));
        state.bytes = state.bytes.saturating_sub(ring_group_bytes(group));
    }
    remove_last_active_if_inactive(state, group);
}

pub fn event_key(event: &OfficialGroupEvent) -> String {
    format!(
        "{}:{}:{}",
        event.group_openid,
        event.message_id,
        event.event_kind.as_str()
    )
}

pub fn pending_expires_at() -> i64 {
    now() + 30 * 86400
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::OfficialGroupTiming;

    fn set_timing(event: &mut OfficialGroupEvent, sent_at: DateTime<Utc>, received_at: Instant) {
        event.timestamp = sent_at.timestamp();
        event.timing = Some(OfficialGroupTiming {
            sent_at,
            received_at,
        });
    }

    fn event(kind: GroupEventKind, id: &str, member: &str, text: &str) -> OfficialGroupEvent {
        event_in_group("group-1", kind, id, member, text)
    }

    fn event_in_group(
        group: &str,
        kind: GroupEventKind,
        id: &str,
        member: &str,
        text: &str,
    ) -> OfficialGroupEvent {
        let sent_at = Utc::now();
        OfficialGroupEvent {
            message_id: id.to_owned(),
            dispatch_sequence: None,
            event_kind: kind,
            group_openid: group.into(),
            member_openid: member.into(),
            role: GroupRole::Member,
            timestamp: sent_at.timestamp(),
            timing: Some(OfficialGroupTiming {
                sent_at,
                received_at: Instant::now(),
            }),
            text: text.into(),
            mentions_bot: kind == GroupEventKind::GroupAtMessageCreate,
        }
    }

    #[test]
    fn observer_accepts_only_bounded_full_human_messages() {
        let learning = GroupLearning::default();
        assert!(learning.observe(&event(
            GroupEventKind::GroupMessageCreate,
            "m1",
            "u1",
            "答复"
        )));
        assert!(!learning.observe(&event(
            GroupEventKind::GroupAtMessageCreate,
            "m2",
            "u2",
            "答复"
        )));
        assert!(!learning.observe(&event(
            GroupEventKind::GroupMessageCreate,
            "m3",
            "u2",
            &"字".repeat(4097)
        )));
        assert!(!learning.observe(&event(
            GroupEventKind::GroupMessageCreate,
            "m4",
            "u2",
            "/dfybot 学习 开启"
        )));
    }

    #[test]
    fn unknown_windows_collect_only_messages_after_the_open_time_and_are_bounded() {
        let learning = GroupLearning::default();
        let unknown = event(
            GroupEventKind::GroupAtMessageCreate,
            "q1",
            "asker",
            "question",
        );
        let prompt_id = learning
            .begin_unknown_prompt(&unknown, "question")
            .expect("window opens before prompt send");
        assert!(!learning.open_unknown_window(&unknown, "second question"));
        assert!(!learning.is_candidate_ready("group-1"));
        assert!(learning.ready_extraction("group-1").is_none());
        assert!(learning.observe(&event(
            GroupEventKind::GroupMessageCreate,
            "a1",
            "answerer",
            "answer"
        )));
        assert!(learning.ready_extraction("group-1").is_none());
        learning.finish_unknown_prompt("group-1", prompt_id, true);
        assert!(!learning.is_candidate_ready("group-1"));
        assert!(learning.group_bytes() < GROUP_BYTES);
    }

    #[test]
    fn prompt_send_failure_removes_only_its_window_and_preserves_the_ring() {
        let learning = GroupLearning::default();
        let unknown = event(
            GroupEventKind::GroupAtMessageCreate,
            "q1",
            "asker",
            "question",
        );
        let prompt_id = learning.begin_unknown_prompt(&unknown, "question").unwrap();
        let answer = event(
            GroupEventKind::GroupMessageCreate,
            "answer",
            "answerer",
            "reply",
        );
        assert!(learning.observe(&answer));

        learning.finish_unknown_prompt("group-1", prompt_id, false);
        assert!(!learning.has_window("group-1"));
        assert!(learning.group_bytes() > 0);
        assert!(!learning.observe(&answer));

        learning.clear();
        let next_prompt_id = learning.begin_unknown_prompt(&unknown, "question").unwrap();
        assert!(next_prompt_id > prompt_id);
        learning.finish_unknown_prompt("group-1", prompt_id, false);
        assert!(learning.has_window("group-1"));
    }

    #[test]
    fn prompt_window_collects_eligible_replies_but_waits_for_delivery() {
        let learning = GroupLearning::default();
        let unknown = event(
            GroupEventKind::GroupAtMessageCreate,
            "q1",
            "asker",
            "question",
        );
        let prompt_id = learning.begin_unknown_prompt(&unknown, "question").unwrap();
        let opened_wall_at = learning.0.lock().unwrap().windows["group-1"].opened_wall_at;
        let sent_after_open = opened_wall_at + chrono::TimeDelta::milliseconds(1);

        let mut question_replay = unknown.clone();
        question_replay.event_kind = GroupEventKind::GroupMessageCreate;
        set_timing(&mut question_replay, sent_after_open, Instant::now());
        assert!(learning.observe(&question_replay));
        let mut late_old_reply =
            event(GroupEventKind::GroupMessageCreate, "old", "answerer", "old");
        set_timing(
            &mut late_old_reply,
            opened_wall_at - chrono::TimeDelta::seconds(1),
            Instant::now(),
        );
        assert!(learning.observe(&late_old_reply));
        for i in 0..WINDOW_MESSAGES {
            let mut answer = event(
                GroupEventKind::GroupMessageCreate,
                &format!("a{i}"),
                "answerer",
                "answer",
            );
            set_timing(&mut answer, sent_after_open, Instant::now());
            assert!(learning.observe(&answer));
        }
        assert!(!learning.is_candidate_ready("group-1"));
        assert!(learning.ready_groups().is_empty());
        assert!(learning.ready_extraction("group-1").is_none());
        assert!(
            learning
                .candidate_from_extraction("group-1", prompt_id, 0)
                .is_none()
        );

        learning.finish_unknown_prompt("group-1", prompt_id, true);
        assert!(learning.is_candidate_ready("group-1"));
        let ready = learning.ready_extraction("group-1").unwrap();
        assert!(ready.window_id > prompt_id);
        assert_eq!(ready.answers.len(), WINDOW_MESSAGES);
        assert_eq!(ready.answers[0].message_id.as_ref(), "a0");
    }

    #[test]
    fn same_second_answers_need_both_post_open_ingress_and_source_time() {
        let learning = GroupLearning::default();
        let unknown = event(
            GroupEventKind::GroupAtMessageCreate,
            "q1",
            "asker",
            "question",
        );
        assert!(learning.open_unknown_window(&unknown, "question"));
        let opened_at = Instant::now() - Duration::from_secs(2);
        let window_second = 1_767_225_600;
        let opened_wall_at = DateTime::from_timestamp(window_second, 500_000_000).unwrap();
        {
            let mut state = learning.0.lock().unwrap();
            let window = state.windows.get_mut("group-1").unwrap();
            window.opened_at = opened_at;
            window.opened_wall_at = opened_wall_at;
        }

        let received_before = opened_at - Duration::from_millis(100);
        let received_after = opened_at + Duration::from_millis(100);
        for (id, nanos, received_at) in [
            ("queued", 600_000_000, received_before),
            ("late", 400_000_000, received_after),
            ("seconds-only", 0, received_after),
            ("exact-open", 500_000_000, received_after),
            ("after", 600_000_000, received_after),
        ] {
            let mut answer = event(GroupEventKind::GroupMessageCreate, id, "answerer", id);
            set_timing(
                &mut answer,
                DateTime::from_timestamp(window_second, nanos).unwrap(),
                received_at,
            );
            assert!(learning.observe(&answer));
        }

        let state = learning.0.lock().unwrap();
        assert_eq!(state.groups["group-1"].len(), 5);
        let answers = &state.windows["group-1"].answers;
        assert_eq!(answers.len(), 1);
        assert_eq!(answers[0].message_id.as_ref(), "after");
    }

    #[test]
    fn extraction_lease_keeps_all_sources_until_store_commit() {
        let learning = GroupLearning::default();
        let unknown = event(
            GroupEventKind::GroupAtMessageCreate,
            "q1",
            "asker",
            "question",
        );
        assert!(learning.open_unknown_window(&unknown, "question"));
        let opened_wall_at = learning.0.lock().unwrap().windows["group-1"].opened_wall_at;
        let sent_after_open = opened_wall_at + chrono::TimeDelta::milliseconds(1);
        for i in 0..WINDOW_MESSAGES {
            let mut answer = event(
                GroupEventKind::GroupMessageCreate,
                &format!("a{i}"),
                if i % 2 == 0 {
                    "answerer-a"
                } else {
                    "answerer-b"
                },
                "answer",
            );
            set_timing(&mut answer, sent_after_open, Instant::now());
            assert!(learning.observe(&answer));
        }
        let ready = learning
            .ready_extraction("group-1")
            .expect("window is ready");
        assert_eq!(ready.answers.len(), WINDOW_MESSAGES);
        let last_id = format!("a{}", WINDOW_MESSAGES - 1);
        assert_eq!(
            ready.latest_source.unwrap().message_id.as_ref(),
            last_id.as_str()
        );
        assert!(learning.ready_extraction("group-1").is_none());
        let candidate = learning
            .candidate_from_extraction("group-1", ready.window_id, 0)
            .expect("selected source produces a candidate");
        assert_eq!(candidate.answer, "answer");
        assert_eq!(candidate.answer_message_ids, ["a0"]);
        assert_eq!(candidate.answerer_openids, ["answerer-a"]);
        assert!(
            learning
                .candidate_from_extraction("group-1", ready.window_id, ready.answers.len())
                .is_none()
        );
        assert!(learning.abort_extraction("group-1", ready.window_id));
        let retry = learning
            .ready_extraction("group-1")
            .expect("lease was released");
        assert!(learning.finish_window("group-1", retry.window_id));
        assert!(learning.ready_extraction("group-1").is_none());
    }

    #[test]
    fn capacity_eviction_preserves_recently_active_old_window() {
        let learning = GroupLearning::default();
        for (group, id) in [("old-window", "q-old"), ("inactive-window", "q-inactive")] {
            assert!(
                learning
                    .begin_unknown_prompt(
                        &event_in_group(
                            group,
                            GroupEventKind::GroupAtMessageCreate,
                            id,
                            "asker",
                            "question"
                        ),
                        "question"
                    )
                    .is_some()
            );
        }
        for index in 0..ACTIVE_GROUPS - 2 {
            let group = format!("window-{index}");
            let message = format!("q-{index}");
            assert!(
                learning
                    .begin_unknown_prompt(
                        &event_in_group(
                            &group,
                            GroupEventKind::GroupAtMessageCreate,
                            &message,
                            "asker",
                            "question"
                        ),
                        "question"
                    )
                    .is_some()
            );
        }

        let baseline = Instant::now();
        let old_opened_at = baseline - Duration::from_secs(30);
        let inactive_at = old_opened_at + Duration::from_secs(10);
        let mut state = learning.0.lock().unwrap();
        state
            .last_active
            .values_mut()
            .for_each(|last| *last = baseline);
        state.windows.get_mut("old-window").unwrap().opened_at = old_opened_at;
        state.last_active.insert("old-window".into(), old_opened_at);
        state
            .last_active
            .insert("inactive-window".into(), inactive_at);
        drop(state);
        assert!(old_opened_at < inactive_at);

        assert!(learning.observe(&event_in_group(
            "old-window",
            GroupEventKind::GroupMessageCreate,
            "recent-answer",
            "answerer",
            "answer"
        )));
        assert!(learning.0.lock().unwrap().last_active["old-window"] > inactive_at);

        assert!(
            learning
                .begin_unknown_prompt(
                    &event_in_group(
                        "new-window",
                        GroupEventKind::GroupAtMessageCreate,
                        "q-new",
                        "asker",
                        "question"
                    ),
                    "question"
                )
                .is_some()
        );

        let state = learning.0.lock().unwrap();
        assert!(state.windows.contains_key("old-window"));
        assert!(!state.windows.contains_key("inactive-window"));
        assert!(state.windows.contains_key("new-window"));
        assert_eq!(active_groups(&state), ACTIVE_GROUPS);
    }

    #[test]
    fn capacity_eviction_handles_window_only_groups_at_the_limit() {
        let learning = GroupLearning::default();
        for index in 0..ACTIVE_GROUPS {
            let group = format!("window-{index}");
            let message = format!("q-{index}");
            assert!(
                learning
                    .begin_unknown_prompt(
                        &event_in_group(
                            &group,
                            GroupEventKind::GroupAtMessageCreate,
                            &message,
                            "asker",
                            "question"
                        ),
                        "question"
                    )
                    .is_some()
            );
        }
        {
            let mut state = learning.0.lock().unwrap();
            assert!(state.groups.is_empty());
            let at = Instant::now();
            state.last_active.values_mut().for_each(|last| *last = at);
            state
                .last_active
                .insert("window-0".into(), at - Duration::from_secs(1));
        }

        assert!(
            learning
                .begin_unknown_prompt(
                    &event_in_group(
                        "window-new",
                        GroupEventKind::GroupAtMessageCreate,
                        "q-new",
                        "asker",
                        "question"
                    ),
                    "question"
                )
                .is_some()
        );

        let state = learning.0.lock().unwrap();
        assert!(!state.windows.contains_key("window-0"));
        assert!(state.windows.contains_key("window-new"));
        assert_eq!(active_groups(&state), ACTIVE_GROUPS);
    }

    #[test]
    fn capacity_eviction_handles_ring_only_groups_at_the_limit() {
        let learning = GroupLearning::default();
        for index in 0..ACTIVE_GROUPS {
            let group = format!("ring-{index}");
            let message = format!("m-{index}");
            assert!(learning.observe(&event_in_group(
                &group,
                GroupEventKind::GroupMessageCreate,
                &message,
                "member",
                "message"
            )));
        }
        {
            let mut state = learning.0.lock().unwrap();
            assert!(state.windows.is_empty());
            let at = Instant::now();
            state.last_active.values_mut().for_each(|last| *last = at);
            state
                .last_active
                .insert("ring-0".into(), at - Duration::from_secs(1));
        }

        assert!(learning.observe(&event_in_group(
            "ring-new",
            GroupEventKind::GroupMessageCreate,
            "m-new",
            "member",
            "message"
        )));

        let state = learning.0.lock().unwrap();
        assert!(!state.groups.contains_key("ring-0"));
        assert!(state.groups.contains_key("ring-new"));
        assert_eq!(active_groups(&state), ACTIVE_GROUPS);
    }
}
