use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::time::Instant;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Channel {
    Onebot,
    Official,
    Panel,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Scene {
    Private,
    Group,
    Guild,
    GuildDm,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Attachment {
    pub kind: String,
    pub url: String,
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub sticker: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Event {
    pub id: String,
    pub channel: Channel,
    pub scene: Scene,
    pub target: String,
    pub sender: String,
    #[serde(default)]
    pub sender_name: String,
    pub text: String,
    pub mentioned: bool,
    pub timestamp: i64,
    #[serde(default)]
    pub attachments: Vec<Attachment>,
    #[serde(default)]
    pub reply_to: Option<String>,
    #[serde(default)]
    pub proactive: bool,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum GroupEventKind {
    GroupMessageCreate,
    GroupAtMessageCreate,
}

impl GroupEventKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::GroupMessageCreate => "GROUP_MESSAGE_CREATE",
            Self::GroupAtMessageCreate => "GROUP_AT_MESSAGE_CREATE",
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum GroupRole {
    Member,
    Admin,
    Owner,
    Unknown,
}

impl GroupRole {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Member => "member",
            Self::Admin => "admin",
            Self::Owner => "owner",
            Self::Unknown => "unknown",
        }
    }
}

#[derive(Debug, Default, Clone, Copy, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum OfficialConnectionState {
    #[default]
    Unknown,
    Disabled,
    Connecting,
    Connected,
    Disconnected,
    WebhookObserved,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct OfficialGroupEvent {
    pub message_id: String,
    pub dispatch_sequence: Option<u64>,
    pub event_kind: GroupEventKind,
    pub group_openid: String,
    pub member_openid: String,
    pub role: GroupRole,
    pub timestamp: i64,
    #[serde(skip)]
    pub(crate) timing: Option<OfficialGroupTiming>,
    pub text: String,
    pub mentions_bot: bool,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum OfficialMemberEventKind {
    GroupMemberAdd,
    GroupMemberRemove,
    GroupJoinRequest,
}

impl OfficialMemberEventKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::GroupMemberAdd => "GROUP_MEMBER_ADD",
            Self::GroupMemberRemove => "GROUP_MEMBER_REMOVE",
            Self::GroupJoinRequest => "GROUP_JOIN_REQUEST",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct OfficialMemberEvent {
    pub dispatch_sequence: Option<u64>,
    pub event_kind: OfficialMemberEventKind,
    pub group_openid: String,
    pub member_openid: String,
    pub operator_openid: Option<String>,
    pub join_request_id: Option<String>,
    pub timestamp: i64,
}

impl OfficialMemberEvent {
    pub fn dedupe_key(&self) -> String {
        format!(
            "{}:{}:{}:{}",
            self.group_openid,
            self.event_kind.as_str(),
            self.member_openid,
            self.timestamp
        )
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct OfficialGroupTiming {
    /// Full precision of the authenticated QQ payload, for answer provenance.
    pub sent_at: DateTime<Utc>,
    /// Local monotonic time recorded before any dispatch or ingress queue.
    pub received_at: Instant,
}

impl Event {
    pub fn session(&self) -> String {
        session_key(&self.channel, &self.scene, &self.target)
    }

    pub fn shard(&self, workers: usize) -> usize {
        let hash = Sha256::digest(self.session().as_bytes());
        u32::from_be_bytes([hash[0], hash[1], hash[2], hash[3]]) as usize % workers
    }

    pub fn is_private(&self) -> bool {
        matches!(self.scene, Scene::Private | Scene::GuildDm)
    }
}

pub fn session_key(channel: &Channel, scene: &Scene, target: &str) -> String {
    // IDs remain opaque; official openids must never be equated to QQ numbers.
    serde_json::to_string(&(channel, scene, target)).unwrap_or_default()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Reply {
    pub text: String,
    #[serde(default)]
    pub voice: bool,
    #[serde(default)]
    pub sticker: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Trace {
    pub session: String,
    pub kind: String,
    pub detail: String,
    pub timestamp: i64,
}

pub fn now() -> i64 {
    chrono::Utc::now().timestamp()
}

pub fn truncate(s: &str, chars: usize) -> String {
    s.chars().take(chars).collect()
}

pub fn chunks(text: &str, max: usize, count: usize) -> Vec<String> {
    let chars: Vec<_> = text.chars().collect();
    if chars.is_empty() {
        return vec![];
    }
    chars
        .chunks(max.max(1))
        .take(count)
        .map(|s| s.iter().collect())
        .collect()
}
