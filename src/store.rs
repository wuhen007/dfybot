use crate::{
    config::Permission,
    types::{Event, Trace, now, truncate},
};
use anyhow::{Context, Result};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use std::{
    collections::{HashMap, HashSet},
    path::Path,
    sync::{Arc, Mutex},
};

pub const LATEST_SCHEMA_VERSION: i64 = 7;
pub(crate) const MAX_KNOWLEDGE_ARCHIVE_BYTES: usize = 10 * 1024 * 1024;
const MAX_KNOWLEDGE_CANDIDATES: usize = 100;
const MAX_KNOWLEDGE_QUERY_TERMS: usize = 64;
const MAX_MODERATION_PRUNE_BATCH: usize = 500;
const CONFIRMATION_RETENTION_SECS: i64 = 86_400;
const MODERATION_AUDIT_RETENTION_SECS: i64 = 365 * 86_400;

#[derive(Clone)]
pub struct Store(Arc<Mutex<Connection>>);

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Message {
    pub role: String,
    pub content: String,
    pub sender: String,
    pub timestamp: i64,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Memory {
    pub id: i64,
    pub session: String,
    pub kind: MemoryKind,
    pub subject: String,
    pub text: String,
    pub importance: u8,
    pub updated_at: i64,
}
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum MemoryKind {
    Fact,
    Profile,
    Experience,
    Style,
}

impl MemoryKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Fact => "fact",
            Self::Profile => "profile",
            Self::Experience => "experience",
            Self::Style => "style",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MemoryDraft {
    pub session: String,
    pub kind: MemoryKind,
    pub subject: String,
    pub text: String,
    pub importance: u8,
}
#[derive(Debug, Clone, Serialize)]
pub struct Session {
    pub key: String,
    pub channel: String,
    pub scene: String,
    pub target: String,
    pub updated_at: i64,
    pub messages: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StoredModelProfile {
    pub id: String,
    pub label: String,
    pub protocol: String,
    pub base_url: String,
    pub model_id: String,
    pub timeout_secs: u64,
    pub max_tokens: u32,
    pub temperature: f32,
    pub capabilities_json: String,
    pub secret_ref: String,
    pub enabled: bool,
    pub updated_at: i64,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(tag = "kind", content = "group_openid", rename_all = "snake_case")]
pub enum KnowledgeScope {
    Group(String),
    Shared,
}

impl KnowledgeScope {
    pub(crate) fn valid_group_openid(id: &str) -> bool {
        !id.is_empty()
            && id.chars().count() <= 256
            && !id.chars().any(|ch| ch.is_whitespace() || ch.is_control())
    }

    pub fn db_parts(&self) -> (&'static str, Option<&str>) {
        match self {
            Self::Group(group) => ("group", Some(group)),
            Self::Shared => ("shared", None),
        }
    }
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum KnowledgeStatus {
    Approved,
    Disabled,
}
impl<'de> Deserialize<'de> for KnowledgeStatus {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let value = String::deserialize(deserializer)?;
        match value.as_str() {
            "approved" => Ok(Self::Approved),
            "disabled" => Ok(Self::Disabled),
            _ => Err(serde::de::Error::custom(
                "status must be approved or disabled",
            )),
        }
    }
}

impl KnowledgeStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Approved => "approved",
            Self::Disabled => "disabled",
        }
    }
}
impl Default for KnowledgeStatus {
    fn default() -> Self {
        Self::Approved
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct KnowledgeDraft {
    pub question: String,
    pub answer: String,
    pub scope: KnowledgeScope,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct KnowledgeImportDraft {
    pub question: String,
    pub answer: String,
    pub scope: KnowledgeScope,
    #[serde(default)]
    pub status: KnowledgeStatus,
}

impl<'de> Deserialize<'de> for KnowledgeScope {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        #[derive(Deserialize)]
        #[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
        enum WireScope {
            Shared {},
            Group { group_openid: String },
        }
        match WireScope::deserialize(deserializer)? {
            WireScope::Shared {} => Ok(Self::Shared),
            WireScope::Group { group_openid } => Ok(Self::Group(group_openid)),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct KnowledgeEntry {
    pub id: i64,
    pub question: String,
    pub answer: String,
    pub scope: KnowledgeScope,
    pub status: KnowledgeStatus,
    pub source_candidate_id: Option<i64>,
    pub source_message_ids: Vec<String>,
    pub created_at: i64,
    pub updated_at: i64,
    pub version: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct KnowledgeHit {
    pub entry: KnowledgeEntry,
    pub score: f32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LearningCandidateDraft {
    pub group_openid: String,
    pub questioner_openid: String,
    pub question: String,
    pub answer: String,
    pub question_message_id: String,
    pub answer_message_ids: Vec<String>,
    pub answerer_openids: Vec<String>,
}

#[derive(Debug, Clone)]
pub struct CandidateReview {
    pub candidate_id: i64,
    pub group_openid: String,
    pub operator_openid: String,
    pub operator_role: String,
    pub message_id: String,
    pub nonce_hash: String,
    pub approve: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CandidateReviewOutcome {
    Approved(i64),
    Rejected,
    Expired,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum CandidateStatus {
    Pending,
    Approved,
    Rejected,
    Expired,
}

impl CandidateStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Approved => "approved",
            Self::Rejected => "rejected",
            Self::Expired => "expired",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LearningCandidate {
    pub id: i64,
    pub group_openid: String,
    pub questioner_openid: String,
    pub question: String,
    pub answer: String,
    pub question_message_id: String,
    pub answer_message_ids: Vec<String>,
    pub answerer_openids: Vec<String>,
    pub status: CandidateStatus,
    pub version: i64,
    pub created_at: i64,
    pub expires_at: i64,
    pub reviewed_at: Option<i64>,
    pub reviewer_openid: Option<String>,
    pub reviewer_message_id: Option<String>,
    pub rejection_reason: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StoredGroupSettings {
    pub group_openid: String,
    pub learning_enabled: bool,
    pub moderation_enabled: bool,
    pub last_full_message_at: Option<i64>,
    pub recv_mode: Option<String>,
    pub capability_json: String,
    pub updated_at: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq, Eq)]
pub struct LearningErasureStats {
    pub deleted_candidates: usize,
    pub deleted_knowledge: usize,
    pub deleted_sources: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PendingConfirmation {
    pub id: i64,
    pub nonce_hash: String,
    pub group_openid: String,
    pub operator_openid: String,
    pub action: String,
    pub parameters_json: String,
    pub expires_at: i64,
    pub consumed_at: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ModerationAudit {
    pub id: i64,
    pub group_openid: String,
    pub operator_openid: String,
    pub operator_role: String,
    pub action: String,
    pub target_id: String,
    pub request_id: Option<String>,
    pub command_message_id: String,
    pub result: String,
    pub platform_error_code: Option<i64>,
    #[serde(default)]
    pub mute_minutes: Option<u32>,
    pub created_at: i64,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Settings {
    pub enabled: bool,
    pub dry_run: bool,
    pub persona: String,
    pub group_mode: String,
    pub voice_replies: bool,
    pub proactive: bool,
    pub context_messages: usize,
    pub awake_start: u32,
    pub awake_end: u32,
    pub utc_offset_hours: i32,
    pub proactive_interval_minutes: i64,
    pub proactive_sessions: Vec<String>,
    #[serde(default = "default_proactive_goals")]
    pub proactive_goals: Vec<String>,
    #[serde(default)]
    pub night_message: bool,
    #[serde(default = "default_night_hour")]
    pub night_message_hour: u32,
    pub group_keywords: Vec<String>,
    pub auto_memory: bool,
    pub memory_limit: usize,
    pub memory_recall: usize,
    pub cooldown_secs: i64,
}
fn default_proactive_goals() -> Vec<String> {
    vec![
        "问候主人，轻松开启一段对话".into(),
        "自然地接续最近聊过的话题".into(),
    ]
}
fn default_night_hour() -> u32 {
    22
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProactiveAction {
    Night,
    Goal(usize),
}

impl Store {
    pub fn open(path: &Path) -> Result<Self> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let mut db = Connection::open(path).context("open SQLite database")?;
        db.execute_batch(
            "PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL; PRAGMA foreign_keys=ON;",
        )?;
        migrate_schema(&mut db)?;
        Ok(Self(Arc::new(Mutex::new(db))))
    }
    pub fn backup(&self) -> Result<Vec<u8>> {
        let source = self.db();
        let mut target = Connection::open_in_memory()?;
        rusqlite::backup::Backup::new(&source, &mut target)?.run_to_completion(
            64,
            std::time::Duration::from_millis(20),
            None,
        )?;
        Ok(target.serialize(rusqlite::DatabaseName::Main)?.to_vec())
    }
    pub fn restore(&self, path: &Path) -> Result<()> {
        let source = Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .context("open backup database read-only")?;
        let mut candidate = Connection::open_in_memory()?;
        rusqlite::backup::Backup::new(&source, &mut candidate)?.run_to_completion(
            64,
            std::time::Duration::from_millis(20),
            None,
        )?;
        migrate_schema(&mut candidate).context("validate backup database before restore")?;

        let mut target = self.db();
        let last_candidate_id: i64 = target.query_row(
            "SELECT last_id FROM learning_candidate_sequence WHERE id=1",
            [],
            |row| row.get(0),
        )?;
        let tx = candidate.transaction()?;
        tx.execute(
            "UPDATE learning_candidate_sequence SET last_id=MAX(last_id,?1) WHERE id=1",
            [last_candidate_id],
        )?;
        // A backup may contain any one-time code that has since been used.
        invalidate_all_confirmations(&tx)?;
        tx.commit()?;
        rusqlite::backup::Backup::new(&candidate, &mut target)?.run_to_completion(
            64,
            std::time::Duration::from_millis(20),
            None,
        )?;
        Ok(())
    }
    fn db(&self) -> std::sync::MutexGuard<'_, Connection> {
        self.0.lock().unwrap_or_else(|p| p.into_inner())
    }
    pub fn save_model_profile(&self, profile: &StoredModelProfile) -> Result<()> {
        let mut db = self.db();
        let tx = db.transaction()?;
        let existing_updated_at: Option<i64> = tx
            .query_row(
                "SELECT updated_at FROM model_profiles WHERE id=?1",
                [&profile.id],
                |row| row.get(0),
            )
            .optional()?;
        let existing = existing_updated_at.is_some();
        let count: i64 =
            tx.query_row("SELECT COUNT(*) FROM model_profiles", [], |row| row.get(0))?;
        if !existing && count >= 50 {
            anyhow::bail!("model profile capacity reached");
        }
        let updated_at = existing_updated_at.map_or(profile.updated_at, |previous| {
            profile.updated_at.max(previous.saturating_add(1))
        });
        tx.execute(
            "INSERT INTO model_profiles(id,label,protocol,base_url,model_id,timeout_secs,max_tokens,temperature,capabilities_json,secret_ref,enabled,updated_at)
             VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12)
             ON CONFLICT(id) DO UPDATE SET label=excluded.label,protocol=excluded.protocol,base_url=excluded.base_url,model_id=excluded.model_id,timeout_secs=excluded.timeout_secs,max_tokens=excluded.max_tokens,temperature=excluded.temperature,capabilities_json=excluded.capabilities_json,secret_ref=excluded.secret_ref,enabled=excluded.enabled,updated_at=excluded.updated_at",
            params![profile.id,profile.label,profile.protocol,profile.base_url,profile.model_id,profile.timeout_secs,profile.max_tokens,profile.temperature,profile.capabilities_json,profile.secret_ref,profile.enabled,updated_at],
        )?;
        tx.commit()?;
        Ok(())
    }
    pub fn update_model_profile_capabilities_if_unchanged(
        &self,
        profile_id: &str,
        expected_updated_at: i64,
        expected_base_url: &str,
        expected_model_id: &str,
        expected_secret_ref: &str,
        expected_capabilities_json: &str,
        new_capabilities_json: &str,
    ) -> Result<bool> {
        let updated_at = now().max(
            expected_updated_at
                .checked_add(1)
                .context("invalid model profile timestamp")?,
        );
        let mut db = self.db();
        let tx = db.transaction()?;
        let changed = tx.execute(
            "UPDATE model_profiles SET capabilities_json=?7,updated_at=?8
             WHERE id=?1 AND updated_at=?2 AND base_url=?3 AND model_id=?4 AND secret_ref=?5 AND capabilities_json=?6",
            params![profile_id,expected_updated_at,expected_base_url,expected_model_id,expected_secret_ref,expected_capabilities_json,new_capabilities_json,updated_at],
        )? == 1;
        tx.commit()?;
        Ok(changed)
    }
    pub fn model_profiles(&self) -> Result<Vec<StoredModelProfile>> {
        let db = self.db();
        let mut stmt = db.prepare(
            "SELECT id,label,protocol,base_url,model_id,timeout_secs,max_tokens,temperature,capabilities_json,secret_ref,enabled,updated_at FROM model_profiles ORDER BY updated_at DESC,id",
        )?;
        Ok(stmt
            .query_map([], |row| {
                Ok(StoredModelProfile {
                    id: row.get(0)?,
                    label: row.get(1)?,
                    protocol: row.get(2)?,
                    base_url: row.get(3)?,
                    model_id: row.get(4)?,
                    timeout_secs: row.get(5)?,
                    max_tokens: row.get(6)?,
                    temperature: row.get(7)?,
                    capabilities_json: row.get(8)?,
                    secret_ref: row.get(9)?,
                    enabled: row.get(10)?,
                    updated_at: row.get(11)?,
                })
            })?
            .collect::<rusqlite::Result<_>>()?)
    }
    pub fn active_model_profile_id(&self) -> Result<Option<String>> {
        Ok(self
            .db()
            .query_row(
                "SELECT active_profile_id FROM model_runtime_state WHERE id=1",
                [],
                |row| row.get(0),
            )
            .optional()?
            .flatten())
    }
    pub fn set_active_model_profile(&self, profile_id: Option<&str>) -> Result<()> {
        self.db().execute(
            "INSERT INTO model_runtime_state(id,active_profile_id,updated_at) VALUES(1,?1,?2)
             ON CONFLICT(id) DO UPDATE SET active_profile_id=excluded.active_profile_id,updated_at=excluded.updated_at",
            params![profile_id, now()],
        )?;
        Ok(())
    }
    pub fn delete_model_profile(&self, profile_id: &str) -> Result<bool> {
        let db = self.db();
        let tx = db.unchecked_transaction()?;
        let active: Option<String> = tx
            .query_row(
                "SELECT active_profile_id FROM model_runtime_state WHERE id=1",
                [],
                |row| row.get(0),
            )
            .optional()?
            .flatten();
        if active.as_deref() == Some(profile_id) {
            anyhow::bail!("the active model profile cannot be deleted");
        }
        let removed = tx.execute("DELETE FROM model_profiles WHERE id=?1", [profile_id])? == 1;
        tx.commit()?;
        Ok(removed)
    }
    pub fn set_group_settings(&self, settings: &StoredGroupSettings) -> Result<()> {
        let db = self.db();
        let tx = db.unchecked_transaction()?;
        tx.execute(
            "INSERT INTO group_registry(group_openid,first_seen_at,last_seen_at) VALUES(?1,?2,?2)
             ON CONFLICT(group_openid) DO UPDATE SET last_seen_at=excluded.last_seen_at",
            params![settings.group_openid, settings.updated_at],
        )?;
        tx.execute(
            "INSERT INTO group_settings(group_openid,learning_enabled,moderation_enabled,last_full_message_at,recv_mode,capability_json,updated_at)
             VALUES(?1,?2,?3,?4,?5,?6,?7)
             ON CONFLICT(group_openid) DO UPDATE SET learning_enabled=excluded.learning_enabled,moderation_enabled=excluded.moderation_enabled,last_full_message_at=excluded.last_full_message_at,recv_mode=excluded.recv_mode,capability_json=excluded.capability_json,updated_at=excluded.updated_at",
            params![settings.group_openid,settings.learning_enabled,settings.moderation_enabled,settings.last_full_message_at,settings.recv_mode,settings.capability_json,settings.updated_at],
        )?;
        tx.commit()?;
        Ok(())
    }
    pub fn group_settings(&self, group_openid: &str) -> Result<Option<StoredGroupSettings>> {
        Ok(self
            .db()
            .query_row(
                "SELECT group_openid,learning_enabled,moderation_enabled,last_full_message_at,recv_mode,capability_json,updated_at FROM group_settings WHERE group_openid=?1",
                [group_openid],
                |row| {
                    Ok(StoredGroupSettings {
                        group_openid: row.get(0)?,
                        learning_enabled: row.get(1)?,
                        moderation_enabled: row.get(2)?,
                        last_full_message_at: row.get(3)?,
                        recv_mode: row.get(4)?,
                        capability_json: row.get(5)?,
                        updated_at: row.get(6)?,
                    })
                },
            )
            .optional()?)
    }
    pub fn official_group_seen(&self, group_openid: &str) -> Result<bool> {
        Ok(self.db().query_row(
            "SELECT EXISTS(SELECT 1 FROM group_registry WHERE group_openid=?1)",
            [group_openid],
            |row| row.get(0),
        )?)
    }
    pub fn set_group_join_capability_checked(
        &self,
        group_openid: &str,
        status: &str,
        checked_at: i64,
    ) -> Result<()> {
        if !matches!(
            status,
            "available" | "unavailable" | "whitelist_unavailable"
        ) {
            anyhow::bail!("invalid group join-request capability status");
        }
        self.update_group_capabilities(group_openid, |capabilities| {
            capabilities.insert("join_requests".into(), serde_json::json!(status));
            capabilities.insert(
                "join_requests_checked_at".into(),
                serde_json::json!(checked_at),
            );
            if status != "whitelist_unavailable" {
                capabilities.remove("join_requests_error_code");
            }
        })
    }
    pub fn set_group_join_capability(
        &self,
        group_openid: &str,
        status: &str,
        checked_at: i64,
        error_code: Option<i64>,
    ) -> Result<()> {
        if !matches!(
            status,
            "available" | "unavailable" | "whitelist_unavailable"
        ) || checked_at <= 0
            || error_code.is_some_and(|code| !(0..=i32::MAX as i64).contains(&code))
            || (status == "available" && error_code.is_some())
        {
            anyhow::bail!("invalid group join-request capability snapshot");
        }
        self.update_group_capabilities(group_openid, |capabilities| {
            capabilities.insert("join_requests".into(), serde_json::json!(status));
            capabilities.insert(
                "join_requests_checked_at".into(),
                serde_json::json!(checked_at),
            );
            if let Some(code) = error_code {
                capabilities.insert("join_requests_error_code".into(), serde_json::json!(code));
            } else {
                capabilities.remove("join_requests_error_code");
            }
        })
    }
    pub fn set_group_join_capability_error(
        &self,
        group_openid: &str,
        error_code: Option<i64>,
    ) -> Result<()> {
        self.update_group_capabilities(group_openid, |capabilities| {
            if let Some(error_code) = error_code.filter(|code| (0..=i32::MAX as i64).contains(code))
            {
                capabilities.insert(
                    "join_requests_error_code".into(),
                    serde_json::json!(error_code),
                );
            } else {
                capabilities.remove("join_requests_error_code");
            }
        })
    }
    pub fn group_event_receipts_full(&self) -> Result<bool> {
        Ok(self.db().query_row(
            "SELECT COUNT(*)>=100000 FROM group_event_receipts",
            [],
            |row| row.get(0),
        )?)
    }
    pub fn group_pending_candidate_counts(&self) -> Result<HashMap<String, usize>> {
        let db = self.db();
        let mut stmt = db.prepare(
            "SELECT group_openid,COUNT(*) FROM learning_candidates WHERE status='pending' AND expires_at>?1 GROUP BY group_openid",
        )?;
        let rows = stmt.query_map([now()], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?))
        })?;
        let mut counts = HashMap::new();
        for row in rows {
            let (group, count) = row?;
            counts.insert(group, usize::try_from(count).unwrap_or(usize::MAX));
        }
        Ok(counts)
    }
    pub fn pending_learning_candidate_count(&self, group_openid: &str) -> Result<usize> {
        let count: i64 = self.db().query_row(
            "SELECT COUNT(*) FROM learning_candidates WHERE group_openid=?1 AND status='pending' AND expires_at>?2",
            params![group_openid,now()],
            |row| row.get(0),
        )?;
        Ok(usize::try_from(count).unwrap_or(usize::MAX))
    }
    /// Replaces QQ bot-state fields from one capability snapshot while keeping
    /// the independent join-request capability and the last known bot identity.
    pub fn update_group_qq_capability(
        &self,
        group_openid: &str,
        state: &serde_json::Value,
    ) -> Result<()> {
        let state = state
            .as_object()
            .context("QQ group capability state must be a JSON object")?;
        self.update_group_capabilities(group_openid, |capabilities| {
            for key in [
                "status",
                "member_role",
                "bot_member_role",
                "recv_msg_setting",
                "allow_proactive_msg",
                "joined_at",
                "checked_at",
                "error_code",
            ] {
                capabilities.remove(key);
            }
            for (key, value) in state {
                if key == "join_requests"
                    || (key == "member_openid" && value.as_str().is_none_or(str::is_empty))
                {
                    continue;
                }
                capabilities.insert(key.clone(), value.clone());
            }
        })
    }
    fn update_group_capabilities(
        &self,
        group_openid: &str,
        update: impl FnOnce(&mut serde_json::Map<String, serde_json::Value>),
    ) -> Result<()> {
        let mut db = self.db();
        let tx = db.transaction()?;
        let current: String = tx
            .query_row(
                "SELECT COALESCE(s.capability_json,'{}') FROM group_registry r
             LEFT JOIN group_settings s ON r.group_openid=s.group_openid WHERE r.group_openid=?1",
                [group_openid],
                |row| row.get(0),
            )
            .optional()?
            .context("cannot update capability for an unobserved official group")?;
        let mut capabilities = serde_json::from_str(&current).unwrap_or_default();
        update(&mut capabilities);
        tx.execute(
            "INSERT INTO group_settings(group_openid,capability_json,updated_at) VALUES(?1,?2,?3)
             ON CONFLICT(group_openid) DO UPDATE SET capability_json=excluded.capability_json,updated_at=excluded.updated_at",
            params![group_openid,serde_json::to_string(&capabilities)?,now()],
        )?;
        tx.commit()?;
        Ok(())
    }
    pub fn set_group_full_observation(
        &self,
        group_openid: &str,
        observed_at: i64,
        recv_mode: &str,
    ) -> Result<()> {
        if !matches!(recv_mode, "observed_full_event" | "not_observed") {
            anyhow::bail!("invalid full-message observation mode");
        }
        let mut db = self.db();
        let tx = db.transaction()?;
        let exists: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM group_registry WHERE group_openid=?1)",
            [group_openid],
            |row| row.get(0),
        )?;
        if !exists {
            anyhow::bail!("cannot update observation for an unobserved official group");
        }
        tx.execute(
            "INSERT INTO group_settings(group_openid,last_full_message_at,recv_mode,updated_at) VALUES(?1,?2,?3,?4)
             ON CONFLICT(group_openid) DO UPDATE SET last_full_message_at=excluded.last_full_message_at,recv_mode=excluded.recv_mode,updated_at=excluded.updated_at
             WHERE group_settings.last_full_message_at IS NULL OR group_settings.last_full_message_at<=excluded.last_full_message_at",
            params![group_openid,observed_at,recv_mode,now()],
        )?;
        tx.commit()?;
        Ok(())
    }
    pub fn set_group_feature_enabled(
        &self,
        group_openid: &str,
        learning: bool,
        enabled: bool,
    ) -> Result<()> {
        let mut db = self.db();
        let tx = db.transaction()?;
        let exists: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM group_registry WHERE group_openid=?1)",
            [group_openid],
            |row| row.get(0),
        )?;
        if !exists {
            anyhow::bail!("cannot update settings for an unobserved official group");
        }
        let at = now();
        let feature = if learning {
            "learning_enabled"
        } else {
            "moderation_enabled"
        };
        tx.execute(
            &format!("INSERT INTO group_settings(group_openid,{feature},updated_at) VALUES(?1,?2,?3) ON CONFLICT(group_openid) DO UPDATE SET {feature}=excluded.{feature},updated_at=excluded.updated_at"),
            params![group_openid,enabled,at],
        )?;
        if !learning && !enabled {
            tx.execute(
                "UPDATE pending_confirmations SET consumed_at=?2 WHERE group_openid=?1 AND action IN ('mute','remove','approve_join','reject_join') AND consumed_at IS NULL AND expires_at>?2",
                params![group_openid,at],
            )?;
        }
        tx.commit()?;
        Ok(())
    }
    pub fn groups_with_settings_page(
        &self,
        cursor: Option<&str>,
        limit: usize,
    ) -> Result<(Vec<StoredGroupSettings>, Option<String>)> {
        let page_size = limit.clamp(1, 100);
        let db = self.db();
        let mut stmt = db.prepare(
            "SELECT r.group_openid,COALESCE(s.learning_enabled,0),COALESCE(s.moderation_enabled,0),s.last_full_message_at,s.recv_mode,COALESCE(s.capability_json,'{}'),COALESCE(s.updated_at,r.last_seen_at)
             FROM group_registry r LEFT JOIN group_settings s ON s.group_openid=r.group_openid
             WHERE (?1 IS NULL OR r.group_openid>?1)
             ORDER BY r.group_openid LIMIT ?2",
        )?;
        let mut groups = stmt
            .query_map(rusqlite::params![cursor, (page_size + 1) as i64], |row| {
                Ok(StoredGroupSettings {
                    group_openid: row.get(0)?,
                    learning_enabled: row.get(1)?,
                    moderation_enabled: row.get(2)?,
                    last_full_message_at: row.get(3)?,
                    recv_mode: row.get(4)?,
                    capability_json: row.get(5)?,
                    updated_at: row.get(6)?,
                })
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        let has_more = groups.len() > page_size;
        groups.truncate(page_size);
        let next_cursor = has_more
            .then(|| groups.last().map(|group| group.group_openid.clone()))
            .flatten();
        Ok((groups, next_cursor))
    }
    pub fn claim_group_event_receipt(
        &self,
        event_key: &str,
        group_openid: &str,
        message_id: &str,
        event_kind: &str,
        expires_at: i64,
    ) -> Result<bool> {
        let mut db = self.db();
        let tx = db.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let at = now();
        tx.execute(
            "DELETE FROM group_event_receipts WHERE event_key IN (SELECT event_key FROM group_event_receipts WHERE expires_at<=?1 ORDER BY expires_at LIMIT 500)",
            [at],
        )?;
        let existing: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM group_event_receipts WHERE event_key=?1)",
            [event_key],
            |row| row.get(0),
        )?;
        if existing {
            tx.commit()?;
            return Ok(false);
        }
        let count: i64 = tx.query_row("SELECT COUNT(*) FROM group_event_receipts", [], |row| {
            row.get(0)
        })?;
        if count >= 100_000 {
            anyhow::bail!("group event receipt capacity reached");
        }
        let claimed = tx.execute(
            "INSERT OR IGNORE INTO group_event_receipts(event_key,group_openid,message_id,event_kind,expires_at) VALUES(?1,?2,?3,?4,?5)",
            params![event_key,group_openid,message_id,event_kind,expires_at],
        )? == 1;
        tx.commit()?;
        Ok(claimed)
    }
    pub fn claim_official_command(&self, group_openid: &str, message_id: &str) -> Result<bool> {
        let key = format!("official-command:{group_openid}:{message_id}");
        let mut db = self.db();
        let tx = db.transaction()?;
        let at = now();
        tx.execute(
            "DELETE FROM received_events WHERE event_key LIKE 'official-command:%' AND created_at<=?1",
            [at - 86400],
        )?;
        let exists: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM received_events WHERE event_key=?1)",
            [&key],
            |row| row.get(0),
        )?;
        if exists {
            tx.commit()?;
            return Ok(false);
        }
        let count: i64 = tx.query_row(
            "SELECT COUNT(*) FROM received_events WHERE event_key LIKE 'official-command:%'",
            [],
            |row| row.get(0),
        )?;
        if count >= 100_000 {
            anyhow::bail!("official command receipt capacity reached");
        }
        let claimed = tx.execute(
            "INSERT OR IGNORE INTO received_events(event_key,created_at) VALUES(?1,?2)",
            params![key, at],
        )? == 1;
        tx.commit()?;
        Ok(claimed)
    }
    pub fn record_official_group_message(
        &self,
        group_openid: &str,
        message_id: &str,
        member_openid: &str,
        member_role: &str,
        created_at: i64,
    ) -> Result<()> {
        if group_openid.is_empty()
            || message_id.is_empty()
            || (!member_role.eq("bot") && member_openid.is_empty())
            || !matches!(
                member_role,
                "member" | "admin" | "owner" | "unknown" | "bot"
            )
        {
            anyhow::bail!("invalid official group message identity");
        }
        let mut db = self.db();
        let tx = db.transaction()?;
        tx.execute(
            "DELETE FROM official_group_messages WHERE created_at<?1",
            [now() - 86400],
        )?;
        tx.execute(
            "INSERT INTO group_registry(group_openid,first_seen_at,last_seen_at) VALUES(?1,?2,?2)
             ON CONFLICT(group_openid) DO UPDATE SET last_seen_at=MAX(group_registry.last_seen_at,excluded.last_seen_at)",
            params![group_openid,created_at],
        )?;
        tx.execute(
            "INSERT INTO official_group_messages(group_openid,message_id,member_openid,member_role,created_at) VALUES(?1,?2,?3,?4,?5)
             ON CONFLICT(group_openid,message_id) DO UPDATE SET member_openid=CASE WHEN excluded.created_at>=official_group_messages.created_at THEN excluded.member_openid ELSE official_group_messages.member_openid END,member_role=CASE WHEN excluded.created_at>=official_group_messages.created_at THEN excluded.member_role ELSE official_group_messages.member_role END,created_at=MAX(official_group_messages.created_at,excluded.created_at)",
            params![group_openid,message_id,member_openid,member_role,created_at],
        )?;
        let count: i64 =
            tx.query_row("SELECT COUNT(*) FROM official_group_messages", [], |row| {
                row.get(0)
            })?;
        if count > 100_000 {
            tx.execute(
                "DELETE FROM official_group_messages WHERE (group_openid,message_id) IN (SELECT group_openid,message_id FROM official_group_messages ORDER BY created_at LIMIT ?1)",
                [count - 100_000],
            )?;
        }
        tx.commit()?;
        Ok(())
    }
    pub fn official_group_message(
        &self,
        group_openid: &str,
        message_id: &str,
    ) -> Result<Option<(String, String, i64)>> {
        Ok(self.db().query_row(
            "SELECT member_openid,member_role,created_at FROM official_group_messages WHERE group_openid=?1 AND message_id=?2",
            params![group_openid,message_id],
            |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?)),
        ).optional()?)
    }
    pub fn official_group_member_role(
        &self,
        group_openid: &str,
        member_openid: &str,
    ) -> Result<Option<String>> {
        Ok(self.db().query_row(
            "SELECT member_role FROM official_group_messages WHERE group_openid=?1 AND member_openid=?2 ORDER BY created_at DESC,message_id DESC LIMIT 1",
            params![group_openid,member_openid],
            |row| row.get(0),
        ).optional()?)
    }
    pub fn official_group_member_role_recent(
        &self,
        group_openid: &str,
        member_openid: &str,
        since: i64,
    ) -> Result<Option<String>> {
        Ok(self.db().query_row(
            "SELECT member_role FROM official_group_messages WHERE group_openid=?1 AND member_openid=?2 AND created_at>=?3 ORDER BY created_at DESC,message_id DESC LIMIT 1",
            params![group_openid,member_openid,since],
            |row| row.get(0),
        ).optional()?)
    }
    pub fn prune_group_event_receipts(&self, limit: usize) -> Result<usize> {
        Ok(self.db().execute(
            "DELETE FROM group_event_receipts WHERE event_key IN (SELECT event_key FROM group_event_receipts WHERE expires_at<=?1 ORDER BY expires_at LIMIT ?2)",
            params![now(),limit.clamp(1, 10_000) as i64],
        )?)
    }
    pub fn reserve_official_replies(
        &self,
        scope: &str,
        target: &str,
        message_id: &str,
        expires_at: i64,
        max_replies: usize,
        count: usize,
    ) -> Result<u64> {
        let at = now();
        let valid_scope = matches!(scope, "group" | "c2c");
        if !valid_scope
            || target.is_empty()
            || target.len() > 256
            || message_id.is_empty()
            || message_id.len() > 512
            || expires_at <= at
            || expires_at > at + 3600
            || !(1..=5).contains(&max_replies)
            || count == 0
            || count > max_replies
        {
            anyhow::bail!("invalid official reply reservation");
        }

        const MAX_REPLY_SEQUENCE_ROWS: i64 = 100_000;
        const EXPIRED_REPLY_PRUNE_BATCH: i64 = 500;
        let mut db = self.db();
        let tx = db.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let existing: Option<(i64, i64)> = tx
            .query_row(
                "SELECT reserved_count,expires_at FROM official_reply_sequences WHERE scope=?1 AND target=?2 AND message_id=?3",
                params![scope,target,message_id],
                |row| Ok((row.get(0)?,row.get(1)?)),
            )
            .optional()?;
        let used = if let Some((used, stored_expiry)) = existing {
            if expires_at != stored_expiry
                || stored_expiry <= at
                || !(0..=max_replies as i64).contains(&used)
                || used + count as i64 > max_replies as i64
            {
                anyhow::bail!("official passive reply limit reached for source message");
            }
            used
        } else {
            tx.execute(
                "DELETE FROM official_reply_sequences WHERE (scope,target,message_id) IN (
                     SELECT scope,target,message_id FROM official_reply_sequences
                     WHERE expires_at<=?1 ORDER BY expires_at LIMIT ?2
                 )",
                params![at, EXPIRED_REPLY_PRUNE_BATCH],
            )?;
            let stored_rows: i64 =
                tx.query_row("SELECT COUNT(*) FROM official_reply_sequences", [], |row| {
                    row.get(0)
                })?;
            if stored_rows >= MAX_REPLY_SEQUENCE_ROWS {
                anyhow::bail!("official reply reservation capacity reached");
            }
            0
        };
        let first = u64::try_from(used + 1)?;
        let reserved_count = used + count as i64;
        tx.execute(
            "INSERT INTO official_reply_sequences(scope,target,message_id,reserved_count,expires_at)
             VALUES(?1,?2,?3,?4,?5)
             ON CONFLICT(scope,target,message_id) DO UPDATE SET reserved_count=excluded.reserved_count",
            params![scope,target,message_id,reserved_count,expires_at],
        )?;
        tx.commit()?;
        Ok(first)
    }
    pub fn prune_official_reply_sequences(&self, limit: usize) -> Result<usize> {
        Ok(self.db().execute(
            "DELETE FROM official_reply_sequences WHERE (scope,target,message_id) IN (
                 SELECT scope,target,message_id FROM official_reply_sequences
                 WHERE expires_at<=?1 ORDER BY expires_at LIMIT ?2
             )",
            params![now(), limit.clamp(1, 10_000) as i64],
        )?)
    }
    pub fn save_knowledge(&self, draft: &KnowledgeDraft) -> Result<i64> {
        let question = draft.question.trim();
        let answer = draft.answer.trim();
        if question.is_empty()
            || question.chars().count() > 1000
            || answer.is_empty()
            || answer.chars().count() > 4000
        {
            anyhow::bail!("knowledge question or answer is outside the allowed length");
        }
        let normalized = normalize_knowledge_question(question);
        if normalized.is_empty() {
            anyhow::bail!("knowledge question is empty after normalization");
        }
        if let KnowledgeScope::Group(group) = &draft.scope {
            if !KnowledgeScope::valid_group_openid(group) {
                anyhow::bail!("knowledge group scope is invalid");
            }
        }
        let (scope_kind, group_openid) = draft.scope.db_parts();
        let mut db = self.db();
        let tx = db.transaction()?;
        let scoped: i64 = tx.query_row(
            "SELECT COUNT(*) FROM knowledge WHERE scope_kind=?1 AND group_openid IS ?2",
            params![scope_kind, group_openid],
            |row| row.get(0),
        )?;
        let total: i64 = tx.query_row("SELECT COUNT(*) FROM knowledge", [], |row| row.get(0))?;
        if scoped >= 5_000 || total >= 20_000 {
            anyhow::bail!("knowledge capacity reached for this scope");
        }
        let at = now();
        tx.execute(
            "INSERT INTO knowledge(scope_kind,group_openid,question,answer,normalized_question,status,created_at,updated_at,version)
             VALUES(?1,?2,?3,?4,?5,'approved',?6,?6,1)",
            params![scope_kind,group_openid,question,answer,normalized,at],
        ).map_err(|_| anyhow::anyhow!("knowledge duplicate conflict: question already exists in this scope"))?;
        let id = tx.last_insert_rowid();
        sync_knowledge_fts(&tx, id, question, answer, true)?;
        tx.commit()?;
        Ok(id)
    }
    pub fn import_knowledge(&self, drafts: &[KnowledgeImportDraft]) -> Result<Vec<i64>> {
        if drafts.len() > 5_000 {
            anyhow::bail!("knowledge import exceeds 5000 entries");
        }

        let mut prepared = Vec::with_capacity(drafts.len());
        let mut identities = HashSet::new();
        let mut per_scope = std::collections::HashMap::<(String, Option<String>), usize>::new();
        for (index, draft) in drafts.iter().enumerate() {
            let question = draft.question.trim();
            let answer = draft.answer.trim();
            if question.is_empty() || question.chars().count() > 1000 {
                anyhow::bail!(
                    "entry {} field question is outside allowed length",
                    index + 1
                );
            }
            if answer.is_empty() || answer.chars().count() > 4000 {
                anyhow::bail!("entry {} field answer is outside allowed length", index + 1);
            }
            if let KnowledgeScope::Group(group) = &draft.scope {
                if !KnowledgeScope::valid_group_openid(group) {
                    anyhow::bail!("entry {} field scope.group_openid is invalid", index + 1);
                }
            }
            if !matches!(
                draft.status,
                KnowledgeStatus::Approved | KnowledgeStatus::Disabled
            ) {
                anyhow::bail!("entry {} field status is invalid", index + 1);
            }
            let (kind, group) = draft.scope.db_parts();
            let normalized = normalize_knowledge_question(question);
            if normalized.is_empty() {
                anyhow::bail!(
                    "entry {} field question is empty after normalization",
                    index + 1
                );
            }
            let key = (
                kind.to_owned(),
                group.map(str::to_owned),
                normalized.clone(),
            );
            if !identities.insert(key) {
                anyhow::bail!(
                    "entry {} field question duplicate conflict with an earlier import entry",
                    index + 1
                );
            }
            *per_scope
                .entry((kind.to_owned(), group.map(str::to_owned)))
                .or_default() += 1;
            prepared.push((
                index + 1,
                kind.to_owned(),
                group.map(str::to_owned),
                question.to_owned(),
                answer.to_owned(),
                normalized,
                draft.status.clone(),
            ));
        }

        if drafts.is_empty() {
            return Ok(Vec::new());
        }

        let mut db = self.db();
        let tx = db.transaction()?;
        let total: i64 = tx.query_row("SELECT COUNT(*) FROM knowledge", [], |row| row.get(0))?;
        if total as usize + drafts.len() > 20_000 {
            anyhow::bail!("knowledge import exceeds global capacity");
        }
        for ((kind, group), incoming) in per_scope {
            let existing: i64 = tx.query_row(
                "SELECT COUNT(*) FROM knowledge WHERE scope_kind=?1 AND group_openid IS ?2",
                params![kind, group],
                |row| row.get(0),
            )?;
            if existing as usize + incoming > 5_000 {
                anyhow::bail!("knowledge import exceeds scope capacity");
            }
        }

        let at = now();
        let mut ids = Vec::with_capacity(prepared.len());
        for (index, kind, group, question, answer, normalized, status) in prepared {
            let exists: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM knowledge WHERE scope_kind=?1 AND group_openid IS ?2 AND normalized_question=?3)",
                params![kind,group,normalized],
                |row| row.get(0),
            )?;
            if exists {
                anyhow::bail!(
                    "entry {index} field question duplicate conflict with existing knowledge"
                );
            }
            tx.execute(
                "INSERT INTO knowledge(scope_kind,group_openid,question,answer,normalized_question,status,created_at,updated_at,version) VALUES(?1,?2,?3,?4,?5,?6,?7,?7,1)",
                params![kind,group,question,answer,normalized,status.as_str(),at],
            ).map_err(|_| anyhow::anyhow!("entry {index} field question duplicate conflict with existing knowledge"))?;
            let id = tx.last_insert_rowid();
            sync_knowledge_fts(
                &tx,
                id,
                &question,
                &answer,
                status == KnowledgeStatus::Approved,
            )?;
            ids.push(id);
        }
        tx.commit()?;
        Ok(ids)
    }
    pub fn knowledge(&self, id: i64) -> Result<Option<KnowledgeEntry>> {
        Ok(self
            .db()
            .query_row(
                "SELECT id,scope_kind,group_openid,question,answer,status,source_candidate_id,source_message_ids_json,created_at,updated_at,version FROM knowledge WHERE id=?1",
                [id],
                read_knowledge,
            )
            .optional()?)
    }
    pub fn list_knowledge(
        &self,
        scope: Option<&KnowledgeScope>,
        query: &str,
        status: Option<KnowledgeStatus>,
        limit: usize,
        offset: usize,
    ) -> Result<Vec<KnowledgeEntry>> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let db = self.db();
        let status = status.map(|value| value.as_str().to_owned());
        let (kind, group) = scope.map(KnowledgeScope::db_parts).unwrap_or(("", None));
        let mut stmt = db.prepare(
            "SELECT id,scope_kind,group_openid,question,answer,status,source_candidate_id,source_message_ids_json,created_at,updated_at,version FROM knowledge
             WHERE (?1='' OR (scope_kind=?1 AND group_openid IS ?2)) AND (?3='' OR instr(lower(question||' '||answer),lower(?3))>0) AND (?4 IS NULL OR status=?4)
             ORDER BY updated_at DESC,id DESC LIMIT ?5 OFFSET ?6",
        )?;
        Ok(stmt
            .query_map(
                params![
                    kind,
                    group,
                    truncate(query, 256),
                    status,
                    limit.clamp(1, 500) as i64,
                    offset as i64
                ],
                read_knowledge,
            )?
            .collect::<rusqlite::Result<_>>()?)
    }
    pub fn export_knowledge_json(&self, scope: Option<&KnowledgeScope>) -> Result<Vec<u8>> {
        let db = self.db();
        let (kind, group) = scope.map(KnowledgeScope::db_parts).unwrap_or(("", None));
        let mut stmt = db.prepare(
            "SELECT scope_kind,group_openid,question,answer,status FROM knowledge WHERE (?1='' OR (scope_kind=?1 AND group_openid IS ?2)) ORDER BY updated_at DESC,id DESC LIMIT 20000",
        )?;
        let mut rows = stmt.query(params![kind, group])?;
        let mut output = br#"{"version":1,"entries":["#.to_vec();
        let mut count = 0;
        while let Some(row) = rows.next()? {
            let scope_kind: String = row.get(0)?;
            let group_openid: Option<String> = row.get(1)?;
            let entry = serde_json::json!({
                "question": row.get::<_, String>(2)?,
                "answer": row.get::<_, String>(3)?,
                "scope": if scope_kind == "shared" { serde_json::json!({"kind":"shared"}) } else { serde_json::json!({"kind":"group","group_openid":group_openid}) },
                "status": row.get::<_, String>(4)?,
            });
            let mut encoded = serde_json::to_vec(&entry)?;
            if count > 0 {
                output.push(b',');
            }
            if output.len() + encoded.len() + 2 > MAX_KNOWLEDGE_ARCHIVE_BYTES {
                anyhow::bail!("knowledge export exceeds 10 MiB");
            }
            output.append(&mut encoded);
            count += 1;
        }
        output.extend_from_slice(b"]}");
        Ok(output)
    }
    pub fn update_knowledge(
        &self,
        id: i64,
        question: &str,
        answer: &str,
        status: Option<KnowledgeStatus>,
    ) -> Result<bool> {
        if status.as_ref().is_some_and(|value| {
            !matches!(value, KnowledgeStatus::Approved | KnowledgeStatus::Disabled)
        }) {
            anyhow::bail!("invalid knowledge status");
        }
        let question = question.trim();
        let answer = answer.trim();
        if question.is_empty()
            || question.chars().count() > 1000
            || answer.is_empty()
            || answer.chars().count() > 4000
        {
            anyhow::bail!("knowledge question or answer is outside the allowed length");
        }
        let normalized = normalize_knowledge_question(question);
        if normalized.is_empty() {
            anyhow::bail!("knowledge question is empty after normalization");
        }
        let mut db = self.db();
        let tx = db.transaction()?;
        let current: Option<(String, Option<String>)> = tx
            .query_row(
                "SELECT scope_kind,group_openid FROM knowledge WHERE id=?1",
                [id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?;
        let Some((scope_kind, group_openid)) = current else {
            anyhow::bail!("knowledge entry not found");
        };
        let duplicate: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM knowledge WHERE scope_kind=?1 AND group_openid IS ?2 AND normalized_question=?3 AND id<>?4)",
            params![scope_kind,group_openid,normalized,id],
            |row| row.get(0),
        )?;
        if duplicate {
            anyhow::bail!("knowledge duplicate conflict: question already exists in this scope");
        }
        let existing: Option<(String, String, Option<String>)> = tx
            .query_row(
                "SELECT status,question,answer FROM knowledge WHERE id=?1",
                [id],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .optional()?;
        let updated = tx.execute(
            "UPDATE knowledge SET question=?2,answer=?3,normalized_question=?4,status=COALESCE(?5,status),updated_at=?6,version=version+1 WHERE id=?1",
            params![id,question,answer,normalized,status.as_ref().map(KnowledgeStatus::as_str),now()],
        )? == 1;
        if updated {
            let approved = status
                .as_ref()
                .map(KnowledgeStatus::as_str)
                .or(existing.as_ref().map(|(status, _, _)| status.as_str()))
                == Some("approved");
            sync_knowledge_fts(&tx, id, question, answer, approved)?;
        }
        tx.commit()?;
        Ok(updated)
    }
    pub fn set_knowledge_scope(&self, id: i64, scope: &KnowledgeScope) -> Result<Option<bool>> {
        if let KnowledgeScope::Group(group) = scope {
            if !KnowledgeScope::valid_group_openid(group) {
                anyhow::bail!("knowledge group scope is invalid");
            }
        }
        let (kind, group) = scope.db_parts();
        let mut db = self.db();
        let tx = db.transaction()?;
        let current = tx.query_row(
            "SELECT scope_kind,group_openid,normalized_question,length(question),length(answer),
                    source_candidate_id IS NOT NULL OR source_message_ids_json!='[]',status,question,answer
             FROM knowledge WHERE id=?1",
            [id],
            |row| Ok((row.get::<_, String>(0)?, row.get::<_, Option<String>>(1)?, row.get::<_, String>(2)?,
                row.get::<_, usize>(3)?, row.get::<_, usize>(4)?, row.get::<_, bool>(5)?, row.get::<_, String>(6)?,
                row.get::<_, String>(7)?, row.get::<_, String>(8)?)),
        ).optional()?;
        let Some((
            current_kind,
            current_group,
            normalized,
            question_len,
            answer_len,
            learned,
            status,
            question,
            answer,
        )) = current
        else {
            return Ok(None);
        };
        if current_kind == kind && current_group.as_deref() == group {
            return Ok(Some(false));
        }
        if question_len > 1000 || answer_len > 4000 {
            anyhow::bail!("knowledge contents exceed allowed length");
        }
        let origin: Option<String> = tx
            .query_row(
                "SELECT group_openid FROM knowledge_source_members WHERE knowledge_id=?1 LIMIT 1",
                [id],
                |row| row.get(0),
            )
            .optional()?;
        if learned && origin.is_none() {
            anyhow::bail!("learned knowledge origin is missing");
        }
        if let (Some(target), Some(origin)) = (group, origin.as_deref()) {
            if target != origin {
                anyhow::bail!("learned knowledge can only move to shared or to its source group");
            }
        }
        let scoped: i64 = tx.query_row(
            "SELECT COUNT(*) FROM knowledge WHERE scope_kind=?1 AND group_openid IS ?2",
            params![kind, group],
            |row| row.get(0),
        )?;
        if scoped >= 5_000 {
            anyhow::bail!("knowledge scope capacity reached");
        }
        let duplicate: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM knowledge WHERE scope_kind=?1 AND group_openid IS ?2 AND normalized_question=?3)",
            params![kind,group,normalized],
            |row| row.get(0),
        )?;
        if duplicate {
            anyhow::bail!("knowledge duplicate conflict: question already exists in this scope");
        }
        let updated = tx.execute(
            "UPDATE knowledge SET scope_kind=?2,group_openid=?3,updated_at=?4,version=version+1 WHERE id=?1",
            params![id, kind, group, now()],
        )? == 1;
        if updated {
            sync_knowledge_fts(&tx, id, &question, &answer, status == "approved")?;
        }
        tx.commit()?;
        Ok(Some(updated))
    }
    pub fn set_knowledge_status(&self, id: i64, status: KnowledgeStatus) -> Result<bool> {
        let mut db = self.db();
        let tx = db.transaction()?;
        let content: Option<(String, String)> = tx
            .query_row(
                "SELECT question,answer FROM knowledge WHERE id=?1",
                [id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?;
        let updated = tx.execute(
            "UPDATE knowledge SET status=?2,updated_at=?3,version=version+1 WHERE id=?1",
            params![id, status.as_str(), now()],
        )? == 1;
        if let Some((question, answer)) = content.filter(|_| updated) {
            sync_knowledge_fts(
                &tx,
                id,
                &question,
                &answer,
                status == KnowledgeStatus::Approved,
            )?;
        }
        tx.commit()?;
        Ok(updated)
    }
    pub fn delete_knowledge(&self, id: i64) -> Result<bool> {
        let mut db = self.db();
        let tx = db.transaction()?;
        let fts_available = tx
            .query_row(
                "SELECT enabled FROM schema_capabilities WHERE name='knowledge_fts5'",
                [],
                |row| row.get::<_, bool>(0),
            )
            .unwrap_or(false);
        if fts_available {
            tx.execute("DELETE FROM knowledge_fts WHERE rowid=?1", [id])?;
        }
        let deleted = tx.execute("DELETE FROM knowledge WHERE id=?1", [id])? == 1;
        tx.commit()?;
        Ok(deleted)
    }
    pub fn search_knowledge(
        &self,
        scopes: &[KnowledgeScope],
        query: &str,
        limit: usize,
    ) -> Result<Vec<KnowledgeHit>> {
        let Some((first, rest)) = scopes.split_first() else {
            return Ok(Vec::new());
        };
        let scopes = [first, rest.first().unwrap_or(first)];
        let mut terms = knowledge_terms(query);
        if terms.is_empty() || limit == 0 {
            return Ok(Vec::new());
        }
        terms.truncate(MAX_KNOWLEDGE_QUERY_TERMS);
        let capped = limit.min(MAX_KNOWLEDGE_CANDIDATES);
        let fts_available = self
            .db()
            .query_row(
                "SELECT enabled FROM schema_capabilities WHERE name='knowledge_fts5'",
                [],
                |row| row.get::<_, bool>(0),
            )
            .unwrap_or(false);
        let mut hits = if fts_available {
            self.search_knowledge_fts(scopes, &terms, capped)?
        } else {
            self.search_knowledge_bigram(scopes, &terms)?
        };
        hits.sort_by(knowledge_hit_order);
        hits.truncate(capped);
        Ok(hits)
    }
    fn search_knowledge_fts(
        &self,
        scopes: [&KnowledgeScope; 2],
        terms: &[String],
        limit: usize,
    ) -> Result<Vec<KnowledgeHit>> {
        let expression = terms
            .iter()
            .map(|term| format!("\"{}\"", term.replace('"', "\"\"")))
            .collect::<Vec<_>>()
            .join(" OR ");
        let [(first_kind, first_group), (second_kind, second_group)] =
            scopes.map(KnowledgeScope::db_parts);
        let db = self.db();
        let mut stmt = db.prepare(
            "SELECT k.id,k.scope_kind,k.group_openid,k.question,k.answer,k.status,k.source_candidate_id,k.source_message_ids_json,k.created_at,k.updated_at,k.version,bm25(knowledge_fts)
             FROM knowledge_fts JOIN knowledge k ON k.id=knowledge_fts.rowid
             WHERE knowledge_fts MATCH ?1 AND k.status='approved'
               AND ((k.scope_kind=?2 AND k.group_openid IS ?3) OR (k.scope_kind=?4 AND k.group_openid IS ?5))
             ORDER BY bm25(knowledge_fts),k.updated_at DESC,k.id DESC LIMIT ?6",
        )?;
        let rows = stmt.query_map(
            params![
                expression,
                first_kind,
                first_group,
                second_kind,
                second_group,
                limit as i64
            ],
            |row| {
                Ok(KnowledgeHit {
                    entry: read_knowledge(row)?,
                    score: -row.get::<_, f64>(11)? as f32,
                })
            },
        )?;
        Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
    }
    fn search_knowledge_bigram(
        &self,
        scopes: [&KnowledgeScope; 2],
        terms: &[String],
    ) -> Result<Vec<KnowledgeHit>> {
        let [(first_kind, first_group), (second_kind, second_group)] =
            scopes.map(KnowledgeScope::db_parts);
        let db = self.db();
        let mut hits = Vec::new();
        let mut stmt = db.prepare(
            "SELECT id,scope_kind,group_openid,question,answer,status,source_candidate_id,source_message_ids_json,created_at,updated_at,version
             FROM knowledge WHERE status='approved'
               AND ((scope_kind=?1 AND group_openid IS ?2) OR (scope_kind=?3 AND group_openid IS ?4))
             ORDER BY updated_at DESC,id DESC",
        )?;
        let rows = stmt.query_map(
            params![first_kind, first_group, second_kind, second_group],
            read_knowledge,
        )?;
        for entry in rows {
            let entry = entry?;
            let question = knowledge_terms(&entry.question);
            let answer = knowledge_terms(&entry.answer);
            let score = overlap_score(terms, &question) + overlap_score(terms, &answer) * 0.35;
            if score > 0.0 {
                let hit = KnowledgeHit { entry, score };
                if hits.len() < MAX_KNOWLEDGE_CANDIDATES {
                    hits.push(hit);
                } else if let Some(worst) = hits
                    .iter()
                    .enumerate()
                    .max_by(|(_, left), (_, right)| knowledge_hit_order(left, right))
                    .map(|(index, _)| index)
                {
                    if knowledge_hit_order(&hit, &hits[worst]) == std::cmp::Ordering::Less {
                        hits[worst] = hit;
                    }
                }
            }
        }
        Ok(hits)
    }
    pub fn create_learning_candidate(&self, draft: &LearningCandidateDraft) -> Result<i64> {
        if draft.question.trim().is_empty()
            || draft.question.chars().count() > 1000
            || draft.answer.trim().is_empty()
            || draft.answer.chars().count() > 2000
            || draft.answer_message_ids.is_empty()
            || draft.answer_message_ids.len() > 30
            || draft.answerer_openids.len() > 30
        {
            anyhow::bail!("learning candidate is outside allowed bounds");
        }
        let mut db = self.db();
        let tx = db.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        tx.execute(
            "UPDATE learning_candidates SET status='expired',version=version+1 WHERE group_openid=?1 AND status='pending' AND expires_at<=?2",
            params![draft.group_openid,now()],
        )?;
        let pending: i64 = tx.query_row(
            "SELECT COUNT(*) FROM learning_candidates WHERE group_openid=?1 AND status='pending'",
            [&draft.group_openid],
            |row| row.get(0),
        )?;
        if pending >= 20 {
            tx.commit()?;
            anyhow::bail!("pending learning candidate capacity reached for this group");
        }
        // Deleted candidates may still be referenced by an owner code or an open panel.
        let id: i64 = tx
            .query_row(
                "UPDATE learning_candidate_sequence SET last_id=last_id+1
                 WHERE id=1 AND last_id<9223372036854775807 RETURNING last_id",
                [],
                |row| row.get(0),
            )
            .context("learning candidate ID unavailable")?;
        let at = now();
        tx.execute(
            "INSERT INTO learning_candidates(id,group_openid,questioner_openid,question,answer,question_message_id,answer_message_ids_json,answerer_openids_json,status,version,created_at,expires_at)
             VALUES(?1,?2,?3,?4,?5,?6,?7,?8,'pending',1,?9,?10)",
            params![id,draft.group_openid,draft.questioner_openid,draft.question.trim(),draft.answer.trim(),draft.question_message_id,serde_json::to_string(&draft.answer_message_ids)?,serde_json::to_string(&draft.answerer_openids)?,at,at+30*86400],
        )?;
        tx.execute(
            "INSERT OR IGNORE INTO learning_candidate_members(candidate_id,group_openid,member_openid,source_role) VALUES(?1,?2,?3,'questioner')",
            params![id,draft.group_openid,draft.questioner_openid],
        )?;
        for member in &draft.answerer_openids {
            tx.execute(
                "INSERT OR IGNORE INTO learning_candidate_members(candidate_id,group_openid,member_openid,source_role) VALUES(?1,?2,?3,'answerer')",
                params![id,draft.group_openid,member],
            )?;
        }
        tx.commit()?;
        Ok(id)
    }
    pub fn learning_candidates(
        &self,
        group_openid: Option<&str>,
        status: Option<CandidateStatus>,
        limit: usize,
        offset: usize,
    ) -> Result<Vec<LearningCandidate>> {
        let mut db = self.db();
        let tx = db.transaction()?;
        tx.execute(
            "UPDATE learning_candidates SET status='expired',version=version+1
             WHERE id IN (
                 SELECT id FROM learning_candidates
                 WHERE status='pending' AND expires_at<=?1 AND (?2 IS NULL OR group_openid=?2)
                 ORDER BY expires_at,id LIMIT 500
             )",
            params![now(), group_openid],
        )?;
        let status = status.map(|value| value.as_str().to_owned());
        let mut stmt = tx.prepare(
            "SELECT id,group_openid,questioner_openid,question,answer,question_message_id,answer_message_ids_json,answerer_openids_json,status,version,created_at,expires_at,reviewed_at,reviewer_openid,reviewer_message_id,rejection_reason FROM learning_candidates WHERE (?1 IS NULL OR group_openid=?1) AND (?2 IS NULL OR status=?2) AND (?2 IS NOT 'pending' OR expires_at>?5) ORDER BY created_at DESC,id DESC LIMIT ?3 OFFSET ?4",
        )?;
        let rows = stmt.query_map(
            params![
                group_openid,
                status,
                limit.clamp(1, 500) as i64,
                offset as i64,
                now()
            ],
            read_candidate,
        )?;
        let candidates = rows.collect::<rusqlite::Result<_>>()?;
        drop(stmt);
        tx.commit()?;
        Ok(candidates)
    }
    pub fn learning_candidate(&self, id: i64) -> Result<Option<LearningCandidate>> {
        Ok(self
            .db()
            .query_row(
                "SELECT id,group_openid,questioner_openid,question,answer,question_message_id,answer_message_ids_json,answerer_openids_json,status,version,created_at,expires_at,reviewed_at,reviewer_openid,reviewer_message_id,rejection_reason FROM learning_candidates WHERE id=?1",
                [id],
                read_candidate,
            )
            .optional()?)
    }
    pub fn expire_learning_candidates(&self, limit: usize) -> Result<usize> {
        if limit > 500 {
            anyhow::bail!("learning candidate expiry batch cannot exceed 500 rows");
        }
        if limit == 0 {
            return Ok(0);
        }
        let mut db = self.db();
        let tx = db.transaction()?;
        let changed = tx.execute(
            "UPDATE learning_candidates SET status='expired',version=version+1
             WHERE id IN (
                 SELECT id FROM learning_candidates
                 WHERE status='pending' AND expires_at<=?1
                 ORDER BY expires_at,id LIMIT ?2
             )",
            params![now(), limit as i64],
        )?;
        tx.commit()?;
        Ok(changed)
    }
    pub fn learning_retention_prune(&self, limit: usize) -> Result<usize> {
        if limit > 500 {
            anyhow::bail!("learning retention batch cannot exceed 500 rows");
        }
        if limit == 0 {
            return Ok(0);
        }
        let mut db = self.db();
        let tx = db.transaction()?;
        // Candidate member rows cascade. Knowledge and its sources only lose
        // their candidate IDs, so approved content and FTS entries survive.
        let deleted = tx.execute(
            "DELETE FROM learning_candidates WHERE id IN (
                 SELECT id FROM learning_candidates
                 WHERE (status='expired' AND expires_at<=?1)
                    OR (status IN ('approved','rejected') AND COALESCE(reviewed_at,created_at)<=?1)
                 ORDER BY CASE WHEN status='expired' THEN expires_at ELSE COALESCE(reviewed_at,created_at) END,id
                 LIMIT ?2
             )",
            params![now() - 90 * 86400,limit as i64],
        )?;
        tx.commit()?;
        Ok(deleted)
    }
    pub fn edit_pending_candidate(
        &self,
        id: i64,
        expected_version: i64,
        question: &str,
        answer: &str,
    ) -> Result<bool> {
        if question.trim().is_empty()
            || question.chars().count() > 1000
            || answer.trim().is_empty()
            || answer.chars().count() > 2000
        {
            anyhow::bail!("candidate question or answer is outside allowed bounds");
        }
        Ok(self.db().execute(
            "UPDATE learning_candidates SET question=?4,answer=?5,version=version+1 WHERE id=?1 AND version=?2 AND status='pending' AND expires_at>?3",
            params![id,expected_version,now(),question.trim(),answer.trim()],
        )? == 1)
    }
    pub fn delete_learning_candidate(&self, id: i64) -> Result<bool> {
        let mut db = self.db();
        let tx = db.transaction()?;
        tx.execute(
            "UPDATE knowledge SET source_candidate_id=NULL WHERE source_candidate_id=?1",
            [id],
        )?;
        tx.execute(
            "UPDATE knowledge_source_members SET source_candidate_id=NULL WHERE source_candidate_id=?1",
            [id],
        )?;
        let deleted = tx.execute("DELETE FROM learning_candidates WHERE id=?1", [id])? == 1;
        tx.commit()?;
        Ok(deleted)
    }
    pub fn issue_candidate_review_confirmation(
        &self,
        candidate_id: i64,
        group_openid: &str,
        owner_openid: &str,
        nonce_hash: &str,
    ) -> Result<i64> {
        self.issue_candidate_review_challenge(
            candidate_id,
            group_openid,
            owner_openid,
            nonce_hash,
            None,
        )
    }
    pub fn issue_candidate_review_confirmation_for_version(
        &self,
        candidate_id: i64,
        group_openid: &str,
        owner_openid: &str,
        nonce_hash: &str,
        expected_version: i64,
    ) -> Result<i64> {
        self.issue_candidate_review_challenge(
            candidate_id,
            group_openid,
            owner_openid,
            nonce_hash,
            Some(expected_version),
        )
    }
    fn issue_candidate_review_challenge(
        &self,
        candidate_id: i64,
        group_openid: &str,
        owner_openid: &str,
        nonce_hash: &str,
        expected_version: Option<i64>,
    ) -> Result<i64> {
        let candidate = self
            .learning_candidate(candidate_id)?
            .filter(|candidate| {
                candidate.group_openid == group_openid
                    && candidate.status == CandidateStatus::Pending
                    && candidate.expires_at > now()
                    && expected_version.is_none_or(|version| candidate.version == version)
            })
            .ok_or_else(|| anyhow::anyhow!("pending candidate was not found"))?;
        let params = serde_json::json!({
            "candidate_id": candidate.id,
            "version": candidate.version,
            "content_hash": knowledge_content_hash(&candidate.question,&candidate.answer),
        });
        self.issue_confirmation(
            nonce_hash,
            group_openid,
            owner_openid,
            "review_candidate",
            &serde_json::to_string(&params)?,
            now() + 300,
        )
    }
    pub fn issue_confirmation(
        &self,
        nonce_hash: &str,
        group_openid: &str,
        operator_openid: &str,
        action: &str,
        parameters_json: &str,
        expires_at: i64,
    ) -> Result<i64> {
        if nonce_hash.len() != 64 || expires_at <= now() || expires_at > now() + 600 {
            anyhow::bail!("invalid confirmation token bounds");
        }
        let mut db = self.db();
        let tx = db.transaction()?;
        let at = now();
        delete_pending_confirmations(
            &tx,
            at,
            at.saturating_sub(CONFIRMATION_RETENTION_SECS),
            MAX_MODERATION_PRUNE_BATCH,
        )?;
        let group_count: i64 = tx.query_row(
            "SELECT COUNT(*) FROM pending_confirmations WHERE group_openid=?1 AND expires_at>?2 AND consumed_at IS NULL",
            params![group_openid,now()],
            |row| row.get(0),
        )?;
        let total: i64 = tx.query_row(
            "SELECT COUNT(*) FROM pending_confirmations WHERE expires_at>?1 AND consumed_at IS NULL",
            [now()],
            |row| row.get(0),
        )?;
        if group_count >= 100 || total >= 5000 {
            anyhow::bail!("confirmation capacity reached");
        }
        tx.execute(
            "INSERT INTO pending_confirmations(nonce_hash,group_openid,operator_openid,action,parameters_json,expires_at) VALUES(?1,?2,?3,?4,?5,?6)",
            params![nonce_hash,group_openid,operator_openid,action,parameters_json,expires_at],
        )?;
        let id = tx.last_insert_rowid();
        tx.commit()?;
        Ok(id)
    }
    pub fn prune_pending_confirmations(&self, limit: usize) -> Result<usize> {
        self.prune_pending_confirmations_at(limit, now())
    }
    fn prune_pending_confirmations_at(&self, limit: usize, at: i64) -> Result<usize> {
        if limit > MAX_MODERATION_PRUNE_BATCH {
            anyhow::bail!("confirmation retention batch cannot exceed 500 rows");
        }
        if limit == 0 {
            return Ok(0);
        }
        let mut db = self.db();
        let tx = db.transaction()?;
        let cutoff = at.saturating_sub(CONFIRMATION_RETENTION_SECS);
        let deleted = delete_pending_confirmations(&tx, cutoff, cutoff, limit)?;
        tx.commit()?;
        Ok(deleted)
    }
    pub fn pending_confirmation(
        &self,
        nonce_hash: &str,
        group_openid: &str,
        operator_openid: &str,
    ) -> Result<Option<PendingConfirmation>> {
        Ok(self.db().query_row(
            "SELECT id,nonce_hash,group_openid,operator_openid,action,parameters_json,expires_at,consumed_at FROM pending_confirmations WHERE nonce_hash=?1 AND group_openid=?2 AND operator_openid=?3 AND expires_at>?4 AND consumed_at IS NULL",
            params![nonce_hash,group_openid,operator_openid,now()],
            |row| Ok(PendingConfirmation {
                id: row.get(0)?, nonce_hash: row.get(1)?, group_openid: row.get(2)?,
                operator_openid: row.get(3)?, action: row.get(4)?, parameters_json: row.get(5)?,
                expires_at: row.get(6)?, consumed_at: row.get(7)?,
            }),
        ).optional()?)
    }
    pub fn consume_confirmation_any(
        &self,
        nonce_hash: &str,
        group_openid: &str,
        operator_openid: &str,
    ) -> Result<Option<(String, String)>> {
        let mut db = self.db();
        let tx = db.transaction()?;
        let confirmation: Option<(String, String, Option<i64>)> = tx.query_row(
            "SELECT action,parameters_json,consumed_at FROM pending_confirmations WHERE nonce_hash=?1 AND group_openid=?2 AND operator_openid=?3 AND expires_at>?4",
            params![nonce_hash,group_openid,operator_openid,now()],
            |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?)),
        ).optional()?;
        let Some((action, parameters, consumed_at)) = confirmation else {
            tx.commit()?;
            return Ok(None);
        };
        if consumed_at.is_some() {
            tx.commit()?;
            return Ok(None);
        }
        let consumed = tx.execute(
            "UPDATE pending_confirmations SET consumed_at=?2 WHERE nonce_hash=?1 AND consumed_at IS NULL AND expires_at>?2",
            params![nonce_hash,now()],
        )?;
        if consumed != 1 {
            tx.commit()?;
            return Ok(None);
        }
        tx.commit()?;
        Ok(Some((action, parameters)))
    }
    pub fn consume_confirmation(
        &self,
        nonce_hash: &str,
        group_openid: &str,
        operator_openid: &str,
        action: &str,
    ) -> Result<Option<String>> {
        let mut db = self.db();
        let tx = db.transaction()?;
        let confirmation: Option<(String, Option<i64>)> = tx.query_row(
            "SELECT parameters_json,consumed_at FROM pending_confirmations WHERE nonce_hash=?1 AND group_openid=?2 AND operator_openid=?3 AND action=?4 AND expires_at>?5",
            params![nonce_hash,group_openid,operator_openid,action,now()],
            |row| Ok((row.get(0)?,row.get(1)?)),
        ).optional()?;
        let Some((parameters, consumed_at)) = confirmation else {
            tx.commit()?;
            return Ok(None);
        };
        if consumed_at.is_some() {
            tx.commit()?;
            return Ok(None);
        }
        let consumed = tx.execute(
            "UPDATE pending_confirmations SET consumed_at=?2 WHERE nonce_hash=?1 AND consumed_at IS NULL AND expires_at>?2",
            params![nonce_hash,now()],
        )?;
        if consumed != 1 {
            tx.commit()?;
            return Ok(None);
        }
        tx.commit()?;
        Ok(Some(parameters))
    }
    pub fn consume_confirmation_if_parameters_match(
        &self,
        nonce_hash: &str,
        group_openid: &str,
        operator_openid: &str,
        action: &str,
        expected_parameters_json: &str,
        require_moderation_enabled: bool,
    ) -> Result<bool> {
        let mut db = self.db();
        let tx = db.transaction()?;
        let matched = tx.execute(
            "UPDATE pending_confirmations SET consumed_at=?6 WHERE nonce_hash=?1 AND group_openid=?2 AND operator_openid=?3 AND action=?4 AND parameters_json=?5 AND consumed_at IS NULL AND expires_at>?6
             AND (?7=0 OR (action IN ('mute','remove','approve_join','reject_join') AND EXISTS(SELECT 1 FROM group_settings WHERE group_openid=?2 AND moderation_enabled=1)))",
            params![nonce_hash,group_openid,operator_openid,action,expected_parameters_json,now(),require_moderation_enabled],
        )? == 1;
        tx.commit()?;
        Ok(matched)
    }
    pub fn review_learning_candidate(
        &self,
        review: &CandidateReview,
    ) -> Result<CandidateReviewOutcome> {
        if review.operator_role != "owner" {
            anyhow::bail!("only the QQ group owner may review learning candidates");
        }
        let mut db = self.db();
        let tx = db.transaction()?;
        let (question, answer, questioner, answerer_json, answer_ids_json, version, status, expires): (
            String,
            String,
            String,
            String,
            String,
            i64,
            String,
            i64,
        ) = tx.query_row(
            "SELECT question,answer,questioner_openid,answerer_openids_json,answer_message_ids_json,version,status,expires_at
             FROM learning_candidates WHERE id=?1 AND group_openid=?2",
            params![review.candidate_id,review.group_openid],
            |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?,row.get(3)?,row.get(4)?,row.get(5)?,row.get(6)?,row.get(7)?)),
        ).optional()?.context("pending candidate was not found")?;
        if status == "expired" {
            return Ok(CandidateReviewOutcome::Expired);
        }
        if status != "pending" {
            anyhow::bail!("pending candidate was not found");
        }
        let params_json: String = tx.query_row(
            "SELECT parameters_json FROM pending_confirmations WHERE nonce_hash=?1 AND group_openid=?2
             AND operator_openid=?3 AND action='review_candidate' AND expires_at>?4 AND consumed_at IS NULL",
            params![review.nonce_hash,review.group_openid,review.operator_openid,now()],
            |row| row.get(0),
        ).optional()?.context("confirmation token has expired or was already used")?;
        let confirmation: serde_json::Value = serde_json::from_str(&params_json)?;
        let expected_hash = knowledge_content_hash(&question, &answer);
        if confirmation["candidate_id"].as_i64() != Some(review.candidate_id)
            || confirmation["version"].as_i64() != Some(version)
            || confirmation["content_hash"].as_str() != Some(expected_hash.as_str())
        {
            anyhow::bail!("candidate changed after owner preview");
        }
        if expires <= now() {
            let consumed = tx.execute(
                "UPDATE pending_confirmations SET consumed_at=?2 WHERE nonce_hash=?1 AND consumed_at IS NULL AND expires_at>?2",
                params![review.nonce_hash,now()],
            )?;
            if consumed != 1 {
                anyhow::bail!("confirmation token has expired or was already used");
            }
            tx.execute(
                "UPDATE learning_candidates SET status='expired',version=version+1 WHERE id=?1 AND status='pending'",
                [review.candidate_id],
            )?;
            tx.commit()?;
            return Ok(CandidateReviewOutcome::Expired);
        }
        let normalized = if review.approve {
            let normalized = normalize_knowledge_question(&question);
            if normalized.is_empty() {
                anyhow::bail!("knowledge question is empty after normalization");
            }
            let scoped: i64 = tx.query_row(
                "SELECT COUNT(*) FROM knowledge WHERE scope_kind='group' AND group_openid=?1",
                [&review.group_openid],
                |row| row.get(0),
            )?;
            let total: i64 =
                tx.query_row("SELECT COUNT(*) FROM knowledge", [], |row| row.get(0))?;
            if scoped >= 5_000 || total >= 20_000 {
                anyhow::bail!("knowledge capacity reached for this scope");
            }
            let duplicate: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM knowledge WHERE scope_kind='group' AND group_openid=?1 AND normalized_question=?2)",
                params![review.group_openid,normalized],
                |row| row.get(0),
            )?;
            if duplicate {
                anyhow::bail!(
                    "knowledge duplicate conflict: question already exists in this scope"
                );
            }
            Some(normalized)
        } else {
            None
        };
        let consumed = tx.execute(
            "UPDATE pending_confirmations SET consumed_at=?2 WHERE nonce_hash=?1 AND consumed_at IS NULL AND expires_at>?2",
            params![review.nonce_hash,now()],
        )?;
        if consumed != 1 {
            anyhow::bail!("confirmation token has expired or was already used");
        }
        let Some(normalized) = normalized else {
            tx.execute(
                "UPDATE learning_candidates SET status='rejected',version=version+1,reviewed_at=?2,reviewer_openid=?3,reviewer_message_id=?4 WHERE id=?1 AND status='pending'",
                params![review.candidate_id,now(),review.operator_openid,review.message_id],
            )?;
            tx.commit()?;
            return Ok(CandidateReviewOutcome::Rejected);
        };
        let at = now();
        tx.execute(
            "INSERT INTO knowledge(scope_kind,group_openid,question,answer,normalized_question,source_candidate_id,source_message_ids_json,status,created_at,updated_at,version)
             VALUES('group',?1,?2,?3,?4,?5,?6,'approved',?7,?7,1)",
            params![review.group_openid,question,answer,normalized,review.candidate_id,answer_ids_json,at],
        )?;
        let knowledge_id = tx.last_insert_rowid();
        sync_knowledge_fts(&tx, knowledge_id, &question, &answer, true)?;
        tx.execute(
            "INSERT OR IGNORE INTO knowledge_source_members(knowledge_id,group_openid,member_openid,source_role,source_candidate_id,created_at) VALUES(?1,?2,?3,'questioner',?4,?5)",
            params![knowledge_id,review.group_openid,questioner,review.candidate_id,at],
        )?;
        for answerer in serde_json::from_str::<Vec<String>>(&answerer_json)? {
            tx.execute(
                "INSERT OR IGNORE INTO knowledge_source_members(knowledge_id,group_openid,member_openid,source_role,source_candidate_id,created_at) VALUES(?1,?2,?3,'answerer',?4,?5)",
                params![knowledge_id,review.group_openid,answerer,review.candidate_id,at],
            )?;
        }
        tx.execute(
            "UPDATE learning_candidates SET status='approved',version=version+1,reviewed_at=?2,reviewer_openid=?3,reviewer_message_id=?4 WHERE id=?1 AND status='pending'",
            params![review.candidate_id,at,review.operator_openid,review.message_id],
        )?;
        tx.commit()?;
        Ok(CandidateReviewOutcome::Approved(knowledge_id))
    }
    pub fn erase_learning_member_detailed(
        &self,
        group_openid: &str,
        member_openid: &str,
    ) -> Result<LearningErasureStats> {
        let mut db = self.db();
        let tx = db.transaction()?;
        let fts_available: bool = tx
            .query_row(
                "SELECT enabled FROM schema_capabilities WHERE name='knowledge_fts5'",
                [],
                |row| row.get(0),
            )
            .unwrap_or(false);
        let affected_candidates: Vec<i64> = {
            let mut stmt = tx.prepare(
                "SELECT DISTINCT c.id
                 FROM learning_candidate_members m JOIN learning_candidates c ON c.id=m.candidate_id
                 WHERE m.group_openid=?1 AND c.group_openid=?1 AND m.member_openid=?2",
            )?;
            stmt.query_map(params![group_openid, member_openid], |row| row.get(0))?
                .collect::<rusqlite::Result<_>>()?
        };
        let affected_knowledge: Vec<i64> = {
            let mut stmt = tx.prepare(
                "SELECT knowledge_id FROM knowledge_source_members WHERE group_openid=?1 AND member_openid=?2
                 UNION
                 SELECT k.id FROM knowledge k
                 JOIN learning_candidates c ON c.id=k.source_candidate_id
                 JOIN learning_candidate_members m ON m.candidate_id=c.id
                 WHERE m.group_openid=?1 AND c.group_openid=?1 AND m.member_openid=?2",
            )?;
            stmt.query_map(params![group_openid, member_openid], |row| row.get(0))?
                .collect::<rusqlite::Result<_>>()?
        };
        let mut stats = LearningErasureStats::default();
        for id in affected_knowledge {
            if fts_available {
                tx.execute("DELETE FROM knowledge_fts WHERE rowid=?1", [id])?;
            }
            stats.deleted_sources += tx.execute(
                "DELETE FROM knowledge_source_members WHERE knowledge_id=?1",
                [id],
            )? as usize;
            stats.deleted_knowledge +=
                tx.execute("DELETE FROM knowledge WHERE id=?1", [id])? as usize;
        }
        for candidate_id in affected_candidates {
            stats.deleted_sources += tx.execute(
                "DELETE FROM learning_candidate_members WHERE candidate_id=?1",
                [candidate_id],
            )? as usize;
            stats.deleted_candidates += tx.execute(
                "DELETE FROM learning_candidates WHERE id=?1 AND group_openid=?2",
                params![candidate_id, group_openid],
            )? as usize;
        }

        // Anonymous learning-domain audit: retain object types, counts, and
        // time only; never persist the member OpenID, question, or answer.
        if stats.deleted_candidates > 0 || stats.deleted_knowledge > 0 || stats.deleted_sources > 0
        {
            tx.execute(
                "INSERT INTO traces(session,kind,detail,created_at) VALUES('learning-erasure','member_erasure',?1,?2)",
                params![format!("deleted_candidates={} deleted_knowledge={} deleted_sources={}",stats.deleted_candidates,stats.deleted_knowledge,stats.deleted_sources),now()],
            )?;
        }
        tx.commit()?;
        Ok(stats)
    }
    pub fn erase_learning_member(&self, group_openid: &str, member_openid: &str) -> Result<usize> {
        Ok(self
            .erase_learning_member_detailed(group_openid, member_openid)?
            .deleted_candidates)
    }
    pub fn add_moderation_audit(&self, audit: &ModerationAudit) -> Result<i64> {
        let db = self.db();
        let tx = db.unchecked_transaction()?;
        tx.execute(
            "INSERT INTO moderation_audit(group_openid,operator_openid,operator_role,action,target_id,request_id,command_message_id,result,platform_error_code,mute_minutes,created_at) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11)",
            params![audit.group_openid,audit.operator_openid,audit.operator_role,audit.action,audit.target_id,audit.request_id,audit.command_message_id,audit.result,audit.platform_error_code,audit.mute_minutes.map(i64::from),audit.created_at],
        )?;
        let id = tx.last_insert_rowid();
        delete_moderation_audits(
            &tx,
            now().saturating_sub(MODERATION_AUDIT_RETENTION_SECS),
            MAX_MODERATION_PRUNE_BATCH,
        )?;
        tx.commit()?;
        Ok(id)
    }
    pub fn prune_moderation_audits(&self, limit: usize) -> Result<usize> {
        self.prune_moderation_audits_at(limit, now())
    }
    fn prune_moderation_audits_at(&self, limit: usize, at: i64) -> Result<usize> {
        if limit > MAX_MODERATION_PRUNE_BATCH {
            anyhow::bail!("moderation audit retention batch cannot exceed 500 rows");
        }
        if limit == 0 {
            return Ok(0);
        }
        let mut db = self.db();
        let tx = db.transaction()?;
        let deleted = delete_moderation_audits(
            &tx,
            at.saturating_sub(MODERATION_AUDIT_RETENTION_SECS),
            limit,
        )?;
        tx.commit()?;
        Ok(deleted)
    }
    pub fn moderation_audits(
        &self,
        group_openid: &str,
        limit: usize,
    ) -> Result<Vec<ModerationAudit>> {
        let db = self.db();
        let mut stmt = db.prepare(
            "SELECT id,group_openid,operator_openid,operator_role,action,target_id,request_id,command_message_id,result,platform_error_code,mute_minutes,created_at FROM moderation_audit WHERE group_openid=?1 ORDER BY id DESC LIMIT ?2",
        )?;
        Ok(stmt
            .query_map(params![group_openid, limit.clamp(1, 500) as i64], |row| {
                Ok(ModerationAudit {
                    id: row.get(0)?,
                    group_openid: row.get(1)?,
                    operator_openid: row.get(2)?,
                    operator_role: row.get(3)?,
                    action: row.get(4)?,
                    target_id: row.get(5)?,
                    request_id: row.get(6)?,
                    command_message_id: row.get(7)?,
                    result: row.get(8)?,
                    platform_error_code: row.get(9)?,
                    mute_minutes: row.get::<_, Option<i64>>(10)?.map(|value| value as u32),
                    created_at: row.get(11)?,
                })
            })?
            .collect::<rusqlite::Result<_>>()?)
    }
    pub fn record(&self, e: &Event, user: &str, assistant: &str, context: usize) -> Result<()> {
        let mut db = self.db();
        let tx = db.transaction()?;
        let key = e.session();
        let at = now();
        tx.execute("INSERT INTO messages(session,role,sender,content,created_at) VALUES (?1,'user',?2,?3,?4)",params![key,e.sender,truncate(user,8000),at])?;
        tx.execute("INSERT INTO messages(session,role,sender,content,created_at) VALUES (?1,'assistant','bot',?2,?3)",params![key,truncate(assistant,8000),at])?;
        tx.execute("DELETE FROM messages WHERE session=?1 AND id NOT IN (SELECT id FROM messages WHERE session=?1 ORDER BY id DESC LIMIT ?2)",params![key,(context.max(2)*2) as i64])?;
        tx.commit()?;
        Ok(())
    }
    pub fn record_proactive(&self, e: &Event, assistant: &str, context: usize) -> Result<()> {
        let mut db = self.db();
        let tx = db.transaction()?;
        let key = e.session();
        tx.execute(
            "INSERT INTO messages(session,role,sender,content,created_at) VALUES(?1,'assistant','bot',?2,?3)",
            params![key, truncate(assistant, 8000), now()],
        )?;
        tx.execute("DELETE FROM messages WHERE session=?1 AND id NOT IN (SELECT id FROM messages WHERE session=?1 ORDER BY id DESC LIMIT ?2)",params![key,(context.max(2)*2) as i64])?;
        tx.commit()?;
        Ok(())
    }
    pub fn history(&self, e: &Event, limit: usize) -> Result<Vec<Message>> {
        let db = self.db();
        let mut stmt=db.prepare("SELECT role,sender,content,created_at FROM (SELECT role,sender,content,created_at,id FROM messages WHERE session=?1 ORDER BY id DESC LIMIT ?2) ORDER BY id")?;
        Ok(stmt
            .query_map(params![e.session(), limit.clamp(1, 100)], |r| {
                Ok(Message {
                    role: r.get(0)?,
                    sender: r.get(1)?,
                    content: r.get(2)?,
                    timestamp: r.get(3)?,
                })
            })?
            .collect::<rusqlite::Result<_>>()?)
    }
    pub fn last_user_sender(&self, session: &str) -> Result<Option<String>> {
        Ok(self
            .db()
            .query_row(
                "SELECT sender FROM messages WHERE session=?1 AND role='user' ORDER BY id DESC LIMIT 1",
                [session],
                |row| row.get(0),
            )
            .optional()?)
    }
    pub fn activity(&self, session: &str) -> Result<(Option<i64>, Option<i64>)> {
        let db = self.db();
        Ok(db.query_row(
            "SELECT max(CASE WHEN role='user' THEN created_at END),max(CASE WHEN role='assistant' THEN created_at END) FROM messages WHERE session=?1",
            [session],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?)
    }
    pub fn add_memory(
        &self,
        session: &str,
        subject: &str,
        text: &str,
        importance: u8,
        limit: usize,
    ) -> Result<()> {
        self.add_typed_memory(session, MemoryKind::Fact, subject, text, importance, limit)
    }
    pub fn add_typed_memory(
        &self,
        session: &str,
        kind: MemoryKind,
        subject: &str,
        text: &str,
        importance: u8,
        limit: usize,
    ) -> Result<()> {
        let draft = MemoryDraft {
            session: session.into(),
            kind,
            subject: subject.into(),
            text: text.into(),
            importance,
        };
        self.add_memories(std::slice::from_ref(&draft), limit)
    }
    pub fn add_memories(&self, drafts: &[MemoryDraft], limit: usize) -> Result<()> {
        let mut db = self.db();
        let tx = db.transaction()?;
        let mut sessions = HashSet::new();
        for draft in drafts {
            tx.execute("INSERT INTO memories(session,kind,subject,text,importance,updated_at) VALUES(?1,?2,?3,?4,?5,?6) ON CONFLICT(session,subject,text) DO UPDATE SET kind=excluded.kind,importance=max(importance,excluded.importance),updated_at=excluded.updated_at",params![draft.session,draft.kind.as_str(),truncate(&draft.subject,100),truncate(&draft.text,1000),draft.importance.min(5),now()])?;
            sessions.insert(draft.session.as_str());
        }
        for session in sessions {
            tx.execute("DELETE FROM memories WHERE session=?1 AND id NOT IN (SELECT id FROM memories WHERE session=?1 ORDER BY importance DESC,updated_at DESC LIMIT ?2)",params![session,limit.max(1) as i64])?;
        }
        tx.commit()?;
        Ok(())
    }
    pub fn recall(
        &self,
        e: &Event,
        query: &str,
        limit: usize,
        include_shared: bool,
    ) -> Result<Vec<Memory>> {
        let db = self.db();
        let shared = if include_shared { "*" } else { "" };
        let mut stmt=db.prepare("SELECT id,session,kind,subject,text,importance,updated_at FROM memories WHERE session=?1 OR session=?2 ORDER BY importance DESC,updated_at DESC LIMIT ?3")?;
        let rows = stmt
            .query_map(
                params![e.session(), shared, limit.clamp(1, 20) as i64],
                |r| {
                    Ok(Memory {
                        id: r.get(0)?,
                        session: r.get(1)?,
                        kind: memory_kind(&r.get::<_, String>(2)?),
                        subject: r.get(3)?,
                        text: r.get(4)?,
                        importance: r.get(5)?,
                        updated_at: r.get(6)?,
                    })
                },
            )?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        let terms: Vec<String> = query
            .split(|c: char| !c.is_alphanumeric() && !('一'..='鿿').contains(&c))
            .filter(|s| !s.is_empty())
            .map(|s| s.to_lowercase())
            .collect();
        let mut scored: Vec<_> = rows
            .into_iter()
            .map(|m| {
                let hay = format!("{}{}", m.subject, m.text).to_lowercase();
                let score = terms.iter().map(|t| hay.matches(t).count()).sum::<usize>() * 10
                    + usize::from(m.importance) * 2
                    + (now() - m.updated_at)
                        .max(0)
                        .checked_div(86400)
                        .map(|d| 1000 / (d + 10) as usize)
                        .unwrap_or(0);
                (score, m)
            })
            .collect();
        scored.sort_by_key(|x| std::cmp::Reverse(x.0));
        Ok(scored
            .into_iter()
            .filter(|x| x.0 > 0)
            .take(limit.min(20))
            .map(|x| x.1)
            .collect())
    }
    pub fn memories(
        &self,
        session: &str,
        query: &str,
        limit: usize,
        offset: usize,
    ) -> Result<Vec<Memory>> {
        let db = self.db();
        let mut q=db.prepare("SELECT id,session,kind,subject,text,importance,updated_at FROM memories WHERE (session=?1 OR ?1='*') AND (?2='' OR instr(lower(subject||' '||text),lower(?2))>0) ORDER BY importance DESC,updated_at DESC LIMIT ?3 OFFSET ?4")?;
        Ok(q.query_map(
            params![
                session,
                truncate(query, 100),
                limit.clamp(1, 500) as i64,
                offset as i64
            ],
            |r| {
                Ok(Memory {
                    id: r.get(0)?,
                    session: r.get(1)?,
                    kind: memory_kind(&r.get::<_, String>(2)?),
                    subject: r.get(3)?,
                    text: r.get(4)?,
                    importance: r.get(5)?,
                    updated_at: r.get(6)?,
                })
            },
        )?
        .collect::<rusqlite::Result<_>>()?)
    }
    pub fn update_memory(&self, id: i64, draft: &MemoryDraft) -> Result<bool> {
        Ok(self.db().execute("UPDATE memories SET kind=?2,subject=?3,text=?4,importance=?5,updated_at=?6 WHERE id=?1",params![id,draft.kind.as_str(),truncate(&draft.subject,100),truncate(&draft.text,1000),draft.importance.min(5),now()])?==1)
    }
    pub fn delete_memory(&self, id: i64) -> Result<bool> {
        Ok(self
            .db()
            .execute("DELETE FROM memories WHERE id=?1", [id])?
            == 1)
    }
    pub fn traces(&self, limit: usize) -> Result<Vec<Trace>> {
        let db = self.db();
        let mut q = db.prepare(
            "SELECT session,kind,detail,created_at FROM traces ORDER BY id DESC LIMIT ?1",
        )?;
        Ok(q.query_map([limit.clamp(1, 500) as i64], |r| {
            Ok(Trace {
                session: r.get(0)?,
                kind: r.get(1)?,
                detail: r.get(2)?,
                timestamp: r.get(3)?,
            })
        })?
        .collect::<rusqlite::Result<_>>()?)
    }
    pub fn trace(&self, session: &str, kind: &str, detail: &str) {
        let _ = self.db().execute(
            "INSERT INTO traces(session,kind,detail,created_at) VALUES(?1,?2,?3,?4)",
            params![session, kind, truncate(detail, 1000), now()],
        );
    }
    pub fn claim_event(&self, event: &Event) -> Result<bool> {
        let key = format!("{:?}:{}", event.channel, event.id);
        Ok(self.db().execute(
            "INSERT OR IGNORE INTO received_events(event_key,created_at) VALUES(?1,?2)",
            params![key, now()],
        )? == 1)
    }
    pub fn release_event(&self, event: &Event) {
        let key = format!("{:?}:{}", event.channel, event.id);
        let _ = self
            .db()
            .execute("DELETE FROM received_events WHERE event_key=?1", [key]);
    }
    pub fn mood(&self, session: &str) -> f32 {
        let db = self.db();
        let Ok((value, at)) = db.query_row(
            "SELECT value,updated_at FROM moods WHERE session=?1",
            [session],
            |r| Ok((r.get::<_, f32>(0)?, r.get::<_, i64>(1)?)),
        ) else {
            return 0.0;
        };
        let days = (now() - at).max(0) as f32 / 86400.0;
        (value * 0.5_f32.powf(days / 2.0)).clamp(-5.0, 5.0)
    }
    pub fn affect(&self, session: &str, signal: f32) {
        let value = (self.mood(session) + signal).clamp(-5.0, 5.0);
        let _=self.db().execute("INSERT INTO moods(session,value,updated_at) VALUES(?1,?2,?3) ON CONFLICT(session) DO UPDATE SET value=excluded.value,updated_at=excluded.updated_at",params![session,value,now()]);
    }
    pub fn claim_cooldown(&self, session: &str, sender: &str, seconds: i64) -> Result<bool> {
        Ok(self.db().execute("INSERT INTO rate_limits(session,sender,at) VALUES(?1,?2,?3) ON CONFLICT(session,sender) DO UPDATE SET at=excluded.at WHERE rate_limits.at<=?4",params![session,sender,now(),now()-seconds.max(0)])?==1)
    }
    pub fn claim_proactive(
        &self,
        session: &str,
        interval_minutes: i64,
        night_day: Option<&str>,
        goal_count: usize,
    ) -> Result<Option<ProactiveAction>> {
        let mut db = self.db();
        let tx = db.transaction()?;
        tx.execute(
            "INSERT OR IGNORE INTO proactive_state(session) VALUES(?1)",
            [session],
        )?;
        let (last_regular, next_goal, last_night): (i64, usize, String) = tx.query_row(
            "SELECT last_regular_at,next_goal,last_night_day FROM proactive_state WHERE session=?1",
            [session],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )?;
        if let Some(day) = night_day {
            if day != last_night {
                tx.execute(
                    "UPDATE proactive_state SET last_night_day=?2 WHERE session=?1",
                    params![session, day],
                )?;
                tx.commit()?;
                return Ok(Some(ProactiveAction::Night));
            }
            tx.commit()?;
            return Ok(None);
        }
        if now() - last_regular >= interval_minutes.max(1) * 60 && goal_count > 0 {
            let goal = next_goal % goal_count;
            tx.execute(
                "UPDATE proactive_state SET last_regular_at=?2,next_goal=?3 WHERE session=?1",
                params![session, now(), goal + 1],
            )?;
            tx.commit()?;
            return Ok(Some(ProactiveAction::Goal(goal)));
        }
        tx.commit()?;
        Ok(None)
    }
    pub fn sessions(&self, limit: usize) -> Result<Vec<Session>> {
        let db = self.db();
        let mut q=db.prepare("SELECT session,max(created_at),count(*) FROM messages GROUP BY session ORDER BY max(created_at) DESC LIMIT ?1")?;
        let rows = q.query_map([limit.clamp(1, 500) as i64], |r| {
            let key: String = r.get(0)?;
            let parts: Vec<String> = serde_json::from_str(&key).unwrap_or_default();
            Ok(Session {
                channel: parts.first().cloned().unwrap_or_default(),
                scene: parts.get(1).cloned().unwrap_or_default(),
                target: parts.get(2).cloned().unwrap_or_default(),
                key,
                updated_at: r.get(1)?,
                messages: r.get(2)?,
            })
        })?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }
    pub fn messages(&self, key: &str, limit: usize) -> Result<Vec<Message>> {
        let db = self.db();
        let mut q=db.prepare("SELECT role,sender,content,created_at FROM (SELECT role,sender,content,created_at,id FROM messages WHERE session=?1 ORDER BY id DESC LIMIT ?2) ORDER BY id")?;
        Ok(q.query_map(params![key, limit.clamp(1, 100) as i64], |r| {
            Ok(Message {
                role: r.get(0)?,
                sender: r.get(1)?,
                content: r.get(2)?,
                timestamp: r.get(3)?,
            })
        })?
        .collect::<rusqlite::Result<_>>()?)
    }
    pub fn set_settings(&self, s: &Settings) -> Result<()> {
        self.db().execute("INSERT INTO settings(id,json) VALUES(1,?1) ON CONFLICT(id) DO UPDATE SET json=excluded.json",[serde_json::to_string(s)?])?;
        Ok(())
    }
    pub fn settings(&self, default: Settings) -> Settings {
        self.db()
            .query_row("SELECT json FROM settings WHERE id=1", [], |r| {
                r.get::<_, String>(0)
            })
            .ok()
            .and_then(|s| serde_json::from_str(&s).ok())
            .unwrap_or(default)
    }
    pub fn set_persona(&self, name: &str, content: &str) -> Result<()> {
        self.db().execute("INSERT INTO personas(name,content) VALUES(?1,?2) ON CONFLICT(name) DO UPDATE SET content=excluded.content",params![truncate(name,50),truncate(content,32000)])?;
        Ok(())
    }
    pub fn personas(
        &self,
        defaults: &std::collections::BTreeMap<String, String>,
    ) -> Result<std::collections::BTreeMap<String, String>> {
        let mut out = defaults.clone();
        let db = self.db();
        let mut q = db.prepare("SELECT name,content FROM personas")?;
        for row in q.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))? {
            let (n, c) = row?;
            out.insert(n, c);
        }
        Ok(out)
    }
    pub fn set_session_persona(&self, key: &str, persona: Option<&str>) -> Result<()> {
        self.db().execute("INSERT INTO session_policy(session,persona,updated_at) VALUES(?1,?2,?3) ON CONFLICT(session) DO UPDATE SET persona=excluded.persona,updated_at=excluded.updated_at",params![key,persona,now()])?;
        Ok(())
    }
    pub fn session_persona(&self, key: &str) -> Option<String> {
        self.db()
            .query_row(
                "SELECT persona FROM session_policy WHERE session=?1",
                [key],
                |r| r.get(0),
            )
            .ok()
            .flatten()
    }
    pub fn session_parts(key: &str) -> Result<(String, String, String)> {
        let p: Vec<String> = serde_json::from_str(key)?;
        if p.len() != 3 {
            return Err(anyhow::anyhow!("invalid session key"));
        }
        Ok((p[0].clone(), p[1].clone(), p[2].clone()))
    }
    pub fn save_sticker(&self, source: &str, hash: &str, url: &str, name: &str) -> Result<bool> {
        Ok(self.db().execute("INSERT OR IGNORE INTO stickers(source,hash,url,name,created_at) VALUES(?1,?2,?3,?4,?5)",params![source,hash,url,truncate(name,100),now()])?==1)
    }
    pub fn sticker_matches(&self, query: &str, limit: usize) -> Result<Vec<serde_json::Value>> {
        let rows = self.stickers(100)?;
        let terms: Vec<_> = query
            .split(|c: char| !c.is_alphanumeric())
            .filter(|x| x.chars().count() > 1)
            .map(str::to_lowercase)
            .collect();
        let mut ranked: Vec<_> = rows
            .into_iter()
            .map(|x| {
                let hay = format!(
                    "{} {}",
                    x["name"].as_str().unwrap_or(""),
                    x["tags"].as_str().unwrap_or("")
                )
                .to_lowercase();
                let score = terms.iter().filter(|t| hay.contains(t.as_str())).count();
                (score, x)
            })
            .filter(|(score, _)| *score > 0)
            .collect();
        ranked
            .sort_by_key(|(score, x)| std::cmp::Reverse((*score, x["uses"].as_i64().unwrap_or(0))));
        Ok(ranked
            .into_iter()
            .take(limit.min(10))
            .map(|x| x.1)
            .collect())
    }
    pub fn use_sticker(&self, id: i64) -> Result<()> {
        self.db()
            .execute("UPDATE stickers SET uses=uses+1 WHERE id=?1", [id])?;
        Ok(())
    }
    pub fn stickers(&self, limit: usize) -> Result<Vec<serde_json::Value>> {
        let db = self.db();
        let mut q=db.prepare("SELECT id,name,tags,url,uses FROM stickers ORDER BY uses DESC,created_at DESC LIMIT ?1")?;
        Ok(q.query_map([limit.clamp(1,100) as i64],|r|Ok(serde_json::json!({"id":r.get::<_,i64>(0)?,"name":r.get::<_,String>(1)?,"tags":r.get::<_,String>(2)?,"url":r.get::<_,String>(3)?,"uses":r.get::<_,i64>(4)?})))?.collect::<rusqlite::Result<_>>()?)
    }
    pub fn delete_sticker(&self, id: i64) -> Result<bool> {
        Ok(self
            .db()
            .execute("DELETE FROM stickers WHERE id=?1", [id])?
            == 1)
    }
    pub fn sticker(&self, id: i64) -> Result<Option<(String, String, String)>> {
        Ok(self
            .db()
            .query_row(
                "SELECT source,url,name FROM stickers WHERE id=?1",
                [id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .optional()?)
    }
    pub fn update_sticker(&self, id: i64, name: &str, tags: &str) -> Result<bool> {
        Ok(self.db().execute(
            "UPDATE stickers SET name=?2,tags=?3 WHERE id=?1",
            params![id, truncate(name, 100), truncate(tags, 300)],
        )? == 1)
    }
    pub fn janitor(&self, days: i64, memory_limit: usize) -> Result<()> {
        let db = self.db();
        db.execute(
            "DELETE FROM messages WHERE created_at<?1",
            [now() - days.max(1) * 86400],
        )?;
        db.execute(
            "DELETE FROM traces WHERE created_at<?1",
            [now() - days.max(1) * 86400],
        )?;
        db.execute(
            "DELETE FROM received_events WHERE created_at<?1",
            [now() - days.max(1) * 86400],
        )?;
        db.execute(
            "DELETE FROM rate_limits WHERE at<?1",
            [now() - days.max(1) * 86400],
        )?;
        db.execute("DELETE FROM memories WHERE session!='*' AND id NOT IN (SELECT id FROM memories m2 WHERE m2.session=memories.session ORDER BY importance DESC,updated_at DESC LIMIT ?1)",[memory_limit.max(1) as i64])?;
        db.execute_batch("PRAGMA wal_checkpoint(TRUNCATE)")?;
        Ok(())
    }
    pub fn forget_session(&self, key: &str) -> Result<()> {
        let db = self.db();
        db.execute("DELETE FROM messages WHERE session=?1", [key])?;
        db.execute("DELETE FROM memories WHERE session=?1", [key])?;
        db.execute("DELETE FROM traces WHERE session=?1", [key])?;
        db.execute("DELETE FROM session_policy WHERE session=?1", [key])?;
        Ok(())
    }
    pub fn permission_allowed(permission: Permission, owner: bool, private: bool) -> bool {
        match permission {
            Permission::Off => false,
            Permission::OwnerPrivate => owner && private,
            Permission::Everyone => true,
        }
    }
}

fn delete_pending_confirmations(
    db: &Connection,
    expiry_cutoff: i64,
    consumption_cutoff: i64,
    limit: usize,
) -> rusqlite::Result<usize> {
    db.execute(
        "DELETE FROM pending_confirmations WHERE id IN (
            SELECT id FROM pending_confirmations
            WHERE expires_at<=?1 OR consumed_at<=?2 ORDER BY id LIMIT ?3
         )",
        params![expiry_cutoff, consumption_cutoff, limit as i64],
    )
}

fn delete_moderation_audits(db: &Connection, cutoff: i64, limit: usize) -> rusqlite::Result<usize> {
    db.execute(
        "DELETE FROM moderation_audit WHERE id IN (
            SELECT id FROM moderation_audit WHERE created_at<=?1 ORDER BY id LIMIT ?2
         )",
        params![cutoff, limit as i64],
    )
}

fn invalidate_learning_confirmations(db: &Connection) -> Result<()> {
    db.execute(
        "UPDATE pending_confirmations SET consumed_at=?1 WHERE action='review_candidate' AND consumed_at IS NULL",
        [now()],
    )?;
    Ok(())
}

fn invalidate_all_confirmations(db: &Connection) -> Result<()> {
    db.execute(
        "UPDATE pending_confirmations SET consumed_at=?1 WHERE consumed_at IS NULL",
        [now()],
    )?;
    Ok(())
}

fn migrate_schema(db: &mut Connection) -> Result<()> {
    let current: i64 = db.pragma_query_value(None, "user_version", |row| row.get(0))?;
    if current > LATEST_SCHEMA_VERSION {
        anyhow::bail!(
            "database schema version {current} is newer than supported version {LATEST_SCHEMA_VERSION}"
        );
    }
    if current == LATEST_SCHEMA_VERSION {
        validate_current_schema(db)?;
        return Ok(());
    }
    let tx = db.transaction()?;
    if current == 2 {
        tx.execute_batch(
            "CREATE TABLE official_group_messages_v3(
                 group_openid TEXT NOT NULL,
                 message_id TEXT NOT NULL,
                 member_openid TEXT NOT NULL,
                 member_role TEXT NOT NULL CHECK(member_role IN ('member','admin','owner','unknown','bot')),
                 created_at INTEGER NOT NULL,
                 PRIMARY KEY(group_openid,message_id)
             );
             INSERT INTO official_group_messages_v3(group_openid,message_id,member_openid,member_role,created_at)
             SELECT group_openid,message_id,member_openid,member_role,created_at FROM official_group_messages;
             DROP TABLE official_group_messages;
             ALTER TABLE official_group_messages_v3 RENAME TO official_group_messages;
             CREATE INDEX official_group_messages_created ON official_group_messages(created_at);
             CREATE INDEX official_group_messages_member_role_lookup ON official_group_messages(group_openid,member_openid,created_at DESC,message_id DESC);
             CREATE TABLE official_reply_sequences(
                 scope TEXT NOT NULL CHECK(scope IN ('group','c2c')),
                 target TEXT NOT NULL,
                 message_id TEXT NOT NULL,
                 reserved_count INTEGER NOT NULL CHECK(reserved_count BETWEEN 1 AND 5),
                 expires_at INTEGER NOT NULL,
                 PRIMARY KEY(scope,target,message_id)
             );
                 CREATE INDEX official_reply_sequences_expiry ON official_reply_sequences(expires_at);
                 ",
        )?;
    }

    tx.execute_batch(
        "CREATE TABLE IF NOT EXISTS messages(id INTEGER PRIMARY KEY,session TEXT NOT NULL,role TEXT NOT NULL,sender TEXT NOT NULL,content TEXT NOT NULL,created_at INTEGER NOT NULL);
         CREATE INDEX IF NOT EXISTS messages_session ON messages(session,id DESC);
         CREATE TABLE IF NOT EXISTS memories(id INTEGER PRIMARY KEY,session TEXT NOT NULL,kind TEXT NOT NULL DEFAULT 'fact',subject TEXT NOT NULL,text TEXT NOT NULL,importance INTEGER NOT NULL DEFAULT 2,updated_at INTEGER NOT NULL, UNIQUE(session,subject,text));
         CREATE INDEX IF NOT EXISTS memories_session ON memories(session,updated_at DESC);
         CREATE TABLE IF NOT EXISTS traces(id INTEGER PRIMARY KEY,session TEXT NOT NULL,kind TEXT NOT NULL,detail TEXT NOT NULL,created_at INTEGER NOT NULL);
         CREATE INDEX IF NOT EXISTS traces_created ON traces(created_at DESC);
         CREATE TABLE IF NOT EXISTS stickers(id INTEGER PRIMARY KEY,source TEXT NOT NULL,hash TEXT NOT NULL UNIQUE,url TEXT NOT NULL,name TEXT NOT NULL DEFAULT '',tags TEXT NOT NULL DEFAULT '',uses INTEGER NOT NULL DEFAULT 0,created_at INTEGER NOT NULL);
         CREATE TABLE IF NOT EXISTS settings(id INTEGER PRIMARY KEY CHECK(id=1),json TEXT NOT NULL);
         CREATE TABLE IF NOT EXISTS personas(name TEXT PRIMARY KEY,content TEXT NOT NULL);
         CREATE TABLE IF NOT EXISTS jobs(id INTEGER PRIMARY KEY,kind TEXT NOT NULL,session TEXT NOT NULL,due_at INTEGER NOT NULL,payload TEXT NOT NULL,enabled INTEGER NOT NULL DEFAULT 1,last_run INTEGER);
         CREATE INDEX IF NOT EXISTS jobs_due ON jobs(enabled,due_at);
         CREATE TABLE IF NOT EXISTS session_policy(session TEXT PRIMARY KEY,persona TEXT,model TEXT,mode TEXT,updated_at INTEGER NOT NULL);
         CREATE TABLE IF NOT EXISTS received_events(event_key TEXT PRIMARY KEY,created_at INTEGER NOT NULL);
         CREATE TABLE IF NOT EXISTS moods(session TEXT PRIMARY KEY,value REAL NOT NULL,updated_at INTEGER NOT NULL);
         CREATE TABLE IF NOT EXISTS rate_limits(session TEXT NOT NULL,sender TEXT NOT NULL,at INTEGER NOT NULL,PRIMARY KEY(session,sender));
         CREATE TABLE IF NOT EXISTS proactive_state(session TEXT PRIMARY KEY,last_regular_at INTEGER NOT NULL DEFAULT 0,next_goal INTEGER NOT NULL DEFAULT 0,last_night_day TEXT NOT NULL DEFAULT '');",
    )?;
    if !has_column(&tx, "memories", "kind")? {
        tx.execute(
            "ALTER TABLE memories ADD COLUMN kind TEXT NOT NULL DEFAULT 'fact'",
            [],
        )?;
    }
    tx.execute_batch(
        "CREATE TABLE IF NOT EXISTS model_profiles(
            id TEXT PRIMARY KEY,
            label TEXT NOT NULL,
            protocol TEXT NOT NULL,
            base_url TEXT NOT NULL,
            model_id TEXT NOT NULL,
            timeout_secs INTEGER NOT NULL,
            max_tokens INTEGER NOT NULL,
            temperature REAL NOT NULL,
            capabilities_json TEXT NOT NULL,
            secret_ref TEXT NOT NULL,
            enabled INTEGER NOT NULL DEFAULT 1,
            updated_at INTEGER NOT NULL
         );
         CREATE TABLE IF NOT EXISTS model_runtime_state(id INTEGER PRIMARY KEY CHECK(id=1),active_profile_id TEXT REFERENCES model_profiles(id) ON DELETE RESTRICT,updated_at INTEGER NOT NULL);
         CREATE TABLE IF NOT EXISTS knowledge(
            id INTEGER PRIMARY KEY,
            scope_kind TEXT NOT NULL CHECK(scope_kind IN ('group','shared')),
            group_openid TEXT,
            question TEXT NOT NULL,
            answer TEXT NOT NULL,
            normalized_question TEXT NOT NULL,
            source_candidate_id INTEGER,
            source_message_ids_json TEXT NOT NULL DEFAULT '[]',
            status TEXT NOT NULL CHECK(status IN ('approved','disabled')),
            created_at INTEGER NOT NULL,
            updated_at INTEGER NOT NULL,
            version INTEGER NOT NULL DEFAULT 1,
            CHECK((scope_kind='group' AND group_openid IS NOT NULL) OR (scope_kind='shared' AND group_openid IS NULL)),
            UNIQUE(scope_kind,group_openid,normalized_question),
            FOREIGN KEY(source_candidate_id) REFERENCES learning_candidates(id) ON DELETE SET NULL
         );
         CREATE INDEX IF NOT EXISTS knowledge_scope_status ON knowledge(scope_kind,group_openid,status,updated_at DESC);
         CREATE UNIQUE INDEX IF NOT EXISTS knowledge_identity ON knowledge(scope_kind,COALESCE(group_openid,''),normalized_question);
         CREATE TABLE IF NOT EXISTS learning_candidates(
            id INTEGER PRIMARY KEY,
            group_openid TEXT NOT NULL,
            questioner_openid TEXT NOT NULL,
            question TEXT NOT NULL,
            answer TEXT NOT NULL,
            question_message_id TEXT NOT NULL,
            answer_message_ids_json TEXT NOT NULL,
            answerer_openids_json TEXT NOT NULL,
            status TEXT NOT NULL CHECK(status IN ('pending','approved','rejected','expired')),
            version INTEGER NOT NULL DEFAULT 1,
            created_at INTEGER NOT NULL,
            expires_at INTEGER NOT NULL,
            reviewed_at INTEGER,
            reviewer_openid TEXT,
            reviewer_message_id TEXT,
            rejection_reason TEXT
         );
         CREATE INDEX IF NOT EXISTS learning_candidates_group_status ON learning_candidates(group_openid,status,created_at DESC);
         CREATE INDEX IF NOT EXISTS learning_candidates_expires ON learning_candidates(status,expires_at);
         CREATE TABLE IF NOT EXISTS learning_candidate_members(candidate_id INTEGER NOT NULL REFERENCES learning_candidates(id) ON DELETE CASCADE,group_openid TEXT NOT NULL,member_openid TEXT NOT NULL,source_role TEXT NOT NULL CHECK(source_role IN ('questioner','answerer')),PRIMARY KEY(candidate_id,member_openid,source_role));
         CREATE INDEX IF NOT EXISTS learning_candidate_member_lookup ON learning_candidate_members(group_openid,member_openid);
         CREATE TABLE IF NOT EXISTS knowledge_source_members(
            knowledge_id INTEGER NOT NULL REFERENCES knowledge(id) ON DELETE CASCADE,
            group_openid TEXT NOT NULL,
            member_openid TEXT NOT NULL,
            source_role TEXT NOT NULL CHECK(source_role IN ('questioner','answerer')),
            source_candidate_id INTEGER,
            created_at INTEGER NOT NULL,
            PRIMARY KEY(knowledge_id,member_openid,source_role),
            FOREIGN KEY(source_candidate_id) REFERENCES learning_candidates(id) ON DELETE SET NULL
         );
         CREATE INDEX IF NOT EXISTS knowledge_source_member_lookup ON knowledge_source_members(group_openid,member_openid);
         CREATE TABLE IF NOT EXISTS group_settings(
            group_openid TEXT PRIMARY KEY,
            learning_enabled INTEGER NOT NULL DEFAULT 0,
            moderation_enabled INTEGER NOT NULL DEFAULT 0,
            last_full_message_at INTEGER,
            recv_mode TEXT,
            capability_json TEXT NOT NULL DEFAULT '{}',
            updated_at INTEGER NOT NULL
         );
         CREATE TABLE IF NOT EXISTS group_registry(group_openid TEXT PRIMARY KEY,first_seen_at INTEGER NOT NULL,last_seen_at INTEGER NOT NULL);
         CREATE TABLE IF NOT EXISTS group_event_receipts(event_key TEXT PRIMARY KEY,group_openid TEXT NOT NULL,message_id TEXT NOT NULL,event_kind TEXT NOT NULL,expires_at INTEGER NOT NULL);
         CREATE TABLE IF NOT EXISTS official_group_messages(group_openid TEXT NOT NULL,message_id TEXT NOT NULL,member_openid TEXT NOT NULL,member_role TEXT NOT NULL CHECK(member_role IN ('member','admin','owner','unknown','bot')),created_at INTEGER NOT NULL,PRIMARY KEY(group_openid,message_id));
         CREATE INDEX IF NOT EXISTS official_group_messages_created ON official_group_messages(created_at);
         CREATE INDEX IF NOT EXISTS official_group_messages_member_role_lookup ON official_group_messages(group_openid,member_openid,created_at DESC,message_id DESC);
         CREATE TABLE IF NOT EXISTS official_reply_sequences(scope TEXT NOT NULL CHECK(scope IN ('group','c2c')),target TEXT NOT NULL,message_id TEXT NOT NULL,reserved_count INTEGER NOT NULL CHECK(reserved_count BETWEEN 1 AND 5),expires_at INTEGER NOT NULL,PRIMARY KEY(scope,target,message_id));
         CREATE INDEX IF NOT EXISTS official_reply_sequences_expiry ON official_reply_sequences(expires_at);
         CREATE INDEX IF NOT EXISTS group_event_receipts_expiry ON group_event_receipts(expires_at);
         CREATE TABLE IF NOT EXISTS pending_confirmations(
            id INTEGER PRIMARY KEY,
            nonce_hash TEXT NOT NULL UNIQUE,
            group_openid TEXT NOT NULL,
            operator_openid TEXT NOT NULL,
            action TEXT NOT NULL,
            parameters_json TEXT NOT NULL,
            expires_at INTEGER NOT NULL,
            consumed_at INTEGER
         );
         CREATE INDEX IF NOT EXISTS pending_confirmations_expiry ON pending_confirmations(expires_at,consumed_at);
         CREATE INDEX IF NOT EXISTS pending_confirmations_group ON pending_confirmations(group_openid,operator_openid,action);
         CREATE TABLE IF NOT EXISTS moderation_audit(
            id INTEGER PRIMARY KEY,
            group_openid TEXT NOT NULL,
            operator_openid TEXT NOT NULL,
            operator_role TEXT NOT NULL,
            action TEXT NOT NULL,
            target_id TEXT NOT NULL,
            request_id TEXT,
            command_message_id TEXT NOT NULL,
            result TEXT NOT NULL,
            platform_error_code INTEGER,
            mute_minutes INTEGER CHECK(mute_minutes IS NULL OR mute_minutes BETWEEN 1 AND 43200),
            created_at INTEGER NOT NULL
         );
         CREATE INDEX IF NOT EXISTS moderation_audit_created ON moderation_audit(created_at DESC);
         CREATE INDEX IF NOT EXISTS moderation_audit_group_created ON moderation_audit(group_openid,created_at DESC);
         CREATE TABLE IF NOT EXISTS schema_capabilities(name TEXT PRIMARY KEY,enabled INTEGER NOT NULL);
         INSERT INTO group_registry(group_openid,first_seen_at,last_seen_at)
         SELECT group_openid,MIN(created_at),MAX(created_at) FROM official_group_messages WHERE 1 GROUP BY group_openid
         ON CONFLICT(group_openid) DO UPDATE SET first_seen_at=MIN(group_registry.first_seen_at,excluded.first_seen_at),last_seen_at=MAX(group_registry.last_seen_at,excluded.last_seen_at);",
    )?;
    if !has_column(&tx, "moderation_audit", "mute_minutes")? {
        tx.execute_batch(
            "ALTER TABLE moderation_audit ADD COLUMN mute_minutes INTEGER CHECK(mute_minutes IS NULL OR mute_minutes BETWEEN 1 AND 43200)",
        )?;
    }
    let fts5_available: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM pragma_module_list WHERE name='fts5')",
        [],
        |row| row.get(0),
    )?;
    if fts5_available {
        // Token boundaries are set by knowledge_terms; ASCII FTS preserves the UTF-8 terms verbatim.
        tx.execute_batch(
            "DROP TABLE IF EXISTS knowledge_fts;
             CREATE VIRTUAL TABLE knowledge_fts USING fts5(question,answer,tokenize='ascii');",
        )?;
        let mut stmt =
            tx.prepare("SELECT id,question,answer FROM knowledge WHERE status='approved'")?;
        let mut rows = stmt.query([])?;
        while let Some(row) = rows.next()? {
            let id = row.get(0)?;
            let question: String = row.get(1)?;
            let answer: String = row.get(2)?;
            insert_knowledge_fts(&tx, id, &question, &answer)?;
        }
    }
    tx.execute(
        "INSERT INTO schema_capabilities(name,enabled) VALUES('knowledge_fts5',?1) ON CONFLICT(name) DO UPDATE SET enabled=excluded.enabled",
        [fts5_available],
    )?;
    tx.execute_batch(
        "CREATE TABLE IF NOT EXISTS learning_candidate_sequence(
            id INTEGER PRIMARY KEY CHECK(id=1),
            last_id INTEGER NOT NULL CHECK(last_id>=0)
         );
         INSERT OR IGNORE INTO learning_candidate_sequence(id,last_id)
         SELECT 1,COALESCE(MAX(id),0) FROM learning_candidates;",
    )?;
    invalidate_learning_confirmations(&tx)?;
    tx.execute(
        "INSERT INTO schema_capabilities(name,enabled) VALUES('schema_version',?1) ON CONFLICT(name) DO UPDATE SET enabled=excluded.enabled",
        [LATEST_SCHEMA_VERSION],
    )?;
    tx.pragma_update(None, "user_version", LATEST_SCHEMA_VERSION)?;
    tx.commit()?;
    validate_current_schema(db)?;
    Ok(())
}

fn validate_current_schema(db: &Connection) -> Result<()> {
    let current: i64 = db.pragma_query_value(None, "user_version", |row| row.get(0))?;
    if current != LATEST_SCHEMA_VERSION {
        anyhow::bail!(
            "database schema version {current} does not match supported version {LATEST_SCHEMA_VERSION}"
        );
    }

    const REQUIRED_QUERIES: &[&str] = &[
        "SELECT id,session,role,sender,content,created_at FROM messages LIMIT 0",
        "SELECT id,session,kind,subject,text,importance,updated_at FROM memories LIMIT 0",
        "SELECT id,session,kind,detail,created_at FROM traces LIMIT 0",
        "SELECT id,source,hash,url,name,tags,uses,created_at FROM stickers LIMIT 0",
        "SELECT id,json FROM settings LIMIT 0",
        "SELECT name,content FROM personas LIMIT 0",
        "SELECT id,kind,session,due_at,payload,enabled,last_run FROM jobs LIMIT 0",
        "SELECT session,persona,model,mode,updated_at FROM session_policy LIMIT 0",
        "SELECT event_key,created_at FROM received_events LIMIT 0",
        "SELECT session,value,updated_at FROM moods LIMIT 0",
        "SELECT session,sender,at FROM rate_limits LIMIT 0",
        "SELECT session,last_regular_at,next_goal,last_night_day FROM proactive_state LIMIT 0",
        "SELECT id,label,protocol,base_url,model_id,timeout_secs,max_tokens,temperature,capabilities_json,secret_ref,enabled,updated_at FROM model_profiles LIMIT 0",
        "SELECT id,active_profile_id,updated_at FROM model_runtime_state LIMIT 0",
        "SELECT id,scope_kind,group_openid,question,answer,normalized_question,source_candidate_id,source_message_ids_json,status,created_at,updated_at,version FROM knowledge LIMIT 0",
        "SELECT id,group_openid,questioner_openid,question,answer,question_message_id,answer_message_ids_json,answerer_openids_json,status,version,created_at,expires_at,reviewed_at,reviewer_openid,reviewer_message_id,rejection_reason FROM learning_candidates LIMIT 0",
        "SELECT candidate_id,group_openid,member_openid,source_role FROM learning_candidate_members LIMIT 0",
        "SELECT knowledge_id,group_openid,member_openid,source_role,source_candidate_id,created_at FROM knowledge_source_members LIMIT 0",
        "SELECT group_openid,learning_enabled,moderation_enabled,last_full_message_at,recv_mode,capability_json,updated_at FROM group_settings LIMIT 0",
        "SELECT group_openid,first_seen_at,last_seen_at FROM group_registry LIMIT 0",
        "SELECT event_key,group_openid,message_id,event_kind,expires_at FROM group_event_receipts LIMIT 0",
        "SELECT group_openid,message_id,member_openid,member_role,created_at FROM official_group_messages LIMIT 0",
        "SELECT scope,target,message_id,reserved_count,expires_at FROM official_reply_sequences LIMIT 0",
        "SELECT id,nonce_hash,group_openid,operator_openid,action,parameters_json,expires_at,consumed_at FROM pending_confirmations LIMIT 0",
        "SELECT id,group_openid,operator_openid,operator_role,action,target_id,request_id,command_message_id,result,platform_error_code,mute_minutes,created_at FROM moderation_audit LIMIT 0",
        "SELECT name,enabled FROM schema_capabilities LIMIT 0",
        "SELECT id,last_id FROM learning_candidate_sequence LIMIT 0",
    ];
    for query in REQUIRED_QUERIES {
        db.prepare(query)
            .with_context(|| format!("database is missing required schema for `{query}`"))?;
    }

    let recorded_version: Option<i64> = db
        .query_row(
            "SELECT enabled FROM schema_capabilities WHERE name='schema_version'",
            [],
            |row| row.get(0),
        )
        .optional()?;
    if recorded_version != Some(LATEST_SCHEMA_VERSION) {
        anyhow::bail!("database schema capability version is missing or inconsistent");
    }

    let (last_id, max_candidate_id): (i64, i64) = db.query_row(
        "SELECT sequence.last_id,COALESCE(MAX(candidate.id),0) FROM learning_candidate_sequence AS sequence LEFT JOIN learning_candidates AS candidate ON 1=1 WHERE sequence.id=1",
        [],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    if last_id < max_candidate_id {
        anyhow::bail!("learning candidate sequence is behind persisted candidate IDs");
    }

    let fts_enabled: Option<bool> = db
        .query_row(
            "SELECT enabled FROM schema_capabilities WHERE name='knowledge_fts5'",
            [],
            |row| row.get(0),
        )
        .optional()?;
    let Some(fts_enabled) = fts_enabled else {
        anyhow::bail!("database knowledge index capability is missing");
    };
    if fts_enabled {
        db.prepare("SELECT rowid,question,answer FROM knowledge_fts LIMIT 0")
            .context("database is missing its enabled knowledge index")?;
    }

    let checks = db
        .prepare("PRAGMA quick_check")?
        .query_map([], |row| row.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    if checks.as_slice() != ["ok"] {
        anyhow::bail!("database failed SQLite quick_check");
    }
    let foreign_keys = db
        .prepare("PRAGMA foreign_key_check")?
        .query_map([], |_| Ok(()))?
        .count();
    if foreign_keys != 0 {
        anyhow::bail!("database contains foreign-key violations");
    }
    Ok(())
}

fn has_column(db: &Connection, table: &str, column: &str) -> Result<bool> {
    let mut stmt = db.prepare(&format!("PRAGMA table_info({table})"))?;
    for name in stmt.query_map([], |row| row.get::<_, String>(1))? {
        if name? == column {
            return Ok(true);
        }
    }
    Ok(false)
}

fn read_knowledge(row: &rusqlite::Row<'_>) -> rusqlite::Result<KnowledgeEntry> {
    let scope_kind: String = row.get(1)?;
    let group_openid: Option<String> = row.get(2)?;
    let status: String = row.get(5)?;
    Ok(KnowledgeEntry {
        id: row.get(0)?,
        scope: if scope_kind == "shared" {
            KnowledgeScope::Shared
        } else {
            KnowledgeScope::Group(group_openid.unwrap_or_default())
        },
        question: row.get(3)?,
        answer: row.get(4)?,
        status: if status == "approved" {
            KnowledgeStatus::Approved
        } else {
            KnowledgeStatus::Disabled
        },
        source_candidate_id: row.get(6)?,
        source_message_ids: serde_json::from_str(&row.get::<_, String>(7)?).unwrap_or_default(),
        created_at: row.get(8)?,
        updated_at: row.get(9)?,
        version: row.get(10)?,
    })
}

fn read_candidate(row: &rusqlite::Row<'_>) -> rusqlite::Result<LearningCandidate> {
    let status: String = row.get(8)?;
    Ok(LearningCandidate {
        id: row.get(0)?,
        group_openid: row.get(1)?,
        questioner_openid: row.get(2)?,
        question: row.get(3)?,
        answer: row.get(4)?,
        question_message_id: row.get(5)?,
        answer_message_ids: serde_json::from_str(&row.get::<_, String>(6)?).unwrap_or_default(),
        answerer_openids: serde_json::from_str(&row.get::<_, String>(7)?).unwrap_or_default(),
        status: match status.as_str() {
            "approved" => CandidateStatus::Approved,
            "rejected" => CandidateStatus::Rejected,
            "expired" => CandidateStatus::Expired,
            _ => CandidateStatus::Pending,
        },
        version: row.get(9)?,
        created_at: row.get(10)?,
        expires_at: row.get(11)?,
        reviewed_at: row.get(12)?,
        reviewer_openid: row.get(13)?,
        reviewer_message_id: row.get(14)?,
        rejection_reason: row.get(15)?,
    })
}

fn normalize_knowledge_question(question: &str) -> String {
    question
        .chars()
        .filter(|c| !c.is_whitespace() && !c.is_ascii_punctuation() && !c.is_ascii_control())
        .flat_map(char::to_lowercase)
        .collect()
}

fn knowledge_terms(text: &str) -> Vec<String> {
    let mut terms = Vec::new();
    let mut word = String::new();
    let mut previous_han = None;
    let mut had_pair = false;
    for ch in text.chars().flat_map(char::to_lowercase).chain([' ']) {
        if matches!(ch, '\u{3400}'..='\u{4dbf}' | '\u{4e00}'..='\u{9fff}' | '\u{f900}'..='\u{faff}' | '\u{20000}'..='\u{2ee5f}' | '\u{2f800}'..='\u{2fa1f}' | '\u{30000}'..='\u{323af}')
        {
            if !word.is_empty() {
                terms.push(std::mem::take(&mut word));
            }
            if let Some(previous) = previous_han.replace(ch) {
                terms.push([previous, ch].into_iter().collect());
                had_pair = true;
            }
        } else {
            if let Some(previous) = previous_han.take() {
                if !had_pair {
                    terms.push(previous.to_string());
                }
                had_pair = false;
            }
            if ch.is_alphanumeric() {
                word.push(ch);
            } else if !word.is_empty() {
                terms.push(std::mem::take(&mut word));
            }
        }
    }
    terms.sort_unstable();
    terms.dedup();
    terms
}

fn overlap_score(query: &[String], document: &[String]) -> f32 {
    if query.is_empty() || document.is_empty() {
        return 0.0;
    }
    let matched = query
        .iter()
        .filter(|term| document.binary_search(term).is_ok())
        .count();
    matched as f32 / query.len() as f32
}

fn knowledge_hit_order(left: &KnowledgeHit, right: &KnowledgeHit) -> std::cmp::Ordering {
    right
        .score
        .total_cmp(&left.score)
        .then_with(|| right.entry.updated_at.cmp(&left.entry.updated_at))
        .then_with(|| right.entry.id.cmp(&left.entry.id))
}

fn knowledge_content_hash(question: &str, answer: &str) -> String {
    use sha2::{Digest, Sha256};
    let mut hash = Sha256::new();
    hash.update(question.as_bytes());
    hash.update([0]);
    hash.update(answer.as_bytes());
    hex::encode(hash.finalize())
}

fn sync_knowledge_fts(
    db: &Connection,
    id: i64,
    question: &str,
    answer: &str,
    approved: bool,
) -> Result<()> {
    let available = db
        .query_row(
            "SELECT enabled FROM schema_capabilities WHERE name='knowledge_fts5'",
            [],
            |row| row.get::<_, bool>(0),
        )
        .unwrap_or(false);
    if !available {
        return Ok(());
    }
    db.execute("DELETE FROM knowledge_fts WHERE rowid=?1", [id])?;
    if approved {
        insert_knowledge_fts(db, id, question, answer)?;
    }
    Ok(())
}

fn insert_knowledge_fts(db: &Connection, id: i64, question: &str, answer: &str) -> Result<()> {
    db.prepare_cached("INSERT INTO knowledge_fts(rowid,question,answer) VALUES(?1,?2,?3)")?
        .execute(params![
            id,
            knowledge_terms(question).join(" "),
            knowledge_terms(answer).join(" ")
        ])?;
    Ok(())
}

fn memory_kind(kind: &str) -> MemoryKind {
    match kind {
        "profile" => MemoryKind::Profile,
        "experience" => MemoryKind::Experience,
        "style" => MemoryKind::Style,
        _ => MemoryKind::Fact,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{Channel, Scene};
    use sha2::Digest;

    #[test]
    fn group_updates_keep_independent_state_and_disabling_revokes_moderation_challenges() {
        let store = Store::open(Path::new(":memory:")).unwrap();
        let at = now();
        assert!(!store.official_group_seen("g").unwrap());
        store
            .record_official_group_message("g", "m", "owner", "owner", at)
            .unwrap();
        assert!(store.official_group_seen("g").unwrap());

        store
            .set_group_join_capability_checked("g", "whitelist_unavailable", now())
            .unwrap();
        store
            .set_group_join_capability_error("g", Some(11253))
            .unwrap();
        store
            .update_group_qq_capability(
                "g",
                &serde_json::json!({
                    "status":"available", "member_openid":"bot", "member_role":"admin",
                    "recv_msg_setting":"all",
                }),
            )
            .unwrap();
        store.set_group_feature_enabled("g", true, true).unwrap();
        store.set_group_feature_enabled("g", false, true).unwrap();
        store
            .set_group_full_observation("g", at, "observed_full_event")
            .unwrap();
        store
            .set_group_full_observation("g", at - 1, "not_observed")
            .unwrap();
        let mute = "a".repeat(64);
        let review = "b".repeat(64);
        store
            .issue_confirmation(&mute, "g", "owner", "mute", "{}", at + 120)
            .unwrap();
        store
            .issue_confirmation(&review, "g", "owner", "review_candidate", "{}", at + 300)
            .unwrap();
        store
            .update_group_qq_capability(
                "g",
                &serde_json::json!({
                    "status":"whitelist_unavailable", "error_code":11253,
                }),
            )
            .unwrap();
        store.set_group_feature_enabled("g", false, false).unwrap();

        let stored = store.group_settings("g").unwrap().unwrap();
        let capabilities: serde_json::Value =
            serde_json::from_str(&stored.capability_json).unwrap();
        assert_eq!(capabilities["join_requests"], "whitelist_unavailable");
        assert_eq!(capabilities["join_requests_error_code"], 11253);
        assert_eq!(capabilities["error_code"], 11253);
        store
            .set_group_join_capability_checked("g", "available", now())
            .unwrap();
        let capabilities_after_success: serde_json::Value =
            serde_json::from_str(&store.group_settings("g").unwrap().unwrap().capability_json)
                .unwrap();
        assert!(
            capabilities_after_success
                .get("join_requests_error_code")
                .is_none()
        );
        assert_eq!(capabilities["member_openid"], "bot");
        assert!(capabilities.get("member_role").is_none());
        assert!(capabilities.get("recv_msg_setting").is_none());
        assert!(stored.learning_enabled);
        assert!(!stored.moderation_enabled);
        assert_eq!(stored.last_full_message_at, Some(at));
        assert_eq!(stored.recv_mode.as_deref(), Some("observed_full_event"));
        assert!(
            store
                .pending_confirmation(&mute, "g", "owner")
                .unwrap()
                .is_none()
        );
        assert!(
            store
                .pending_confirmation(&review, "g", "owner")
                .unwrap()
                .is_some()
        );
    }

    #[test]
    fn group_registry_cursor_pages_reach_older_groups_without_overlap() {
        let store = Store::open(Path::new(":memory:")).unwrap();
        for group in ["group-a", "group-b", "group-c"] {
            store
                .db()
                .execute(
                    "INSERT INTO group_registry(group_openid,first_seen_at,last_seen_at) VALUES(?1,1,1)",
                    [group],
                )
                .unwrap();
        }

        let (first, cursor) = store.groups_with_settings_page(None, 2).unwrap();
        assert_eq!(
            first
                .iter()
                .map(|group| group.group_openid.as_str())
                .collect::<Vec<_>>(),
            ["group-a", "group-b"]
        );
        assert_eq!(cursor.as_deref(), Some("group-b"));

        let (second, cursor) = store
            .groups_with_settings_page(cursor.as_deref(), 2)
            .unwrap();
        assert_eq!(
            second
                .iter()
                .map(|group| group.group_openid.as_str())
                .collect::<Vec<_>>(),
            ["group-c"]
        );
        assert_eq!(cursor, None);
    }

    #[test]
    fn stale_connection_test_cannot_overwrite_a_same_second_profile_edit() {
        let store = Store::open(Path::new(":memory:")).unwrap();
        let before = StoredModelProfile {
            id: "profile".into(),
            label: "Initial label".into(),
            protocol: "openai_chat_completions".into(),
            base_url: "https://example.com/v1".into(),
            model_id: "model".into(),
            timeout_secs: 30,
            max_tokens: 1000,
            temperature: 0.3,
            capabilities_json: r#"{"tools":true,"tools_verified":false,"vision":false}"#.into(),
            secret_ref: "env:MODEL_KEY".into(),
            enabled: true,
            updated_at: now(),
        };
        let verified = r#"{"tools":true,"tools_verified":true,"vision":false}"#;
        let persist_probe = |row: &StoredModelProfile| {
            store
                .update_model_profile_capabilities_if_unchanged(
                    &row.id,
                    row.updated_at,
                    &row.base_url,
                    &row.model_id,
                    &row.secret_ref,
                    &row.capabilities_json,
                    verified,
                )
                .unwrap()
        };
        store.save_model_profile(&before).unwrap();
        let edited = StoredModelProfile {
            label: "Edited label".into(),
            ..before.clone()
        };
        store.save_model_profile(&edited).unwrap();
        assert!(!persist_probe(&before));
        let current = store.model_profiles().unwrap().remove(0);
        assert!(persist_probe(&current));
        let saved = store.model_profiles().unwrap().remove(0);
        assert_eq!(saved.label, "Edited label");
        assert_eq!(saved.capabilities_json, verified);
        assert!(saved.updated_at > current.updated_at);
    }

    #[test]
    fn expiry_and_retention_are_batched_and_keep_approved_knowledge_and_provenance() {
        let store = Store::open(Path::new(":memory:")).unwrap();
        let candidate = |question_message: &str| {
            store
                .create_learning_candidate(&LearningCandidateDraft {
                    group_openid: "g".into(),
                    questioner_openid: "questioner".into(),
                    question: format!("Question from {question_message}"),
                    answer: "Answer".into(),
                    question_message_id: question_message.into(),
                    answer_message_ids: vec!["response".into()],
                    answerer_openids: vec!["answerer".into()],
                })
                .unwrap()
        };
        let approved = candidate("approved");
        let old_pending = candidate("expired first");
        let other_pending = candidate("expired second");
        let at = now();
        let anchor = at - 91 * 86400;
        let knowledge = store
            .save_knowledge(&KnowledgeDraft {
                question: "Source knowledge".into(),
                answer: "Verified answer".into(),
                scope: KnowledgeScope::Group("g".into()),
            })
            .unwrap();
        {
            let db = store.db();
            db.execute(
                "UPDATE learning_candidates SET status='approved',reviewed_at=?2 WHERE id=?1",
                params![approved, anchor],
            )
            .unwrap();
            db.execute(
                "UPDATE learning_candidates SET expires_at=?2 WHERE id=?1",
                params![old_pending, anchor + 1],
            )
            .unwrap();
            db.execute(
                "UPDATE learning_candidates SET expires_at=?2 WHERE id=?1",
                params![other_pending, at - 60],
            )
            .unwrap();
            db.execute(
                "UPDATE knowledge SET source_candidate_id=?2 WHERE id=?1",
                params![knowledge, approved],
            )
            .unwrap();
            db.execute(
                "INSERT INTO knowledge_source_members VALUES(?1,'g','answerer','answerer',?2,?3)",
                params![knowledge, approved, at],
            )
            .unwrap();
        }
        assert_eq!(store.expire_learning_candidates(1).unwrap(), 1);
        let expired = store.learning_candidate(old_pending).unwrap().unwrap();
        assert_eq!(expired.status, CandidateStatus::Expired);
        assert_eq!(expired.version, 2);
        assert_eq!(
            store
                .learning_candidate(other_pending)
                .unwrap()
                .unwrap()
                .status,
            CandidateStatus::Pending
        );
        assert_eq!(store.learning_retention_prune(1).unwrap(), 1);
        assert!(store.learning_candidate(approved).unwrap().is_none());
        assert!(store.learning_candidate(old_pending).unwrap().is_some());
        assert!(
            store
                .knowledge(knowledge)
                .unwrap()
                .unwrap()
                .source_candidate_id
                .is_none()
        );
        let sources: i64 = store.db().query_row(
            "SELECT COUNT(*) FROM knowledge_source_members WHERE knowledge_id=?1 AND member_openid='answerer' AND source_candidate_id IS NULL",
            [knowledge], |row| row.get(0),
        ).unwrap();
        assert_eq!(sources, 1);
        let candidate_sources: i64 = store
            .db()
            .query_row(
                "SELECT COUNT(*) FROM learning_candidate_members WHERE candidate_id=?1",
                [approved],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(candidate_sources, 0);
    }

    #[test]
    fn candidate_challenge_must_bind_the_displayed_version() {
        let store = Store::open(Path::new(":memory:")).unwrap();
        let id = store
            .create_learning_candidate(&LearningCandidateDraft {
                group_openid: "g".into(),
                questioner_openid: "questioner".into(),
                question: "Question".into(),
                answer: "Answer".into(),
                question_message_id: "question".into(),
                answer_message_ids: vec!["response".into()],
                answerer_openids: vec!["answerer".into()],
            })
            .unwrap();
        let hash = "c".repeat(64);
        assert!(
            store
                .edit_pending_candidate(id, 1, "Updated question", "Answer")
                .unwrap()
        );
        assert!(
            store
                .issue_candidate_review_confirmation_for_version(id, "g", "owner", &hash, 1)
                .is_err()
        );
        assert!(
            store
                .pending_confirmation(&hash, "g", "owner")
                .unwrap()
                .is_none()
        );
        assert!(
            store
                .issue_candidate_review_confirmation_for_version(id, "g", "owner", &hash, 2)
                .is_ok()
        );
    }

    #[test]
    fn deleted_learning_candidate_ids_cannot_retarget_owner_codes_or_panel_edits() {
        let store = Store::open(Path::new(":memory:")).unwrap();
        let draft = |question_message_id: &str| LearningCandidateDraft {
            group_openid: "g".into(),
            questioner_openid: "questioner".into(),
            question: "Same question".into(),
            answer: "Same answer".into(),
            question_message_id: question_message_id.into(),
            answer_message_ids: vec![format!("answer-{question_message_id}")],
            answerer_openids: vec!["answerer".into()],
        };
        let old_id = store
            .create_learning_candidate(&draft("old-question"))
            .unwrap();
        let old_code = hex::encode(sha2::Sha256::digest(b"old-candidate-preview"));
        store
            .issue_candidate_review_confirmation(old_id, "g", "owner", &old_code)
            .unwrap();
        assert!(store.delete_learning_candidate(old_id).unwrap());

        let new_id = store
            .create_learning_candidate(&draft("new-question"))
            .unwrap();
        assert!(new_id > old_id);
        assert!(
            !store
                .edit_pending_candidate(old_id, 1, "Redirected question", "Redirected answer")
                .unwrap()
        );
        assert!(
            store
                .review_learning_candidate(&CandidateReview {
                    candidate_id: new_id,
                    group_openid: "g".into(),
                    operator_openid: "owner".into(),
                    operator_role: "owner".into(),
                    message_id: "review".into(),
                    nonce_hash: old_code,
                    approve: true,
                })
                .is_err()
        );
        let new_candidate = store.learning_candidate(new_id).unwrap().unwrap();
        assert_eq!(new_candidate.status, CandidateStatus::Pending);
        assert_eq!(new_candidate.question_message_id, "new-question");
        assert_eq!(new_candidate.answer, "Same answer");
    }

    #[test]
    fn v6_migration_preserves_candidate_id_high_water_and_invalidates_old_preview_codes() {
        let file = tempfile::NamedTempFile::new().unwrap();
        let old_id;
        let old_code = hex::encode(sha2::Sha256::digest(b"v6-candidate-preview"));
        {
            let store = Store::open(file.path()).unwrap();
            old_id = store
                .create_learning_candidate(&LearningCandidateDraft {
                    group_openid: "g".into(),
                    questioner_openid: "questioner".into(),
                    question: "Question".into(),
                    answer: "Answer".into(),
                    question_message_id: "question".into(),
                    answer_message_ids: vec!["response".into()],
                    answerer_openids: vec!["answerer".into()],
                })
                .unwrap();
            store
                .issue_candidate_review_confirmation(old_id, "g", "owner", &old_code)
                .unwrap();
            store
                .db()
                .execute_batch("DROP TABLE learning_candidate_sequence; PRAGMA user_version=6;")
                .unwrap();
        }

        let store = Store::open(file.path()).unwrap();
        let new_id = store
            .create_learning_candidate(&LearningCandidateDraft {
                group_openid: "g".into(),
                questioner_openid: "questioner".into(),
                question: "Question 2".into(),
                answer: "Answer 2".into(),
                question_message_id: "question-2".into(),
                answer_message_ids: vec!["response-2".into()],
                answerer_openids: vec!["answerer".into()],
            })
            .unwrap();
        assert!(new_id > old_id);
        assert!(
            store
                .review_learning_candidate(&CandidateReview {
                    candidate_id: old_id,
                    group_openid: "g".into(),
                    operator_openid: "owner".into(),
                    operator_role: "owner".into(),
                    message_id: "review".into(),
                    nonce_hash: old_code,
                    approve: true,
                })
                .is_err()
        );
    }

    #[test]
    fn restore_keeps_the_larger_candidate_id_high_water_and_invalidates_snapshot_codes() {
        let store = Store::open(Path::new(":memory:")).unwrap();
        let snapshot_id = store
            .create_learning_candidate(&LearningCandidateDraft {
                group_openid: "g".into(),
                questioner_openid: "questioner".into(),
                question: "Question".into(),
                answer: "Answer".into(),
                question_message_id: "question".into(),
                answer_message_ids: vec!["response".into()],
                answerer_openids: vec!["answerer".into()],
            })
            .unwrap();
        let old_code = hex::encode(sha2::Sha256::digest(b"restored-candidate-preview"));
        store
            .issue_candidate_review_confirmation(snapshot_id, "g", "owner", &old_code)
            .unwrap();
        let snapshot = store.backup().unwrap();

        let later_id = store
            .create_learning_candidate(&LearningCandidateDraft {
                group_openid: "g".into(),
                questioner_openid: "questioner".into(),
                question: "Later question".into(),
                answer: "Later answer".into(),
                question_message_id: "later-question".into(),
                answer_message_ids: vec!["later-response".into()],
                answerer_openids: vec!["answerer".into()],
            })
            .unwrap();
        assert!(store.delete_learning_candidate(later_id).unwrap());

        let directory = tempfile::tempdir().unwrap();
        let backup_path = directory.path().join("snapshot.sqlite");
        std::fs::write(&backup_path, snapshot).unwrap();
        store.restore(&backup_path).unwrap();
        let new_id = store
            .create_learning_candidate(&LearningCandidateDraft {
                group_openid: "g".into(),
                questioner_openid: "questioner".into(),
                question: "Question".into(),
                answer: "Answer".into(),
                question_message_id: "new-question".into(),
                answer_message_ids: vec!["new-response".into()],
                answerer_openids: vec!["answerer".into()],
            })
            .unwrap();
        assert!(new_id > later_id);
        assert!(
            store
                .review_learning_candidate(&CandidateReview {
                    candidate_id: snapshot_id,
                    group_openid: "g".into(),
                    operator_openid: "owner".into(),
                    operator_role: "owner".into(),
                    message_id: "review".into(),
                    nonce_hash: old_code,
                    approve: true,
                })
                .is_err()
        );
    }

    #[test]
    fn restore_does_not_resurrect_consumed_moderation_confirmations() {
        let store = Store::open(Path::new(":memory:")).unwrap();
        store
            .record_official_group_message("g", "owner-message", "owner", "owner", now())
            .unwrap();
        store.set_group_feature_enabled("g", false, true).unwrap();

        let nonce_hash = hex::encode(sha2::Sha256::digest(b"one-time-moderation-confirmation"));
        let parameters = r#"{"member_openid":"member","minutes":5}"#;
        store
            .issue_confirmation(&nonce_hash, "g", "owner", "mute", parameters, now() + 120)
            .unwrap();
        let snapshot = store.backup().unwrap();

        assert!(
            store
                .consume_confirmation_if_parameters_match(
                    &nonce_hash,
                    "g",
                    "owner",
                    "mute",
                    parameters,
                    true,
                )
                .unwrap()
        );
        assert!(
            store
                .pending_confirmation(&nonce_hash, "g", "owner")
                .unwrap()
                .is_none()
        );

        let directory = tempfile::tempdir().unwrap();
        let backup_path = directory.path().join("before-consumption.sqlite");
        std::fs::write(&backup_path, snapshot).unwrap();
        store.restore(&backup_path).unwrap();

        assert!(
            store
                .pending_confirmation(&nonce_hash, "g", "owner")
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn restore_rejects_incomplete_current_schema_before_replacing_live_database() {
        let store = Store::open(Path::new(":memory:")).unwrap();
        let sentinel_id = store
            .save_knowledge(&KnowledgeDraft {
                question: "live database sentinel".into(),
                answer: "preserve current state".into(),
                scope: KnowledgeScope::Shared,
            })
            .unwrap();
        let directory = tempfile::tempdir().unwrap();
        let backup_path = directory.path().join("incomplete-current.sqlite");
        {
            let malformed = Connection::open(&backup_path).unwrap();
            malformed
                .execute_batch(
                    "CREATE TABLE messages(id INTEGER PRIMARY KEY,session TEXT NOT NULL,role TEXT NOT NULL,sender TEXT NOT NULL,content TEXT NOT NULL,created_at INTEGER NOT NULL);
                     INSERT INTO messages VALUES(1,'private:partial','user','user','passes old probe',1);
                     PRAGMA user_version=7;",
                )
                .unwrap();
        }

        assert!(store.restore(&backup_path).is_err());
        assert_eq!(
            store.knowledge(sentinel_id).unwrap().unwrap().answer,
            "preserve current state"
        );
    }

    #[test]
    fn restore_preserves_live_rows_when_staged_confirmation_invalidation_fails() {
        let store = Store::open(Path::new(":memory:")).unwrap();
        let live_id = store
            .save_knowledge(&KnowledgeDraft {
                question: "live database sentinel".into(),
                answer: "preserve current state".into(),
                scope: KnowledgeScope::Shared,
            })
            .unwrap();
        let archive = Store::open(Path::new(":memory:")).unwrap();
        archive
            .save_knowledge(&KnowledgeDraft {
                question: "archive sentinel".into(),
                answer: "replace current state".into(),
                scope: KnowledgeScope::Shared,
            })
            .unwrap();
        let directory = tempfile::tempdir().unwrap();
        let backup_path = directory.path().join("rejected-invalidation.sqlite");
        std::fs::write(&backup_path, archive.backup().unwrap()).unwrap();
        Connection::open(&backup_path)
            .unwrap()
            .execute_batch(
                "CREATE TRIGGER reject_restore_confirmation_invalidation
                 BEFORE UPDATE OF consumed_at ON pending_confirmations
                 WHEN OLD.consumed_at IS NULL
                 BEGIN SELECT RAISE(ABORT,'staged invalidation rejected'); END;
                 INSERT INTO pending_confirmations(nonce_hash,group_openid,operator_openid,action,parameters_json,expires_at)
                 VALUES('archive-confirmation','g','owner','mute','{}',9223372036854775807);",
            )
            .unwrap();

        assert!(store.restore(&backup_path).is_err());
        assert_eq!(
            store.knowledge(live_id).unwrap().unwrap().answer,
            "preserve current state"
        );
        assert!(
            store
                .list_knowledge(
                    Some(&KnowledgeScope::Shared),
                    "archive sentinel",
                    None,
                    10,
                    0
                )
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn session_keys_partition_channels() {
        let e = Event {
            id: "1".into(),
            channel: Channel::Onebot,
            scene: Scene::Private,
            target: "123".into(),
            sender: "123".into(),
            sender_name: String::new(),
            text: "hi".into(),
            mentioned: false,
            timestamp: 0,
            attachments: vec![],
            reply_to: None,
            proactive: false,
        };
        let mut o = e.clone();
        o.channel = Channel::Official;
        assert_ne!(e.session(), o.session());
    }
    #[test]
    fn retention_is_bounded() {
        let s = Store::open(Path::new(":memory:")).unwrap();
        for i in 0..10 {
            s.add_memory("x", "fact", &format!("fact{i}"), 1, 3)
                .unwrap();
        }
        assert_eq!(s.memories("x", "", 100, 0).unwrap().len(), 3);
    }
    #[test]
    fn upgrades_old_memory_tables_without_losing_rows() {
        let file = tempfile::NamedTempFile::new().unwrap();
        let db = Connection::open(file.path()).unwrap();
        db.execute_batch("CREATE TABLE memories(id INTEGER PRIMARY KEY,session TEXT NOT NULL,subject TEXT NOT NULL,text TEXT NOT NULL,importance INTEGER NOT NULL DEFAULT 2,updated_at INTEGER NOT NULL,UNIQUE(session,subject,text)); INSERT INTO memories(session,subject,text,importance,updated_at) VALUES('s','p','likes tea',2,1);")
            .unwrap();
        drop(db);
        let store = Store::open(file.path()).unwrap();
        let rows = store.memories("s", "tea", 10, 0).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].kind, MemoryKind::Fact);
    }
    #[test]
    fn restoring_an_old_database_migrates_memory_rows() {
        let file = tempfile::NamedTempFile::new().unwrap();
        let old = Connection::open(file.path()).unwrap();
        old.execute_batch("CREATE TABLE memories(id INTEGER PRIMARY KEY,session TEXT NOT NULL,subject TEXT NOT NULL,text TEXT NOT NULL,importance INTEGER NOT NULL DEFAULT 2,updated_at INTEGER NOT NULL,UNIQUE(session,subject,text)); INSERT INTO memories(session,subject,text,importance,updated_at) VALUES('s','p','likes tea',2,1);")
            .unwrap();
        drop(old);
        let store = Store::open(Path::new(":memory:")).unwrap();
        store.restore(file.path()).unwrap();
        let rows = store.memories("s", "", 10, 0).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].kind, MemoryKind::Fact);
    }

    #[test]
    fn schema_migrations_are_versioned_idempotent_and_preserve_legacy_rows() {
        let file = tempfile::NamedTempFile::new().unwrap();
        let db = Connection::open(file.path()).unwrap();
        db.execute_batch(
            "CREATE TABLE messages(id INTEGER PRIMARY KEY,session TEXT NOT NULL,role TEXT NOT NULL,sender TEXT NOT NULL,content TEXT NOT NULL,created_at INTEGER NOT NULL);
             CREATE TABLE memories(id INTEGER PRIMARY KEY,session TEXT NOT NULL,subject TEXT NOT NULL,text TEXT NOT NULL,importance INTEGER NOT NULL DEFAULT 2,updated_at INTEGER NOT NULL,UNIQUE(session,subject,text));
             CREATE TABLE settings(id INTEGER PRIMARY KEY CHECK(id=1),json TEXT NOT NULL);
             CREATE TABLE jobs(id INTEGER PRIMARY KEY,kind TEXT NOT NULL,session TEXT NOT NULL,due_at INTEGER NOT NULL,payload TEXT NOT NULL,enabled INTEGER NOT NULL DEFAULT 1,last_run INTEGER);
             INSERT INTO messages VALUES(1,'private:old','user','u','question',1),(2,'private:old','assistant','bot','answer',2);
             INSERT INTO memories(session,subject,text,importance,updated_at) VALUES('private:old','drink','likes tea',2,1);
             INSERT INTO settings VALUES(1,'{\"enabled\":true}');
             INSERT INTO jobs(kind,session,due_at,payload) VALUES('reminder','private:old',123,'{}');",
        )
        .unwrap();
        drop(db);

        let store = Store::open(file.path()).unwrap();
        let version = store
            .db()
            .pragma_query_value(None, "user_version", |row| row.get::<_, i64>(0))
            .unwrap();
        assert!(version > 0);
        assert_eq!(store.messages("private:old", 10).unwrap().len(), 2);
        assert_eq!(store.memories("private:old", "", 10, 0).unwrap().len(), 1);
        assert_eq!(
            store
                .db()
                .query_row("SELECT json FROM settings WHERE id=1", [], |row| row
                    .get::<_, String>(0))
                .unwrap(),
            "{\"enabled\":true}"
        );
        assert_eq!(
            store
                .db()
                .query_row("SELECT COUNT(*) FROM jobs", [], |row| row.get::<_, i64>(0))
                .unwrap(),
            1
        );
        for table in [
            "model_profiles",
            "model_runtime_state",
            "learning_candidates",
            "knowledge",
            "knowledge_source_members",
            "group_settings",
            "group_registry",
            "group_event_receipts",
            "official_group_messages",
            "official_reply_sequences",
            "pending_confirmations",
            "moderation_audit",
        ] {
            assert!(
                has_table(&store.db(), table).unwrap(),
                "missing migrated table {table}"
            );
        }

        drop(store);
        let reopened = Store::open(file.path()).unwrap();
        assert_eq!(reopened.messages("private:old", 10).unwrap().len(), 2);
        assert_eq!(
            reopened.memories("private:old", "", 10, 0).unwrap().len(),
            1
        );
        assert_eq!(
            reopened
                .db()
                .query_row("SELECT COUNT(*) FROM model_profiles", [], |row| row
                    .get::<_, i64>(0))
                .unwrap(),
            0
        );
        assert_eq!(
            reopened
                .db()
                .pragma_query_value(None, "user_version", |row| row.get::<_, i64>(0))
                .unwrap(),
            version
        );
    }

    #[test]
    fn restoring_a_legacy_backup_applies_domain_schema_without_losing_data() {
        let file = tempfile::NamedTempFile::new().unwrap();
        let legacy = Connection::open(file.path()).unwrap();
        legacy.execute_batch(
            "CREATE TABLE messages(id INTEGER PRIMARY KEY,session TEXT NOT NULL,role TEXT NOT NULL,sender TEXT NOT NULL,content TEXT NOT NULL,created_at INTEGER NOT NULL);
             CREATE TABLE memories(id INTEGER PRIMARY KEY,session TEXT NOT NULL,subject TEXT NOT NULL,text TEXT NOT NULL,importance INTEGER NOT NULL DEFAULT 2,updated_at INTEGER NOT NULL,UNIQUE(session,subject,text));
             INSERT INTO messages VALUES(1,'group:g','user','u','legacy question',1);
             INSERT INTO memories(session,subject,text,importance,updated_at) VALUES('group:g','drink','likes tea',3,2);",
        )
        .unwrap();
        drop(legacy);

        let store = Store::open(Path::new(":memory:")).unwrap();
        store.restore(file.path()).unwrap();
        assert_eq!(
            store.messages("group:g", 10).unwrap()[0].content,
            "legacy question"
        );
        assert_eq!(
            store.memories("group:g", "", 10, 0).unwrap()[0].text,
            "likes tea"
        );
        assert!(has_table(&store.db(), "knowledge").unwrap());
        assert!(has_table(&store.db(), "pending_confirmations").unwrap());
        assert!(
            store
                .db()
                .pragma_query_value(None, "user_version", |row| row.get::<_, i64>(0))
                .unwrap()
                > 0
        );
    }

    #[test]
    fn schema_v5_migration_preserves_audits_and_roundtrips_mute_minutes() {
        let file = tempfile::NamedTempFile::new().unwrap();
        let legacy = Connection::open(file.path()).unwrap();
        legacy
            .execute_batch(
                "CREATE TABLE moderation_audit(
                id INTEGER PRIMARY KEY,group_openid TEXT NOT NULL,operator_openid TEXT NOT NULL,
                operator_role TEXT NOT NULL,action TEXT NOT NULL,target_id TEXT NOT NULL,
                request_id TEXT,command_message_id TEXT NOT NULL,result TEXT NOT NULL,
                platform_error_code INTEGER,created_at INTEGER NOT NULL
             );
             PRAGMA user_version=5;",
            )
            .unwrap();
        legacy.execute(
            "INSERT INTO moderation_audit VALUES(7,'group-1','owner-1','owner','mute','member-1',NULL,'proposal-1','proposal_created',NULL,?1)",
            [now()],
        ).unwrap();
        drop(legacy);

        let store = Store::open(file.path()).unwrap();
        assert!(has_column(&store.db(), "moderation_audit", "mute_minutes").unwrap());
        assert_eq!(
            store.moderation_audits("group-1", 10).unwrap()[0].mute_minutes,
            None
        );
        store
            .add_moderation_audit(&ModerationAudit {
                id: 0,
                group_openid: "group-1".into(),
                operator_openid: "owner-1".into(),
                operator_role: "owner".into(),
                action: "mute".into(),
                target_id: "member-1".into(),
                request_id: None,
                command_message_id: "proposal-2".into(),
                result: "proposal_created".into(),
                platform_error_code: None,
                mute_minutes: Some(15),
                created_at: now(),
            })
            .unwrap();
        let rows = store.moderation_audits("group-1", 10).unwrap();
        assert_eq!(rows[0].mute_minutes, Some(15));
        assert_eq!(rows[1].mute_minutes, None);
        drop(store);

        let reopened = Store::open(file.path()).unwrap();
        assert_eq!(
            reopened.moderation_audits("group-1", 10).unwrap()[0].mute_minutes,
            Some(15)
        );
        assert_eq!(
            reopened
                .db()
                .pragma_query_value(None, "user_version", |row| row.get::<_, i64>(0))
                .unwrap(),
            LATEST_SCHEMA_VERSION
        );
    }

    #[test]
    fn restoring_a_schema_v5_backup_migrates_moderation_audit_in_place() {
        let file = tempfile::NamedTempFile::new().unwrap();
        let legacy = Connection::open(file.path()).unwrap();
        legacy.execute_batch(
            "CREATE TABLE moderation_audit(
                id INTEGER PRIMARY KEY,group_openid TEXT NOT NULL,operator_openid TEXT NOT NULL,
                operator_role TEXT NOT NULL,action TEXT NOT NULL,target_id TEXT NOT NULL,
                request_id TEXT,command_message_id TEXT NOT NULL,result TEXT NOT NULL,
                platform_error_code INTEGER,created_at INTEGER NOT NULL
             );
             INSERT INTO moderation_audit VALUES(9,'group-restore','admin-1','admin','mute','member-2',NULL,'event-1','success',NULL,456);
             PRAGMA user_version=5;",
        ).unwrap();
        drop(legacy);

        let store = Store::open(Path::new(":memory:")).unwrap();
        store.restore(file.path()).unwrap();
        let audit = store
            .moderation_audits("group-restore", 10)
            .unwrap()
            .remove(0);
        assert_eq!(audit.id, 9);
        assert_eq!(audit.result, "success");
        assert_eq!(audit.mute_minutes, None);
        assert!(has_column(&store.db(), "moderation_audit", "mute_minutes").unwrap());
        assert_eq!(
            store
                .db()
                .pragma_query_value(None, "user_version", |row| row.get::<_, i64>(0))
                .unwrap(),
            LATEST_SCHEMA_VERSION
        );
    }

    #[test]
    fn model_profiles_are_bounded_and_active_profile_cannot_be_deleted() {
        let store = Store::open(Path::new(":memory:")).unwrap();
        let profile = |id: &str| StoredModelProfile {
            id: id.into(),
            label: id.into(),
            protocol: "openai_chat_completions".into(),
            base_url: "https://api.example.com/v1".into(),
            model_id: "test-model".into(),
            timeout_secs: 30,
            max_tokens: 256,
            temperature: 0.2,
            capabilities_json: "{}".into(),
            secret_ref: "env:TEST_MODEL_KEY".into(),
            enabled: true,
            updated_at: now(),
        };
        for index in 0..50 {
            store
                .save_model_profile(&profile(&format!("p{index}")))
                .unwrap();
        }
        assert!(store.save_model_profile(&profile("overflow")).is_err());
        store.set_active_model_profile(Some("p0")).unwrap();
        assert!(store.delete_model_profile("p0").is_err());
        assert!(store.delete_model_profile("p1").unwrap());
        assert_eq!(store.model_profiles().unwrap().len(), 49);
    }

    #[test]
    fn knowledge_search_is_approved_only_and_applies_scope_before_candidate_limit() {
        let store = Store::open(Path::new(":memory:")).unwrap();
        let current = KnowledgeScope::Group("g-current".into());
        let target = store
            .save_knowledge(&KnowledgeDraft {
                question: "如何配置青竹".into(),
                answer: "把青竹设为默认模型".into(),
                scope: current.clone(),
            })
            .unwrap();
        let disabled = store
            .save_knowledge(&KnowledgeDraft {
                question: "青竹配置（旧版）".into(),
                answer: "此条已停用".into(),
                scope: current.clone(),
            })
            .unwrap();
        store
            .set_knowledge_status(disabled, KnowledgeStatus::Disabled)
            .unwrap();
        for index in 0..120 {
            store
                .save_knowledge(&KnowledgeDraft {
                    question: format!("青竹配置 {index}"),
                    answer: "other group secret".into(),
                    scope: KnowledgeScope::Group("g-other".into()),
                })
                .unwrap();
        }
        let fts_available: bool = store
            .db()
            .query_row(
                "SELECT enabled FROM schema_capabilities WHERE name='knowledge_fts5'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        let scopes = [current, KnowledgeScope::Shared];
        for use_fts in [fts_available, false] {
            store
                .db()
                .execute(
                    "UPDATE schema_capabilities SET enabled=?1 WHERE name='knowledge_fts5'",
                    [use_fts],
                )
                .unwrap();
            let hits = store.search_knowledge(&scopes, "青竹如何配置", 5).unwrap();
            assert_eq!(
                hits.iter().map(|hit| hit.entry.id).collect::<Vec<_>>(),
                vec![target]
            );
        }
    }

    #[test]
    fn bigram_fallback_scores_all_scoped_knowledge_before_limiting_candidates() {
        let store = Store::open(Path::new(":memory:")).unwrap();
        let target = store
            .save_knowledge(&KnowledgeDraft {
                question: "早期售后步骤怎么查询".into(),
                answer: "先检查订单状态".into(),
                scope: KnowledgeScope::Shared,
            })
            .unwrap();
        for index in 0..MAX_KNOWLEDGE_CANDIDATES {
            store
                .save_knowledge(&KnowledgeDraft {
                    question: format!("近期无关条目 {index}"),
                    answer: "这里没有匹配信息".into(),
                    scope: KnowledgeScope::Shared,
                })
                .unwrap();
        }
        store
            .db()
            .execute(
                "UPDATE schema_capabilities SET enabled=0 WHERE name='knowledge_fts5'",
                [],
            )
            .unwrap();

        let hits = store
            .search_knowledge(&[KnowledgeScope::Shared], "售后步骤", 5)
            .unwrap();
        assert_eq!(
            hits.iter().map(|hit| hit.entry.id).collect::<Vec<_>>(),
            vec![target]
        );
    }

    #[test]
    fn knowledge_search_handles_chinese_bigrams_and_separate_english_words_in_one_query() {
        let store = Store::open(Path::new(":memory:")).unwrap();
        let group = KnowledgeScope::Group("g1".into());
        let chinese = store
            .save_knowledge(&KnowledgeDraft {
                question: "怎样配置青竹客户端".into(),
                answer: "打开设置".into(),
                scope: group.clone(),
            })
            .unwrap();
        let english = store
            .save_knowledge(&KnowledgeDraft {
                question: "Select a model endpoint".into(),
                answer: "Save the settings".into(),
                scope: KnowledgeScope::Shared,
            })
            .unwrap();
        let scopes = [group, KnowledgeScope::Shared];
        let query = "API model profile：青竹登录";
        let expected = HashSet::from([chinese, english]);
        let ids = |hits: Vec<KnowledgeHit>| {
            hits.into_iter()
                .map(|hit| hit.entry.id)
                .collect::<HashSet<_>>()
        };
        assert_eq!(
            ids(store.search_knowledge(&scopes, query, 5).unwrap()),
            expected
        );
        store
            .db()
            .execute(
                "UPDATE schema_capabilities SET enabled=0 WHERE name='knowledge_fts5'",
                [],
            )
            .unwrap();
        assert_eq!(
            ids(store.search_knowledge(&scopes, query, 5).unwrap()),
            expected
        );
    }

    #[test]
    fn version_four_migration_reindexes_knowledge_without_changing_original_text() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("v4.sqlite");
        let store = Store::open(&path).unwrap();
        let question = "如何配置青竹客户端";
        let answer = "打开模型设置";
        let id = store
            .save_knowledge(&KnowledgeDraft {
                question: question.into(),
                answer: answer.into(),
                scope: KnowledgeScope::Shared,
            })
            .unwrap();
        let fts_available = {
            let db = store.db();
            let enabled: bool = db
                .query_row(
                    "SELECT enabled FROM schema_capabilities WHERE name='knowledge_fts5'",
                    [],
                    |row| row.get(0),
                )
                .unwrap();
            if enabled {
                db.execute_batch(
                    "DROP TABLE knowledge_fts;
                     CREATE VIRTUAL TABLE knowledge_fts USING fts5(question,answer);",
                )
                .unwrap();
                db.execute(
                    "INSERT INTO knowledge_fts(rowid,question,answer) VALUES(?1,?2,?3)",
                    params![id, question, answer],
                )
                .unwrap();
            }
            db.execute_batch(
                "UPDATE schema_capabilities SET enabled=0 WHERE name='knowledge_fts5';
                 UPDATE schema_capabilities SET enabled=4 WHERE name='schema_version';",
            )
            .unwrap();
            db.pragma_update(None, "user_version", 4).unwrap();
            enabled
        };
        drop(store);

        let reopened = Store::open(&path).unwrap();
        assert_eq!(
            reopened
                .db()
                .pragma_query_value(None, "user_version", |row| row.get::<_, i64>(0))
                .unwrap(),
            LATEST_SCHEMA_VERSION
        );
        assert_eq!(
            reopened
                .db()
                .query_row(
                    "SELECT enabled FROM schema_capabilities WHERE name='knowledge_fts5'",
                    [],
                    |row| row.get::<_, bool>(0)
                )
                .unwrap(),
            fts_available
        );
        let hits = reopened
            .search_knowledge(&[KnowledgeScope::Shared], "青竹", 5)
            .unwrap();
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].entry.id, id);
        assert_eq!(hits[0].entry.question, question);
        assert_eq!(hits[0].entry.answer, answer);
    }

    #[test]
    fn knowledge_import_rolls_back_every_row_when_a_later_entry_conflicts() {
        let store = Store::open(Path::new(":memory:")).unwrap();
        store
            .save_knowledge(&KnowledgeDraft {
                question: "已有知识".into(),
                answer: "保留原值".into(),
                scope: KnowledgeScope::Shared,
            })
            .unwrap();

        let result = store.import_knowledge(&[
            KnowledgeImportDraft {
                question: "新问题".into(),
                answer: "新答案".into(),
                scope: KnowledgeScope::Shared,
                status: KnowledgeStatus::Approved,
            },
            KnowledgeImportDraft {
                question: "已有知识".into(),
                answer: "不能覆盖".into(),
                scope: KnowledgeScope::Shared,
                status: KnowledgeStatus::Approved,
            },
        ]);
        assert!(result.is_err());
        assert_eq!(
            store
                .list_knowledge(Some(&KnowledgeScope::Shared), "", None, 100, 0)
                .unwrap()
                .len(),
            1
        );
        assert!(
            store
                .list_knowledge(Some(&KnowledgeScope::Shared), "新问题", None, 100, 0)
                .unwrap()
                .is_empty()
        );
        assert_eq!(store.knowledge(1).unwrap().unwrap().answer, "保留原值");
    }

    #[test]
    fn knowledge_import_checks_entry_bounds_before_writing_any_row() {
        let store = Store::open(Path::new(":memory:")).unwrap();
        let result = store.import_knowledge(&[
            KnowledgeImportDraft {
                question: "有效问题".into(),
                answer: "答案".into(),
                scope: KnowledgeScope::Shared,
                status: KnowledgeStatus::Approved,
            },
            KnowledgeImportDraft {
                question: "".into(),
                answer: "答案".into(),
                scope: KnowledgeScope::Shared,
                status: KnowledgeStatus::Approved,
            },
        ]);
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("entry 2 field question")
        );
        assert!(
            store
                .list_knowledge(Some(&KnowledgeScope::Shared), "", None, 100, 0)
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn knowledge_import_rejects_group_openids_with_whitespace_or_controls() {
        let store = Store::open(Path::new(":memory:")).unwrap();
        for group in ["g 1", "g\u{2003}1", "g\u{0007}1"] {
            let result = store.import_knowledge(&[
                KnowledgeImportDraft {
                    question: "有效问题".into(),
                    answer: "答案".into(),
                    scope: KnowledgeScope::Shared,
                    status: KnowledgeStatus::Approved,
                },
                KnowledgeImportDraft {
                    question: "群问题".into(),
                    answer: "答案".into(),
                    scope: KnowledgeScope::Group(group.into()),
                    status: KnowledgeStatus::Approved,
                },
            ]);
            assert!(
                result
                    .unwrap_err()
                    .to_string()
                    .contains("entry 2 field scope.group_openid")
            );
        }
        assert!(
            store
                .list_knowledge(None, "", None, 100, 0)
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn knowledge_import_rejects_duplicate_entries_in_the_same_batch() {
        let store = Store::open(Path::new(":memory:")).unwrap();
        let draft = |question: &str| KnowledgeImportDraft {
            question: question.into(),
            answer: "answer".into(),
            scope: KnowledgeScope::Shared,
            status: KnowledgeStatus::Approved,
        };
        assert!(
            store
                .import_knowledge(&[draft("Foo?"), draft("foo?")])
                .is_err()
        );
        assert!(
            store
                .list_knowledge(Some(&KnowledgeScope::Shared), "", None, 100, 0)
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn group_scope_uses_explicit_kind_and_group_openid_wire_fields() {
        let scope = KnowledgeScope::Group("openid-1".into());
        let json = serde_json::to_value(&scope).unwrap();
        assert_eq!(
            json,
            serde_json::json!({"kind":"group","group_openid":"openid-1"})
        );
        assert_eq!(
            serde_json::from_value::<KnowledgeScope>(json).unwrap(),
            scope
        );
        assert!(
            serde_json::from_value::<KnowledgeScope>(
                serde_json::json!({"kind":"group","qq_number":"123"})
            )
            .is_err()
        );
    }

    #[test]
    fn erasure_removes_shared_learned_knowledge_after_candidate_retention() {
        let store = Store::open(Path::new(":memory:")).unwrap();
        let candidate_id = store
            .create_learning_candidate(&LearningCandidateDraft {
                group_openid: "erase-group".into(),
                questioner_openid: "questioner-private-id".into(),
                question: "Question from retained candidate".into(),
                answer: "Answer from retained candidate".into(),
                question_message_id: "question-message".into(),
                answer_message_ids: vec!["answer-message".into()],
                answerer_openids: vec!["answerer-private-id".into()],
            })
            .unwrap();
        let code = hex::encode(sha2::Sha256::digest(b"retained-preview"));
        store
            .issue_candidate_review_confirmation(candidate_id, "erase-group", "owner", &code)
            .unwrap();
        let outcome = store
            .review_learning_candidate(&CandidateReview {
                candidate_id,
                group_openid: "erase-group".into(),
                operator_openid: "owner".into(),
                operator_role: "owner".into(),
                message_id: "review".into(),
                nonce_hash: code,
                approve: true,
            })
            .unwrap();
        let CandidateReviewOutcome::Approved(knowledge_id) = outcome else {
            panic!("owner approval did not create knowledge: {outcome:?}");
        };
        assert_eq!(
            store
                .set_knowledge_scope(knowledge_id, &KnowledgeScope::Shared)
                .unwrap(),
            Some(true)
        );
        assert_eq!(
            store.knowledge(knowledge_id).unwrap().unwrap().scope,
            KnowledgeScope::Shared
        );
        assert_eq!(
            store
                .set_knowledge_scope(knowledge_id, &KnowledgeScope::Group("erase-group".into()))
                .unwrap(),
            Some(true)
        );
        let duplicate_id = store
            .save_knowledge(&KnowledgeDraft {
                question: "question from retained candidate".into(),
                answer: "manual answer".into(),
                scope: KnowledgeScope::Shared,
            })
            .unwrap();
        assert!(
            store
                .set_knowledge_scope(knowledge_id, &KnowledgeScope::Shared)
                .unwrap_err()
                .to_string()
                .starts_with("knowledge duplicate conflict")
        );
        assert!(store.delete_knowledge(duplicate_id).unwrap());
        assert_eq!(
            store
                .set_knowledge_scope(knowledge_id, &KnowledgeScope::Shared)
                .unwrap(),
            Some(true)
        );
        assert!(
            store
                .set_knowledge_scope(
                    knowledge_id,
                    &KnowledgeScope::Group("unrelated-group".into())
                )
                .is_err()
        );
        assert_eq!(
            store
                .search_knowledge(&[KnowledgeScope::Shared], "retained candidate", 10)
                .unwrap()
                .len(),
            1
        );

        // This models the 90-day candidate retention path: provenance rows
        // survive while the candidate foreign key is set to NULL.
        assert!(store.delete_learning_candidate(candidate_id).unwrap());
        let stats = store
            .erase_learning_member_detailed("erase-group", "questioner-private-id")
            .unwrap();

        assert_eq!(stats.deleted_candidates, 0);
        assert_eq!(stats.deleted_knowledge, 1);
        assert_eq!(stats.deleted_sources, 2);
        assert!(store.knowledge(knowledge_id).unwrap().is_none());
        assert!(
            store
                .search_knowledge(&[KnowledgeScope::Shared], "retained candidate", 10)
                .unwrap()
                .is_empty()
        );
        let audit: String = store.db().query_row(
            "SELECT detail FROM traces WHERE session='learning-erasure' AND kind='member_erasure'",
            [],
            |row| row.get(0),
        ).unwrap();
        assert!(!audit.contains("questioner-private-id"));
        assert!(audit.contains("deleted_knowledge"));
    }

    #[test]
    fn erasure_after_candidate_retention_deletes_related_derived_knowledge_only() {
        let store = Store::open(Path::new(":memory:")).unwrap();
        let candidate_id = store
            .create_learning_candidate(&LearningCandidateDraft {
                group_openid: "retention-group".into(),
                questioner_openid: "questioner".into(),
                question: "question remains answerer sourced".into(),
                answer: "answer remains sourced".into(),
                question_message_id: "q".into(),
                answer_message_ids: vec!["a".into()],
                answerer_openids: vec!["answerer".into()],
            })
            .unwrap();
        let code = hex::encode(sha2::Sha256::digest(b"retention-review"));
        store
            .issue_candidate_review_confirmation(candidate_id, "retention-group", "owner", &code)
            .unwrap();
        let outcome = store
            .review_learning_candidate(&CandidateReview {
                candidate_id,
                group_openid: "retention-group".into(),
                operator_openid: "owner".into(),
                operator_role: "owner".into(),
                message_id: "review".into(),
                nonce_hash: code,
                approve: true,
            })
            .unwrap();
        let CandidateReviewOutcome::Approved(derived_id) = outcome else {
            panic!("approval failed");
        };
        assert!(store.delete_learning_candidate(candidate_id).unwrap());
        let other_id = store
            .save_knowledge(&KnowledgeDraft {
                question: "unrelated manual entry".into(),
                answer: "preserved".into(),
                scope: KnowledgeScope::Group("retention-group".into()),
            })
            .unwrap();

        let stats = store
            .erase_learning_member_detailed("retention-group", "answerer")
            .unwrap();

        assert_eq!(stats.deleted_candidates, 0);
        assert_eq!(stats.deleted_knowledge, 1);
        assert!(store.knowledge(derived_id).unwrap().is_none());
        assert!(store.knowledge(other_id).unwrap().is_some());
    }

    #[test]
    fn owner_review_rejects_candidate_when_group_knowledge_quota_is_full() {
        let store = Store::open(Path::new(":memory:")).unwrap();
        store.db().execute_batch(
            "WITH RECURSIVE seq(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM seq WHERE x<5000)
             INSERT INTO knowledge(scope_kind,group_openid,question,answer,normalized_question,status,created_at,updated_at,version)
             SELECT 'group','full-group','seed-'||x,'answer','seed-'||x,'approved',0,0,1 FROM seq;"
        ).unwrap();
        let candidate_id = store
            .create_learning_candidate(&LearningCandidateDraft {
                group_openid: "full-group".into(),
                questioner_openid: "questioner".into(),
                question: "new question".into(),
                answer: "new answer".into(),
                question_message_id: "q".into(),
                answer_message_ids: vec!["a".into()],
                answerer_openids: vec!["answerer".into()],
            })
            .unwrap();
        let code = hex::encode(sha2::Sha256::digest(b"quota-preview"));
        store
            .issue_candidate_review_confirmation(candidate_id, "full-group", "owner", &code)
            .unwrap();
        let result = store.review_learning_candidate(&CandidateReview {
            candidate_id,
            group_openid: "full-group".into(),
            operator_openid: "owner".into(),
            operator_role: "owner".into(),
            message_id: "review".into(),
            nonce_hash: code.clone(),
            approve: true,
        });

        assert!(
            result
                .unwrap_err()
                .to_string()
                .starts_with("knowledge capacity reached")
        );
        assert_eq!(
            store
                .learning_candidate(candidate_id)
                .unwrap()
                .unwrap()
                .status,
            CandidateStatus::Pending
        );
        assert!(
            store
                .pending_confirmation(&code, "full-group", "owner")
                .unwrap()
                .is_some()
        );
        assert_eq!(
            store
                .list_knowledge(
                    Some(&KnowledgeScope::Group("full-group".into())),
                    "new question",
                    None,
                    10,
                    0
                )
                .unwrap()
                .len(),
            0
        );
    }

    #[test]
    fn learning_candidate_approval_requires_owner_and_one_time_preview_binding() {
        let store = Store::open(Path::new(":memory:")).unwrap();
        let id = store
            .create_learning_candidate(&LearningCandidateDraft {
                group_openid: "g1".into(),
                questioner_openid: "member-q".into(),
                question: "问题".into(),
                answer: "答案".into(),
                question_message_id: "q-1".into(),
                answer_message_ids: vec!["a-1".into()],
                answerer_openids: vec!["member-a".into()],
            })
            .unwrap();
        let code = hex::encode(sha2::Sha256::digest(b"preview-code"));
        store
            .issue_candidate_review_confirmation(id, "g1", "owner-1", &code)
            .unwrap();
        let candidate = store.learning_candidate(id).unwrap().unwrap();
        assert!(
            store
                .review_learning_candidate(&CandidateReview {
                    candidate_id: id,
                    group_openid: "g1".into(),
                    operator_openid: "admin-1".into(),
                    operator_role: "admin".into(),
                    message_id: "review-1".into(),
                    nonce_hash: code.clone(),
                    approve: true,
                })
                .is_err()
        );
        let review = CandidateReview {
            candidate_id: id,
            group_openid: "g1".into(),
            operator_openid: "owner-1".into(),
            operator_role: "owner".into(),
            message_id: "review-1".into(),
            nonce_hash: code.clone(),
            approve: true,
        };
        assert!(
            store
                .edit_pending_candidate(id, candidate.version, "问题", "修改后的答案")
                .unwrap()
        );
        assert!(store.review_learning_candidate(&review).is_err());
        let new_code = hex::encode(sha2::Sha256::digest(b"new-preview-code"));
        store
            .issue_candidate_review_confirmation(id, "g1", "owner-1", &new_code)
            .unwrap();
        let review = CandidateReview {
            nonce_hash: new_code,
            ..review
        };
        let outcome = store.review_learning_candidate(&review).unwrap();
        let CandidateReviewOutcome::Approved(knowledge_id) = outcome else {
            panic!("owner approval did not create knowledge: {outcome:?}");
        };
        let knowledge = store.knowledge(knowledge_id).unwrap().unwrap();
        assert_eq!(knowledge.scope, KnowledgeScope::Group("g1".into()));
        assert_eq!(knowledge.answer, "修改后的答案");
        assert!(store.review_learning_candidate(&review).is_err());
    }

    #[test]
    fn expired_learning_candidate_review_requires_current_owner_preview() {
        let store = Store::open(Path::new(":memory:")).unwrap();
        let id = store
            .create_learning_candidate(&LearningCandidateDraft {
                group_openid: "expired-group".into(),
                questioner_openid: "member".into(),
                question: "Question".into(),
                answer: "Answer".into(),
                question_message_id: "q".into(),
                answer_message_ids: vec!["a".into()],
                answerer_openids: vec!["helper".into()],
            })
            .unwrap();
        let code = hex::encode(sha2::Sha256::digest(b"expired-review-preview"));
        store
            .issue_candidate_review_confirmation(id, "expired-group", "owner", &code)
            .unwrap();
        let expired_at = now() - 1;
        store
            .db()
            .execute(
                "UPDATE learning_candidates SET expires_at=?2 WHERE id=?1",
                params![id, expired_at],
            )
            .unwrap();
        assert_eq!(store.expire_learning_candidates(1).unwrap(), 1);
        let result = store.review_learning_candidate(&CandidateReview {
            candidate_id: id,
            group_openid: "expired-group".into(),
            operator_openid: "owner".into(),
            operator_role: "owner".into(),
            message_id: "review".into(),
            nonce_hash: code.clone(),
            approve: true,
        });
        assert_eq!(result.unwrap(), CandidateReviewOutcome::Expired);
        assert_eq!(
            store.learning_candidate(id).unwrap().unwrap().status,
            CandidateStatus::Expired
        );
        assert!(
            store
                .list_knowledge(
                    Some(&KnowledgeScope::Group("expired-group".into())),
                    "Question",
                    None,
                    10,
                    0
                )
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn group_event_receipts_are_independent_and_capacity_bounded() {
        let store = Store::open(Path::new(":memory:")).unwrap();
        assert!(
            store
                .claim_group_event_receipt(
                    "g:m:full",
                    "g",
                    "m",
                    "GROUP_MESSAGE_CREATE",
                    now() + 86400
                )
                .unwrap()
        );
        assert!(
            !store
                .claim_group_event_receipt(
                    "g:m:full",
                    "g",
                    "m",
                    "GROUP_MESSAGE_CREATE",
                    now() + 86400
                )
                .unwrap()
        );
        assert!(
            store
                .claim_group_event_receipt(
                    "g:m:at",
                    "g",
                    "m",
                    "GROUP_AT_MESSAGE_CREATE",
                    now() + 86400
                )
                .unwrap()
        );
        assert_eq!(
            store
                .db()
                .query_row("SELECT COUNT(*) FROM group_event_receipts", [], |row| row
                    .get::<_, i64>(
                    0
                ))
                .unwrap(),
            2
        );
    }

    #[test]
    fn official_group_message_ledger_stores_identity_without_content() {
        let store = Store::open(Path::new(":memory:")).unwrap();
        store
            .record_official_group_message("g1", "m1", "member-1", "owner", now())
            .unwrap();
        assert_eq!(
            store.official_group_message("g1", "m1").unwrap(),
            Some(("member-1".into(), "owner".into(), now()))
        );
        assert!(store.official_group_message("g2", "m1").unwrap().is_none());
        assert!(
            store
                .record_official_group_message("g1", "m2", "member-1", "superuser", now())
                .is_err()
        );
    }

    #[test]
    fn confirmation_lookup_and_consume_are_bound_and_one_time() {
        let store = Store::open(Path::new(":memory:")).unwrap();
        let nonce_hash = hex::encode(sha2::Sha256::digest(b"confirmation"));
        store
            .issue_confirmation(
                &nonce_hash,
                "g1",
                "owner-1",
                "mute",
                "{\"minutes\":5}",
                now() + 300,
            )
            .unwrap();
        assert!(
            store
                .pending_confirmation(&nonce_hash, "g2", "owner-1")
                .unwrap()
                .is_none()
        );
        assert_eq!(
            store
                .pending_confirmation(&nonce_hash, "g1", "owner-1")
                .unwrap()
                .unwrap()
                .action,
            "mute"
        );
        assert!(
            store
                .consume_confirmation(&nonce_hash, "g1", "owner-1", "remove")
                .unwrap()
                .is_none()
        );
        assert_eq!(
            store
                .consume_confirmation_any(&nonce_hash, "g1", "owner-1")
                .unwrap(),
            Some(("mute".into(), "{\"minutes\":5}".into()))
        );
        assert!(
            store
                .consume_confirmation_any(&nonce_hash, "g1", "owner-1")
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn moderation_and_confirmation_retention_respect_cutoffs_and_batch_limits() {
        let store = Store::open(Path::new(":memory:")).unwrap();
        let at = 1_800_000_000_i64;
        let audit_cutoff = at - 365 * 86_400;
        let confirmation_cutoff = at - 86_400;
        {
            let mut db = store.db();
            let tx = db.transaction().unwrap();
            for id in 1..=503_i64 {
                let created_at = match id {
                    501 => audit_cutoff,
                    502 => audit_cutoff + 1,
                    503 => at,
                    _ => audit_cutoff - 1,
                };
                tx.execute(
                    "INSERT INTO moderation_audit(id,group_openid,operator_openid,operator_role,action,target_id,command_message_id,result,created_at)
                     VALUES(?1,'group','owner','owner','mute','target','event','success',?2)",
                    params![id, created_at],
                ).unwrap();
            }
            for id in 1..=504_i64 {
                let (expires_at, consumed_at) = match id {
                    499 => (confirmation_cutoff - 1, Some(confirmation_cutoff - 2)),
                    500 => (confirmation_cutoff + 120, Some(confirmation_cutoff)),
                    501 => (confirmation_cutoff, None),
                    502 => (confirmation_cutoff + 1, None),
                    503 => (confirmation_cutoff + 120, Some(confirmation_cutoff + 1)),
                    504 => (at + 120, None),
                    _ if id % 2 == 0 => (confirmation_cutoff + 120, Some(confirmation_cutoff - 1)),
                    _ => (confirmation_cutoff - 1, None),
                };
                tx.execute(
                    "INSERT INTO pending_confirmations(id,nonce_hash,group_openid,operator_openid,action,parameters_json,expires_at,consumed_at)
                     VALUES(?1,?2,'group','owner','mute','{}',?3,?4)",
                    params![id, format!("{id:064x}"), expires_at, consumed_at],
                ).unwrap();
            }
            tx.commit().unwrap();
        }
        let remaining_ids = |sql: &str| {
            let db = store.db();
            let mut stmt = db.prepare(sql).unwrap();
            stmt.query_map([], |row| row.get::<_, i64>(0))
                .unwrap()
                .collect::<rusqlite::Result<Vec<_>>>()
                .unwrap()
        };
        let audits = "SELECT id FROM moderation_audit ORDER BY id";
        let confirmations = "SELECT id FROM pending_confirmations ORDER BY id";

        assert!(store.prune_moderation_audits_at(501, at).is_err());
        assert!(store.prune_pending_confirmations_at(501, at).is_err());
        assert_eq!(store.prune_moderation_audits_at(500, at).unwrap(), 500);
        assert_eq!(store.prune_pending_confirmations_at(500, at).unwrap(), 500);
        assert_eq!(remaining_ids(audits), vec![501, 502, 503]);
        assert_eq!(remaining_ids(confirmations), vec![501, 502, 503, 504]);

        assert_eq!(store.prune_moderation_audits_at(500, at).unwrap(), 1);
        assert_eq!(store.prune_pending_confirmations_at(500, at).unwrap(), 1);
        assert_eq!(remaining_ids(audits), vec![502, 503]);
        assert_eq!(remaining_ids(confirmations), vec![502, 503, 504]);
    }

    #[test]
    fn official_group_message_replay_refreshes_role_for_both_event_kinds() {
        let store = Store::open(Path::new(":memory:")).unwrap();
        store
            .record_official_group_message("g1", "m1", "member-1", "member", now())
            .unwrap();
        store
            .record_official_group_message("g1", "m1", "member-1", "owner", now() + 1)
            .unwrap();
        assert_eq!(
            store
                .official_group_member_role("g1", "member-1")
                .unwrap()
                .as_deref(),
            Some("owner")
        );
        assert_eq!(
            store.official_group_message("g1", "m1").unwrap().unwrap().1,
            "owner"
        );
        assert_eq!(store.db().query_row("SELECT COUNT(*) FROM official_group_messages WHERE group_openid='g1' AND message_id='m1'", [], |row| row.get::<_,i64>(0)).unwrap(), 1);
    }

    #[test]
    fn schema_v2_upgrades_group_message_roles_without_losing_rows_or_indexes() {
        let file = tempfile::NamedTempFile::new().unwrap();
        let db = Connection::open(file.path()).unwrap();
        db.execute_batch(
            "CREATE TABLE messages(id INTEGER PRIMARY KEY,session TEXT NOT NULL,role TEXT NOT NULL,sender TEXT NOT NULL,content TEXT NOT NULL,created_at INTEGER NOT NULL);
             CREATE TABLE memories(id INTEGER PRIMARY KEY,session TEXT NOT NULL,subject TEXT NOT NULL,text TEXT NOT NULL,importance INTEGER NOT NULL DEFAULT 2,updated_at INTEGER NOT NULL,UNIQUE(session,subject,text));
             CREATE TABLE settings(id INTEGER PRIMARY KEY CHECK(id=1),json TEXT NOT NULL);
             INSERT INTO messages VALUES(1,'private:legacy','user','u1','old message',111);
             INSERT INTO memories(session,subject,text,importance,updated_at) VALUES('private:legacy','drink','likes tea',2,112);
             INSERT INTO settings VALUES(1,'{\"enabled\":true}');
             CREATE TABLE official_group_messages(
                 group_openid TEXT NOT NULL,
                 message_id TEXT NOT NULL,
                 member_openid TEXT NOT NULL,
                 member_role TEXT NOT NULL CHECK(member_role IN ('member','admin','owner','unknown')),
                 created_at INTEGER NOT NULL,
                 PRIMARY KEY(group_openid,message_id)
             );
             CREATE INDEX official_group_messages_created ON official_group_messages(created_at);
             CREATE TABLE schema_capabilities(name TEXT PRIMARY KEY,enabled INTEGER NOT NULL);
             INSERT INTO official_group_messages VALUES('group-1','msg-1','member-1','owner',123);
             PRAGMA user_version=2;",
        )
        .unwrap();
        drop(db);

        let store = Store::open(file.path()).unwrap();
        assert_eq!(
            store.messages("private:legacy", 10).unwrap()[0].content,
            "old message"
        );
        assert_eq!(
            store.memories("private:legacy", "tea", 10, 0).unwrap()[0].text,
            "likes tea"
        );
        assert_eq!(
            store
                .db()
                .query_row("SELECT json FROM settings WHERE id=1", [], |row| row
                    .get::<_, String>(0))
                .unwrap(),
            "{\"enabled\":true}",
        );
        assert_eq!(
            store.official_group_message("group-1", "msg-1").unwrap(),
            Some(("member-1".into(), "owner".into(), 123))
        );
        store
            .db()
            .execute(
                "INSERT INTO official_group_messages VALUES('group-1','bot-msg','','bot',124)",
                [],
            )
            .unwrap();
        assert_eq!(
            store.official_group_message("group-1", "bot-msg").unwrap(),
            Some((String::new(), "bot".into(), 124))
        );
        assert_eq!(
            store
                .db()
                .pragma_query_value(None, "user_version", |row| row.get::<_, i64>(0))
                .unwrap(),
            LATEST_SCHEMA_VERSION
        );
        assert!(has_index(&store.db(), "official_group_messages_created").unwrap());
        assert!(has_index(&store.db(), "official_group_messages_member_role_lookup").unwrap());
        assert!(has_index(&store.db(), "official_reply_sequences_expiry").unwrap());
        for table in [
            "model_profiles",
            "model_runtime_state",
            "knowledge",
            "learning_candidates",
            "learning_candidate_members",
            "knowledge_source_members",
            "group_settings",
            "group_registry",
            "group_event_receipts",
            "pending_confirmations",
            "moderation_audit",
            "schema_capabilities",
        ] {
            assert!(
                has_table(&store.db(), table).unwrap(),
                "missing v4 domain table {table}"
            );
        }
        for index in [
            "knowledge_scope_status",
            "knowledge_identity",
            "learning_candidates_group_status",
            "learning_candidates_expires",
            "learning_candidate_member_lookup",
            "knowledge_source_member_lookup",
            "group_event_receipts_expiry",
            "pending_confirmations_expiry",
            "pending_confirmations_group",
            "moderation_audit_created",
            "moderation_audit_group_created",
        ] {
            assert!(
                has_index(&store.db(), index).unwrap(),
                "missing v4 domain index {index}"
            );
        }
        assert!(
            has_table(&store.db(), "knowledge_fts").unwrap() || {
                store
                    .db()
                    .query_row(
                        "SELECT enabled FROM schema_capabilities WHERE name='knowledge_fts5'",
                        [],
                        |row| row.get::<_, bool>(0),
                    )
                    .unwrap()
                    == false
            }
        );
        assert!(store.official_group_seen("group-1").unwrap());
    }

    #[test]
    fn schema_v3_backfills_domain_tables_marked_missing_by_the_earlier_migration() {
        let file = tempfile::NamedTempFile::new().unwrap();
        let db = Connection::open(file.path()).unwrap();
        db.execute_batch(
            "CREATE TABLE messages(id INTEGER PRIMARY KEY,session TEXT NOT NULL,role TEXT NOT NULL,sender TEXT NOT NULL,content TEXT NOT NULL,created_at INTEGER NOT NULL);
             INSERT INTO messages VALUES(1,'private:legacy-v3','user','u1','kept across v3 repair',123);
             CREATE TABLE official_group_messages(group_openid TEXT NOT NULL,message_id TEXT NOT NULL,member_openid TEXT NOT NULL,member_role TEXT NOT NULL CHECK(member_role IN ('member','admin','owner','unknown','bot')),created_at INTEGER NOT NULL,PRIMARY KEY(group_openid,message_id));
             CREATE INDEX official_group_messages_created ON official_group_messages(created_at);
             CREATE INDEX official_group_messages_member_role_lookup ON official_group_messages(group_openid,member_openid,created_at DESC,message_id DESC);
             INSERT INTO official_group_messages VALUES('group-v3','message-v3','owner-1','owner',124);
             CREATE TABLE official_reply_sequences(scope TEXT NOT NULL CHECK(scope IN ('group','c2c')),target TEXT NOT NULL,message_id TEXT NOT NULL,reserved_count INTEGER NOT NULL CHECK(reserved_count BETWEEN 1 AND 5),expires_at INTEGER NOT NULL,PRIMARY KEY(scope,target,message_id));
             CREATE INDEX official_reply_sequences_expiry ON official_reply_sequences(expires_at);
             CREATE TABLE schema_capabilities(name TEXT PRIMARY KEY,enabled INTEGER NOT NULL);
             INSERT INTO schema_capabilities VALUES('schema_version',3);
             PRAGMA user_version=3;",
        )
        .unwrap();
        drop(db);

        let store = Store::open(file.path()).unwrap();
        assert_eq!(
            store.messages("private:legacy-v3", 10).unwrap()[0].content,
            "kept across v3 repair"
        );
        assert_eq!(
            store
                .official_group_message("group-v3", "message-v3")
                .unwrap(),
            Some(("owner-1".into(), "owner".into(), 124))
        );
        assert_eq!(
            store
                .db()
                .pragma_query_value(None, "user_version", |row| row.get::<_, i64>(0))
                .unwrap(),
            LATEST_SCHEMA_VERSION
        );
        for table in [
            "model_profiles",
            "model_runtime_state",
            "knowledge",
            "learning_candidates",
            "group_settings",
            "group_event_receipts",
            "pending_confirmations",
            "moderation_audit",
        ] {
            assert!(
                has_table(&store.db(), table).unwrap(),
                "missing v4 table after v3 backfill: {table}"
            );
        }
        assert!(store.official_group_seen("group-v3").unwrap());
    }

    #[test]
    fn official_group_passive_reply_sequences_reserve_contiguous_durable_quota() {
        let file = tempfile::NamedTempFile::new().unwrap();
        let store = Store::open(file.path()).unwrap();
        let expires_at = now() + 3500;
        assert_eq!(
            store
                .reserve_official_replies("group", "group-1", "msg-1", expires_at, 5, 2)
                .unwrap(),
            1
        );
        assert_eq!(
            store
                .reserve_official_replies("group", "group-1", "msg-1", expires_at, 5, 3)
                .unwrap(),
            3
        );
        assert!(
            store
                .reserve_official_replies("group", "group-1", "msg-1", expires_at, 5, 1)
                .is_err()
        );
        assert_eq!(
            store
                .reserve_official_replies("c2c", "group-1", "msg-1", expires_at, 4, 4)
                .unwrap(),
            1
        );
        assert!(
            store
                .reserve_official_replies("c2c", "group-1", "msg-1", expires_at, 4, 1)
                .is_err()
        );
        assert_eq!(store.db().query_row(
            "SELECT expires_at FROM official_reply_sequences WHERE scope='group' AND target='group-1' AND message_id='msg-1'",
            [],
            |row| row.get::<_, i64>(0),
        ).unwrap(), expires_at);

        drop(store);
        let reopened = Store::open(file.path()).unwrap();
        assert!(
            reopened
                .reserve_official_replies("group", "group-1", "msg-1", expires_at, 5, 1)
                .is_err()
        );
        assert!(
            reopened
                .reserve_official_replies("group", "group-1", "expired", now() - 1, 5, 1)
                .is_err()
        );
        assert!(
            reopened
                .reserve_official_replies("private", "user-1", "bad-scope", expires_at, 5, 1)
                .is_err()
        );
    }

    #[test]
    fn official_group_reply_pruning_is_bounded_and_keeps_active_quotas() {
        let store = Store::open(Path::new(":memory:")).unwrap();
        let at = now();
        store
            .reserve_official_replies("group", "group-1", "active", at + 3600, 5, 1)
            .unwrap();
        for index in 0..3 {
            store.db().execute(
                "INSERT INTO official_reply_sequences(scope,target,message_id,reserved_count,expires_at) VALUES('group','group-1',?1,1,?2)",
                params![format!("expired-{index}"), at - 1],
            ).unwrap();
        }

        assert_eq!(store.prune_official_reply_sequences(2).unwrap(), 2);
        assert_eq!(
            store
                .db()
                .query_row(
                    "SELECT COUNT(*) FROM official_reply_sequences WHERE expires_at<=?1",
                    [at],
                    |row| row.get::<_, i64>(0),
                )
                .unwrap(),
            1
        );
        assert_eq!(store.db().query_row(
            "SELECT reserved_count FROM official_reply_sequences WHERE scope='group' AND target='group-1' AND message_id='active'",
            [],
            |row| row.get::<_, i64>(0),
        ).unwrap(), 1);
    }

    fn has_table(db: &Connection, table: &str) -> rusqlite::Result<bool> {
        db.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name=?1)",
            [table],
            |row| row.get(0),
        )
    }

    fn has_index(db: &Connection, index: &str) -> rusqlite::Result<bool> {
        db.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='index' AND name=?1)",
            [index],
            |row| row.get(0),
        )
    }

    #[test]
    fn memory_categories_and_search_are_persisted() {
        let store = Store::open(Path::new(":memory:")).unwrap();
        store
            .add_typed_memory(
                "s",
                MemoryKind::Style,
                "owner",
                "likes short answers",
                3,
                10,
            )
            .unwrap();
        let rows = store.memories("s", "short", 10, 0).unwrap();
        assert_eq!(rows[0].kind, MemoryKind::Style);
        assert_eq!(store.memories("s", "absent", 10, 0).unwrap().len(), 0);
    }
    #[test]
    fn cooldown_is_per_sender_and_session() {
        let s = Store::open(Path::new(":memory:")).unwrap();
        assert!(s.claim_cooldown("a", "u", 2).unwrap());
        assert!(!s.claim_cooldown("a", "u", 2).unwrap());
        assert!(s.claim_cooldown("b", "u", 2).unwrap());
    }
    #[test]
    fn proactive_state_rotates_goals_and_deduplicates_goodnight() {
        let store = Store::open(Path::new(":memory:")).unwrap();
        assert_eq!(
            store.claim_proactive("s", 60, None, 2).unwrap(),
            Some(ProactiveAction::Goal(0))
        );
        assert_eq!(store.claim_proactive("s", 60, None, 2).unwrap(), None);
        assert_eq!(
            store
                .claim_proactive("s", 60, Some("2026-11-21"), 2)
                .unwrap(),
            Some(ProactiveAction::Night)
        );
        assert_eq!(
            store
                .claim_proactive("s", 60, Some("2026-11-21"), 2)
                .unwrap(),
            None
        );
    }
}
