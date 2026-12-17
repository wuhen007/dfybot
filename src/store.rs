use crate::{
    config::Permission,
    types::{Event, Trace, now, truncate},
};
use anyhow::{Context, Result};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    cmp::Ordering,
    collections::{BinaryHeap, HashMap, HashSet},
    path::Path,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU8, Ordering as AtomicOrdering},
    },
};

pub const LATEST_SCHEMA_VERSION: i64 = 10;
pub(crate) const MAX_KNOWLEDGE_ARCHIVE_BYTES: usize = 10 * 1024 * 1024;
const MAX_KNOWLEDGE_CANDIDATES: usize = 100;
const MAX_KNOWLEDGE_QUERY_TERMS: usize = 64;
const MAX_MODERATION_PRUNE_BATCH: usize = 500;
const CONFIRMATION_RETENTION_SECS: i64 = 86_400;
const MODERATION_AUDIT_RETENTION_SECS: i64 = 365 * 86_400;
const MEMBER_EVENT_RECEIPT_CAPACITY: i64 = 100_000;
const MEMBER_EVENT_RECEIPT_PRUNE_BATCH: i64 = 500;

#[derive(Clone)]
pub struct Store(Arc<Mutex<Connection>>);

pub(crate) struct QueryCancellation {
    state: Arc<AtomicU8>,
}

pub(crate) struct QueryRun<'a> {
    cancellation: &'a QueryCancellation,
    connection: &'a Connection,
}

impl QueryCancellation {
    const PENDING: u8 = 0;
    const RUNNING: u8 = 1;
    const CANCELLED: u8 = 2;
    const RUNNING_CANCELLED: u8 = 3;
    const FINISHED: u8 = 4;

    fn new() -> Self {
        Self {
            state: Arc::new(AtomicU8::new(Self::PENDING)),
        }
    }

    fn begin<'a>(&'a self, connection: &'a Connection) -> Result<QueryRun<'a>> {
        self.state
            .compare_exchange(
                Self::PENDING,
                Self::RUNNING,
                AtomicOrdering::AcqRel,
                AtomicOrdering::Acquire,
            )
            .map_err(|_| anyhow::anyhow!("retrieval database query was cancelled"))?;
        let state = self.state.clone();
        connection.progress_handler(
            1000,
            Some(move || state.load(AtomicOrdering::Acquire) == Self::RUNNING_CANCELLED),
        );
        Ok(QueryRun {
            cancellation: self,
            connection,
        })
    }

    pub(crate) fn cancel(&self) {
        loop {
            match self.state.load(AtomicOrdering::Acquire) {
                Self::PENDING => {
                    if self
                        .state
                        .compare_exchange(
                            Self::PENDING,
                            Self::CANCELLED,
                            AtomicOrdering::AcqRel,
                            AtomicOrdering::Acquire,
                        )
                        .is_ok()
                    {
                        return;
                    }
                }
                Self::RUNNING => {
                    if self
                        .state
                        .compare_exchange(
                            Self::RUNNING,
                            Self::RUNNING_CANCELLED,
                            AtomicOrdering::AcqRel,
                            AtomicOrdering::Acquire,
                        )
                        .is_ok()
                    {
                        return;
                    }
                }
                Self::CANCELLED | Self::RUNNING_CANCELLED | Self::FINISHED => return,
                _ => return,
            }
        }
    }
}

impl Drop for QueryRun<'_> {
    fn drop(&mut self) {
        self.connection.progress_handler(0, None::<fn() -> bool>);
        self.cancellation
            .state
            .store(QueryCancellation::FINISHED, AtomicOrdering::Release);
    }
}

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
    #[serde(default)]
    pub source_count: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MemoryHit {
    pub memory: Memory,
    pub bm25: f64,
    pub match_level: u8,
}

#[derive(Debug, Clone)]
pub struct MemoryEmbedding {
    pub memory_id: i64,
    pub subject: String,
    pub text: String,
    pub content_hash: String,
}

struct VectorCandidate {
    memory: Memory,
    cosine: f32,
}

// BinaryHeap is a max-heap. Ordering the worst candidate first lets the heap
// discard each new row that cannot enter the bounded top-k.
impl PartialEq for VectorCandidate {
    fn eq(&self, other: &Self) -> bool {
        self.cosine.total_cmp(&other.cosine) == Ordering::Equal && self.memory.id == other.memory.id
    }
}
impl Eq for VectorCandidate {}
impl PartialOrd for VectorCandidate {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for VectorCandidate {
    fn cmp(&self, other: &Self) -> Ordering {
        self.cosine
            .total_cmp(&other.cosine)
            .reverse()
            .then_with(|| self.memory.id.cmp(&other.memory.id))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MemorySource {
    pub source_session: String,
    pub message_id: i64,
    pub role: String,
    pub created_at: i64,
    pub content_hash: String,
    pub original_present: bool,
    pub preview: Option<String>,
    pub stale: bool,
}

#[derive(Debug, Clone)]
pub struct MemorySourceInput {
    pub source_session: String,
    pub message_id: i64,
    pub role: String,
    pub created_at: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SourceMessage {
    pub id: i64,
    pub turn_id: i64,
    pub role: String,
    pub content: String,
    pub created_at: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MemoryExtractWindow {
    pub session: String,
    pub from_message_id: i64,
    pub through_message_id: i64,
    pub messages: Vec<SourceMessage>,
    pub lease_token: String,
}

#[derive(Debug, Clone)]
pub struct ExtractedMemoryDraft {
    pub memory: MemoryDraft,
    pub source_message_ids: Vec<i64>,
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

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StoredModelCatalog {
    pub model_ids: Vec<String>,
    pub truncated: bool,
    pub updated_at: i64,
}

fn model_catalog_endpoint_hash(base_url: &str) -> String {
    format!("{:x}", Sha256::digest(base_url.as_bytes()))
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
    pub welcome_enabled: bool,
    pub welcome_template: String,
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
    #[serde(default = "default_memory_extract_every")]
    pub memory_extract_every: usize,
    pub cooldown_secs: i64,
}
fn default_memory_extract_every() -> usize {
    4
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
        candidate.execute_batch("PRAGMA foreign_keys=ON;")?;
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
        // A task holding a lease from before restore must not commit into this snapshot.
        tx.execute(
            "UPDATE memory_extract_state SET lease_until=0,lease_token=NULL WHERE lease_token IS NOT NULL",
            [],
        )?;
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
    pub fn model_catalog(&self, base_url: &str) -> Result<Option<StoredModelCatalog>> {
        let endpoint_hash = model_catalog_endpoint_hash(base_url);
        let db = self.db();
        let saved = db
            .query_row(
                "SELECT models_json,truncated,updated_at FROM model_catalog_cache WHERE endpoint_hash=?1",
                [endpoint_hash],
                |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, bool>(1)?,
                        row.get::<_, i64>(2)?,
                    ))
                },
            )
            .optional()?;
        saved
            .map(|(models_json, truncated, updated_at)| {
                let model_ids: Vec<String> = serde_json::from_str(&models_json)?;
                if model_ids.is_empty()
                    || model_ids.len() > 500
                    || model_ids
                        .iter()
                        .any(|id| id.is_empty() || id.chars().count() > 200)
                {
                    anyhow::bail!("saved model catalog is invalid");
                }
                Ok(StoredModelCatalog {
                    model_ids,
                    truncated,
                    updated_at,
                })
            })
            .transpose()
    }
    pub fn save_model_catalog(
        &self,
        base_url: &str,
        model_ids: &[String],
        truncated: bool,
    ) -> Result<i64> {
        if model_ids.is_empty()
            || model_ids.len() > 500
            || model_ids
                .iter()
                .any(|id| id.is_empty() || id.chars().count() > 200)
        {
            anyhow::bail!("model catalog is invalid");
        }
        let endpoint_hash = model_catalog_endpoint_hash(base_url);
        let models_json = serde_json::to_string(model_ids)?;
        let updated_at = now();
        let mut db = self.db();
        let tx = db.transaction()?;
        tx.execute(
            "INSERT INTO model_catalog_cache(endpoint_hash,models_json,truncated,updated_at)
             VALUES(?1,?2,?3,?4)
             ON CONFLICT(endpoint_hash) DO UPDATE SET models_json=excluded.models_json,truncated=excluded.truncated,updated_at=excluded.updated_at",
            params![endpoint_hash, models_json, truncated, updated_at],
        )?;
        tx.execute(
            "DELETE FROM model_catalog_cache WHERE endpoint_hash IN (
                SELECT endpoint_hash FROM model_catalog_cache ORDER BY updated_at DESC LIMIT -1 OFFSET 100
             )",
            [],
        )?;
        tx.commit()?;
        Ok(updated_at)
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
        let exists: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM model_profiles WHERE id=?1)",
            [profile_id],
            |row| row.get(0),
        )?;
        if !exists {
            tx.commit()?;
            return Ok(false);
        }
        let active: Option<String> = tx
            .query_row(
                "SELECT active_profile_id FROM model_runtime_state WHERE id=1",
                [],
                |row| row.get(0),
            )
            .optional()?
            .flatten();
        if active.as_deref() == Some(profile_id) {
            tx.execute(
                "UPDATE model_runtime_state SET active_profile_id=NULL,updated_at=?1 WHERE id=1",
                [now()],
            )?;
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
            "INSERT INTO group_settings(group_openid,learning_enabled,moderation_enabled,last_full_message_at,recv_mode,capability_json,welcome_enabled,welcome_template,updated_at)
             VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9)
             ON CONFLICT(group_openid) DO UPDATE SET learning_enabled=excluded.learning_enabled,moderation_enabled=excluded.moderation_enabled,last_full_message_at=excluded.last_full_message_at,recv_mode=excluded.recv_mode,capability_json=excluded.capability_json,welcome_enabled=excluded.welcome_enabled,welcome_template=excluded.welcome_template,updated_at=excluded.updated_at",
            params![settings.group_openid,settings.learning_enabled,settings.moderation_enabled,settings.last_full_message_at,settings.recv_mode,settings.capability_json,settings.welcome_enabled,settings.welcome_template,settings.updated_at],
        )?;
        tx.commit()?;
        Ok(())
    }
    pub fn group_settings(&self, group_openid: &str) -> Result<Option<StoredGroupSettings>> {
        Ok(self
            .db()
            .query_row(
                "SELECT group_openid,learning_enabled,moderation_enabled,last_full_message_at,recv_mode,capability_json,welcome_enabled,welcome_template,updated_at FROM group_settings WHERE group_openid=?1",
                [group_openid],
                |row| {
                    Ok(StoredGroupSettings {
                        group_openid: row.get(0)?,
                        learning_enabled: row.get(1)?,
                        moderation_enabled: row.get(2)?,
                        last_full_message_at: row.get(3)?,
                        recv_mode: row.get(4)?,
                        capability_json: row.get(5)?,
                        welcome_enabled: row.get(6)?,
                        welcome_template: row.get(7)?,
                        updated_at: row.get(8)?,
                    })
                },
            )
            .optional()?)
    }
    pub fn set_group_welcome(
        &self,
        group_openid: &str,
        enabled: bool,
        template: &str,
    ) -> Result<()> {
        let db = self.db();
        db.execute(
            "INSERT INTO group_settings(group_openid,welcome_enabled,welcome_template,updated_at) VALUES(?1,?2,?3,?4)
             ON CONFLICT(group_openid) DO UPDATE SET welcome_enabled=excluded.welcome_enabled,welcome_template=excluded.welcome_template,updated_at=excluded.updated_at",
            params![group_openid, enabled, template, now()],
        )?;
        Ok(())
    }
    pub fn group_welcome(&self, group_openid: &str) -> Result<(bool, String)> {
        Ok(self.db().query_row(
            "SELECT COALESCE(welcome_enabled,0),COALESCE(welcome_template,'') FROM group_settings WHERE group_openid=?1",
            [group_openid],
            |row| Ok((row.get(0)?, row.get(1)?)),
        ).optional()?.unwrap_or((false, String::new())))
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
    /// Atomically claims one official member event. Member-add claims are
    /// limited to 20 per minute and 1,000 per rolling 24 hours per group.
    pub fn claim_member_event_receipt(
        &self,
        dedupe_key: &str,
        group_openid: &str,
        event_kind: &str,
        member_openid: &str,
        welcome_attempt: bool,
        claimed_at: i64,
        expires_at: i64,
    ) -> Result<bool> {
        if expires_at <= claimed_at {
            anyhow::bail!("member event receipt expiration must be after claim time");
        }
        let mut db = self.db();
        let tx = db.transaction()?;
        tx.execute(
            "DELETE FROM member_event_receipts WHERE rowid IN (SELECT rowid FROM member_event_receipts WHERE expires_at<=?1 ORDER BY expires_at LIMIT ?2)",
            params![claimed_at, MEMBER_EVENT_RECEIPT_PRUNE_BATCH],
        )?;
        tx.execute(
            "DELETE FROM member_event_receipts WHERE dedupe_key=?1 AND group_openid=?2 AND event_kind=?3 AND member_openid=?4 AND expires_at<=?5",
            params![dedupe_key, group_openid, event_kind, member_openid, claimed_at],
        )?;
        let duplicate: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM member_event_receipts WHERE dedupe_key=?1 AND group_openid=?2 AND event_kind=?3 AND member_openid=?4)",
            params![dedupe_key, group_openid, event_kind, member_openid],
            |row| row.get(0),
        )?;
        if duplicate {
            tx.commit()?;
            return Ok(false);
        }
        let count: i64 = tx.query_row("SELECT COUNT(*) FROM member_event_receipts", [], |row| {
            row.get(0)
        })?;
        if count >= MEMBER_EVENT_RECEIPT_CAPACITY {
            tx.commit()?;
            return Ok(false);
        }
        if event_kind == "GROUP_MEMBER_ADD" && welcome_attempt {
            let minute_count: i64 = tx.query_row(
                "SELECT COUNT(*) FROM member_event_receipts WHERE group_openid=?1 AND event_kind='GROUP_MEMBER_ADD' AND welcome_status=1 AND claimed_at>?2 AND claimed_at<=?3",
                params![group_openid, claimed_at.saturating_sub(60), claimed_at], |row| row.get(0))?;
            let day_count: i64 = tx.query_row(
                "SELECT COUNT(*) FROM member_event_receipts WHERE group_openid=?1 AND event_kind='GROUP_MEMBER_ADD' AND welcome_status=1 AND claimed_at>?2 AND claimed_at<=?3",
                params![group_openid, claimed_at.saturating_sub(86_400), claimed_at], |row| row.get(0))?;
            if minute_count >= 20 || day_count >= 1_000 {
                // Persist the dropped event too, so a duplicate delivery cannot
                // become a delayed welcome after the rolling window clears.
                tx.execute(
                    "INSERT INTO member_event_receipts(dedupe_key,group_openid,event_kind,member_openid,claimed_at,expires_at,welcome_status) VALUES(?1,?2,?3,?4,?5,?6,2)",
                    params![dedupe_key, group_openid, event_kind, member_openid, claimed_at, expires_at],
                )?;
                tx.commit()?;
                return Ok(false);
            }
        }
        tx.execute(
            "INSERT INTO member_event_receipts(dedupe_key,group_openid,event_kind,member_openid,claimed_at,expires_at,welcome_status) VALUES(?1,?2,?3,?4,?5,?6,?7)",
            params![dedupe_key, group_openid, event_kind, member_openid, claimed_at, expires_at, event_kind == "GROUP_MEMBER_ADD" && welcome_attempt],
        )?;
        tx.commit()?;
        Ok(true)
    }
    /// Reserves a welcome send for a previously deduplicated member-add event.
    /// Status 1 counts toward rolling limits; status 2 records a dropped event.
    pub fn claim_member_welcome_send(
        &self,
        dedupe_key: &str,
        group_openid: &str,
        member_openid: &str,
        claimed_at: i64,
    ) -> Result<bool> {
        let mut db = self.db();
        let tx = db.transaction()?;
        tx.execute(
            "DELETE FROM member_event_receipts WHERE rowid IN (SELECT rowid FROM member_event_receipts WHERE expires_at<=?1 ORDER BY expires_at LIMIT ?2)",
            params![claimed_at, MEMBER_EVENT_RECEIPT_PRUNE_BATCH],
        )?;
        let status: Option<i64> = tx
            .query_row(
                "SELECT welcome_status FROM member_event_receipts WHERE dedupe_key=?1 AND group_openid=?2 AND event_kind='GROUP_MEMBER_ADD' AND member_openid=?3 AND expires_at>?4",
                params![dedupe_key, group_openid, member_openid, claimed_at],
                |row| row.get(0),
            )
            .optional()?;
        if status != Some(0) {
            tx.commit()?;
            return Ok(false);
        }
        let minute_count: i64 = tx.query_row(
            "SELECT COUNT(*) FROM member_event_receipts WHERE group_openid=?1 AND event_kind='GROUP_MEMBER_ADD' AND welcome_status=1 AND claimed_at>?2 AND claimed_at<=?3",
            params![group_openid, claimed_at.saturating_sub(60), claimed_at],
            |row| row.get(0),
        )?;
        let day_count: i64 = tx.query_row(
            "SELECT COUNT(*) FROM member_event_receipts WHERE group_openid=?1 AND event_kind='GROUP_MEMBER_ADD' AND welcome_status=1 AND claimed_at>?2 AND claimed_at<=?3",
            params![group_openid, claimed_at.saturating_sub(86_400), claimed_at],
            |row| row.get(0),
        )?;
        let allowed = minute_count < 20 && day_count < 1_000;
        tx.execute(
            "UPDATE member_event_receipts SET welcome_status=?5,claimed_at=?6 WHERE dedupe_key=?1 AND group_openid=?2 AND event_kind='GROUP_MEMBER_ADD' AND member_openid=?3 AND welcome_status=0 AND expires_at>?4",
            params![dedupe_key, group_openid, member_openid, claimed_at, if allowed { 1 } else { 2 }, claimed_at],
        )?;
        tx.commit()?;
        Ok(allowed)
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
                "admin_permissions",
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
            "SELECT r.group_openid,COALESCE(s.learning_enabled,0),COALESCE(s.moderation_enabled,0),s.last_full_message_at,s.recv_mode,COALESCE(s.capability_json,'{}'),COALESCE(s.welcome_enabled,0),COALESCE(s.welcome_template,''),COALESCE(s.updated_at,r.last_seen_at)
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
                    welcome_enabled: row.get(6)?,
                    welcome_template: row.get(7)?,
                    updated_at: row.get(8)?,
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
    pub(crate) fn retrieval_query_cancellation(&self) -> Arc<QueryCancellation> {
        Arc::new(QueryCancellation::new())
    }

    pub fn claim_memory_extract_window(
        &self,
        event: &Event,
        threshold: usize,
        max_rounds: usize,
        max_chars: usize,
    ) -> Result<Option<MemoryExtractWindow>> {
        if !event.is_private()
            || event.proactive
            || threshold == 0
            || max_rounds == 0
            || max_chars == 0
        {
            return Ok(None);
        }
        let mut db = self.db();
        let tx = db.transaction()?;
        let session = event.session();
        tx.execute(
            "INSERT OR IGNORE INTO memory_extract_state(session) VALUES(?1)",
            [&session],
        )?;
        let (cursor, retry_at, lease_until): (i64, i64, i64) = tx.query_row(
            "SELECT last_message_id,next_retry_at,lease_until FROM memory_extract_state WHERE session=?1",
            [&session], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )?;
        let at = now();
        if retry_at > at || lease_until > at {
            return Ok(None);
        }
        let mut stmt = tx.prepare("SELECT turn_id,min(id),max(id),count(*),max(CASE WHEN role='user' THEN 1 ELSE 0 END),max(CASE WHEN role='assistant' THEN 1 ELSE 0 END),sum(length(content)),max(is_proactive) FROM messages WHERE session=?1 AND turn_id IS NOT NULL AND id>?2 GROUP BY turn_id ORDER BY min(id)")?;
        let turns = stmt
            .query_map(params![session, cursor], |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, i64>(1)?,
                    r.get::<_, i64>(2)?,
                    r.get::<_, i64>(3)?,
                    r.get::<_, i64>(4)?,
                    r.get::<_, i64>(5)?,
                    r.get::<_, i64>(6)?,
                    r.get::<_, i64>(7)?,
                ))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        drop(stmt);
        let mut complete = Vec::new();
        let mut chars = 0usize;
        for turn in turns {
            if turn.3 != 2 || turn.4 != 1 || turn.5 != 1 || turn.7 != 0 {
                break;
            }
            if complete.len() == max_rounds {
                break;
            }
            let turn_chars: usize = {
                let mut q = tx.prepare(
                    "SELECT content FROM messages WHERE session=?1 AND turn_id=?2 ORDER BY id",
                )?;
                let contents = q
                    .query_map(params![session, turn.0], |r| r.get::<_, String>(0))?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                contents
                    .iter()
                    .map(|s| truncate(s, 500).chars().count())
                    .sum()
            };
            if chars.saturating_add(turn_chars) > max_chars {
                break;
            }
            chars += turn_chars;
            complete.push((turn.0, turn.1, turn.2));
        }
        if complete.len() < threshold {
            return Ok(None);
        }
        let turns = &complete[..complete.len().min(max_rounds)];
        let from = turns[0].1;
        let through = turns.last().unwrap().2;
        let rows = {
            let mut q = tx.prepare("SELECT id,turn_id,role,content,created_at FROM messages WHERE session=?1 AND id BETWEEN ?2 AND ?3 AND turn_id IS NOT NULL AND is_proactive=0 ORDER BY id")?;
            let collected = q
                .query_map(params![session, from, through], |r| {
                    Ok(SourceMessage {
                        id: r.get(0)?,
                        turn_id: r.get(1)?,
                        role: r.get(2)?,
                        content: truncate(&r.get::<_, String>(3)?, 500),
                        created_at: r.get(4)?,
                    })
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            collected
        };
        let token = uuid::Uuid::new_v4().to_string();
        let changed = tx.execute("UPDATE memory_extract_state SET lease_until=?2,lease_token=?3 WHERE session=?1 AND last_message_id=?4 AND lease_until<=?5", params![session,at+300,token,cursor,at])?;
        if changed != 1 {
            return Ok(None);
        }
        tx.commit()?;
        Ok(Some(MemoryExtractWindow {
            session,
            from_message_id: from,
            through_message_id: through,
            messages: rows,
            lease_token: token,
        }))
    }

    pub fn commit_extracted_memories(
        &self,
        window: &MemoryExtractWindow,
        memory_scope: &str,
        drafts: &[ExtractedMemoryDraft],
        memory_limit: usize,
    ) -> Result<usize> {
        if memory_scope != "*" && memory_scope != window.session {
            anyhow::bail!("invalid memory scope");
        }
        let valid_users: HashSet<i64> = window
            .messages
            .iter()
            .filter(|m| m.role == "user")
            .map(|m| m.id)
            .collect();
        let mut prepared = Vec::new();
        for draft in drafts.iter().take(3) {
            if draft.source_message_ids.is_empty()
                || draft.source_message_ids.len() > 20
                || draft
                    .source_message_ids
                    .iter()
                    .any(|id| !valid_users.contains(id))
            {
                anyhow::bail!("invalid memory source ids");
            }
            let memory = MemoryDraft {
                session: memory_scope.into(),
                kind: draft.memory.kind,
                subject: draft.memory.subject.clone(),
                text: draft.memory.text.clone(),
                importance: draft.memory.importance,
            };
            let sources = draft
                .source_message_ids
                .iter()
                .filter_map(|id| {
                    window
                        .messages
                        .iter()
                        .find(|m| m.id == *id)
                        .map(|m| MemorySourceInput {
                            source_session: window.session.clone(),
                            message_id: *id,
                            role: "user".into(),
                            created_at: m.created_at,
                        })
                })
                .collect::<Vec<_>>();
            prepared.push((memory, sources));
        }
        let mut db = self.db();
        let tx = db.transaction()?;
        let (cursor,token,lease_until): (i64,Option<String>,i64) = tx.query_row("SELECT last_message_id,lease_token,lease_until FROM memory_extract_state WHERE session=?1",[&window.session],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?)))?;
        if cursor >= window.through_message_id
            || token.as_deref() != Some(window.lease_token.as_str())
            || lease_until < now()
        {
            anyhow::bail!("memory extraction lease is no longer valid");
        }
        for (draft, sources) in &prepared {
            let subject = truncate(&draft.subject, 100);
            let text = truncate(&draft.text, 1000);
            let hash = content_hash(&subject, &text);
            tx.execute("INSERT INTO memories(session,kind,subject,text,importance,updated_at,status) VALUES(?1,?2,?3,?4,?5,?6,'active') ON CONFLICT(session,subject,text) DO UPDATE SET kind=excluded.kind,importance=max(importance,excluded.importance),updated_at=excluded.updated_at,status='active'",params![memory_scope,draft.kind.as_str(),subject,text,draft.importance.min(5),now()])?;
            let id: i64 = tx.query_row(
                "SELECT id FROM memories WHERE session=?1 AND subject=?2 AND text=?3",
                params![memory_scope, subject, text],
                |r| r.get(0),
            )?;
            sync_memory_fts(&tx, id, &subject, &text)?;
            for source in sources {
                tx.execute("INSERT OR IGNORE INTO memory_sources(memory_id,source_session,message_id,role,created_at,content_hash) VALUES(?1,?2,?3,?4,?5,?6)",params![id,window.session,source.message_id,"user",source.created_at,hash])?;
            }
        }
        if !prepared.is_empty() {
            tx.execute("DELETE FROM memories WHERE session=?1 AND id NOT IN (SELECT id FROM memories WHERE session=?1 ORDER BY importance DESC,updated_at DESC LIMIT ?2)",params![memory_scope,memory_limit.max(1) as i64])?;
            prune_memory_fts(&tx)?;
        }
        let updated=tx.execute("UPDATE memory_extract_state SET last_message_id=?2,next_retry_at=0,fail_count=0,lease_until=0,lease_token=NULL WHERE session=?1 AND lease_token=?3 AND last_message_id=?4",params![window.session,window.through_message_id,window.lease_token,cursor])?;
        if updated != 1 {
            anyhow::bail!("memory extraction cursor changed");
        }
        tx.commit()?;
        Ok(prepared.len())
    }

    pub fn defer_memory_extraction(
        &self,
        window: &MemoryExtractWindow,
        retry_after_secs: u64,
    ) -> Result<u64> {
        let mut db = self.db();
        let tx = db.transaction()?;
        let failures: i64 = tx.query_row(
            "SELECT fail_count FROM memory_extract_state WHERE session=?1 AND lease_token=?2",
            params![window.session, window.lease_token],
            |r| r.get(0),
        )?;
        let retry = retry_after_secs.max(30).min(1800).max(
            (30i64.saturating_mul(1i64.checked_shl(failures.min(6) as u32).unwrap_or(i64::MAX)))
                .min(1800) as u64,
        );
        let updated=tx.execute("UPDATE memory_extract_state SET fail_count=fail_count+1,next_retry_at=?3,lease_until=0,lease_token=NULL WHERE session=?1 AND lease_token=?2",params![window.session,window.lease_token,now()+retry as i64])?;
        if updated != 1 {
            anyhow::bail!("memory extraction lease is no longer valid");
        }
        tx.commit()?;
        Ok(retry)
    }
    pub fn defer_busy_memory_extraction(
        &self,
        window: &MemoryExtractWindow,
        retry_after_secs: u64,
    ) -> Result<()> {
        let mut db = self.db();
        let tx = db.transaction()?;
        tx.execute("UPDATE memory_extract_state SET next_retry_at=?3,lease_until=0,lease_token=NULL WHERE session=?1 AND lease_token=?2",params![window.session,window.lease_token,now()+retry_after_secs.min(i64::MAX as u64) as i64])?;
        tx.commit()?;
        Ok(())
    }
    pub fn record(&self, e: &Event, user: &str, assistant: &str, context: usize) -> Result<()> {
        self.record_with_retention(e, user, assistant, context, context.max(1))
    }
    pub fn record_with_retention(
        &self,
        e: &Event,
        user: &str,
        assistant: &str,
        _context: usize,
        retained_turns: usize,
    ) -> Result<()> {
        let mut db = self.db();
        let tx = db.transaction()?;
        let key = e.session();
        let at = now();
        tx.execute(
            "INSERT OR IGNORE INTO memory_extract_state(session) VALUES(?1)",
            [key.as_str()],
        )?;
        let cursor: i64 = tx.query_row(
            "SELECT last_message_id FROM memory_extract_state WHERE session=?1",
            [&key],
            |r| r.get(0),
        )?;
        tx.execute("INSERT INTO messages(session,role,sender,content,created_at,turn_id,is_proactive) VALUES (?1,'user',?2,?3,?4,NULL,0)",params![key,e.sender,truncate(user,8000),at])?;
        let turn_id = tx.last_insert_rowid();
        tx.execute(
            "UPDATE messages SET turn_id=?2 WHERE id=?1",
            params![turn_id, turn_id],
        )?;
        tx.execute("INSERT INTO messages(session,role,sender,content,created_at,turn_id,is_proactive) VALUES (?1,'assistant','bot',?2,?3,?4,0)",params![key,truncate(assistant,8000),at,turn_id])?;
        let keep = retained_turns.max(1) as i64;
        let skipped_through: i64 = tx.query_row(
            "SELECT COALESCE(MAX(m.id),0) FROM messages m WHERE m.session=?1 AND m.id>?2 AND m.role='assistant' AND m.turn_id IS NOT NULL AND m.turn_id NOT IN (SELECT turn_id FROM messages WHERE session=?1 AND turn_id IS NOT NULL GROUP BY turn_id HAVING count(*)=2 ORDER BY max(id) DESC LIMIT ?3)",
            params![key,cursor,keep],
            |r| r.get(0),
        )?;
        tx.execute("DELETE FROM messages WHERE session=?1 AND turn_id IS NOT NULL AND turn_id NOT IN (SELECT turn_id FROM messages WHERE session=?1 AND turn_id IS NOT NULL GROUP BY turn_id HAVING count(*)=2 ORDER BY max(id) DESC LIMIT ?2)",params![key,keep])?;
        if skipped_through > cursor {
            tx.execute("UPDATE memory_extract_state SET last_message_id=?2,skip_count=skip_count+1,lease_until=0,lease_token=NULL WHERE session=?1 AND last_message_id=?3", params![key, skipped_through, cursor])?;
        }
        tx.commit()?;
        Ok(())
    }
    pub fn record_proactive(&self, e: &Event, assistant: &str, context: usize) -> Result<()> {
        self.record_proactive_with_retention(e, assistant, context, context.max(2))
    }
    pub fn record_proactive_with_retention(
        &self,
        e: &Event,
        assistant: &str,
        context: usize,
        retained_turns: usize,
    ) -> Result<()> {
        let mut db = self.db();
        let tx = db.transaction()?;
        let key = e.session();
        tx.execute(
            "INSERT OR IGNORE INTO memory_extract_state(session) VALUES(?1)",
            [key.as_str()],
        )?;
        tx.execute(
            "INSERT INTO messages(session,role,sender,content,created_at,turn_id,is_proactive) VALUES(?1,'assistant','bot',?2,?3,NULL,1)",
            params![key, truncate(assistant, 8000), now()],
        )?;
        let keep_turns = retained_turns.max(1) as i64;
        let cursor: i64 = tx.query_row(
            "SELECT last_message_id FROM memory_extract_state WHERE session=?1",
            [&key],
            |r| r.get(0),
        )?;
        let skipped_through: i64 = tx.query_row(
            "SELECT COALESCE(MAX(m.id),0) FROM messages m WHERE m.session=?1 AND m.id>?2 AND m.role='assistant' AND m.turn_id IS NOT NULL AND m.turn_id NOT IN (SELECT turn_id FROM messages WHERE session=?1 AND turn_id IS NOT NULL GROUP BY turn_id HAVING count(*)=2 ORDER BY max(id) DESC LIMIT ?3)",
            params![key,cursor,keep_turns],
            |r| r.get(0),
        )?;
        tx.execute("DELETE FROM messages WHERE session=?1 AND turn_id IS NOT NULL AND turn_id NOT IN (SELECT turn_id FROM messages WHERE session=?1 AND turn_id IS NOT NULL GROUP BY turn_id HAVING count(*)=2 ORDER BY max(id) DESC LIMIT ?2)",params![key,keep_turns])?;
        if skipped_through > cursor {
            tx.execute("UPDATE memory_extract_state SET last_message_id=?2,skip_count=skip_count+1,lease_until=0,lease_token=NULL WHERE session=?1 AND last_message_id=?3", params![key, skipped_through, cursor])?;
        }
        tx.execute("DELETE FROM messages WHERE session=?1 AND is_proactive=1 AND id NOT IN (SELECT id FROM messages WHERE session=?1 AND is_proactive=1 ORDER BY id DESC LIMIT ?2)",params![key,context.max(1) as i64])?;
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
            tx.execute("INSERT INTO memories(session,kind,subject,text,importance,updated_at,status) VALUES(?1,?2,?3,?4,?5,?6,'active') ON CONFLICT(session,subject,text) DO UPDATE SET kind=excluded.kind,importance=max(importance,excluded.importance),updated_at=excluded.updated_at,status='active'",params![draft.session,draft.kind.as_str(),truncate(&draft.subject,100),truncate(&draft.text,1000),draft.importance.min(5),now()])?;
            let subject = truncate(&draft.subject, 100);
            let text = truncate(&draft.text, 1000);
            let id: i64 = tx.query_row(
                "SELECT id FROM memories WHERE session=?1 AND subject=?2 AND text=?3",
                params![draft.session, subject, text],
                |r| r.get(0),
            )?;
            sync_memory_fts(&tx, id, &subject, &text)?;
            sessions.insert(draft.session.as_str());
        }
        for session in sessions {
            tx.execute("DELETE FROM memories WHERE session=?1 AND id NOT IN (SELECT id FROM memories WHERE session=?1 ORDER BY importance DESC,updated_at DESC LIMIT ?2)",params![session,limit.max(1) as i64])?;
        }
        prune_memory_fts(&tx)?;
        tx.commit()?;
        Ok(())
    }
    pub fn add_memories_with_sources(
        &self,
        drafts: &[(MemoryDraft, Vec<MemorySourceInput>)],
        limit: usize,
    ) -> Result<()> {
        let mut db = self.db();
        let tx = db.transaction()?;
        let mut sessions = HashSet::new();
        for (draft, sources) in drafts {
            let subject = truncate(&draft.subject, 100);
            let text = truncate(&draft.text, 1000);
            let hash = content_hash(&subject, &text);
            tx.execute("INSERT INTO memories(session,kind,subject,text,importance,updated_at,status) VALUES(?1,?2,?3,?4,?5,?6,'active') ON CONFLICT(session,subject,text) DO UPDATE SET kind=excluded.kind,importance=max(importance,excluded.importance),updated_at=excluded.updated_at,status='active'", params![draft.session,draft.kind.as_str(),subject,text,draft.importance.min(5),now()])?;
            let memory_id: i64 = tx.query_row(
                "SELECT id FROM memories WHERE session=?1 AND subject=?2 AND text=?3",
                params![draft.session, subject, text],
                |r| r.get(0),
            )?;
            sync_memory_fts(&tx, memory_id, &subject, &text)?;
            for source in sources {
                tx.execute("INSERT OR IGNORE INTO memory_sources(memory_id,source_session,message_id,role,created_at,content_hash) VALUES(?1,?2,?3,?4,?5,?6)", params![memory_id,source.source_session,source.message_id,source.role,source.created_at,hash])?;
            }
            sessions.insert(draft.session.as_str());
        }
        for session in sessions {
            tx.execute("DELETE FROM memories WHERE session=?1 AND id NOT IN (SELECT id FROM memories WHERE session=?1 ORDER BY importance DESC,updated_at DESC LIMIT ?2)", params![session, limit.max(1) as i64])?;
        }
        prune_memory_fts(&tx)?;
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
        Ok(self
            .recall_candidates(e, query, limit, include_shared)?
            .into_iter()
            .map(|hit| hit.memory)
            .collect())
    }

    pub fn recall_candidates(
        &self,
        e: &Event,
        query: &str,
        limit: usize,
        include_shared: bool,
    ) -> Result<Vec<MemoryHit>> {
        self.recall_candidates_inner(e, query, limit, include_shared, None)
    }

    pub(crate) fn recall_candidates_cancellable(
        &self,
        e: &Event,
        query: &str,
        limit: usize,
        include_shared: bool,
        cancellation: &QueryCancellation,
    ) -> Result<Vec<MemoryHit>> {
        self.recall_candidates_inner(e, query, limit, include_shared, Some(cancellation))
    }

    fn recall_candidates_inner(
        &self,
        e: &Event,
        query: &str,
        limit: usize,
        include_shared: bool,
        cancellation: Option<&QueryCancellation>,
    ) -> Result<Vec<MemoryHit>> {
        let query: String = query.chars().take(256).collect();
        let mut unique = HashSet::new();
        let mut tokens = Vec::new();
        let mut phrase_tokens = Vec::new();
        for token in tokenize_memory(&query) {
            if phrase_tokens.len() == 64 {
                break;
            }
            if unique.contains(&token) {
                phrase_tokens.push(token);
            } else if tokens.len() < 64 {
                unique.insert(token.clone());
                tokens.push(token.clone());
                phrase_tokens.push(token);
            }
        }
        let phrase = phrase_tokens.join(" ");
        if limit == 0 || tokens.is_empty() {
            return Ok(Vec::new());
        }
        let match_query = tokens
            .iter()
            .map(|token| format!("\"{}\"", token.replace('"', "\"\"")))
            .collect::<Vec<_>>()
            .join(" OR ");
        let values = tokens
            .iter()
            .enumerate()
            .map(|(index, _)| format!("(?{})", index + 5))
            .collect::<Vec<_>>()
            .join(",");
        let sql = format!(
            "WITH query_tokens(token) AS (VALUES {values}), ranked AS (SELECT m.id,m.session,m.kind,m.subject,m.text,m.importance,m.updated_at,(SELECT count(*) FROM memory_sources s WHERE s.memory_id=m.id),bm25(memories_fts,0.0,3.0,1.0) AS bm25,CASE WHEN memories_fts.subject_tokens=?4 THEN 5 WHEN instr(' '||memories_fts.subject_tokens||' ',' '||?4||' ')>0 THEN 4 WHEN instr(' '||memories_fts.text_tokens||' ',' '||?4||' ')>0 THEN 3 WHEN (SELECT count(*) FROM query_tokens q WHERE instr(' '||memories_fts.subject_tokens||' ',' '||q.token||' ')>0 OR instr(' '||memories_fts.text_tokens||' ',' '||q.token||' ')>0)>1 THEN 2 ELSE 1 END AS match_level FROM memories_fts JOIN memories m ON m.id=memories_fts.rowid WHERE memories_fts MATCH ?1 AND m.status='active' AND (m.session=?2 OR (?3=1 AND m.session='*'))) SELECT * FROM ranked ORDER BY match_level DESC,bm25 ASC,importance DESC,updated_at DESC,id ASC LIMIT ?{}",
            tokens.len() + 5
        );
        let mut bindings = vec![
            rusqlite::types::Value::Text(match_query),
            rusqlite::types::Value::Text(e.session()),
            rusqlite::types::Value::Integer(i64::from(include_shared && e.is_private())),
            rusqlite::types::Value::Text(phrase),
        ];
        bindings.extend(tokens.into_iter().map(rusqlite::types::Value::Text));
        bindings.push(rusqlite::types::Value::Integer(limit.min(160) as i64));
        let db = self.db();
        let _query_run = cancellation.map(|token| token.begin(&db)).transpose()?;
        let mut stmt = db.prepare(&sql)?;
        Ok(stmt
            .query_map(rusqlite::params_from_iter(bindings), |r| {
                Ok(MemoryHit {
                    memory: Memory {
                        id: r.get(0)?,
                        session: r.get(1)?,
                        kind: memory_kind(&r.get::<_, String>(2)?),
                        subject: r.get(3)?,
                        text: r.get(4)?,
                        importance: r.get(5)?,
                        updated_at: r.get(6)?,
                        source_count: r.get::<_, i64>(7)? as usize,
                    },
                    bm25: r.get(8)?,
                    match_level: r.get::<_, i64>(9)? as u8,
                })
            })?
            .collect::<rusqlite::Result<_>>()?)
    }

    pub fn pending_embeddings(
        &self,
        fingerprint: &str,
        dimensions: usize,
        limit: usize,
    ) -> Result<Vec<MemoryEmbedding>> {
        if !(1..=4096).contains(&dimensions) {
            anyhow::bail!("embedding dimensions must be between 1 and 4096");
        }
        let limit = limit.clamp(1, 64);
        let mut db = self.db();
        let tx = db.transaction()?;
        let configured: Option<(Option<String>, Option<i64>)> = tx
            .query_row(
                "SELECT fingerprint,dimensions FROM memory_embedding_state WHERE id=1",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?;
        if configured
            .as_ref()
            .is_none_or(|(saved_fingerprint, saved_dimensions)| {
                saved_fingerprint.as_deref() != Some(fingerprint)
                    || *saved_dimensions != Some(dimensions as i64)
            })
        {
            // One-time/config-change reconciliation; routine polls only read
            // the durable job queue below.
            tx.execute("INSERT OR IGNORE INTO memory_embedding_jobs(memory_id) SELECT id FROM memories WHERE status='active'", [])?;
            tx.execute(
                "UPDATE memory_embedding_state SET fingerprint=?1,dimensions=?2 WHERE id=1",
                params![fingerprint, dimensions as i64],
            )?;
        }

        let queued = {
            let mut stmt = tx.prepare("SELECT j.memory_id,m.id,m.subject,m.text,e.fingerprint,e.dimensions,e.content_hash,CASE WHEN typeof(e.vector)='blob' THEN e.vector END FROM memory_embedding_jobs j LEFT JOIN memories m ON m.id=j.memory_id AND m.status='active' LEFT JOIN memory_embeddings e ON e.memory_id=j.memory_id ORDER BY j.memory_id LIMIT ?1")?;
            stmt.query_map([limit as i64], |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, Option<i64>>(1)?,
                    row.get::<_, Option<String>>(2)?,
                    row.get::<_, Option<String>>(3)?,
                    row.get::<_, Option<String>>(4)?,
                    row.get::<_, Option<i64>>(5)?,
                    row.get::<_, Option<String>>(6)?,
                    row.get::<_, Option<Vec<u8>>>(7)?,
                ))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?
        };
        let mut pending = Vec::with_capacity(queued.len());
        for (
            job_id,
            memory_id,
            subject,
            text,
            stored_fingerprint,
            stored_dimensions,
            stored_hash,
            blob,
        ) in queued
        {
            match (memory_id, subject, text) {
                (Some(memory_id), Some(subject), Some(text)) => {
                    let hash = content_hash(&subject, &text);
                    // Already-current rows can remain after restoring a backup
                    // with a partially stale queue. Validate the BLOB only for
                    // this bounded queued batch before retiring the job.
                    let valid_vector = blob.as_ref().is_some_and(|bytes| {
                        if bytes.len() != dimensions * 4 {
                            return false;
                        }
                        let mut any_nonzero = false;
                        for chunk in bytes.chunks_exact(4) {
                            let value =
                                f32::from_le_bytes([chunk[0], chunk[1], chunk[2], chunk[3]]);
                            if !value.is_finite() {
                                return false;
                            }
                            any_nonzero |= value != 0.0;
                        }
                        any_nonzero
                    });
                    let is_current = stored_fingerprint.as_deref() == Some(fingerprint)
                        && stored_dimensions == Some(dimensions as i64)
                        && stored_hash.as_deref() == Some(hash.as_str())
                        && valid_vector;
                    if is_current {
                        tx.execute(
                            "DELETE FROM memory_embedding_jobs WHERE memory_id=?1",
                            [job_id],
                        )?;
                    } else {
                        pending.push(MemoryEmbedding {
                            memory_id,
                            subject,
                            text,
                            content_hash: hash,
                        });
                    }
                }
                _ => {
                    tx.execute(
                        "DELETE FROM memory_embedding_jobs WHERE memory_id=?1",
                        [job_id],
                    )?;
                }
            }
        }
        tx.commit()?;
        Ok(pending)
    }

    pub fn save_embedding(
        &self,
        item: &MemoryEmbedding,
        fingerprint: &str,
        dimensions: usize,
        vector: &[f32],
    ) -> Result<bool> {
        if !(1..=4096).contains(&dimensions) {
            anyhow::bail!("embedding dimensions must be between 1 and 4096");
        }
        if vector.len() != dimensions {
            anyhow::bail!("embedding vector length does not match dimensions");
        }
        if vector.iter().any(|value| !value.is_finite()) || vector.iter().all(|value| *value == 0.0)
        {
            anyhow::bail!("embedding vector must be finite and non-zero");
        }
        let mut blob = Vec::with_capacity(dimensions * 4);
        for value in vector {
            blob.extend_from_slice(&value.to_le_bytes());
        }
        if blob.len() != dimensions * 4 {
            anyhow::bail!("embedding byte length does not match dimensions");
        }
        let mut db = self.db();
        let tx = db.transaction()?;
        let current: Option<(String, String)> = tx
            .query_row(
                "SELECT subject,text FROM memories WHERE id=?1 AND status='active'",
                [item.memory_id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        let Some((subject, text)) = current else {
            tx.commit()?;
            return Ok(false);
        };
        if content_hash(&subject, &text) != item.content_hash {
            tx.commit()?;
            return Ok(false);
        }
        // SQLite's UPSERT DO UPDATE overrides the enqueue trigger's OR IGNORE.
        let values = params![
            item.memory_id,
            fingerprint,
            dimensions as i64,
            item.content_hash,
            blob,
            now()
        ];
        if tx.execute("UPDATE memory_embeddings SET fingerprint=?2,dimensions=?3,content_hash=?4,vector=?5,updated_at=?6 WHERE memory_id=?1", values)? == 0 {
            tx.execute("INSERT INTO memory_embeddings(memory_id,fingerprint,dimensions,content_hash,vector,updated_at) VALUES(?1,?2,?3,?4,?5,?6)", values)?;
        }
        tx.execute(
            "DELETE FROM memory_embedding_jobs WHERE memory_id=?1",
            [item.memory_id],
        )?;
        tx.commit()?;
        Ok(true)
    }

    pub fn recall_vector_candidates(
        &self,
        e: &Event,
        vector: &[f32],
        fingerprint: &str,
        limit: usize,
        include_shared: bool,
    ) -> Result<Vec<(Memory, f32)>> {
        self.recall_vector_candidates_inner(e, vector, fingerprint, limit, include_shared, None)
    }

    pub(crate) fn recall_vector_candidates_cancellable(
        &self,
        e: &Event,
        vector: &[f32],
        fingerprint: &str,
        limit: usize,
        include_shared: bool,
        cancellation: &QueryCancellation,
    ) -> Result<Vec<(Memory, f32)>> {
        self.recall_vector_candidates_inner(
            e,
            vector,
            fingerprint,
            limit,
            include_shared,
            Some(cancellation),
        )
    }

    fn recall_vector_candidates_inner(
        &self,
        e: &Event,
        vector: &[f32],
        fingerprint: &str,
        limit: usize,
        include_shared: bool,
        cancellation: Option<&QueryCancellation>,
    ) -> Result<Vec<(Memory, f32)>> {
        if limit == 0
            || vector.is_empty()
            || vector.len() > 4096
            || vector.iter().any(|v| !v.is_finite())
            || vector.iter().all(|v| *v == 0.0)
        {
            return Ok(Vec::new());
        }
        let query_norm = vector
            .iter()
            .map(|v| f64::from(*v).powi(2))
            .sum::<f64>()
            .sqrt();
        if !query_norm.is_finite() || query_norm <= 0.0 {
            return Ok(Vec::new());
        }
        let mut heap = BinaryHeap::with_capacity(limit.min(80));
        let db = self.db();
        let _query_run = cancellation.map(|token| token.begin(&db)).transpose()?;
        let mut stmt = db.prepare("SELECT m.id,m.session,m.kind,m.subject,m.text,m.importance,m.updated_at,(SELECT count(*) FROM memory_sources s WHERE s.memory_id=m.id),e.content_hash,e.vector FROM memories m JOIN memory_embeddings e ON e.memory_id=m.id WHERE m.status='active' AND e.fingerprint=?1 AND e.dimensions=?2 AND (m.session=?3 OR (?4=1 AND m.session='*')) ORDER BY m.id")?;
        let mut rows = stmt.query(params![
            fingerprint,
            vector.len() as i64,
            e.session(),
            i64::from(include_shared && e.is_private())
        ])?;
        let cap = limit.min(80);
        while let Some(row) = rows.next()? {
            let id: i64 = row.get(0)?;
            let session: String = row.get(1)?;
            let kind: String = row.get(2)?;
            let subject: String = row.get(3)?;
            let text: String = row.get(4)?;
            let importance: u8 = row.get(5)?;
            let updated_at: i64 = row.get(6)?;
            let source_count: i64 = row.get(7)?;
            let saved_hash: String = row.get(8)?;
            if saved_hash != content_hash(&subject, &text) {
                continue;
            }
            let blob: Vec<u8> = row.get(9)?;
            if blob.len() != vector.len() * 4 {
                continue;
            }
            let mut dot = 0.0f64;
            let mut norm_sq = 0.0f64;
            let mut valid = true;
            for (chunk, query_value) in blob.chunks_exact(4).zip(vector) {
                let value = f32::from_le_bytes([chunk[0], chunk[1], chunk[2], chunk[3]]);
                if !value.is_finite() {
                    valid = false;
                    break;
                }
                dot += f64::from(value) * f64::from(*query_value);
                norm_sq += f64::from(value).powi(2);
            }
            if !valid || !norm_sq.is_finite() || norm_sq <= 0.0 {
                continue;
            }
            let cosine = (dot / (norm_sq.sqrt() * query_norm)) as f32;
            if !cosine.is_finite() {
                continue;
            }
            let candidate = VectorCandidate {
                memory: Memory {
                    id,
                    session,
                    kind: memory_kind(&kind),
                    subject,
                    text,
                    importance,
                    updated_at,
                    source_count: source_count as usize,
                },
                cosine,
            };
            if heap.len() < cap {
                heap.push(candidate);
            } else if heap.peek().is_some_and(|worst| {
                candidate
                    .cosine
                    .total_cmp(&worst.cosine)
                    .then_with(|| worst.memory.id.cmp(&candidate.memory.id))
                    == Ordering::Greater
            }) {
                heap.pop();
                heap.push(candidate);
            }
        }
        let mut candidates = heap.into_vec();
        candidates.sort_by(|a, b| {
            b.cosine
                .total_cmp(&a.cosine)
                .then_with(|| a.memory.id.cmp(&b.memory.id))
        });
        Ok(candidates
            .into_iter()
            .map(|c| (c.memory, c.cosine))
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
        let mut q=db.prepare("SELECT m.id,m.session,m.kind,m.subject,m.text,m.importance,m.updated_at,(SELECT count(*) FROM memory_sources s WHERE s.memory_id=m.id) FROM memories m WHERE (m.session=?1 OR ?1='*') AND m.status='active' AND (?2='' OR instr(lower(m.subject||' '||m.text),lower(?2))>0) ORDER BY m.importance DESC,m.updated_at DESC LIMIT ?3 OFFSET ?4")?;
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
                    source_count: r.get::<_, i64>(7)? as usize,
                })
            },
        )?
        .collect::<rusqlite::Result<_>>()?)
    }
    pub fn update_memory(&self, id: i64, draft: &MemoryDraft) -> Result<bool> {
        let mut db = self.db();
        let tx = db.transaction()?;
        let subject = truncate(&draft.subject, 100);
        let text = truncate(&draft.text, 1000);
        let updated=tx.execute("UPDATE memories SET kind=?2,subject=?3,text=?4,importance=?5,updated_at=?6 WHERE id=?1",params![id,draft.kind.as_str(),subject,text,draft.importance.min(5),now()])?;
        if updated == 1 {
            sync_memory_fts(&tx, id, &subject, &text)?;
        }
        tx.commit()?;
        Ok(updated == 1)
    }
    pub fn delete_memory(&self, id: i64) -> Result<bool> {
        let mut db = self.db();
        let tx = db.transaction()?;
        let deleted = tx.execute("DELETE FROM memories WHERE id=?1", [id])?;
        tx.commit()?;
        Ok(deleted == 1)
    }
    pub fn sources(
        &self,
        memory_id: i64,
        selected_session: &str,
    ) -> Result<Option<Vec<MemorySource>>> {
        let db = self.db();
        let (memory_session, subject, text): (String, String, String) = match db
            .query_row(
                "SELECT session,subject,text FROM memories WHERE id=?1 AND status='active'",
                [memory_id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .optional()?
        {
            Some(v) => v,
            None => return Ok(None),
        };
        if selected_session != "*" && memory_session != "*" && memory_session != selected_session {
            return Ok(None);
        }
        let current_hash = content_hash(&subject, &text);
        let mut q = db.prepare("SELECT s.source_session,s.message_id,s.role,s.created_at,s.content_hash,m.content FROM memory_sources s LEFT JOIN messages m ON m.session=s.source_session AND m.id=s.message_id WHERE s.memory_id=?1 AND (?2='*' OR s.source_session=?2) ORDER BY s.id")?;
        let rows = q
            .query_map(params![memory_id, selected_session], |r| {
                let content: Option<String> = r.get(5)?;
                Ok(MemorySource {
                    source_session: r.get(0)?,
                    message_id: r.get(1)?,
                    role: r.get(2)?,
                    created_at: r.get(3)?,
                    content_hash: r.get(4)?,
                    original_present: content.is_some(),
                    preview: content.map(|v| v.chars().take(300).collect()),
                    stale: r.get::<_, String>(4)? != current_hash,
                })
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(Some(rows))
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
        let tx = db.unchecked_transaction()?;
        tx.execute("DELETE FROM memory_sources WHERE source_session=?1", [key])?;
        if key != "*" {
            tx.execute("DELETE FROM messages WHERE session=?1", [key])?;
            tx.execute("DELETE FROM memories WHERE session=?1", [key])?;
            tx.execute("DELETE FROM memory_extract_state WHERE session=?1", [key])?;
            tx.execute("DELETE FROM traces WHERE session=?1", [key])?;
            tx.execute("DELETE FROM session_policy WHERE session=?1", [key])?;
        }
        tx.commit()?;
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
        let tx = db.transaction()?;
        refresh_memory_vector_triggers(&tx)?;
        validate_current_schema(&tx)?;
        tx.commit()?;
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
    // Main's v6 already has these memory tables; the feature v7 has only the
    // original memories table. Preserve any existing cursor and vector state.
    ensure_memory_schema_in_tx(&tx)?;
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
         CREATE TABLE IF NOT EXISTS model_catalog_cache(
            endpoint_hash TEXT PRIMARY KEY,
            models_json TEXT NOT NULL,
            truncated INTEGER NOT NULL CHECK(truncated IN (0,1)),
            updated_at INTEGER NOT NULL
         );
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
            welcome_enabled INTEGER NOT NULL DEFAULT 0,
            welcome_template TEXT NOT NULL DEFAULT '',
            updated_at INTEGER NOT NULL
         );
         CREATE TABLE IF NOT EXISTS group_registry(group_openid TEXT PRIMARY KEY,first_seen_at INTEGER NOT NULL,last_seen_at INTEGER NOT NULL);
         CREATE TABLE IF NOT EXISTS group_event_receipts(event_key TEXT PRIMARY KEY,group_openid TEXT NOT NULL,message_id TEXT NOT NULL,event_kind TEXT NOT NULL,expires_at INTEGER NOT NULL);
         CREATE TABLE IF NOT EXISTS member_event_receipts(dedupe_key TEXT NOT NULL,group_openid TEXT NOT NULL,event_kind TEXT NOT NULL,member_openid TEXT NOT NULL,claimed_at INTEGER NOT NULL,expires_at INTEGER NOT NULL,welcome_status INTEGER NOT NULL DEFAULT 0 CHECK(welcome_status IN (0,1,2)),PRIMARY KEY(dedupe_key,group_openid,event_kind,member_openid));
         CREATE INDEX IF NOT EXISTS member_event_receipts_expiry ON member_event_receipts(expires_at);
         CREATE INDEX IF NOT EXISTS member_event_receipts_group_claimed ON member_event_receipts(group_openid,event_kind,claimed_at);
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
    if !has_column(&tx, "group_settings", "welcome_enabled")? {
        tx.execute_batch(
            "ALTER TABLE group_settings ADD COLUMN welcome_enabled INTEGER NOT NULL DEFAULT 0",
        )?;
    }
    if !has_column(&tx, "group_settings", "welcome_template")? {
        tx.execute_batch(
            "ALTER TABLE group_settings ADD COLUMN welcome_template TEXT NOT NULL DEFAULT ''",
        )?;
    }
    if !has_column(&tx, "member_event_receipts", "welcome_status")? {
        tx.execute_batch(
            "ALTER TABLE member_event_receipts ADD COLUMN welcome_status INTEGER NOT NULL DEFAULT 0 CHECK(welcome_status IN (0,1,2))",
        )?;
    }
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
    validate_current_schema(&tx)?;
    tx.commit()?;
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
        "SELECT id,session,role,sender,content,created_at,turn_id,is_proactive FROM messages LIMIT 0",
        "SELECT id,session,kind,subject,text,importance,updated_at,status FROM memories LIMIT 0",
        "SELECT rowid,session,subject_tokens,text_tokens FROM memories_fts LIMIT 0",
        "SELECT id,memory_id,source_session,message_id,role,created_at,content_hash FROM memory_sources LIMIT 0",
        "SELECT memory_id,fingerprint,dimensions,content_hash,vector,updated_at FROM memory_embeddings LIMIT 0",
        "SELECT memory_id FROM memory_embedding_jobs LIMIT 0",
        "SELECT id,fingerprint,dimensions FROM memory_embedding_state LIMIT 0",
        "SELECT session,last_message_id,next_retry_at,fail_count,lease_until,lease_token,skip_count FROM memory_extract_state LIMIT 0",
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
        "SELECT endpoint_hash,models_json,truncated,updated_at FROM model_catalog_cache LIMIT 0",
        "SELECT id,scope_kind,group_openid,question,answer,normalized_question,source_candidate_id,source_message_ids_json,status,created_at,updated_at,version FROM knowledge LIMIT 0",
        "SELECT id,group_openid,questioner_openid,question,answer,question_message_id,answer_message_ids_json,answerer_openids_json,status,version,created_at,expires_at,reviewed_at,reviewer_openid,reviewer_message_id,rejection_reason FROM learning_candidates LIMIT 0",
        "SELECT candidate_id,group_openid,member_openid,source_role FROM learning_candidate_members LIMIT 0",
        "SELECT knowledge_id,group_openid,member_openid,source_role,source_candidate_id,created_at FROM knowledge_source_members LIMIT 0",
        "SELECT group_openid,learning_enabled,moderation_enabled,last_full_message_at,recv_mode,capability_json,welcome_enabled,welcome_template,updated_at FROM group_settings LIMIT 0",
        "SELECT group_openid,first_seen_at,last_seen_at FROM group_registry LIMIT 0",
        "SELECT event_key,group_openid,message_id,event_kind,expires_at FROM group_event_receipts LIMIT 0",
        "SELECT dedupe_key,group_openid,event_kind,member_openid,claimed_at,expires_at,welcome_status FROM member_event_receipts LIMIT 0",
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

    let embedding_state_exists: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM memory_embedding_state WHERE id=1)",
        [],
        |row| row.get(0),
    )?;
    if !embedding_state_exists {
        anyhow::bail!("database embedding state is missing");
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

fn tokenize_memory(text: &str) -> Vec<String> {
    let chars = text.chars().collect::<Vec<_>>();
    let mut tokens = Vec::new();
    let mut ascii = String::new();
    let mut cjk = Vec::new();
    let flush_ascii = |ascii: &mut String, tokens: &mut Vec<String>| {
        if !ascii.is_empty() {
            tokens.push(ascii.to_lowercase());
            ascii.clear();
        }
    };
    let flush_cjk = |cjk: &mut Vec<char>, tokens: &mut Vec<String>| {
        match cjk.len() {
            0 => {}
            1 => tokens.push(cjk.iter().collect()),
            _ => tokens.extend(cjk.windows(2).map(|pair| pair.iter().collect())),
        }
        cjk.clear();
    };
    for ch in chars {
        if ch.is_ascii_alphanumeric() {
            flush_cjk(&mut cjk, &mut tokens);
            ascii.push(ch);
        } else if ('\u{4e00}'..='\u{9fff}').contains(&ch) {
            flush_ascii(&mut ascii, &mut tokens);
            cjk.push(ch);
        } else {
            flush_ascii(&mut ascii, &mut tokens);
            flush_cjk(&mut cjk, &mut tokens);
        }
    }
    flush_ascii(&mut ascii, &mut tokens);
    flush_cjk(&mut cjk, &mut tokens);
    tokens
}

fn sync_memory_fts(
    tx: &rusqlite::Transaction<'_>,
    id: i64,
    subject: &str,
    text: &str,
) -> Result<()> {
    tx.execute("DELETE FROM memories_fts WHERE rowid=?1", [id])?;
    tx.execute("INSERT INTO memories_fts(rowid,session,subject_tokens,text_tokens) VALUES(?1,(SELECT session FROM memories WHERE id=?1),?2,?3)",params![id,tokenize_memory(subject).join(" "),tokenize_memory(text).join(" ")])?;
    Ok(())
}

fn prune_memory_fts(tx: &rusqlite::Transaction<'_>) -> Result<()> {
    tx.execute(
        "DELETE FROM memories_fts WHERE rowid NOT IN (SELECT id FROM memories)",
        [],
    )?;
    Ok(())
}

fn ensure_memory_fts(tx: &rusqlite::Transaction<'_>) -> Result<()> {
    tx.execute_batch("CREATE VIRTUAL TABLE IF NOT EXISTS memories_fts USING fts5(session UNINDEXED,subject_tokens,text_tokens);")?;
    let missing: i64=tx.query_row("SELECT (SELECT count(*) FROM memories m LEFT JOIN memories_fts f ON f.rowid=m.id WHERE f.rowid IS NULL)+(SELECT count(*) FROM memories_fts f LEFT JOIN memories m ON m.id=f.rowid WHERE m.id IS NULL)",[],|r|r.get(0))?;
    if missing > 0 {
        tx.execute("DELETE FROM memories_fts", [])?;
        let rows = {
            let mut q = tx.prepare("SELECT id,subject,text FROM memories")?;
            q.query_map([], |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                ))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?
        };
        for (id, subject, text) in rows {
            sync_memory_fts(tx, id, &subject, &text)?;
        }
    }
    tx.execute_batch("CREATE TRIGGER IF NOT EXISTS memories_fts_delete AFTER DELETE ON memories BEGIN DELETE FROM memories_fts WHERE rowid=old.id; END;")?;
    Ok(())
}

/// Initializes memory tables and repairs their lexical index without changing the domain version.
pub fn ensure_memory_schema(db: &mut Connection) -> Result<()> {
    let tx = db.transaction()?;
    ensure_memory_schema_in_tx(&tx)?;
    tx.commit()?;
    Ok(())
}

fn ensure_memory_schema_in_tx(tx: &rusqlite::Transaction<'_>) -> Result<()> {
    tx.execute_batch("CREATE TABLE IF NOT EXISTS messages(id INTEGER PRIMARY KEY,session TEXT NOT NULL,role TEXT NOT NULL,sender TEXT NOT NULL,content TEXT NOT NULL,created_at INTEGER NOT NULL); CREATE TABLE IF NOT EXISTS memories(id INTEGER PRIMARY KEY,session TEXT NOT NULL,kind TEXT NOT NULL DEFAULT 'fact',subject TEXT NOT NULL,text TEXT NOT NULL,importance INTEGER NOT NULL DEFAULT 2,updated_at INTEGER NOT NULL,UNIQUE(session,subject,text));")?;
    if !has_column(tx, "messages", "turn_id")? {
        tx.execute("ALTER TABLE messages ADD COLUMN turn_id INTEGER", [])?;
    }
    if !has_column(tx, "messages", "is_proactive")? {
        tx.execute(
            "ALTER TABLE messages ADD COLUMN is_proactive INTEGER NOT NULL DEFAULT 0",
            [],
        )?;
    }
    if !has_column(tx, "memories", "kind")? {
        tx.execute(
            "ALTER TABLE memories ADD COLUMN kind TEXT NOT NULL DEFAULT 'fact'",
            [],
        )?;
    }
    if !has_column(tx, "memories", "status")? {
        tx.execute(
            "ALTER TABLE memories ADD COLUMN status TEXT NOT NULL DEFAULT 'active'",
            [],
        )?;
    }
    tx.execute_batch("CREATE TABLE IF NOT EXISTS memory_sources(id INTEGER PRIMARY KEY,memory_id INTEGER NOT NULL REFERENCES memories(id) ON DELETE CASCADE,source_session TEXT NOT NULL,message_id INTEGER NOT NULL,role TEXT NOT NULL,created_at INTEGER NOT NULL,content_hash TEXT NOT NULL,UNIQUE(memory_id,source_session,message_id)); CREATE INDEX IF NOT EXISTS memory_sources_memory ON memory_sources(memory_id); CREATE TABLE IF NOT EXISTS memory_embeddings(memory_id INTEGER PRIMARY KEY REFERENCES memories(id) ON DELETE CASCADE,fingerprint TEXT NOT NULL,dimensions INTEGER NOT NULL,content_hash TEXT NOT NULL,vector BLOB NOT NULL,updated_at INTEGER NOT NULL); CREATE INDEX IF NOT EXISTS memory_embeddings_fingerprint_hash ON memory_embeddings(fingerprint,content_hash); CREATE TABLE IF NOT EXISTS memory_embedding_jobs(memory_id INTEGER PRIMARY KEY REFERENCES memories(id) ON DELETE CASCADE); CREATE TABLE IF NOT EXISTS memory_embedding_state(id INTEGER PRIMARY KEY CHECK(id=1),fingerprint TEXT,dimensions INTEGER); INSERT OR IGNORE INTO memory_embedding_state(id) VALUES(1); CREATE TABLE IF NOT EXISTS memory_extract_state(session TEXT PRIMARY KEY,last_message_id INTEGER NOT NULL DEFAULT 0,next_retry_at INTEGER NOT NULL DEFAULT 0,fail_count INTEGER NOT NULL DEFAULT 0,lease_until INTEGER NOT NULL DEFAULT 0,lease_token TEXT,skip_count INTEGER NOT NULL DEFAULT 0);")?;
    tx.execute("INSERT OR IGNORE INTO memory_extract_state(session,last_message_id) SELECT session,COALESCE(MAX(id),0) FROM messages GROUP BY session", [])?;
    ensure_memory_fts(tx).context("SQLite FTS5 is required for memory search")?;
    tx.execute_batch("CREATE TRIGGER IF NOT EXISTS memory_embedding_enqueue_insert AFTER INSERT ON memories WHEN new.status='active' BEGIN INSERT OR IGNORE INTO memory_embedding_jobs(memory_id) VALUES(new.id); END; CREATE TRIGGER IF NOT EXISTS memory_embedding_enqueue_reactivate AFTER UPDATE OF status ON memories WHEN new.status='active' AND old.status IS NOT 'active' BEGIN INSERT OR IGNORE INTO memory_embedding_jobs(memory_id) VALUES(new.id); END; CREATE TRIGGER IF NOT EXISTS memory_embeddings_content_update AFTER UPDATE OF subject,text ON memories WHEN old.subject IS NOT new.subject OR old.text IS NOT new.text BEGIN DELETE FROM memory_embeddings WHERE memory_id=old.id; INSERT OR IGNORE INTO memory_embedding_jobs(memory_id) SELECT new.id WHERE new.status='active'; END; CREATE TRIGGER IF NOT EXISTS memory_embedding_enqueue_vector_delete AFTER DELETE ON memory_embeddings WHEN EXISTS(SELECT 1 FROM memories WHERE id=old.memory_id AND status='active') BEGIN INSERT OR IGNORE INTO memory_embedding_jobs(memory_id) VALUES(old.memory_id); END;")?;
    refresh_memory_vector_triggers(tx)?;
    Ok(())
}

fn refresh_memory_vector_triggers(tx: &rusqlite::Transaction<'_>) -> Result<()> {
    let definitions = [
        (
            "memory_embedding_enqueue_vector_insert",
            "CREATE TRIGGER memory_embedding_enqueue_vector_insert AFTER INSERT ON memory_embeddings WHEN EXISTS(SELECT 1 FROM memories WHERE id=new.memory_id AND status='active') BEGIN INSERT OR IGNORE INTO memory_embedding_jobs(memory_id) VALUES(new.memory_id); END",
        ),
        (
            "memory_embedding_enqueue_vector_update",
            "CREATE TRIGGER memory_embedding_enqueue_vector_update AFTER UPDATE OF fingerprint,dimensions,content_hash,vector ON memory_embeddings WHEN EXISTS(SELECT 1 FROM memories WHERE id=new.memory_id AND status='active') BEGIN INSERT OR IGNORE INTO memory_embedding_jobs(memory_id) VALUES(new.memory_id); END",
        ),
    ];
    for (name, definition) in definitions {
        let existing: Option<String> = tx
            .query_row(
                "SELECT sql FROM sqlite_master WHERE type='trigger' AND name=?1",
                [name],
                |row| row.get(0),
            )
            .optional()?;
        if existing
            .as_deref()
            .is_some_and(|sql| sql.contains("VALUES(new.id)"))
        {
            tx.execute_batch(&format!("DROP TRIGGER {name};"))?;
        }
        if existing.is_none()
            || existing
                .as_deref()
                .is_some_and(|sql| sql.contains("VALUES(new.id)"))
        {
            tx.execute_batch(definition)?;
        }
    }
    Ok(())
}

fn content_hash(subject: &str, text: &str) -> String {
    let mut h = Sha256::new();
    h.update(subject.as_bytes());
    h.update([0]);
    h.update(text.as_bytes());
    hex::encode(h.finalize())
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
                    "admin_permissions":[{"permission":"remove_member","group_authorized":true}],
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
        assert!(capabilities.get("admin_permissions").is_none());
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
    fn welcome_settings_roundtrip_and_defaults() {
        let store = Store::open(Path::new(":memory:")).unwrap();
        assert_eq!(
            store.group_welcome("missing").unwrap(),
            (false, String::new())
        );
        store.set_group_welcome("g", true, "欢迎 {member}").unwrap();
        assert_eq!(
            store.group_welcome("g").unwrap(),
            (true, "欢迎 {member}".into())
        );
        let settings = store.group_settings("g").unwrap().unwrap();
        assert!(settings.welcome_enabled);
        assert_eq!(settings.welcome_template, "欢迎 {member}");
    }

    #[test]
    fn welcome_migration_preserves_existing_settings_and_capabilities() {
        let old = tempfile::NamedTempFile::new().unwrap();
        let mut db = Connection::open(old.path()).unwrap();
        db.execute_batch("CREATE TABLE group_settings(group_openid TEXT PRIMARY KEY,learning_enabled INTEGER NOT NULL DEFAULT 0,moderation_enabled INTEGER NOT NULL DEFAULT 0,last_full_message_at INTEGER,recv_mode TEXT,capability_json TEXT NOT NULL DEFAULT '{}',updated_at INTEGER NOT NULL); CREATE TABLE member_event_receipts(dedupe_key TEXT NOT NULL,group_openid TEXT NOT NULL,event_kind TEXT NOT NULL,member_openid TEXT NOT NULL,claimed_at INTEGER NOT NULL,expires_at INTEGER NOT NULL,PRIMARY KEY(dedupe_key,group_openid,event_kind,member_openid)); INSERT INTO group_settings(group_openid,learning_enabled,moderation_enabled,capability_json,updated_at) VALUES('g',1,1,'{\"join_requests\":\"available\"}',7); INSERT INTO member_event_receipts VALUES('old','g','GROUP_MEMBER_REMOVE','m',10,100); PRAGMA user_version=9;").unwrap();
        migrate_schema(&mut db).unwrap();
        let row: (i64, i64, String, i64, String) = db.query_row("SELECT learning_enabled,moderation_enabled,capability_json,welcome_enabled,welcome_template FROM group_settings WHERE group_openid='g'", [], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?))).unwrap();
        assert_eq!(
            row,
            (
                1,
                1,
                "{\"join_requests\":\"available\"}".into(),
                0,
                String::new()
            )
        );
        let receipt: (String, i64) = db.query_row("SELECT dedupe_key,welcome_status FROM member_event_receipts WHERE dedupe_key='old'", [], |row| Ok((row.get(0)?, row.get(1)?))).unwrap();
        assert_eq!(receipt, ("old".into(), 0));
    }

    #[test]
    fn member_event_receipts_dedupe_expire_and_enforce_capacity() {
        let store = Store::open(Path::new(":memory:")).unwrap();
        assert!(
            store
                .claim_member_event_receipt("key", "g", "GROUP_MEMBER_REMOVE", "m", false, 100, 200)
                .unwrap()
        );
        assert!(
            !store
                .claim_member_event_receipt("key", "g", "GROUP_MEMBER_REMOVE", "m", false, 101, 200)
                .unwrap()
        );
        assert!(
            store
                .claim_member_event_receipt("key", "g", "GROUP_MEMBER_REMOVE", "m", false, 200, 300)
                .unwrap()
        );
        let db = store.db();
        db.execute("WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM n WHERE x<100000) INSERT INTO member_event_receipts(dedupe_key,group_openid,event_kind,member_openid,claimed_at,expires_at) SELECT 'fill-'||x,'capacity','OTHER','member',500,1000 FROM n", []).unwrap();
        drop(db);
        assert!(
            !store
                .claim_member_event_receipt("over-capacity", "g", "OTHER", "m", false, 600, 1000)
                .unwrap()
        );
    }

    #[test]
    fn member_add_claims_enforce_per_group_windows() {
        let store = Store::open(Path::new(":memory:")).unwrap();
        for i in 0..20 {
            assert!(
                store
                    .claim_member_event_receipt(
                        &format!("minute-{i}"),
                        "g",
                        "GROUP_MEMBER_ADD",
                        &format!("m-{i}"),
                        true,
                        1000,
                        100_000
                    )
                    .unwrap()
            );
        }
        assert!(
            !store
                .claim_member_event_receipt(
                    "minute-limit",
                    "g",
                    "GROUP_MEMBER_ADD",
                    "last",
                    true,
                    1000,
                    100_000
                )
                .unwrap()
        );
        assert!(
            !store
                .claim_member_event_receipt(
                    "minute-limit",
                    "g",
                    "GROUP_MEMBER_ADD",
                    "last",
                    true,
                    1061,
                    100_000
                )
                .unwrap()
        );
        assert!(
            store
                .claim_member_event_receipt(
                    "other-group",
                    "h",
                    "GROUP_MEMBER_ADD",
                    "m",
                    true,
                    1000,
                    100_000
                )
                .unwrap()
        );
    }

    #[test]
    fn member_add_receipts_without_welcome_attempt_do_not_consume_limits() {
        let store = Store::open(Path::new(":memory:")).unwrap();
        for i in 0..25 {
            assert!(
                store
                    .claim_member_event_receipt(
                        &format!("observed-{i}"),
                        "g",
                        "GROUP_MEMBER_ADD",
                        &format!("m-{i}"),
                        false,
                        1000,
                        100_000
                    )
                    .unwrap()
            );
        }
        assert!(
            store
                .claim_member_event_receipt(
                    "welcome",
                    "g",
                    "GROUP_MEMBER_ADD",
                    "new-member",
                    true,
                    1000,
                    100_000
                )
                .unwrap()
        );
    }

    #[test]
    fn welcome_send_claim_counts_only_sends_and_persists_rate_limited_drops() {
        let store = Store::open(Path::new(":memory:")).unwrap();
        for i in 0..25 {
            assert!(
                store
                    .claim_member_event_receipt(
                        &format!("observed-{i}"),
                        "g",
                        "GROUP_MEMBER_ADD",
                        &format!("m-{i}"),
                        false,
                        1000,
                        100_000
                    )
                    .unwrap()
            );
        }
        for i in 0..20 {
            assert!(
                store
                    .claim_member_welcome_send(
                        &format!("observed-{i}"),
                        "g",
                        &format!("m-{i}"),
                        1000
                    )
                    .unwrap()
            );
        }
        assert!(
            !store
                .claim_member_welcome_send("observed-20", "g", "m-20", 1000)
                .unwrap()
        );
        assert!(
            !store
                .claim_member_welcome_send("observed-20", "g", "m-20", 1061)
                .unwrap()
        );
        assert!(
            store
                .claim_member_welcome_send("observed-21", "g", "m-21", 1061)
                .unwrap()
        );
    }

    #[test]
    fn member_event_receipt_rejects_already_expired_claims() {
        let store = Store::open(Path::new(":memory:")).unwrap();
        assert!(
            store
                .claim_member_event_receipt("expired", "g", "GROUP_MEMBER_ADD", "m", true, 100, 100)
                .is_err()
        );
        assert!(
            store
                .claim_member_event_receipt("expired", "g", "GROUP_MEMBER_ADD", "m", true, 100, 101)
                .unwrap()
        );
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
                     INSERT INTO messages VALUES(1,'private:partial','user','user','passes old probe',1);",
                )
                .unwrap();
            malformed
                .pragma_update(None, "user_version", LATEST_SCHEMA_VERSION)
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
    fn restore_upstream_v6_keeps_memory_sources_vectors_and_cursor() {
        let file = tempfile::NamedTempFile::new().unwrap();
        let event = test_private_event("upstream-v6");
        let session = event.session();
        {
            let mut db = Connection::open(file.path()).unwrap();
            ensure_memory_schema(&mut db).unwrap();
            db.pragma_update(None, "user_version", 6).unwrap();
            db.execute(
                "INSERT INTO messages(id,session,role,sender,content,created_at,turn_id) VALUES
                    (1,?1,'user','u','乌龙茶',1,1),(2,?1,'assistant','bot','好',2,1),
                    (3,?1,'user','u','下一轮',3,3),(4,?1,'assistant','bot','收到',4,3)",
                [&session],
            )
            .unwrap();
            db.execute(
                "INSERT INTO memories(id,session,subject,text,updated_at) VALUES(1,?1,'饮品','喜欢乌龙茶',1)",
                [&session],
            )
            .unwrap();
            let hash = content_hash("饮品", "喜欢乌龙茶");
            db.execute(
                "INSERT INTO memory_sources(memory_id,source_session,message_id,role,created_at,content_hash) VALUES(1,?1,1,'user',1,?2)",
                params![session, hash],
            )
            .unwrap();
            db.execute(
                "INSERT INTO memory_embeddings(memory_id,fingerprint,dimensions,content_hash,vector,updated_at) VALUES(1,'upstream',1,?1,?2,1)",
                params![hash, &1.0_f32.to_le_bytes()[..]],
            )
            .unwrap();
            db.execute(
                "INSERT INTO memory_extract_state(session,last_message_id,lease_until,lease_token) VALUES(?1,2,2147483647,'snapshot-lease')",
                [&session],
            )
            .unwrap();
        }

        let store = Store::open(Path::new(":memory:")).unwrap();
        store.restore(file.path()).unwrap();
        assert_eq!(
            store.recall(&event, "乌龙茶", 10, false).unwrap()[0].source_count,
            1
        );
        assert_eq!(
            store.sources(1, &session).unwrap().unwrap()[0]
                .preview
                .as_deref(),
            Some("乌龙茶")
        );
        assert_eq!(
            store
                .db()
                .query_row(
                    "SELECT fingerprint FROM memory_embeddings WHERE memory_id=1",
                    [],
                    |row| row.get::<_, String>(0)
                )
                .unwrap(),
            "upstream"
        );
        assert!(store.knowledge(1).unwrap().is_none());
        let next = store
            .claim_memory_extract_window(&event, 1, 20, 20_000)
            .unwrap()
            .unwrap();
        assert_eq!((next.from_message_id, next.through_message_id), (3, 4));
        assert_ne!(next.lease_token, "snapshot-lease");
        let source = Connection::open(file.path()).unwrap();
        assert_eq!(
            source
                .pragma_query_value(None, "user_version", |row| row.get::<_, i64>(0))
                .unwrap(),
            6
        );
        assert!(!has_table(&source, "knowledge").unwrap());
    }

    #[test]
    fn v7_feature_migration_preserves_knowledge_and_indexes_legacy_memories() {
        let file = tempfile::NamedTempFile::new().unwrap();
        let event = test_private_event("feature-v7");
        let session = event.session();
        let knowledge_id;
        {
            let store = Store::open(file.path()).unwrap();
            knowledge_id = store
                .save_knowledge(&KnowledgeDraft {
                    question: "Old question".into(),
                    answer: "Preserved answer".into(),
                    scope: KnowledgeScope::Group("group-a".into()),
                })
                .unwrap();
            store
                .add_memory(&session, "茶", "喜欢乌龙茶", 3, 20)
                .unwrap();
            store.record(&event, "旧消息", "旧回复", 10).unwrap();
            store
                .db()
                .execute_batch(
                    "DROP TRIGGER memories_fts_delete;
                     DROP TRIGGER memory_embedding_enqueue_insert;
                     DROP TRIGGER memory_embedding_enqueue_reactivate;
                     DROP TRIGGER memory_embeddings_content_update;
                     DROP TABLE memories_fts;
                     DROP TABLE memory_sources;
                     DROP TABLE memory_embeddings;
                     DROP TABLE memory_embedding_jobs;
                     DROP TABLE memory_embedding_state;
                     DROP TABLE memory_extract_state;
                     ALTER TABLE messages DROP COLUMN turn_id;
                     ALTER TABLE messages DROP COLUMN is_proactive;
                     ALTER TABLE memories DROP COLUMN status;
                     UPDATE schema_capabilities SET enabled=7 WHERE name='schema_version';
                     PRAGMA user_version=7;",
                )
                .unwrap();
        }

        let store = Store::open(file.path()).unwrap();
        assert_eq!(
            store.knowledge(knowledge_id).unwrap().unwrap().answer,
            "Preserved answer"
        );
        assert_eq!(
            store.recall(&event, "乌龙茶", 10, false).unwrap()[0].text,
            "喜欢乌龙茶"
        );
        assert_eq!(store.messages(&session, 10).unwrap().len(), 2);
        assert!(
            store
                .claim_memory_extract_window(&event, 1, 20, 20_000)
                .unwrap()
                .is_none()
        );
        store.record(&event, "新消息", "新回复", 10).unwrap();
        let new = store
            .claim_memory_extract_window(&event, 1, 20, 20_000)
            .unwrap()
            .unwrap();
        assert_eq!(new.messages[0].content, "新消息");
        assert_eq!(new.messages.len(), 2);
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
    fn model_profiles_are_bounded_and_deleting_active_profile_clears_selection() {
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
        assert!(store.delete_model_profile("p0").unwrap());
        assert_eq!(store.active_model_profile_id().unwrap(), None);
        assert!(store.delete_model_profile("p1").unwrap());
        assert_eq!(store.model_profiles().unwrap().len(), 48);
    }

    #[test]
    fn model_catalog_cache_is_scoped_to_endpoint_and_preserves_truncation() {
        let store = Store::open(Path::new(":memory:")).unwrap();
        let models = vec!["model-a".to_owned(), "model-b".to_owned()];

        let updated_at = store
            .save_model_catalog("https://api.example.com/v1", &models, true)
            .unwrap();
        let cached = store
            .model_catalog("https://api.example.com/v1")
            .unwrap()
            .unwrap();

        assert_eq!(cached.model_ids, models);
        assert!(cached.truncated);
        assert_eq!(cached.updated_at, updated_at);
        assert!(
            store
                .model_catalog("https://other.example.com/v1")
                .unwrap()
                .is_none()
        );
        assert!(
            store
                .save_model_catalog("https://api.example.com/v1", &[], false)
                .is_err()
        );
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

    #[test]
    fn old_database_migrates_without_replaying_history() {
        let file = tempfile::NamedTempFile::new().unwrap();
        let db = Connection::open(file.path()).unwrap();
        db.execute_batch("CREATE TABLE messages(id INTEGER PRIMARY KEY,session TEXT NOT NULL,role TEXT NOT NULL,sender TEXT NOT NULL,content TEXT NOT NULL,created_at INTEGER NOT NULL); CREATE TABLE memories(id INTEGER PRIMARY KEY,session TEXT NOT NULL,subject TEXT NOT NULL,text TEXT NOT NULL,importance INTEGER NOT NULL DEFAULT 2,updated_at INTEGER NOT NULL,UNIQUE(session,subject,text)); INSERT INTO messages VALUES(1,'private:old','user','u','hello',1),(2,'private:old','assistant','bot','hi',2); INSERT INTO memories(session,subject,text,importance,updated_at) VALUES('private:old','p','likes tea',2,1);").unwrap();
        drop(db);
        let store = Store::open(file.path()).unwrap();
        assert_eq!(store.memories("private:old", "", 10, 0).unwrap().len(), 1);
        assert_eq!(
            store
                .db()
                .query_row(
                    "SELECT last_message_id FROM memory_extract_state WHERE session='private:old'",
                    [],
                    |r| r.get::<_, i64>(0)
                )
                .unwrap(),
            2
        );
    }

    #[test]
    fn source_rows_and_forget_keep_shared_memory() {
        let store = Store::open(Path::new(":memory:")).unwrap();
        let draft = MemoryDraft {
            session: "*".into(),
            kind: MemoryKind::Fact,
            subject: "tea".into(),
            text: "likes tea".into(),
            importance: 2,
        };
        store
            .add_memories_with_sources(
                &[(
                    draft,
                    vec![MemorySourceInput {
                        source_session: "s".into(),
                        message_id: 1,
                        role: "user".into(),
                        created_at: 1,
                    }],
                )],
                10,
            )
            .unwrap();
        assert_eq!(store.memories("*", "", 10, 0).unwrap()[0].source_count, 1);
        store.forget_session("s").unwrap();
        assert_eq!(store.memories("*", "", 10, 0).unwrap().len(), 1);
        assert_eq!(
            store
                .sources(store.memories("*", "", 10, 0).unwrap()[0].id, "*")
                .unwrap()
                .unwrap()
                .len(),
            0
        );
    }

    #[test]
    fn record_uses_shared_turn_id_and_proactive_flag() {
        let store = Store::open(Path::new(":memory:")).unwrap();
        let e = Event {
            id: "1".into(),
            channel: Channel::Onebot,
            scene: Scene::Private,
            target: "u".into(),
            sender: "u".into(),
            sender_name: String::new(),
            text: "hi".into(),
            mentioned: false,
            timestamp: 0,
            attachments: vec![],
            reply_to: None,
            proactive: false,
        };
        store.record_with_retention(&e, "u", "a", 4, 1).unwrap();
        assert_eq!(
            store
                .db()
                .query_row(
                    "SELECT count(DISTINCT turn_id) FROM messages WHERE session=?1",
                    [e.session()],
                    |r| r.get::<_, i64>(0)
                )
                .unwrap(),
            1
        );
        store.record_proactive(&e, "p", 4).unwrap();
        assert_eq!(
            store
                .db()
                .query_row(
                    "SELECT is_proactive FROM messages WHERE content='p'",
                    [],
                    |r| r.get::<_, i64>(0)
                )
                .unwrap(),
            1
        );
    }

    #[test]
    fn proactive_record_keeps_context_count_of_complete_chat_turns() {
        let store = Store::open(Path::new(":memory:")).unwrap();
        let e = Event {
            id: "retention".into(),
            channel: Channel::Onebot,
            scene: Scene::Private,
            target: "u".into(),
            sender: "u".into(),
            sender_name: String::new(),
            text: String::new(),
            mentioned: false,
            timestamp: 0,
            attachments: vec![],
            reply_to: None,
            proactive: false,
        };
        for n in 0..5 {
            store
                .record(&e, &format!("u{n}"), &format!("a{n}"), 20)
                .unwrap();
        }
        for n in 0..4 {
            store.record_proactive(&e, &format!("p{n}"), 3).unwrap();
        }
        let turns:i64=store.db().query_row("SELECT count(DISTINCT turn_id) FROM messages WHERE session=?1 AND turn_id IS NOT NULL",[e.session()],|r|r.get(0)).unwrap();
        assert_eq!(turns, 3);
        let history = store.history(&e, 10).unwrap();
        let retained: Vec<_> = history
            .iter()
            .map(|message| message.content.as_str())
            .collect();
        assert_eq!(
            retained,
            ["u2", "a2", "u3", "a3", "u4", "a4", "p1", "p2", "p3"]
        );
    }

    #[test]
    fn proactive_record_respects_extended_auto_memory_turn_retention() {
        let store = Store::open(Path::new(":memory:")).unwrap();
        let e = Event {
            id: "retention-extended".into(),
            channel: Channel::Onebot,
            scene: Scene::Private,
            target: "u".into(),
            sender: "u".into(),
            sender_name: String::new(),
            text: String::new(),
            mentioned: false,
            timestamp: 0,
            attachments: vec![],
            reply_to: None,
            proactive: false,
        };
        for n in 0..6 {
            store
                .record_with_retention(&e, &format!("u{n}"), &format!("a{n}"), 20, 20)
                .unwrap();
        }
        let deleted_assistant_id = store
            .db()
            .query_row(
                "SELECT id FROM messages WHERE session=?1 AND content='a0'",
                [e.session()],
                |r| r.get::<_, i64>(0),
            )
            .unwrap();

        for n in 0..3 {
            store
                .record_proactive_with_retention(&e, &format!("p{n}"), 2, 5)
                .unwrap();
        }

        let turns: i64 = store.db().query_row("SELECT count(DISTINCT turn_id) FROM messages WHERE session=?1 AND turn_id IS NOT NULL", [e.session()], |r| r.get(0)).unwrap();
        assert_eq!(turns, 5);
        let history = store.history(&e, 13).unwrap();
        let retained: Vec<_> = history
            .iter()
            .map(|message| message.content.as_str())
            .collect();
        assert_eq!(
            retained,
            [
                "u1", "a1", "u2", "a2", "u3", "a3", "u4", "a4", "u5", "a5", "p1", "p2"
            ]
        );
        let cursor: i64 = store
            .db()
            .query_row(
                "SELECT last_message_id FROM memory_extract_state WHERE session=?1",
                [e.session()],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(cursor, deleted_assistant_id);
    }

    #[test]
    fn proactive_retention_advances_cursor_past_deleted_turns() {
        let store = Store::open(Path::new(":memory:")).unwrap();
        let e = Event {
            id: "1".into(),
            channel: Channel::Onebot,
            scene: Scene::Private,
            target: "u".into(),
            sender: "u".into(),
            sender_name: String::new(),
            text: "hi".into(),
            mentioned: false,
            timestamp: 0,
            attachments: vec![],
            reply_to: None,
            proactive: false,
        };
        store.record_with_retention(&e, "u1", "a1", 4, 3).unwrap();
        store.record_with_retention(&e, "u2", "a2", 4, 3).unwrap();
        store.record_with_retention(&e, "u3", "a3", 4, 3).unwrap();
        store
            .db()
            .execute(
                "UPDATE memory_extract_state SET last_message_id=0,skip_count=0 WHERE session=?1",
                [e.session()],
            )
            .unwrap();
        let deleted_assistant_id = store
            .db()
            .query_row(
                "SELECT id FROM messages WHERE session=?1 AND content='a1'",
                [e.session()],
                |r| r.get::<_, i64>(0),
            )
            .unwrap();
        store.db().execute("UPDATE memory_extract_state SET lease_until=9999999999,lease_token='leased' WHERE session=?1", [e.session()]).unwrap();

        store.record_proactive(&e, "proactive", 2).unwrap();

        let (cursor, skips, lease_until, lease_token): (i64, i64, i64, Option<String>) = store.db().query_row("SELECT last_message_id,skip_count,lease_until,lease_token FROM memory_extract_state WHERE session=?1", [e.session()], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?))).unwrap();
        assert_eq!(cursor, deleted_assistant_id);
        assert_eq!(skips, 1);
        assert_eq!(lease_until, 0);
        assert_eq!(lease_token, None);
        assert_eq!(
            store
                .db()
                .query_row(
                    "SELECT count(*) FROM messages WHERE session=?1 AND content IN ('u1','a1')",
                    [e.session()],
                    |r| r.get::<_, i64>(0)
                )
                .unwrap(),
            0
        );
    }

    #[test]
    fn retention_keeps_current_extraction_lease_after_cursor_covers_old_skips() {
        let store = Store::open(Path::new(":memory:")).unwrap();
        let e = Event {
            id: "retention-lease".into(),
            channel: Channel::Onebot,
            scene: Scene::Private,
            target: "u".into(),
            sender: "u".into(),
            sender_name: String::new(),
            text: String::new(),
            mentioned: false,
            timestamp: 0,
            attachments: vec![],
            reply_to: None,
            proactive: false,
        };
        for n in 0..3 {
            store
                .record_with_retention(&e, &format!("u{n}"), &format!("a{n}"), 10, 2)
                .unwrap();
        }
        let cursor_before: i64 = store
            .db()
            .query_row(
                "SELECT last_message_id FROM memory_extract_state WHERE session=?1",
                [e.session()],
                |r| r.get(0),
            )
            .unwrap();
        let skips_before: i64 = store
            .db()
            .query_row(
                "SELECT skip_count FROM memory_extract_state WHERE session=?1",
                [e.session()],
                |r| r.get(0),
            )
            .unwrap();
        let lease_until = now() + 300;
        store
            .db()
            .execute(
                "UPDATE memory_extract_state SET lease_until=?2,lease_token=?3 WHERE session=?1",
                params![e.session(), lease_until, "active-window"],
            )
            .unwrap();

        store
            .record_proactive_with_retention(&e, "proactive", 2, 2)
            .unwrap();

        let (cursor, skips, until, token): (i64, i64, i64, Option<String>) = store.db().query_row("SELECT last_message_id,skip_count,lease_until,lease_token FROM memory_extract_state WHERE session=?1", [e.session()], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?))).unwrap();
        assert_eq!(cursor, cursor_before);
        assert_eq!(skips, skips_before);
        assert_eq!(until, lease_until);
        assert_eq!(token.as_deref(), Some("active-window"));
    }

    #[test]
    fn backup_restore_preserves_memory_sources_and_cursor() {
        let store = Store::open(Path::new(":memory:")).unwrap();
        let draft = MemoryDraft {
            session: "*".into(),
            kind: MemoryKind::Fact,
            subject: "tea".into(),
            text: "likes tea".into(),
            importance: 2,
        };
        store
            .add_memories_with_sources(
                &[(
                    draft,
                    vec![MemorySourceInput {
                        source_session: "s".into(),
                        message_id: 1,
                        role: "user".into(),
                        created_at: 1,
                    }],
                )],
                10,
            )
            .unwrap();
        store.db().execute("INSERT INTO memory_extract_state(session,last_message_id) VALUES('s',9) ON CONFLICT(session) DO UPDATE SET last_message_id=excluded.last_message_id", []).unwrap();
        let backup = store.backup().unwrap();
        let file = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(file.path(), backup).unwrap();
        let restored = Store::open(Path::new(":memory:")).unwrap();
        restored.restore(file.path()).unwrap();
        assert_eq!(
            restored.memories("*", "", 10, 0).unwrap()[0].source_count,
            1
        );
        assert_eq!(
            restored
                .db()
                .query_row(
                    "SELECT last_message_id FROM memory_extract_state WHERE session='s'",
                    [],
                    |r| r.get::<_, i64>(0)
                )
                .unwrap(),
            9
        );
    }

    #[test]
    fn extraction_threshold_lease_empty_commit_and_retry_preserve_cursor_rules() {
        let store = Store::open(Path::new(":memory:")).unwrap();
        let e = Event {
            id: "extract".into(),
            channel: Channel::Onebot,
            scene: Scene::Private,
            target: "u".into(),
            sender: "u".into(),
            sender_name: String::new(),
            text: String::new(),
            mentioned: false,
            timestamp: 0,
            attachments: vec![],
            reply_to: None,
            proactive: false,
        };
        for n in 0..3 {
            store
                .record(&e, &format!("u{n}"), &format!("a{n}"), 20)
                .unwrap();
        }
        assert!(
            store
                .claim_memory_extract_window(&e, 4, 20, 20_000)
                .unwrap()
                .is_none()
        );
        store.record(&e, "u3", "a3", 20).unwrap();
        let window = store
            .claim_memory_extract_window(&e, 4, 20, 20_000)
            .unwrap()
            .unwrap();
        assert_eq!(
            window.messages.iter().filter(|m| m.role == "user").count(),
            4
        );
        assert!(
            store
                .claim_memory_extract_window(&e, 1, 20, 20_000)
                .unwrap()
                .is_none()
        );
        store.defer_memory_extraction(&window, 30).unwrap();
        assert!(
            store
                .claim_memory_extract_window(&e, 1, 20, 20_000)
                .unwrap()
                .is_none()
        );
        store
            .db()
            .execute(
                "UPDATE memory_extract_state SET next_retry_at=0 WHERE session=?1",
                [e.session()],
            )
            .unwrap();
        let window = store
            .claim_memory_extract_window(&e, 1, 20, 20_000)
            .unwrap()
            .unwrap();
        assert_eq!(
            store
                .commit_extracted_memories(&window, "*", &[], 10)
                .unwrap(),
            0
        );
        let cursor: i64 = store
            .db()
            .query_row(
                "SELECT last_message_id FROM memory_extract_state WHERE session=?1",
                [e.session()],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(cursor, window.through_message_id);
        assert!(
            store
                .claim_memory_extract_window(&e, 1, 20, 20_000)
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn extraction_commit_rejects_foreign_scope_and_source_ids() {
        let store = Store::open(Path::new(":memory:")).unwrap();
        let e = Event {
            id: "extract".into(),
            channel: Channel::Onebot,
            scene: Scene::Private,
            target: "u".into(),
            sender: "u".into(),
            sender_name: String::new(),
            text: String::new(),
            mentioned: false,
            timestamp: 0,
            attachments: vec![],
            reply_to: None,
            proactive: false,
        };
        store.record(&e, "tea", "noted", 10).unwrap();
        let w = store
            .claim_memory_extract_window(&e, 1, 20, 20_000)
            .unwrap()
            .unwrap();
        let invalid = ExtractedMemoryDraft {
            memory: MemoryDraft {
                session: "attacker-scope".into(),
                kind: MemoryKind::Fact,
                subject: "drink".into(),
                text: "likes tea".into(),
                importance: 2,
            },
            source_message_ids: vec![i64::MAX],
        };
        assert!(
            store
                .commit_extracted_memories(&w, "private:other", &[], 10)
                .is_err()
        );
        assert!(
            store
                .commit_extracted_memories(&w, "*", &[invalid], 10)
                .is_err()
        );
        assert_eq!(store.memories("*", "", 10, 0).unwrap().len(), 0);
    }

    #[test]
    fn busy_defer_does_not_increment_failure_backoff() {
        let store = Store::open(Path::new(":memory:")).unwrap();
        let e = Event {
            id: "extract".into(),
            channel: Channel::Onebot,
            scene: Scene::Private,
            target: "u".into(),
            sender: "u".into(),
            sender_name: String::new(),
            text: String::new(),
            mentioned: false,
            timestamp: 0,
            attachments: vec![],
            reply_to: None,
            proactive: false,
        };
        store.record(&e, "u", "a", 10).unwrap();
        let w = store
            .claim_memory_extract_window(&e, 1, 20, 20_000)
            .unwrap()
            .unwrap();
        store.defer_busy_memory_extraction(&w, 30).unwrap();
        let failures: i64 = store
            .db()
            .query_row(
                "SELECT fail_count FROM memory_extract_state WHERE session=?1",
                [e.session()],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(failures, 0);
        assert!(
            store
                .claim_memory_extract_window(&e, 1, 20, 20_000)
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn extraction_threshold_boundaries_expired_lease_and_sessions_are_independent() {
        let store = Store::open(Path::new(":memory:")).unwrap();
        let make = |target: &str| Event {
            id: target.into(),
            channel: Channel::Onebot,
            scene: Scene::Private,
            target: target.into(),
            sender: target.into(),
            sender_name: String::new(),
            text: String::new(),
            mentioned: false,
            timestamp: 0,
            attachments: vec![],
            reply_to: None,
            proactive: false,
        };
        let a = make("a");
        let b = make("b");
        for n in 0..19 {
            store
                .record(&a, &format!("u{n}"), &format!("a{n}"), 100)
                .unwrap();
        }
        assert!(
            store
                .claim_memory_extract_window(&a, 20, 20, 20_000)
                .unwrap()
                .is_none()
        );
        store.record(&a, "u19", "a19", 100).unwrap();
        let leased = store
            .claim_memory_extract_window(&a, 20, 20, 20_000)
            .unwrap()
            .unwrap();
        assert!(
            store
                .claim_memory_extract_window(&b, 1, 20, 20_000)
                .unwrap()
                .is_none()
        );
        let b_window = store
            .claim_memory_extract_window(&b, 1, 20, 20_000)
            .unwrap();
        assert!(b_window.is_none());
        store
            .db()
            .execute(
                "UPDATE memory_extract_state SET lease_until=0 WHERE session=?1",
                [a.session()],
            )
            .unwrap();
        let recovered = store
            .claim_memory_extract_window(&a, 1, 20, 20_000)
            .unwrap()
            .unwrap();
        assert_eq!(recovered.from_message_id, leased.from_message_id);
        assert_ne!(recovered.lease_token, leased.lease_token);
        assert!(
            store
                .claim_memory_extract_window(&a, 1, 20, 20_000)
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn settings_json_without_extract_frequency_defaults_to_four() {
        let settings:Settings=serde_json::from_str(r#"{"enabled":true,"dry_run":false,"persona":"default","group_mode":"mention","voice_replies":false,"proactive":false,"context_messages":24,"awake_start":8,"awake_end":23,"utc_offset_hours":8,"proactive_interval_minutes":120,"proactive_sessions":[],"group_keywords":[],"auto_memory":true,"memory_limit":3000,"memory_recall":6,"cooldown_secs":2}"#).unwrap();
        assert_eq!(settings.memory_extract_every, 4);
    }

    #[test]
    fn extraction_skips_proactive_and_group_events_and_bounds_truncated_window_chars() {
        let store = Store::open(Path::new(":memory:")).unwrap();
        let make = |target: &str, scene: Scene| Event {
            id: target.into(),
            channel: Channel::Onebot,
            scene,
            target: target.into(),
            sender: target.into(),
            sender_name: String::new(),
            text: String::new(),
            mentioned: false,
            timestamp: 0,
            attachments: vec![],
            reply_to: None,
            proactive: false,
        };
        let e = make("private", Scene::Private);
        store.record(&e, &"x".repeat(1200), "a", 20).unwrap();
        assert!(
            store
                .claim_memory_extract_window(&e, 1, 20, 1001)
                .unwrap()
                .is_some()
        );
        let group = make("group", Scene::Group);
        assert!(
            store
                .claim_memory_extract_window(&group, 1, 20, 20_000)
                .unwrap()
                .is_none()
        );
        let mut proactive = e.clone();
        proactive.proactive = true;
        assert!(
            store
                .claim_memory_extract_window(&proactive, 1, 20, 20_000)
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn memory_tokenizer_builds_cjk_bigrams_and_folds_ascii_case() {
        assert_eq!(
            tokenize_memory("我喜欢喝乌龙茶"),
            vec!["我喜", "喜欢", "欢喝", "喝乌", "乌龙", "龙茶"]
        );
        assert_eq!(
            tokenize_memory("Tea, tea! A 中"),
            vec!["tea", "tea", "a", "中"]
        );
        assert_eq!(tokenize_memory("ab中cd"), vec!["ab", "中", "cd"]);
    }

    #[test]
    fn memory_fts_recall_ranks_chinese_phrase_and_ignores_other_sessions_before_limit() {
        let store = Store::open(Path::new(":memory:")).unwrap();
        let e = Event {
            id: "fts".into(),
            channel: Channel::Onebot,
            scene: Scene::Private,
            target: "u".into(),
            sender: "u".into(),
            sender_name: String::new(),
            text: String::new(),
            mentioned: false,
            timestamp: 0,
            attachments: vec![],
            reply_to: None,
            proactive: false,
        };
        store
            .add_memory(&e.session(), "饮品偏好", "乌龙茶", 3, 10)
            .unwrap();
        for n in 0..200 {
            store
                .add_memory(&format!("other-{n}"), "完全无关", "高重要度记录", 5, 10)
                .unwrap();
        }
        let hits = store
            .recall_candidates(&e, "我喜欢喝乌龙茶", 10, false)
            .unwrap();
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].memory.subject, "饮品偏好");
        assert!(hits[0].match_level >= 1);
        assert!(hits[0].bm25 <= 0.0);
        assert!(
            store
                .recall_candidates(&e, "乌龙茶", 0, false)
                .unwrap()
                .is_empty()
        );
        assert!(
            store
                .recall_candidates(&e, "!!!", 10, false)
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn memory_fts_updates_on_edit_delete_and_shared_scope_never_leaks_to_group() {
        let store = Store::open(Path::new(":memory:")).unwrap();
        let e = Event {
            id: "fts".into(),
            channel: Channel::Onebot,
            scene: Scene::Private,
            target: "u".into(),
            sender: "u".into(),
            sender_name: String::new(),
            text: String::new(),
            mentioned: false,
            timestamp: 0,
            attachments: vec![],
            reply_to: None,
            proactive: false,
        };
        store.add_memory("*", "饮品", "喜欢茶", 3, 10).unwrap();
        assert_eq!(
            store
                .recall_candidates(&e, "喜欢茶", 10, true)
                .unwrap()
                .len(),
            1
        );
        let id = store.memories("*", "", 10, 0).unwrap()[0].id;
        store
            .update_memory(
                id,
                &MemoryDraft {
                    session: "*".into(),
                    kind: MemoryKind::Fact,
                    subject: "水果偏好".into(),
                    text: "喜欢苹果".into(),
                    importance: 3,
                },
            )
            .unwrap();
        assert!(
            store
                .recall_candidates(&e, "乌龙茶", 10, true)
                .unwrap()
                .is_empty()
        );
        let mut group = e.clone();
        group.scene = Scene::Group;
        group.target = "g".into();
        assert!(
            store
                .recall_candidates(&group, "喜欢苹果", 10, true)
                .unwrap()
                .is_empty()
        );
        store.delete_memory(id).unwrap();
        assert!(
            store
                .recall_candidates(&e, "喜欢苹果", 10, true)
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn cancelled_queued_retrieval_does_not_interrupt_the_next_store_query() {
        let store = Store::open(Path::new(":memory:")).unwrap();
        let event = test_private_event("cancelled-retrieval");
        store
            .add_memory(&event.session(), "tea", "likes tea", 2, 10)
            .unwrap();
        let cancellation = store.retrieval_query_cancellation();
        cancellation.cancel();

        assert!(
            store
                .recall_candidates_cancellable(&event, "tea", 10, false, &cancellation)
                .is_err()
        );
        assert_eq!(
            store
                .recall_candidates(&event, "tea", 10, false)
                .unwrap()
                .len(),
            1
        );
    }

    #[test]
    fn selected_all_sources_can_view_personal_memory_but_exact_scope_stays_private() {
        let store = Store::open(Path::new(":memory:")).unwrap();
        let personal = MemoryDraft {
            session: "private:a".into(),
            kind: MemoryKind::Fact,
            subject: "tea".into(),
            text: "likes tea".into(),
            importance: 2,
        };
        store
            .add_memories_with_sources(
                &[(
                    personal,
                    vec![MemorySourceInput {
                        source_session: "private:a".into(),
                        message_id: 1,
                        role: "user".into(),
                        created_at: 1,
                    }],
                )],
                10,
            )
            .unwrap();
        let id = store.memories("private:a", "", 10, 0).unwrap()[0].id;
        assert!(store.sources(id, "private:b").unwrap().is_none());
        assert_eq!(store.sources(id, "*").unwrap().unwrap().len(), 1);
    }

    #[test]
    fn selected_exact_session_sees_only_its_sources_for_shared_memory() {
        let store = Store::open(Path::new(":memory:")).unwrap();
        let shared = MemoryDraft {
            session: "*".into(),
            kind: MemoryKind::Fact,
            subject: "tea".into(),
            text: "likes tea".into(),
            importance: 2,
        };
        let sources = vec![
            MemorySourceInput {
                source_session: "private:a".into(),
                message_id: 1,
                role: "user".into(),
                created_at: 1,
            },
            MemorySourceInput {
                source_session: "private:b".into(),
                message_id: 2,
                role: "user".into(),
                created_at: 2,
            },
        ];
        store
            .add_memories_with_sources(&[(shared, sources)], 10)
            .unwrap();
        let id = store.memories("*", "", 10, 0).unwrap()[0].id;
        assert_eq!(store.sources(id, "private:a").unwrap().unwrap().len(), 1);
        assert_eq!(store.sources(id, "private:b").unwrap().unwrap().len(), 1);
        assert_eq!(store.sources(id, "*").unwrap().unwrap().len(), 2);
        assert_eq!(store.sources(id, "private:c").unwrap().unwrap().len(), 0);
    }

    #[test]
    fn memory_fts_migration_repairs_missing_and_orphan_rows() {
        let store = Store::open(Path::new(":memory:")).unwrap();
        let event = test_private_event("s");
        store
            .add_memory(&event.session(), "饮品", "乌龙茶", 3, 10)
            .unwrap();
        let id = store.memories(&event.session(), "", 10, 0).unwrap()[0].id;
        {
            let db = store.db();
            db.execute("DELETE FROM memories_fts WHERE rowid=?1", [id])
                .unwrap();
        }
        {
            let mut db = store.db();
            ensure_memory_schema(&mut db).unwrap();
        }
        assert_eq!(
            store
                .recall_candidates(&event, "乌龙茶", 10, false)
                .unwrap()
                .len(),
            1
        );
        {
            let db = store.db();
            db.execute("INSERT INTO memories_fts(rowid,session,subject_tokens,text_tokens) VALUES(999,?1,'孤立','孤立')",[event.session()]).unwrap();
        }
        {
            let mut db = store.db();
            ensure_memory_schema(&mut db).unwrap();
        }
        assert_eq!(
            store
                .db()
                .query_row(
                    "SELECT count(*) FROM memories_fts WHERE rowid=999",
                    [],
                    |r| r.get::<_, i64>(0)
                )
                .unwrap(),
            0
        );
    }

    #[test]
    fn restoring_old_memory_database_backfills_fts_index() {
        let old = tempfile::NamedTempFile::new().unwrap();
        let db = Connection::open(old.path()).unwrap();
        let event = test_private_event("s");
        db.execute_batch("CREATE TABLE memories(id INTEGER PRIMARY KEY,session TEXT NOT NULL,subject TEXT NOT NULL,text TEXT NOT NULL,importance INTEGER NOT NULL DEFAULT 2,updated_at INTEGER NOT NULL,UNIQUE(session,subject,text));").unwrap();
        db.execute("INSERT INTO memories(session,subject,text,importance,updated_at) VALUES(?1,'饮品偏好','乌龙茶',2,1)", [event.session()]).unwrap();
        drop(db);
        let store = Store::open(Path::new(":memory:")).unwrap();
        store.restore(old.path()).unwrap();
        assert_eq!(
            store
                .recall_candidates(&event, "乌龙茶", 10, false)
                .unwrap()
                .len(),
            1
        );
    }

    #[test]
    fn memory_capacity_eviction_removes_searchable_fts_rows() {
        let store = Store::open(Path::new(":memory:")).unwrap();
        let event = test_private_event("s");
        let old = MemoryDraft {
            session: event.session(),
            kind: MemoryKind::Fact,
            subject: "旧事实".into(),
            text: "已淘汰内容".into(),
            importance: 1,
        };
        store.add_memories(&[old], 1).unwrap();
        let hits = store.recall_candidates(&event, "淘汰", 10, false).unwrap();
        assert_eq!(hits.len(), 1);
        let evicted_id = hits[0].memory.id;
        let new = MemoryDraft {
            session: event.session(),
            kind: MemoryKind::Fact,
            subject: "新事实".into(),
            text: "留下的内容".into(),
            importance: 5,
        };
        store.add_memories(&[new], 1).unwrap();
        assert!(
            store
                .recall_candidates(&event, "淘汰", 10, false)
                .unwrap()
                .is_empty()
        );
        let indexed_rows: i64 = store
            .db()
            .query_row(
                "SELECT count(*) FROM memories_fts WHERE rowid=?1",
                [evicted_id],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(indexed_rows, 0);
        assert_eq!(
            store
                .recall_candidates(&event, "留下的内容", 10, false)
                .unwrap()
                .len(),
            1
        );
    }

    #[test]
    fn embedding_migration_is_idempotent_and_memory_delete_cascades() {
        let store = Store::open(Path::new(":memory:")).unwrap();
        store.add_memory("s", "tea", "likes tea", 2, 10).unwrap();
        let memory = store.pending_embeddings("model-a", 2, 1).unwrap().remove(0);
        assert!(
            store
                .save_embedding(&memory, "model-a", 2, &[1.0, 0.0])
                .unwrap()
        );
        {
            let mut db = store.db();
            ensure_memory_schema(&mut db).unwrap();
        }
        assert_eq!(
            store
                .db()
                .query_row("SELECT count(*) FROM memory_embeddings", [], |r| r
                    .get::<_, i64>(0))
                .unwrap(),
            1
        );
        assert!(store.delete_memory(memory.memory_id).unwrap());
        assert_eq!(
            store
                .db()
                .query_row("SELECT count(*) FROM memory_embeddings", [], |r| r
                    .get::<_, i64>(0))
                .unwrap(),
            0
        );
    }

    #[test]
    fn embedding_save_refuses_stale_hash_and_invalid_dimensions_or_bytes() {
        let store = Store::open(Path::new(":memory:")).unwrap();
        store.add_memory("s", "tea", "likes tea", 2, 10).unwrap();
        let old = store.pending_embeddings("model-a", 2, 1).unwrap().remove(0);
        assert!(
            store
                .update_memory(
                    old.memory_id,
                    &MemoryDraft {
                        session: "s".into(),
                        kind: MemoryKind::Fact,
                        subject: "tea".into(),
                        text: "likes coffee".into(),
                        importance: 2
                    }
                )
                .unwrap()
        );
        assert!(
            !store
                .save_embedding(&old, "model-a", 2, &[1.0, 0.0])
                .unwrap()
        );
        let fresh = store.pending_embeddings("model-a", 2, 1).unwrap().remove(0);
        assert!(store.save_embedding(&fresh, "model-a", 0, &[]).is_err());
        assert!(store.save_embedding(&fresh, "model-a", 2, &[1.0]).is_err());
        assert!(
            store
                .save_embedding(&fresh, "model-a", 2, &[f32::NAN, 1.0])
                .is_err()
        );
        assert!(
            store
                .save_embedding(&fresh, "model-a", 2, &[0.0, 0.0])
                .is_err()
        );
        assert!(
            store
                .save_embedding(&fresh, "model-a", 2, &[1.0, 0.0])
                .unwrap()
        );
        assert!(
            store
                .pending_embeddings("model-a", 2, 10)
                .unwrap()
                .is_empty()
        );
        assert_eq!(store.pending_embeddings("model-b", 2, 10).unwrap().len(), 1);
        assert_eq!(store.pending_embeddings("model-a", 3, 10).unwrap().len(), 1);
    }

    #[test]
    fn vector_recall_filters_session_shared_group_and_stale_rows_before_top_k() {
        let store = Store::open(Path::new(":memory:")).unwrap();
        let event = test_private_event("u");
        store
            .add_memory(&event.session(), "local", "allowed", 2, 10)
            .unwrap();
        store
            .add_memory("*", "shared", "allowed shared", 2, 10)
            .unwrap();
        store
            .add_memory(
                &test_private_event("other").session(),
                "foreign",
                "must not leak",
                5,
                10,
            )
            .unwrap();
        let rows = store.pending_embeddings("model-a", 2, 10).unwrap();
        for row in &rows {
            store
                .save_embedding(row, "model-a", 2, &[1.0, 0.0])
                .unwrap();
        }
        let exact = store
            .recall_vector_candidates(&event, &[1.0, 0.0], "model-a", 80, false)
            .unwrap();
        assert_eq!(exact.len(), 1);
        assert_eq!(exact[0].0.subject, "local");
        let with_shared = store
            .recall_vector_candidates(&event, &[1.0, 0.0], "model-a", 80, true)
            .unwrap();
        assert_eq!(with_shared.len(), 2);
        let mut group = event.clone();
        group.scene = Scene::Group;
        group.target = "g".into();
        assert!(
            store
                .recall_vector_candidates(&group, &[1.0, 0.0], "model-a", 80, true)
                .unwrap()
                .is_empty()
        );
        store
            .update_memory(
                rows[0].memory_id,
                &MemoryDraft {
                    session: event.session(),
                    kind: MemoryKind::Fact,
                    subject: rows[0].subject.clone(),
                    text: "edited text".into(),
                    importance: 2,
                },
            )
            .unwrap();
        let after_edit = store
            .recall_vector_candidates(&event, &[1.0, 0.0], "model-a", 80, false)
            .unwrap();
        assert!(after_edit.iter().all(|(m, _)| m.text != "allowed"));
    }

    #[test]
    fn vector_candidates_skip_stale_fingerprint_and_hash_and_return_descending_top_k() {
        let store = Store::open(Path::new(":memory:")).unwrap();
        let event = test_private_event("s");
        for (subject, text) in [("a", "first"), ("b", "second"), ("c", "third")] {
            store
                .add_memory(&event.session(), subject, text, 2, 10)
                .unwrap();
        }
        let rows = store.pending_embeddings("model-a", 2, 10).unwrap();
        for (row, vector) in rows.iter().zip([[0.6, 0.8], [0.8, 0.6], [0.9, 0.4]]) {
            store.save_embedding(row, "model-a", 2, &vector).unwrap();
        }
        store
            .db()
            .execute(
                "UPDATE memory_embeddings SET content_hash='stale' WHERE memory_id=?1",
                [rows[0].memory_id],
            )
            .unwrap();
        let result = store
            .recall_vector_candidates(&event, &[1.0, 0.0], "model-a", 2, false)
            .unwrap();
        assert_eq!(result.len(), 2);
        assert_eq!(result[0].0.subject, "c");
        assert!(result[0].1 > result[1].1);
        assert_eq!(result[1].0.subject, "b");
        assert!(
            store
                .recall_vector_candidates(&event, &[1.0, 0.0], "model-b", 2, false)
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn pending_embeddings_retries_corrupt_vector_blobs() {
        let store = Store::open(Path::new(":memory:")).unwrap();
        let event = test_private_event("corrupt-blob");
        store
            .add_memory(&event.session(), "tea", "likes tea", 2, 10)
            .unwrap();
        let row = store.pending_embeddings("model-a", 2, 1).unwrap().remove(0);
        store
            .save_embedding(&row, "model-a", 2, &[1.0, 0.0])
            .unwrap();
        store
            .db()
            .execute(
                "UPDATE memory_embeddings SET vector=x'0000' WHERE memory_id=?1",
                [row.memory_id],
            )
            .unwrap();
        assert_eq!(
            store.pending_embeddings("model-a", 2, 1).unwrap()[0].memory_id,
            row.memory_id
        );
        store
            .save_embedding(&row, "model-a", 2, &[1.0, 0.0])
            .unwrap();
        store
            .db()
            .execute(
                "UPDATE memory_embeddings SET vector=x'0000000000000000' WHERE memory_id=?1",
                [row.memory_id],
            )
            .unwrap();
        assert_eq!(
            store.pending_embeddings("model-a", 2, 1).unwrap()[0].memory_id,
            row.memory_id
        );
        store
            .save_embedding(&row, "model-a", 2, &[1.0, 0.0])
            .unwrap();
        store
            .db()
            .execute(
                "UPDATE memory_embeddings SET vector=x'0000c07f00000000' WHERE memory_id=?1",
                [row.memory_id],
            )
            .unwrap();
        assert_eq!(
            store.pending_embeddings("model-a", 2, 1).unwrap()[0].memory_id,
            row.memory_id
        );
    }

    #[test]
    fn deleting_a_vector_requeues_its_active_memory_but_parent_delete_does_not_orphan_jobs() {
        let store = Store::open(Path::new(":memory:")).unwrap();
        let event = test_private_event("delete-vector");
        store
            .add_memory(&event.session(), "tea", "likes tea", 2, 10)
            .unwrap();
        let row = store.pending_embeddings("model-a", 2, 1).unwrap().remove(0);
        store
            .save_embedding(&row, "model-a", 2, &[1.0, 0.0])
            .unwrap();
        store
            .db()
            .execute(
                "DELETE FROM memory_embeddings WHERE memory_id=?1",
                [row.memory_id],
            )
            .unwrap();
        assert_eq!(
            store.pending_embeddings("model-a", 2, 1).unwrap()[0].memory_id,
            row.memory_id
        );
        store
            .save_embedding(&row, "model-a", 2, &[1.0, 0.0])
            .unwrap();
        store.delete_memory(row.memory_id).unwrap();
        assert_eq!(
            store
                .db()
                .query_row(
                    "SELECT count(*) FROM memory_embedding_jobs WHERE memory_id=?1",
                    [row.memory_id],
                    |r| r.get::<_, i64>(0)
                )
                .unwrap(),
            0
        );
    }

    #[test]
    fn reactivating_memory_enqueues_embedding_work() {
        let store = Store::open(Path::new(":memory:")).unwrap();
        let event = test_private_event("reactivate");
        store
            .add_memory(&event.session(), "tea", "likes tea", 2, 10)
            .unwrap();
        let row = store.pending_embeddings("model-a", 2, 1).unwrap().remove(0);
        store
            .save_embedding(&row, "model-a", 2, &[1.0, 0.0])
            .unwrap();
        store
            .db()
            .execute(
                "UPDATE memories SET status='inactive' WHERE id=?1",
                [row.memory_id],
            )
            .unwrap();
        store
            .db()
            .execute(
                "UPDATE memories SET status='active' WHERE id=?1",
                [row.memory_id],
            )
            .unwrap();
        assert_eq!(
            store
                .db()
                .query_row(
                    "SELECT count(*) FROM memory_embedding_jobs WHERE memory_id=?1",
                    [row.memory_id],
                    |r| r.get::<_, i64>(0)
                )
                .unwrap(),
            1
        );
    }

    #[test]
    fn embedding_jobs_are_durable_bounded_and_reconciled_only_on_config_change() {
        let store = Store::open(Path::new(":memory:")).unwrap();
        for n in 0..3 {
            let event = test_private_event(&format!("queue-{n}"));
            store
                .add_memory(&event.session(), &format!("subject-{n}"), "text", 2, 10)
                .unwrap();
        }
        let first = store.pending_embeddings("model-a", 2, 2).unwrap();
        assert_eq!(first.len(), 2);
        assert_eq!(
            store
                .db()
                .query_row("SELECT count(*) FROM memory_embedding_jobs", [], |r| r
                    .get::<_, i64>(0))
                .unwrap(),
            3
        );
        store
            .save_embedding(&first[0], "model-a", 2, &[1.0, 0.0])
            .unwrap();
        assert_eq!(
            store
                .db()
                .query_row("SELECT count(*) FROM memory_embedding_jobs", [], |r| r
                    .get::<_, i64>(0))
                .unwrap(),
            2
        );
        let next = store.pending_embeddings("model-a", 2, 2).unwrap();
        assert_eq!(next.len(), 2);
        assert_eq!(
            store
                .db()
                .query_row("SELECT count(*) FROM memory_embedding_jobs", [], |r| r
                    .get::<_, i64>(0))
                .unwrap(),
            2
        );
        // The same configuration keeps already-persisted jobs, while a model
        // or dimension change reconciles existing active memories again.
        assert_eq!(
            store.pending_embeddings("model-a", 2, 2).unwrap()[0].memory_id,
            next[0].memory_id
        );
        assert_eq!(store.pending_embeddings("model-b", 2, 2).unwrap().len(), 2);
        assert_eq!(
            store
                .db()
                .query_row("SELECT count(*) FROM memory_embedding_jobs", [], |r| r
                    .get::<_, i64>(0))
                .unwrap(),
            3
        );
        assert_eq!(store.pending_embeddings("model-b", 3, 2).unwrap().len(), 2);
        assert_eq!(
            store
                .db()
                .query_row("SELECT count(*) FROM memory_embedding_jobs", [], |r| r
                    .get::<_, i64>(0))
                .unwrap(),
            3
        );
    }

    #[test]
    fn memory_content_trigger_requeues_edits_but_keeps_unchanged_vectors() {
        let store = Store::open(Path::new(":memory:")).unwrap();
        let event = test_private_event("edit");
        store
            .add_memory(&event.session(), "tea", "likes tea", 2, 10)
            .unwrap();
        let row = store.pending_embeddings("model-a", 2, 1).unwrap().remove(0);
        store
            .save_embedding(&row, "model-a", 2, &[1.0, 0.0])
            .unwrap();
        let unchanged = MemoryDraft {
            session: event.session(),
            kind: MemoryKind::Fact,
            subject: row.subject.clone(),
            text: row.text.clone(),
            importance: 4,
        };
        store.update_memory(row.memory_id, &unchanged).unwrap();
        assert!(
            store
                .pending_embeddings("model-a", 2, 1)
                .unwrap()
                .is_empty()
        );
        // Cover direct SQL writers as well as Store::update_memory.
        store
            .db()
            .execute(
                "UPDATE memories SET text='likes coffee' WHERE id=?1",
                [row.memory_id],
            )
            .unwrap();
        let pending = store.pending_embeddings("model-a", 2, 1).unwrap();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].memory_id, row.memory_id);
        assert_eq!(pending[0].text, "likes coffee");
        assert!(
            !store
                .save_embedding(&row, "model-a", 2, &[1.0, 0.0])
                .unwrap()
        );
        assert!(
            store
                .recall_vector_candidates(&event, &[1.0, 0.0], "model-a", 10, false)
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn vector_norm_uses_wide_accumulation_for_finite_f32_values() {
        let store = Store::open(Path::new(":memory:")).unwrap();
        let event = test_private_event("large-vector");
        store
            .add_memory(&event.session(), "large", "finite values", 2, 10)
            .unwrap();
        let row = store.pending_embeddings("model-a", 2, 1).unwrap().remove(0);
        assert!(
            store
                .save_embedding(&row, "model-a", 2, &[f32::MAX, 0.0])
                .unwrap()
        );
        let hits = store
            .recall_vector_candidates(&event, &[f32::MAX, 0.0], "model-a", 1, false)
            .unwrap();
        assert_eq!(hits.len(), 1);
        assert!((hits[0].1 - 1.0).abs() < 1e-6);
    }

    fn test_private_event(target: &str) -> Event {
        Event {
            id: target.into(),
            channel: Channel::Onebot,
            scene: Scene::Private,
            target: target.into(),
            sender: target.into(),
            sender_name: String::new(),
            text: String::new(),
            mentioned: false,
            timestamp: 0,
            attachments: vec![],
            reply_to: None,
            proactive: false,
        }
    }
}
