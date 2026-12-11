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
    collections::{BinaryHeap, HashSet},
    path::Path,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU8, Ordering as AtomicOrdering},
    },
};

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
        db.execute_batch("PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL; PRAGMA foreign_keys=ON;
        CREATE TABLE IF NOT EXISTS messages(id INTEGER PRIMARY KEY,session TEXT NOT NULL,role TEXT NOT NULL,sender TEXT NOT NULL,content TEXT NOT NULL,created_at INTEGER NOT NULL);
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
        CREATE TABLE IF NOT EXISTS proactive_state(session TEXT PRIMARY KEY,last_regular_at INTEGER NOT NULL DEFAULT 0,next_goal INTEGER NOT NULL DEFAULT 0,last_night_day TEXT NOT NULL DEFAULT '');")?;
        db.execute_batch(
            "CREATE VIRTUAL TABLE temp.fts_probe USING fts5(content); DROP TABLE temp.fts_probe;",
        )
        .context(
            "SQLite FTS5 is required for memory search; enable FTS5 support in the SQLite build",
        )?;
        ensure_memory_schema(&mut db)?;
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
        let mut source = Connection::open(path)?;
        ensure_memory_schema(&mut source)?;
        let mut target = self.db();
        rusqlite::backup::Backup::new(&source, &mut target)?.run_to_completion(
            64,
            std::time::Duration::from_millis(20),
            None,
        )?;
        Ok(())
    }
    fn db(&self) -> std::sync::MutexGuard<'_, Connection> {
        self.0.lock().unwrap_or_else(|p| p.into_inner())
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

fn has_column(db: &Connection, table: &str, column: &str) -> Result<bool> {
    let mut stmt = db.prepare(&format!("PRAGMA table_info({table})"))?;
    for name in stmt.query_map([], |row| row.get::<_, String>(1))? {
        if name? == column {
            return Ok(true);
        }
    }
    Ok(false)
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

pub fn ensure_memory_schema(db: &mut Connection) -> Result<()> {
    let tx = db.transaction()?;
    tx.execute_batch("CREATE TABLE IF NOT EXISTS messages(id INTEGER PRIMARY KEY,session TEXT NOT NULL,role TEXT NOT NULL,sender TEXT NOT NULL,content TEXT NOT NULL,created_at INTEGER NOT NULL); CREATE TABLE IF NOT EXISTS memories(id INTEGER PRIMARY KEY,session TEXT NOT NULL,kind TEXT NOT NULL DEFAULT 'fact',subject TEXT NOT NULL,text TEXT NOT NULL,importance INTEGER NOT NULL DEFAULT 2,updated_at INTEGER NOT NULL,UNIQUE(session,subject,text));")?;
    if !has_column(&tx, "messages", "turn_id")? {
        tx.execute("ALTER TABLE messages ADD COLUMN turn_id INTEGER", [])?;
    }
    if !has_column(&tx, "messages", "is_proactive")? {
        tx.execute(
            "ALTER TABLE messages ADD COLUMN is_proactive INTEGER NOT NULL DEFAULT 0",
            [],
        )?;
    }
    if !has_column(&tx, "memories", "kind")? {
        tx.execute(
            "ALTER TABLE memories ADD COLUMN kind TEXT NOT NULL DEFAULT 'fact'",
            [],
        )?;
    }
    if !has_column(&tx, "memories", "status")? {
        tx.execute(
            "ALTER TABLE memories ADD COLUMN status TEXT NOT NULL DEFAULT 'active'",
            [],
        )?;
    }
    tx.execute_batch("CREATE TABLE IF NOT EXISTS memory_sources(id INTEGER PRIMARY KEY,memory_id INTEGER NOT NULL REFERENCES memories(id) ON DELETE CASCADE,source_session TEXT NOT NULL,message_id INTEGER NOT NULL,role TEXT NOT NULL,created_at INTEGER NOT NULL,content_hash TEXT NOT NULL,UNIQUE(memory_id,source_session,message_id)); CREATE INDEX IF NOT EXISTS memory_sources_memory ON memory_sources(memory_id); CREATE TABLE IF NOT EXISTS memory_embeddings(memory_id INTEGER PRIMARY KEY REFERENCES memories(id) ON DELETE CASCADE,fingerprint TEXT NOT NULL,dimensions INTEGER NOT NULL,content_hash TEXT NOT NULL,vector BLOB NOT NULL,updated_at INTEGER NOT NULL); CREATE INDEX IF NOT EXISTS memory_embeddings_fingerprint_hash ON memory_embeddings(fingerprint,content_hash); CREATE TABLE IF NOT EXISTS memory_embedding_jobs(memory_id INTEGER PRIMARY KEY REFERENCES memories(id) ON DELETE CASCADE); CREATE TABLE IF NOT EXISTS memory_embedding_state(id INTEGER PRIMARY KEY CHECK(id=1),fingerprint TEXT,dimensions INTEGER); INSERT OR IGNORE INTO memory_embedding_state(id) VALUES(1); CREATE TABLE IF NOT EXISTS memory_extract_state(session TEXT PRIMARY KEY,last_message_id INTEGER NOT NULL DEFAULT 0,next_retry_at INTEGER NOT NULL DEFAULT 0,fail_count INTEGER NOT NULL DEFAULT 0,lease_until INTEGER NOT NULL DEFAULT 0,lease_token TEXT,skip_count INTEGER NOT NULL DEFAULT 0);")?;
    tx.execute("INSERT OR IGNORE INTO memory_extract_state(session,last_message_id) SELECT session,COALESCE(MAX(id),0) FROM messages GROUP BY session", [])?;
    ensure_memory_fts(&tx)?;
    tx.execute_batch("CREATE TRIGGER IF NOT EXISTS memory_embedding_enqueue_insert AFTER INSERT ON memories WHEN new.status='active' BEGIN INSERT OR IGNORE INTO memory_embedding_jobs(memory_id) VALUES(new.id); END; CREATE TRIGGER IF NOT EXISTS memory_embedding_enqueue_reactivate AFTER UPDATE OF status ON memories WHEN new.status='active' AND old.status IS NOT 'active' BEGIN INSERT OR IGNORE INTO memory_embedding_jobs(memory_id) VALUES(new.id); END; CREATE TRIGGER IF NOT EXISTS memory_embeddings_content_update AFTER UPDATE OF subject,text ON memories WHEN old.subject IS NOT new.subject OR old.text IS NOT new.text BEGIN DELETE FROM memory_embeddings WHERE memory_id=old.id; INSERT OR IGNORE INTO memory_embedding_jobs(memory_id) SELECT new.id WHERE new.status='active'; END; CREATE TRIGGER IF NOT EXISTS memory_embedding_enqueue_vector_insert AFTER INSERT ON memory_embeddings WHEN EXISTS(SELECT 1 FROM memories WHERE id=new.memory_id AND status='active') BEGIN INSERT OR IGNORE INTO memory_embedding_jobs(memory_id) VALUES(new.memory_id); END; CREATE TRIGGER IF NOT EXISTS memory_embedding_enqueue_vector_update AFTER UPDATE OF fingerprint,dimensions,content_hash,vector ON memory_embeddings WHEN EXISTS(SELECT 1 FROM memories WHERE id=new.memory_id AND status='active') BEGIN INSERT OR IGNORE INTO memory_embedding_jobs(memory_id) VALUES(new.memory_id); END; CREATE TRIGGER IF NOT EXISTS memory_embedding_enqueue_vector_delete AFTER DELETE ON memory_embeddings WHEN EXISTS(SELECT 1 FROM memories WHERE id=old.memory_id AND status='active') BEGIN INSERT OR IGNORE INTO memory_embedding_jobs(memory_id) VALUES(old.memory_id); END; PRAGMA user_version=6;")?;
    tx.commit()?;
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
