use crate::{
    adapters::official_api::{self, OfficialGroupApi},
    config::Config,
    model::{ModelClient, ModelRuntime, ModelSnapshot, ToolCall},
    store::{MemoryKind, ProactiveAction, Settings, Store},
    types::{
        Channel, Event, GroupEventKind, GroupRole, OfficialConnectionState, OfficialGroupEvent,
        Scene, now, session_key, truncate,
    },
    voice::VoiceClient,
};
use anyhow::{Context, Result, bail};
use reqwest::Client;
use sha2::Digest;
use std::{
    collections::{HashMap, VecDeque},
    sync::{
        Arc, Mutex as StdMutex,
        atomic::{AtomicI64, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::{
    sync::{Mutex, Semaphore, mpsc, oneshot},
    time::sleep,
};
use tokio_util::sync::CancellationToken;

#[derive(Clone)]
pub struct Engine {
    cfg: Arc<Config>,
    store: Store,
    model: ModelClient,
    model_runtime: Arc<ModelRuntime>,
    voice: VoiceClient,
    #[cfg(test)]
    voice_fixture: Option<voice_tests::VoiceFixture>,
    client: Client,
    permit: Arc<Semaphore>,
    settings: Arc<Mutex<Settings>>,
    queue: Arc<Mutex<Option<Vec<mpsc::Sender<Event>>>>>,
    official_ingress: Arc<StdMutex<Option<mpsc::Sender<OfficialIngressItem>>>>,
    official_token: Arc<Mutex<Option<(String, i64)>>>,
    official_api_rate_limiter: official_api::OfficialApiRateLimiter,
    official_connection: Arc<Mutex<OfficialConnectionState>>,
    active: Arc<Mutex<HashMap<String, CancellationToken>>>,
    learning: Arc<crate::learning::GroupLearning>,
    learning_writes: Arc<StdMutex<()>>,
    learning_extractors: Arc<Semaphore>,
    official_command_workers: Arc<std::sync::Mutex<Option<Vec<mpsc::Sender<OfficialGroupEvent>>>>>,
    moderation_rates: Arc<Mutex<HashMap<String, crate::moderation::RateLimitState>>>,
    last_learning_candidate_prune_at: Arc<AtomicI64>,
    last_confirmation_prune_at: Arc<AtomicI64>,
    last_moderation_audit_prune_at: Arc<AtomicI64>,
}

mod group_learning;
mod group_moderation;
#[cfg(test)]
mod voice_tests;

enum GeneratedReply {
    Answer {
        text: String,
        allow_sticker_marker: bool,
    },
    Unknown,
}

pub enum OfficialGatewayEvent {
    Group(OfficialGroupEvent, Option<Event>),
    Message(Event),
}

struct OfficialIngressItem {
    event: OfficialGatewayEvent,
    receipt: Option<oneshot::Sender<Result<()>>>,
}

struct UnknownPromptGuard {
    learning: Arc<crate::learning::GroupLearning>,
    group: String,
    prompt_id: u64,
    finished: bool,
}

impl UnknownPromptGuard {
    fn new(learning: Arc<crate::learning::GroupLearning>, group: String, prompt_id: u64) -> Self {
        Self {
            learning,
            group,
            prompt_id,
            finished: false,
        }
    }
    fn finish(mut self, delivered: bool) {
        self.learning
            .finish_unknown_prompt(&self.group, self.prompt_id, delivered);
        self.finished = true;
    }
}

impl Drop for UnknownPromptGuard {
    fn drop(&mut self) {
        if !self.finished {
            self.learning
                .finish_unknown_prompt(&self.group, self.prompt_id, false);
        }
    }
}

const QQ_GROUP_REPLY_PARTS: usize = 5;
const QQ_C2C_REPLY_PARTS: usize = 4;
const QQ_PASSIVE_REPLY_WINDOW_SECS: i64 = 3600;
const QQ_REPLY_PART_CHARS: usize = 800;
const MAX_OBSERVER_PROBE_BACKOFF_GROUPS: usize = 512;
const OBSERVER_PROBE_BACKOFF: Duration = Duration::from_secs(60);
const LEARNING_CANDIDATE_PRUNE_INTERVAL_SECS: i64 = 3600;
const CONFIRMATION_PRUNE_INTERVAL_SECS: i64 = 600;
const MODERATION_AUDIT_PRUNE_INTERVAL_SECS: i64 = 86400;

impl Engine {
    pub fn new(cfg: Arc<Config>, store: Store) -> Result<Self> {
        let model_runtime = Arc::new(ModelRuntime::new(store.clone(), &cfg.server.data_dir)?);
        model_runtime.restore_active()?;
        let model = ModelClient::with_runtime(model_runtime.clone())?;
        let settings = store.settings(Settings {
            enabled: cfg.chat.enabled,
            dry_run: cfg.chat.dry_run,
            persona: cfg.chat.persona.clone(),
            group_mode: cfg.chat.group_mode.clone(),
            voice_replies: cfg.chat.voice_replies,
            proactive: cfg.chat.proactive,
            context_messages: cfg.chat.context_messages,
            awake_start: cfg.chat.awake_start,
            awake_end: cfg.chat.awake_end,
            utc_offset_hours: cfg.chat.utc_offset_hours,
            proactive_interval_minutes: cfg.chat.proactive_interval_minutes,
            proactive_sessions: cfg.chat.proactive_sessions.clone(),
            proactive_goals: cfg.chat.proactive_goals.clone(),
            night_message: cfg.chat.night_message,
            night_message_hour: cfg.chat.night_message_hour,
            group_keywords: cfg.chat.group_keywords.clone(),
            auto_memory: cfg.chat.auto_memory,
            memory_limit: cfg.chat.memory_limit,
            memory_recall: cfg.chat.memory_recall,
            cooldown_secs: cfg.chat.cooldown_secs,
        });
        let engine = Self {
            permit: Arc::new(Semaphore::new(8)),
            cfg,
            store,
            model,
            model_runtime,
            voice: VoiceClient::new()?,
            #[cfg(test)]
            voice_fixture: None,
            client: Client::builder()
                .timeout(Duration::from_secs(20))
                .pool_max_idle_per_host(16)
                .redirect(reqwest::redirect::Policy::none())
                .build()?,
            settings: Arc::new(Mutex::new(settings)),
            queue: Arc::new(Mutex::new(None)),
            official_ingress: Arc::new(StdMutex::new(None)),
            official_token: Arc::new(Mutex::new(None)),
            official_api_rate_limiter: official_api::OfficialApiRateLimiter::new(),
            official_connection: Arc::new(Mutex::new(OfficialConnectionState::Unknown)),
            active: Arc::new(Mutex::new(HashMap::new())),
            learning: Arc::new(crate::learning::GroupLearning::default()),
            learning_writes: Arc::new(StdMutex::new(())),
            learning_extractors: Arc::new(Semaphore::new(2)),
            official_command_workers: Arc::new(StdMutex::new(None)),
            moderation_rates: Arc::new(Mutex::new(HashMap::new())),
            last_learning_candidate_prune_at: Arc::new(AtomicI64::new(0)),
            last_confirmation_prune_at: Arc::new(AtomicI64::new(0)),
            last_moderation_audit_prune_at: Arc::new(AtomicI64::new(0)),
        };
        Ok(engine)
    }
    pub fn store(&self) -> &Store {
        &self.store
    }
    pub fn model_runtime(&self) -> &Arc<ModelRuntime> {
        &self.model_runtime
    }
    pub async fn official_connection_state(&self) -> OfficialConnectionState {
        if !self.cfg.official.enabled {
            return OfficialConnectionState::Disabled;
        }
        let state = *self.official_connection.lock().await;
        if self.cfg.official.transport == "webhook"
            && state != OfficialConnectionState::WebhookObserved
        {
            return OfficialConnectionState::Disconnected;
        }
        state
    }
    pub async fn set_official_connection_state(&self, value: OfficialConnectionState) {
        *self.official_connection.lock().await = value;
    }
    pub async fn enqueue_official_group_event(
        &self,
        event: OfficialGroupEvent,
        chat: Option<Event>,
    ) -> Result<()> {
        let slot = self
            .official_ingress
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let sender = slot
            .as_ref()
            .context("official group worker is not running")?;
        sender
            .try_send(OfficialIngressItem {
                event: OfficialGatewayEvent::Group(event, chat),
                receipt: None,
            })
            .map_err(|_| anyhow::anyhow!("official group event queue is unavailable"))
    }
    pub async fn enqueue_official_gateway_event(
        &self,
        event: OfficialGatewayEvent,
    ) -> Result<oneshot::Receiver<Result<()>>> {
        let slot = self
            .official_ingress
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let sender = slot
            .as_ref()
            .context("official group worker is not running")?;
        let (receipt_tx, receipt_rx) = oneshot::channel();
        sender
            .try_send(OfficialIngressItem {
                event,
                receipt: Some(receipt_tx),
            })
            .map_err(|_| anyhow::anyhow!("official group event queue is unavailable"))?;
        Ok(receipt_rx)
    }
    async fn route_official_group_event(
        &self,
        event: OfficialGroupEvent,
        chat: Option<Event>,
        commands: &[mpsc::Sender<OfficialGroupEvent>],
        observer_probe_backoff: &mut HashMap<String, Instant>,
    ) -> Result<()> {
        let scope = session_key(&Channel::Official, &Scene::Group, &event.group_openid);
        if self.cfg.official.transport == "webhook" {
            self.set_official_connection_state(OfficialConnectionState::WebhookObserved)
                .await;
        }
        // The deployment's group allowlist is the boundary for both commands
        // and full-message observation, before either can touch group state.
        if !self.session_allowed(&scope) {
            return Ok(());
        }
        let is_command = crate::moderation::is_command_text(&event.text);
        let mut receipt_claimed = false;
        {
            let _guard = self
                .learning_writes
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            let own_message = self.is_own_official_message(&event)?;
            self.record_official_group_message(&event)?;
            if event.event_kind == GroupEventKind::GroupMessageCreate && !own_message {
                self.store.set_group_full_observation(
                    &event.group_openid,
                    now(),
                    "observed_full_event",
                )?;
                if !is_command
                    && !event.text.trim().is_empty()
                    && self
                        .store
                        .group_settings(&event.group_openid)?
                        .is_some_and(|settings| settings.learning_enabled)
                {
                    match self.store.claim_group_event_receipt(
                        &crate::learning::event_key(&event),
                        &event.group_openid,
                        &event.message_id,
                        event.event_kind.as_str(),
                        now().saturating_add(86400),
                    ) {
                        Ok(true) => {
                            receipt_claimed = true;
                        }
                        Ok(false) => {}
                        Err(error) if error.to_string().contains("capacity") => {}
                        Err(error) => {
                            self.store
                                .trace(&scope, "learning_degraded", &error.to_string())
                        }
                    }
                }
            }
        }
        if self.is_own_official_message(&event)? {
            return Ok(());
        }
        if receipt_claimed {
            let mut capability = self
                .store
                .group_settings(&event.group_openid)?
                .map(|settings| {
                    serde_json::from_str::<serde_json::Value>(&settings.capability_json)
                        .unwrap_or_default()
                })
                .unwrap_or_default();
            if !group_moderation::cached_bot_state(&capability, now()) {
                let at = Instant::now();
                observer_probe_backoff.retain(|_, retry_at| *retry_at > at);
                if observer_probe_backoff.len() < MAX_OBSERVER_PROBE_BACKOFF_GROUPS
                    && !observer_probe_backoff.contains_key(&event.group_openid)
                {
                    let refreshed = async {
                        let api = self.official_api().await?;
                        self.refresh_qq_group_capability(&event.group_openid, &api)
                            .await
                    }
                    .await;
                    match refreshed {
                        Ok(snapshot) => capability = snapshot,
                        Err(_) => {
                            observer_probe_backoff.insert(
                                event.group_openid.clone(),
                                Instant::now() + OBSERVER_PROBE_BACKOFF,
                            );
                            self.store.trace(
                                &scope,
                                "learning_capability_probe_failed",
                                "QQ group capability refresh failed",
                            );
                        }
                    }
                }
            }
            if platform_allows_learning_observation(&capability) {
                let _guard = self
                    .learning_writes
                    .lock()
                    .unwrap_or_else(|error| error.into_inner());
                if self
                    .store
                    .group_settings(&event.group_openid)?
                    .is_some_and(|settings| settings.learning_enabled)
                {
                    self.learning.observe(&event);
                }
            } else {
                // Keep the sticky historical observation marker only when a
                // usable platform snapshot still confirms full-message delivery.
                self.store.set_group_full_observation(
                    &event.group_openid,
                    now(),
                    "not_observed",
                )?;
            }
        }
        if event.event_kind == GroupEventKind::GroupMessageCreate
            && self.learning.is_candidate_ready(&event.group_openid)
        {
            self.schedule_learning_extraction(&event.group_openid);
        }
        if is_command {
            // Reserve command worker capacity before claiming the event so an
            // overrun cannot leave a command falsely marked as executed.
            if commands.is_empty() {
                return Err(anyhow::anyhow!("official command workers are not running"));
            }
            let hash = sha2::Sha256::digest(scope.as_bytes());
            let worker = usize::from(hash[0]) % commands.len();
            let slot = commands[worker]
                .try_reserve()
                .map_err(|_| anyhow::anyhow!("official command queue is unavailable"))?;
            if self
                .store
                .claim_official_command(&event.group_openid, &event.message_id)?
            {
                // This receipt completes only after durable deduplication and
                // command-worker handoff. Never release it on disconnect:
                // the command may already be executing and can be destructive.
                slot.send(event);
            }
            return Ok(());
        }
        if let Some(chat) = chat.filter(|chat| chat.mentioned) {
            // Chat dispatch completes at the existing durable worker admission
            // point; generating or delivering the reply is outside the cursor.
            self.submit(chat).await?;
        }
        Ok(())
    }
    async fn handle_official_command(&self, event: &OfficialGroupEvent) -> Result<()> {
        let command = match crate::moderation::parse_command(&event.text) {
            Ok(command) => command,
            Err(_) => {
                return self
                    .reply_group(event, "命令格式不正确，请使用 /dfybot help。".into())
                    .await;
            }
        };
        match command {
            command @ (crate::moderation::DfybotCommand::SetLearning { .. }
            | crate::moderation::DfybotCommand::KnowledgePending
            | crate::moderation::DfybotCommand::KnowledgePreview { .. }
            | crate::moderation::DfybotCommand::KnowledgeConfirm { .. }
            | crate::moderation::DfybotCommand::KnowledgeReject { .. }) => {
                self.handle_learning_command(event, command).await
            }
            command => self.handle_moderation_command(event, command).await,
        }
    }
    pub fn record_official_group_message(&self, event: &OfficialGroupEvent) -> Result<()> {
        self.store.record_official_group_message(
            &event.group_openid,
            &event.message_id,
            &event.member_openid,
            event.role.as_str(),
            event.timestamp,
        )
    }
    fn is_own_official_message(&self, event: &OfficialGroupEvent) -> Result<bool> {
        Ok(self
            .store
            .group_settings(&event.group_openid)?
            .is_some_and(|settings| {
                let capability: serde_json::Value =
                    serde_json::from_str(&settings.capability_json).unwrap_or_default();
                capability["member_openid"].as_str() == Some(event.member_openid.as_str())
            }))
    }
    fn session_allowed(&self, session: &str) -> bool {
        let allowed = self.cfg.chat.allowed_sessions.is_empty()
            || self
                .cfg
                .chat
                .allowed_sessions
                .iter()
                .any(|entry| entry == session);
        if !allowed {
            self.store
                .trace(session, "access_denied", "official group event ignored");
        }
        allowed
    }
    fn official_group_learning_observable(&self, group: &str) -> Result<bool> {
        if self.store.group_event_receipts_full()?
            || self.store.pending_learning_candidate_count(group)? >= 20
        {
            return Ok(false);
        }
        let Some(settings) = self.store.group_settings(group)? else {
            return Ok(false);
        };
        if !settings.learning_enabled
            || settings.recv_mode.as_deref() != Some("observed_full_event")
        {
            return Ok(false);
        }
        let capability: serde_json::Value =
            serde_json::from_str(&settings.capability_json).unwrap_or_default();
        Ok(platform_allows_learning_observation(&capability))
    }
    pub(super) async fn reply_group(&self, event: &OfficialGroupEvent, text: String) -> Result<()> {
        if text.chars().count() > QQ_REPLY_PART_CHARS * QQ_GROUP_REPLY_PARTS {
            bail!("QQ group reply cannot fit within the passive-reply quota");
        }
        let reply = group_reply_event(event);
        for part in crate::types::chunks(text.trim(), QQ_REPLY_PART_CHARS, QQ_GROUP_REPLY_PARTS) {
            self.send_text(&reply, &part).await?;
        }
        Ok(())
    }
    pub(super) async fn reply_group_parts(
        &self,
        event: &OfficialGroupEvent,
        parts: &[String],
    ) -> Result<()> {
        if parts.is_empty()
            || parts.len() > QQ_GROUP_REPLY_PARTS
            || parts
                .iter()
                .any(|part| part.is_empty() || part.chars().count() > QQ_REPLY_PART_CHARS)
        {
            bail!("QQ group reply parts exceed the bounded message budget");
        }
        if self.settings.lock().await.dry_run {
            bail!("QQ review preview not sent in dry run");
        }
        let reply = group_reply_event(event);
        let window = self.cfg.official.reply_window_secs;
        self.ensure_official_reply_window(&reply, window)?;
        let api = self.official_api().await?;
        self.ensure_official_reply_window(&reply, window)?;
        let first_sequence = self.reserve_official_msg_sequences(&reply, parts.len())?;
        for (index, part) in parts.iter().enumerate() {
            if self.settings.lock().await.dry_run {
                bail!("QQ review preview interrupted by dry run");
            }
            self.ensure_official_reply_window(&reply, window)?;
            let body = official_api::text_message_body(
                part,
                reply.reply_to.as_deref(),
                first_sequence + index as u64,
            );
            self.send_official_body(&api, &reply, &body).await?;
        }
        Ok(())
    }
    async fn process_official_ingress_event(
        &self,
        event: OfficialGatewayEvent,
        commands: &[mpsc::Sender<OfficialGroupEvent>],
        observer_probe_backoff: &mut HashMap<String, Instant>,
    ) -> Result<()> {
        let result = match event {
            OfficialGatewayEvent::Group(event, chat) => self
                .route_official_group_event(event.clone(), chat, commands, observer_probe_backoff)
                .await
                .map_err(|error| {
                    let scope = session_key(&Channel::Official, &Scene::Group, &event.group_openid);
                    self.store
                        .trace(&scope, "official_event_error", &error.to_string());
                    error
                }),
            OfficialGatewayEvent::Message(event) => self.submit(event).await,
        };
        result
    }
    async fn process_official_command(&self, event: OfficialGroupEvent) {
        if let Err(error) = self.handle_official_command(&event).await {
            let scope = session_key(&Channel::Official, &Scene::Group, &event.group_openid);
            self.store
                .trace(&scope, "official_command_error", &error.to_string());
        }
    }
    async fn extract_ready_learning_candidate(&self, group: &str) -> Result<()> {
        let extract_permit = self.permit.clone().acquire_owned().await?;
        if self.settings.lock().await.dry_run {
            return Ok(());
        }
        let window = {
            let _guard = self
                .learning_writes
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            if !self
                .store
                .group_settings(group)?
                .is_some_and(|settings| settings.learning_enabled)
            {
                return Ok(());
            }
            let Some(window) = self.learning.ready_extraction(group) else {
                return Ok(());
            };
            window
        };
        let Some(snapshot) = self.model_runtime.snapshot() else {
            self.learning.finish_window(group, window.window_id);
            return Ok(());
        };
        let sources = window
            .answers
            .iter()
            .map(|source| source.text.as_ref())
            .collect::<Vec<_>>();
        let result =
            crate::model::extract_learning_answer(&snapshot, &window.question, &sources).await;
        drop(extract_permit);
        let selected = match result {
            Ok(selected) => selected,
            Err(_) => {
                self.learning.finish_window(group, window.window_id);
                self.store.trace(
                    "official-learning",
                    "extraction_error",
                    "model extractor request failed",
                );
                return Ok(());
            }
        };
        let Some(index) = selected else {
            self.learning.finish_window(group, window.window_id);
            return Ok(());
        };
        let allow_write = !self.settings.lock().await.dry_run;
        let id = {
            let _guard = self
                .learning_writes
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            if !allow_write
                || !self
                    .store
                    .group_settings(group)?
                    .is_some_and(|settings| settings.learning_enabled)
            {
                self.learning.finish_window(group, window.window_id);
                return Ok(());
            }
            // Erasure, restore and owner shutdown clear the lease under this
            // same write lock. Extracted text cannot be reinserted afterward.
            let Some(candidate) =
                self.learning
                    .candidate_from_extraction(group, window.window_id, index)
            else {
                self.learning.finish_window(group, window.window_id);
                return Ok(());
            };
            let saved = self.store.create_learning_candidate(&candidate);
            self.learning.finish_window(group, window.window_id);
            match saved {
                Ok(id) => id,
                Err(error) if error.to_string().contains("capacity") => return Ok(()),
                Err(error) => return Err(error),
            }
        };
        if let Some(source) = window.latest_source {
            let notice = group_reply_event(&OfficialGroupEvent {
                message_id: source.message_id.to_string(),
                dispatch_sequence: None,
                event_kind: GroupEventKind::GroupMessageCreate,
                group_openid: group.to_owned(),
                member_openid: source.member_openid.to_string(),
                role: source.role,
                timestamp: source.timestamp,
                timing: None,
                text: String::new(),
                mentions_bot: false,
            });
            let text = format!("新增待审知识 #{id}，请群主执行 /dfybot 知识预览 {id}。");
            let _ = self
                .send_official_text(&notice, &text, QQ_PASSIVE_REPLY_WINDOW_SECS)
                .await;
        }
        Ok(())
    }
    fn schedule_learning_extraction(&self, group: &str) {
        let Ok(permit) = self.learning_extractors.clone().try_acquire_owned() else {
            return;
        };
        let group = group.to_owned();
        let engine = self.clone();
        tokio::spawn(async move {
            let _permit = permit;
            if let Err(_error) = engine.extract_ready_learning_candidate(&group).await {
                engine.store.trace(
                    &session_key(&Channel::Official, &Scene::Group, &group),
                    "learning_extract_failed",
                    "candidate extraction or storage failed",
                );
            }
        });
    }
    pub async fn official_api(&self) -> Result<OfficialGroupApi> {
        #[cfg(test)]
        if let Some(fixture) = &self.voice_fixture {
            return Ok(fixture.official_api.clone());
        }
        let token = self.official_token().await?;
        OfficialGroupApi::with_http_client_and_rate_limiter(
            self.client.clone(),
            &self.cfg.official,
            &token,
            self.official_api_rate_limiter.clone(),
        )
    }
    async fn official_token(&self) -> Result<String> {
        let mut cached = self.official_token.lock().await;
        if let Some((token, refresh_at)) = cached.as_ref() {
            if *refresh_at > now() {
                return Ok(token.clone());
            }
        }
        let secret = crate::config::secret(&self.cfg.official.secret_env)?;
        let (token, expires_in) = official_api::fetch_access_token_with_client(
            &self.client,
            &self.cfg.official.app_id,
            &secret,
        )
        .await?;
        let expires_in = i64::try_from(expires_in).unwrap_or(i64::MAX);
        let lead = (expires_in / 5).min(60);
        let refresh_at = now().saturating_add(expires_in - lead);
        *cached = Some((token.clone(), refresh_at));
        Ok(token)
    }
    pub fn erase_learning_member(
        &self,
        group: &str,
        member: &str,
    ) -> Result<crate::store::LearningErasureStats> {
        let _guard = self
            .learning_writes
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let stats = self.store.erase_learning_member_detailed(group, member)?;
        self.learning.clear_group(group);
        Ok(stats)
    }
    pub async fn start_official_group_worker(&self) {
        let mut ingress = self
            .official_ingress
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if ingress.is_some() {
            return;
        }
        let (tx, rx) = mpsc::channel(self.cfg.server.queue_capacity.max(8));
        *ingress = Some(tx);
        drop(ingress);
        let mut command_workers = Vec::new();
        for _ in 0..self.cfg.server.workers.min(4) {
            let (tx, rx) = mpsc::channel((self.cfg.server.queue_capacity / 8).clamp(8, 256));
            command_workers.push(tx);
            let engine = self.clone();
            tokio::spawn(official_command_loop(engine, rx));
        }
        *self
            .official_command_workers
            .lock()
            .unwrap_or_else(|error| error.into_inner()) = Some(command_workers);
        let engine = self.clone();
        tokio::spawn(official_group_loop(engine, rx));
    }
    pub async fn maintenance_learning(&self) -> Result<()> {
        self.learning.prune();
        if self.learning.should_cleanup_receipts() {
            self.store.prune_group_event_receipts(500)?;
        }
        let at = now();
        run_prune_if_due(
            &self.last_learning_candidate_prune_at,
            LEARNING_CANDIDATE_PRUNE_INTERVAL_SECS,
            at,
            || {
                self.store.expire_learning_candidates(500)?;
                self.store.learning_retention_prune(500)
            },
        )?;
        self.store.prune_official_reply_sequences(500)?;
        run_prune_if_due(
            &self.last_confirmation_prune_at,
            CONFIRMATION_PRUNE_INTERVAL_SECS,
            at,
            || self.store.prune_pending_confirmations(500),
        )?;
        run_prune_if_due(
            &self.last_moderation_audit_prune_at,
            MODERATION_AUDIT_PRUNE_INTERVAL_SECS,
            at,
            || self.store.prune_moderation_audits(500),
        )?;
        let pending_extractions = self.learning.ready_groups();
        for group in pending_extractions {
            self.schedule_learning_extraction(&group);
        }
        Ok(())
    }
    pub fn restore_database(&self, path: &std::path::Path) -> Result<()> {
        let _guard = self
            .learning_writes
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        self.model_runtime.restore_database(path, &self.cfg)?;
        self.learning.clear();
        Ok(())
    }
    fn reserve_official_msg_sequences(&self, e: &Event, count: usize) -> Result<u64> {
        let Some(reply_to) = e.reply_to.as_deref() else {
            return Ok(1);
        };
        if e.proactive {
            bail!("proactive QQ messages cannot reserve a passive reply sequence");
        }
        let Some((scope, limit)) = official_passive_reply_quota(&e.scene) else {
            return Ok(1);
        };
        // Keep the reservation until QQ expires the source, including when a
        // later learning notification uses a longer window than a normal reply.
        self.store.reserve_official_replies(
            scope,
            &e.target,
            reply_to,
            e.timestamp.saturating_add(QQ_PASSIVE_REPLY_WINDOW_SECS),
            limit,
            count,
        )
    }
    fn ensure_official_reply_window(&self, event: &Event, seconds: i64) -> Result<()> {
        if event.reply_to.is_some()
            && now()
                >= event
                    .timestamp
                    .saturating_add(seconds.min(QQ_PASSIVE_REPLY_WINDOW_SECS))
        {
            bail!("QQ official passive reply window expired");
        }
        Ok(())
    }
    pub fn config(&self) -> &Config {
        &self.cfg
    }
    pub fn voice(&self) -> &VoiceClient {
        &self.voice
    }
    pub fn settings_handle(&self) -> Arc<Mutex<Settings>> {
        self.settings.clone()
    }
    pub async fn interrupt(&self, key: &str) -> bool {
        let active = self.active.lock().await;
        if let Some(token) = active.get(key) {
            token.cancel();
            true
        } else {
            false
        }
    }
    pub async fn interject(&self, key: &str, text: &str) -> Result<()> {
        let (channel, scene, target) = Store::session_parts(key)?;
        let owner =
            self.cfg.chat.owners.first().ok_or_else(|| {
                anyhow::anyhow!("configure at least one owner account to interject")
            })?;
        let event = Event {
            id: format!("panel-{}", uuid::Uuid::new_v4()),
            channel: match channel.as_str() {
                "onebot" => Channel::Onebot,
                "official" => Channel::Official,
                _ => bail!("unsupported channel"),
            },
            scene: match scene.as_str() {
                "private" => Scene::Private,
                "group" => Scene::Group,
                "guild" => Scene::Guild,
                "guild_dm" => Scene::GuildDm,
                _ => bail!("unsupported scene"),
            },
            target,
            sender: owner.clone(),
            sender_name: "主人".into(),
            text: truncate(text, 4000),
            mentioned: true,
            timestamp: now(),
            attachments: vec![],
            reply_to: None,
            proactive: false,
        };
        self.submit(event).await
    }
    pub async fn start_workers(&self) {
        let mut slot = self.queue.lock().await;
        if slot.is_some() {
            return;
        }
        let mut senders = Vec::new();
        for _ in 0..self.cfg.server.workers {
            let (tx, rx) = mpsc::channel(self.cfg.server.queue_capacity / self.cfg.server.workers);
            senders.push(tx);
            let e = self.clone();
            tokio::spawn(worker_loop(e, rx));
        }
        *slot = Some(senders);
    }
    pub async fn submit(&self, e: Event) -> Result<()> {
        let token = self.access(&e)?;
        let settings = self.settings.lock().await.clone();
        let keyword_hit = settings
            .group_keywords
            .iter()
            .any(|w| !w.is_empty() && e.text.contains(w));
        if !token
            || (!e.is_private()
                && !e.proactive
                && match settings.group_mode.as_str() {
                    "mention" => !e.mentioned,
                    "keyword" => !e.mentioned && !keyword_hit,
                    _ => false,
                })
        {
            return Ok(());
        };
        if !self.store.claim_event(&e)? {
            return Ok(());
        }
        let slot = self.queue.lock().await;
        let senders = slot
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("chat workers have not started"))?;
        let index = e.shard(senders.len());
        match senders[index].try_send(e.clone()) {
            Ok(()) => Ok(()),
            Err(err) => {
                self.store.release_event(&e);
                Err(anyhow::anyhow!("message queue is full: {err}"))
            }
        }
    }
    fn access(&self, e: &Event) -> Result<bool> {
        let own = self.cfg.chat.owners.iter().any(|x| x == &e.sender);
        let allowed = self.cfg.chat.allowed_sessions.is_empty()
            || self.cfg.chat.allowed_sessions.contains(&e.session())
            || own;
        if !allowed {
            self.store
                .trace(&e.session(), "access_denied", "message ignored");
            return Ok(false);
        };
        Ok(true)
    }
    async fn process(&self, e: Event) -> Result<()> {
        let key = e.session();
        let cancel = CancellationToken::new();
        self.active.lock().await.insert(key.clone(), cancel.clone());
        let result = tokio::select! {
            biased;
            _ = cancel.cancelled() => {
                self.store.trace(&key, "interrupted", "reply cancelled by operator");
                Ok(())
            }
            result = self.process_event(e) => result,
        };
        self.active.lock().await.remove(&key);
        result
    }

    async fn process_event(&self, mut e: Event) -> Result<()> {
        let settings = self.settings.lock().await.clone();
        let snapshot = self.model_runtime.snapshot();
        let Some(snapshot) = snapshot.as_ref() else {
            return self.send_no_active_model_notice(&e).await;
        };
        // Ownership does not cross an await implicitly; retain one snapshot
        // across ASR preparation, generation and background memory extraction.
        let snapshot = snapshot.clone();
        let owner = self.cfg.chat.owners.iter().any(|x| x == &e.sender);
        let permit = self.permit.clone().acquire_owned().await?;
        let vision = snapshot.profile.capabilities.vision;
        let text = tokio::time::timeout(Duration::from_secs(45), self.prepare_text(&e, vision))
            .await
            .map_err(|_| anyhow::anyhow!("voice recognition timed out"))??;
        drop(permit);
        if text.trim().is_empty() {
            return Ok(());
        }
        e.text = truncate(&text, self.cfg.chat.max_input_chars);
        self.store.trace(
            &e.session(),
            "message",
            &format!("{}: {}", e.sender, e.text),
        );
        if !settings.enabled && !e.proactive {
            if !(owner && e.is_private() && ["/active", "/status"].contains(&e.text.as_str())) {
                return Ok(());
            }
        }
        if let Some(signal) = mood_signal(&e.text) {
            self.store.affect(&e.session(), signal);
        }
        let mode = self.cfg.chat.session_models.get(&e.session());
        let _ = mode;
        if !self.cfg.chat.owners.is_empty() && owner && e.is_private() {
            if e.text.starts_with("/remember ") {
                if Store::permission_allowed(self.cfg.chat.memory_permission, owner, true) {
                    self.store.add_memory(
                        "*",
                        &e.sender,
                        &e.text[10..],
                        3,
                        settings.memory_limit,
                    )?;
                    self.send_text(&e, "已经记下了。").await?;
                }
                return Ok(());
            }
            if e.text == "/status" {
                self.send_text(
                    &e,
                    if settings.enabled {
                        "在线"
                    } else {
                        "暂停接话"
                    },
                )
                .await?;
                return Ok(());
            }
            if e.text == "/silent" {
                {
                    let mut x = self.settings.lock().await;
                    x.enabled = false;
                    self.store.set_settings(&x)?;
                }
                self.send_text(&e, "已安静下来。").await?;
                return Ok(());
            }
            if e.text == "/active" {
                {
                    let mut x = self.settings.lock().await;
                    x.enabled = true;
                    self.store.set_settings(&x)?;
                }
                self.send_text(&e, "我回来啦。").await?;
                return Ok(());
            }
            if e.text.starts_with("/persona ") {
                let name = e.text[9..].trim();
                let ps = self.store.personas(&self.cfg.chat.personas)?;
                if ps.contains_key(name) {
                    self.store.set_session_persona(&e.session(), Some(name))?;
                    self.send_text(&e, &format!("这个会话会使用「{name}」人格。"))
                        .await?;
                } else {
                    self.send_text(&e, "找不到这个人格。").await?;
                }
                return Ok(());
            }
            if e.text == "/forget" {
                self.store.forget_session(&e.session())?;
                self.send_text(&e, "已清除当前会话的记忆和对话记录。")
                    .await?;
                return Ok(());
            }
        }
        if !e.proactive
            && !self
                .store
                .claim_cooldown(&e.session(), &e.sender, settings.cooldown_secs)?
        {
            self.store.trace(&e.session(), "rate_limited", &e.sender);
            return Ok(());
        }
        if settings.dry_run {
            self.store.trace(
                &e.session(),
                "dry_run",
                &format!("would answer: {}", e.text),
            );
            return Ok(());
        }
        let _p = self.permit.clone().acquire_owned().await?;
        let generated = tokio::time::timeout(
            snapshot.profile.timeout + Duration::from_secs(5),
            self.generate_reply(&e, &settings, &snapshot),
        )
        .await
        .map_err(|_| anyhow::anyhow!("model response timed out"))??;
        drop(_p);
        let (text, allow_sticker_marker) = match generated {
            GeneratedReply::Answer {
                text,
                allow_sticker_marker,
            } => (text, allow_sticker_marker),
            GeneratedReply::Unknown => return self.reply_unknown(&e, &settings).await,
        };
        let reply = truncate(&text, self.cfg.chat.max_reply_chars);
        if reply.trim().is_empty() {
            return Ok(());
        };
        if e.proactive {
            self.store
                .record_proactive(&e, &reply, settings.context_messages)?;
        } else {
            self.store
                .record(&e, &e.text, &reply, settings.context_messages)?;
        }
        self.store.trace(&e.session(), "reply", &reply);
        if settings.auto_memory && e.is_private() && !e.proactive {
            let engine = self.clone();
            let event = e.clone();
            if let Ok(permit) = self.permit.clone().try_acquire_owned() {
                tokio::spawn(async move {
                    let _permit = permit;
                    match engine
                        .model
                        .extract_memories_with_snapshot(
                            &engine.cfg,
                            &engine.store,
                            &event,
                            Some(&snapshot),
                        )
                        .await
                    {
                        Ok(mut memories) if !memories.is_empty() => {
                            let owner = engine.cfg.chat.owners.iter().any(|id| id == &event.sender);
                            if owner {
                                for memory in &mut memories {
                                    memory.session = "*".into();
                                }
                            }
                            let count = memories.len();
                            if let Err(err) = engine
                                .store
                                .add_memories(&memories, engine.cfg.chat.memory_limit)
                            {
                                engine.store.trace(
                                    &event.session(),
                                    "memory_error",
                                    &err.to_string(),
                                );
                            } else {
                                engine.store.trace(
                                    &event.session(),
                                    "memory_saved",
                                    &format!("saved {count} memories"),
                                );
                            }
                        }
                        Ok(_) => {}
                        Err(err) => {
                            engine
                                .store
                                .trace(&event.session(), "memory_error", &err.to_string())
                        }
                    }
                });
            } else {
                self.store
                    .trace(&e.session(), "memory_skipped", "model is busy");
            }
        }
        let (reply, sticker) = if allow_sticker_marker {
            extract_sticker(&reply)
        } else {
            (reply, None)
        };
        let reply = reply.trim();
        let mut voice_requested =
            settings.voice_replies && self.cfg.voice.enabled && !reply.is_empty();
        let official_quota = match (&e.channel, e.reply_to.is_some()) {
            (Channel::Official, true) => official_passive_reply_quota(&e.scene),
            _ => None,
        };
        let parts = if let Some((_, limit)) = official_quota {
            let available = limit.saturating_sub(usize::from(sticker.is_some()));
            let parts = bounded_message_chunks(
                reply,
                QQ_REPLY_PART_CHARS,
                available.min(self.cfg.chat.max_reply_parts),
            );
            if parts.is_empty() && !reply.is_empty() {
                self.store.trace(
                    &e.session(),
                    "reply_too_large",
                    "reply exceeds the configured QQ message quota",
                );
                return Ok(());
            }
            // A failed voice send may consume a sequence before text fallback.
            voice_requested &= parts.len() < available;
            parts
        } else {
            crate::types::chunks(reply, 360, self.cfg.chat.max_reply_parts)
        };
        if let Some(id) = sticker {
            if self.send_sticker(&e, id).await.is_err() {
                self.store.trace(
                    &e.session(),
                    "sticker_fallback",
                    "sticker was unavailable; continued with text",
                );
            }
        }
        let mut voice_sent = false;
        if voice_requested && !parts.is_empty() {
            match self.send_voice(&e, &parts[0]).await {
                Ok(()) => voice_sent = true,
                Err(_) => self.store.trace(
                    &e.session(),
                    "voice_fallback",
                    "voice unavailable; using text",
                ),
            }
        }
        for part in parts.iter().skip(usize::from(voice_sent)) {
            self.send_text(&e, part).await?;
        }
        Ok(())
    }

    async fn send_no_active_model_notice(&self, event: &Event) -> Result<()> {
        if !self.settings.lock().await.dry_run {
            self.send_text(
                event,
                "目前尚未配置可用的大模型，请管理员在面板中添加并启用模型。",
            )
            .await?;
        }
        Ok(())
    }

    async fn reply_unknown(&self, e: &Event, settings: &Settings) -> Result<()> {
        const UNKNOWN: &str = "这个问题我暂时答不上来。";
        let plain = || truncate(UNKNOWN, self.cfg.chat.max_reply_chars);
        if self.settings.lock().await.dry_run {
            return Ok(());
        }
        if e.channel != Channel::Official
            || e.scene != Scene::Group
            || e.reply_to.as_deref() != Some(e.id.as_str())
            || !e.mentioned
        {
            let reply = plain();
            self.send_text(e, &reply).await?;
            if e.proactive {
                self.store
                    .record_proactive(e, &reply, settings.context_messages)?;
            } else {
                self.store
                    .record(e, &e.text, &reply, settings.context_messages)?;
            }
            return Ok(());
        }

        let window = self.cfg.official.reply_window_secs;
        self.ensure_official_reply_window(e, window)?;
        let api = self.official_api().await?;
        if self.settings.lock().await.dry_run {
            return Ok(());
        }
        self.ensure_official_reply_window(e, window)?;
        let (reply, guard) = {
            let _guard = self
                .learning_writes
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            if self.official_group_learning_observable(&e.target)? {
                let source = OfficialGroupEvent {
                    message_id: e.id.clone(),
                    dispatch_sequence: None,
                    event_kind: GroupEventKind::GroupAtMessageCreate,
                    group_openid: e.target.clone(),
                    member_openid: e.sender.clone(),
                    role: GroupRole::Unknown,
                    timestamp: e.timestamp,
                    timing: None,
                    text: String::new(),
                    mentions_bot: true,
                };
                if let Some(prompt_id) = self.learning.begin_unknown_prompt(&source, &e.text) {
                    let guard =
                        UnknownPromptGuard::new(self.learning.clone(), e.target.clone(), prompt_id);
                    (
                        "我暂时答不上来，知道的群友可以补充；群主确认后我会记住。".to_owned(),
                        Some(guard),
                    )
                } else if self.learning.has_window(&e.target) {
                    (
                        "我正在收集或整理前一个问题的回答；新问题暂不另开窗口。".to_owned(),
                        None,
                    )
                } else {
                    (plain(), None)
                }
            } else {
                (plain(), None)
            }
        };
        if self.settings.lock().await.dry_run {
            return Ok(());
        }
        let sequence = self.reserve_official_msg_sequences(e, 1)?;
        let body = official_api::text_message_body(&reply, e.reply_to.as_deref(), sequence);
        self.send_official_body(&api, e, &body).await?;
        if let Some(guard) = guard {
            guard.finish(true);
            if self.learning.is_candidate_ready(&e.target) {
                self.schedule_learning_extraction(&e.target);
            }
        }
        self.store
            .record(e, &e.text, &reply, settings.context_messages)?;
        self.store.trace(&e.session(), "reply", &reply);
        Ok(())
    }

    async fn generate_reply(
        &self,
        e: &Event,
        settings: &Settings,
        snapshot: &ModelSnapshot,
    ) -> Result<GeneratedReply> {
        let rag = crate::knowledge::rag_context(&self.store, e, &e.text)?;
        let mut messages = self.model.conversation_with_retrieved_context(
            &self.cfg,
            &self.store,
            e,
            &e.text,
            Some(snapshot),
            &rag,
        )?;
        #[cfg(test)]
        if let Some(fixture) = &self.voice_fixture {
            return Ok(fixture.answer(&messages));
        }
        let owner = self.cfg.chat.owners.iter().any(|id| id == &e.sender);
        let allow_remember = !settings.dry_run
            && Store::permission_allowed(self.cfg.chat.memory_permission, owner, e.is_private());
        let mut tools = ModelClient::tool_schemas_for_snapshot(
            allow_remember,
            owner && e.is_private(),
            self.cfg.chat.stickers,
            Some(snapshot),
        );
        let allow_tools = configure_reply_tools(
            &mut tools,
            !rag.is_empty(),
            snapshot.profile.capabilities.tools,
        );
        for round in 0..3 {
            let completion = self
                .model
                .complete_with_snapshot(&self.cfg, &messages, &tools, Some(snapshot))
                .await?;
            if completion.calls.is_empty() {
                return Ok(GeneratedReply::Answer {
                    text: completion.text,
                    allow_sticker_marker: allow_tools && self.cfg.chat.stickers,
                });
            }
            validate_tool_calls(&tools, &completion.calls)?;
            if completion
                .calls
                .iter()
                .any(|call| call.name == "mark_unknown")
            {
                return Ok(GeneratedReply::Unknown);
            }
            if round == 2 {
                bail!("model exceeded the tool round limit")
            }
            messages.push(completion.assistant_message);
            for call in completion.calls {
                let result = self.execute_tool(e, settings, owner, &call).await;
                match result {
                    Ok(value) => {
                        self.store.trace(&e.session(), "tool", &call.name);
                        messages.push(serde_json::json!({"role":"tool","tool_call_id":call.id,"content":value}));
                    }
                    Err(err) => {
                        self.store.trace(&e.session(), "tool_denied", &call.name);
                        messages.push(serde_json::json!({"role":"tool","tool_call_id":call.id,"content":err.to_string()}));
                    }
                }
            }
        }
        bail!("model did not return a final response")
    }
    async fn execute_tool(
        &self,
        e: &Event,
        settings: &Settings,
        owner: bool,
        call: &ToolCall,
    ) -> Result<String> {
        let args = &call.arguments;
        let output = match call.name.as_str() {
            "search_memory" => {
                let query = args["query"].as_str().unwrap_or("");
                serde_json::to_string(&self.store.recall(
                    e,
                    query,
                    settings.memory_recall,
                    owner && e.is_private(),
                )?)?
            }
            "remember" => {
                if settings.dry_run
                    || !Store::permission_allowed(
                        self.cfg.chat.memory_permission,
                        owner,
                        e.is_private(),
                    )
                {
                    bail!("memory writes are not allowed in this conversation")
                }
                let kind = match args["kind"].as_str().unwrap_or("fact") {
                    "fact" => MemoryKind::Fact,
                    "profile" => MemoryKind::Profile,
                    "experience" => MemoryKind::Experience,
                    "style" => MemoryKind::Style,
                    _ => bail!("unknown memory category"),
                };
                let subject = args["subject"].as_str().unwrap_or("").trim();
                let text = args["text"].as_str().unwrap_or("").trim();
                if subject.is_empty() || subject.len() > 100 || text.is_empty() || text.len() > 500
                {
                    bail!("memory fields are empty or too long")
                }
                let scope = if owner
                    && e.is_private()
                    && self.cfg.chat.memory_permission == crate::config::Permission::OwnerPrivate
                {
                    "*".to_owned()
                } else {
                    e.session()
                };
                self.store.add_typed_memory(
                    &scope,
                    kind,
                    subject,
                    text,
                    args["importance"].as_u64().unwrap_or(2).min(5) as u8,
                    settings.memory_limit,
                )?;
                "记忆已保存".to_owned()
            }
            "search_stickers" => {
                if !self.cfg.chat.stickers {
                    bail!("stickers are disabled")
                }
                let rows = self
                    .store
                    .sticker_matches(args["query"].as_str().unwrap_or(""), 8)?;
                let safe: Vec<_> = rows
                    .into_iter()
                    .map(|row| {
                        serde_json::json!({"id":row["id"],"name":row["name"],"tags":row["tags"]})
                    })
                    .collect();
                serde_json::to_string(&safe)?
            }
            "send_sticker" => {
                if !self.cfg.chat.stickers || settings.dry_run {
                    bail!("sticker sending is disabled")
                }
                let id = args["id"]
                    .as_i64()
                    .ok_or_else(|| anyhow::anyhow!("sticker id is required"))?;
                self.send_sticker(e, id).await?;
                "表情包已发送".to_owned()
            }
            "set_persona" => {
                if settings.dry_run || !owner || !e.is_private() {
                    bail!("persona changes require an owner private conversation")
                }
                let name = args["name"].as_str().unwrap_or("").trim();
                if !self
                    .store
                    .personas(&self.cfg.chat.personas)?
                    .contains_key(name)
                {
                    bail!("unknown persona")
                }
                self.store.set_session_persona(&e.session(), Some(name))?;
                "人格已切换，下一轮生效".to_owned()
            }
            _ => bail!("unknown tool"),
        };
        Ok(output)
    }
    async fn prepare_text(&self, e: &Event, vision: bool) -> Result<String> {
        let mut text = e.text.clone();
        let mut transcripts = vec![];
        for a in &e.attachments {
            if a.sticker {
                if self.cfg.chat.stickers && !a.url.is_empty() {
                    let hash = hex::encode(sha2::Sha256::digest(a.url.as_bytes()));
                    let _ = self.store.save_sticker(&e.sender, &hash, &a.url, &a.name);
                }
            } else if a.kind == "audio" {
                match self.voice.transcribe(&self.cfg, a).await {
                    Ok(t) => transcripts.push(t),
                    Err(err) => self
                        .store
                        .trace(&e.session(), "asr_error", &err.to_string()),
                }
            } else if a.kind == "image" && vision {
                let u = reqwest::Url::parse(&a.url)?;
                if u.scheme() == "https"
                    && self
                        .cfg
                        .voice
                        .media_hosts
                        .iter()
                        .any(|h| h.eq_ignore_ascii_case(u.host_str().unwrap_or("")))
                {
                    text.push_str("\n[图片] ");
                    text.push_str(&a.url);
                }
            }
        }
        for t in transcripts {
            text.push_str("\n[语音识别] ");
            text.push_str(&t);
        }
        Ok(text)
    }
    async fn send_text(&self, e: &Event, text: &str) -> Result<()> {
        if self.settings.lock().await.dry_run {
            return Ok(());
        }
        match e.channel {
            Channel::Onebot => {
                let url = if e.scene == Scene::Group {
                    "send_group_msg"
                } else {
                    "send_private_msg"
                };
                let body = if e.scene == Scene::Group {
                    serde_json::json!({"group_id":e.target,"message":text})
                } else {
                    serde_json::json!({"user_id":e.target,"message":text})
                };
                let mut r = self
                    .client
                    .post(format!(
                        "{}/{url}",
                        self.cfg.onebot.http_url.trim_end_matches('/')
                    ))
                    .json(&body);
                if !self.cfg.onebot.token_env.is_empty() {
                    if let Ok(t) = std::env::var(&self.cfg.onebot.token_env) {
                        r = r.bearer_auth(t)
                    }
                }
                let res = r.send().await?;
                if !res.status().is_success() {
                    bail!("OneBot send failed: {}", res.status())
                }
            }
            Channel::Official => {
                self.send_official_text(e, text, self.cfg.official.reply_window_secs)
                    .await?;
            }
            Channel::Panel => {}
        }
        Ok(())
    }
    async fn send_official_text(&self, e: &Event, text: &str, window: i64) -> Result<()> {
        if self.settings.lock().await.dry_run {
            return Ok(());
        }
        self.ensure_official_reply_window(e, window)?;
        let api = self.official_api().await?;
        if self.settings.lock().await.dry_run {
            return Ok(());
        }
        self.ensure_official_reply_window(e, window)?;
        let sequence = self.reserve_official_msg_sequences(e, 1)?;
        let body = official_api::text_message_body(text, e.reply_to.as_deref(), sequence);
        self.send_official_body(&api, e, &body).await
    }

    async fn send_official_body(
        &self,
        api: &OfficialGroupApi,
        e: &Event,
        body: &serde_json::Value,
    ) -> Result<()> {
        let response = api.send_message(&e.scene, &e.target, body).await?;
        if e.scene == Scene::Group
            && let Some(id) = response["id"]
                .as_str()
                .or_else(|| response["message_id"].as_str())
            && self
                .store
                .record_official_group_message(&e.target, id, "", "bot", now())
                .is_err()
        {
            self.store.trace(
                &e.session(),
                "official_ledger_error",
                "sent message could not be recorded in the group ledger",
            );
        }
        Ok(())
    }

    async fn send_official_media(&self, e: &Event, upload: serde_json::Value) -> Result<()> {
        let window = self.cfg.official.reply_window_secs;
        self.ensure_official_reply_window(e, window)?;
        let api = self.official_api().await?;
        if self.settings.lock().await.dry_run {
            return Ok(());
        }
        let uploaded = api.upload_file(&e.scene, &e.target, &upload).await?;
        drop(upload);
        let info = uploaded["file_info"]
            .as_str()
            .context("QQ media upload returned no file_info")?;
        if self.settings.lock().await.dry_run {
            return Ok(());
        }
        self.ensure_official_reply_window(e, window)?;
        // The upload does not send a message. Consume a sequence only for the
        // actual send, and never recycle it after a timeout or platform error.
        let sequence = self.reserve_official_msg_sequences(e, 1)?;
        let body = official_api::media_message_body(info, e.reply_to.as_deref(), sequence);
        self.send_official_body(&api, e, &body).await
    }

    async fn send_voice(&self, e: &Event, text: &str) -> Result<()> {
        if self.settings.lock().await.dry_run {
            return Ok(());
        }
        match e.channel {
            Channel::Onebot => {
                self.voice
                    .send_onebot(
                        &self.cfg,
                        &self.client,
                        &e.target,
                        e.scene == Scene::Group,
                        text,
                    )
                    .await
            }
            Channel::Official => {
                self.ensure_official_reply_window(e, self.cfg.official.reply_window_secs)?;
                let audio = self.voice.synthesize(&self.cfg, text).await?;
                let (audio, file_name) = match e.scene {
                    Scene::Group => {
                        let extension = match self.cfg.voice.tts_format.as_str() {
                            "mp3" => "mp3",
                            "wav" => "wav",
                            _ => bail!("QQ group voice requires mp3 or wav audio"),
                        };
                        (audio, format!("voice.{extension}"))
                    }
                    Scene::Private => (
                        self.voice.encode_silk(&self.cfg, &audio).await?,
                        "voice.silk".into(),
                    ),
                    _ => bail!("QQ official voice is supported in C2C and group chats only"),
                };
                let upload = official_api::binary_upload_body(3, &file_name, &audio)?;
                drop(audio);
                self.send_official_media(e, upload).await
            }
            Channel::Panel => Ok(()),
        }
    }
    async fn send_sticker(&self, e: &Event, id: i64) -> Result<()> {
        if self.settings.lock().await.dry_run {
            return Ok(());
        }
        let Some((_source, url, _name)) = self.store.sticker(id)? else {
            bail!("unknown sticker")
        };
        match e.channel {
            Channel::Onebot => {
                let path = if e.scene == Scene::Group {
                    "send_group_msg"
                } else {
                    "send_private_msg"
                };
                let body = if e.scene == Scene::Group {
                    serde_json::json!({"group_id":e.target,"message":[{"type":"image","data":{"file":url}}]})
                } else {
                    serde_json::json!({"user_id":e.target,"message":[{"type":"image","data":{"file":url}}]})
                };
                let response = self
                    .client
                    .post(format!(
                        "{}/{path}",
                        self.cfg.onebot.http_url.trim_end_matches('/')
                    ))
                    .json(&body)
                    .send()
                    .await?;
                if !response.status().is_success() {
                    bail!("OneBot sticker send failed")
                }
            }
            Channel::Official => {
                let upload = official_api::url_upload_body(1, &url);
                self.send_official_media(e, upload).await?;
            }
            Channel::Panel => {}
        }
        self.store.use_sticker(id)?;
        Ok(())
    }
}

fn group_reply_event(source: &OfficialGroupEvent) -> Event {
    Event {
        id: source.message_id.clone(),
        channel: Channel::Official,
        scene: Scene::Group,
        target: source.group_openid.clone(),
        sender: source.member_openid.clone(),
        sender_name: String::new(),
        text: String::new(),
        mentioned: true,
        timestamp: source.timestamp,
        attachments: Vec::new(),
        reply_to: Some(source.message_id.clone()),
        proactive: false,
    }
}

fn official_passive_reply_quota(scene: &Scene) -> Option<(&'static str, usize)> {
    match scene {
        Scene::Group => Some(("group", QQ_GROUP_REPLY_PARTS)),
        Scene::Private => Some(("c2c", QQ_C2C_REPLY_PARTS)),
        Scene::Guild | Scene::GuildDm => None,
    }
}

fn run_prune_if_due(
    last_prune_at: &AtomicI64,
    interval_secs: i64,
    at: i64,
    prune: impl FnOnce() -> Result<usize>,
) -> Result<()> {
    let previous = loop {
        let previous = last_prune_at.load(Ordering::Relaxed);
        if at.saturating_sub(previous) < interval_secs {
            return Ok(());
        }
        if last_prune_at
            .compare_exchange(previous, at, Ordering::Relaxed, Ordering::Relaxed)
            .is_ok()
        {
            break previous;
        }
    };
    prune().map(|_| ()).map_err(|error| {
        let _ = last_prune_at.compare_exchange(at, previous, Ordering::Relaxed, Ordering::Relaxed);
        error
    })
}

fn bounded_message_chunks(text: &str, max_chars: usize, max_parts: usize) -> Vec<String> {
    let mut result = Vec::new();
    let mut remaining = text.trim();
    while !remaining.is_empty() {
        if max_chars == 0 || result.len() == max_parts {
            return Vec::new();
        }
        let end = remaining
            .char_indices()
            .nth(max_chars)
            .map_or(remaining.len(), |(end, _)| end);
        let (part, rest) = remaining.split_at(end);
        result.push(part.to_owned());
        remaining = rest;
    }
    result
}

fn validate_tool_calls(tools: &[serde_json::Value], calls: &[ToolCall]) -> Result<()> {
    if calls.iter().any(|call| {
        !tools
            .iter()
            .any(|tool| tool["function"]["name"].as_str() == Some(call.name.as_str()))
    }) {
        bail!("model returned a tool that was not authorized for this reply");
    }
    Ok(())
}

fn configure_reply_tools(
    tools: &mut Vec<serde_json::Value>,
    rag_present: bool,
    tools_enabled: bool,
) -> bool {
    if !tools_enabled {
        tools.clear();
        false
    } else if rag_present {
        tools.retain(|tool| tool["function"]["name"].as_str() == Some("mark_unknown"));
        false
    } else {
        true
    }
}

async fn official_group_loop(engine: Engine, mut rx: mpsc::Receiver<OfficialIngressItem>) {
    let mut observer_probe_backoff = HashMap::new();
    let commands = engine
        .official_command_workers
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .as_ref()
        .cloned()
        .unwrap_or_default();
    while let Some(item) = rx.recv().await {
        let result = engine
            .process_official_ingress_event(item.event, &commands, &mut observer_probe_backoff)
            .await;
        if let Some(receipt) = item.receipt {
            let _ = receipt.send(result);
        }
    }
}

fn platform_allows_learning_observation(capability: &serde_json::Value) -> bool {
    // Callers already have evidence of a full event. A failed refresh must not
    // replace an explicit platform restriction with that fallback evidence.
    match capability["status"].as_str() {
        Some("available") => capability["recv_msg_setting"] == "all",
        None | Some("unknown" | "whitelist_unavailable") => true,
        Some(_) => false,
    }
}

async fn official_command_loop(engine: Engine, mut rx: mpsc::Receiver<OfficialGroupEvent>) {
    while let Some(event) = rx.recv().await {
        engine.process_official_command(event).await;
    }
}

pub async fn run_scheduler(engine: Engine, stop: CancellationToken) {
    let mut tick = tokio::time::interval(Duration::from_secs(60));
    loop {
        tokio::select! {
            _ = stop.cancelled() => break,
            _ = tick.tick() => {
                if let Err(_error) = engine.maintenance_learning().await {
                    engine.store.trace("official-learning", "maintenance_error", "bounded learning retention maintenance failed");
                }
                let settings = engine.settings.lock().await.clone();
                if !settings.enabled || !settings.proactive || settings.dry_run
                    || settings.proactive_sessions.is_empty() || engine.cfg.chat.owners.is_empty() {
                    continue;
                }
                let local_timestamp = now() + i64::from(settings.utc_offset_hours) * 3600;
                let hour = local_timestamp.rem_euclid(86400) as u32 / 3600;
                let local_day = chrono::DateTime::<chrono::Utc>::from_timestamp(local_timestamp, 0)
                    .map(|time| time.format("%Y-%m-%d").to_string())
                    .unwrap_or_default();
                let night_hour = settings.night_message && hour == settings.night_message_hour;
                if !night_hour && !is_awake(hour, settings.awake_start, settings.awake_end) {
                    continue;
                }
                let Ok(sessions) = engine.store.sessions(500) else { continue; };
                for session in sessions {
                    if !settings.proactive_sessions.contains(&session.key) { continue; }
                    let Ok((channel, scene, target)) = Store::session_parts(&session.key) else { continue; };
                    let scene = match scene.as_str() {
                        "private" => Scene::Private,
                        "guild_dm" => Scene::GuildDm,
                        _ => continue,
                    };
                    let Some(owner) = engine.store.last_user_sender(&session.key).ok().flatten() else { continue; };
                    if !proactive_target_allowed(&scene, &target, &owner, &engine.cfg.chat.owners) { continue; }
                    let channel = match channel.as_str() {
                        "onebot" => Channel::Onebot,
                        "official" => Channel::Official,
                        _ => continue,
                    };
                    let event = Event {
                        id: uuid::Uuid::new_v4().to_string(),
                        channel,
                        scene,
                        target: target.clone(),
                        sender: owner,
                        sender_name: String::new(),
                        text: String::new(),
                        mentioned: false,
                        timestamp: now(),
                        attachments: vec![],
                        reply_to: None,
                        proactive: true,
                    };
                    let last = engine.store.history(&event, 1).unwrap_or_default();
                    let idle_seconds = last.first().map(|message| now() - message.timestamp).unwrap_or(0);
                    if (night_hour && idle_seconds < 30 * 60)
                        || (!night_hour && idle_seconds < settings.proactive_interval_minutes * 60) {
                        continue;
                    }
                    let action = engine.store.claim_proactive(
                        &session.key,
                        settings.proactive_interval_minutes,
                        if night_hour { Some(&local_day) } else { None },
                        settings.proactive_goals.len(),
                    );
                    let Ok(Some(action)) = action else { continue; };
                    let mut event = event;
                    event.text = match action {
                        ProactiveAction::Night => "现在向主人道晚安。结合你对主人的心情，用温暖、简短、不追问的语气收尾，不提及内部状态。".to_owned(),
                        ProactiveAction::Goal(index) => format!(
                            "主动搭话目标：{}。结合当前私聊最近的内容自然开场，不要提及任务或内部规则。",
                            settings.proactive_goals.get(index).map(String::as_str).unwrap_or("轻松问候主人"),
                        ),
                    };
                    if let Err(error) = engine.process(event.clone()).await {
                        engine.store.trace(&event.session(), "scheduler_error", &error.to_string());
                    }
                }
            }
        }
    }
}
fn is_awake(hour: u32, start: u32, end: u32) -> bool {
    if start == end {
        false
    } else if start < end {
        start <= hour && hour < end
    } else {
        hour >= start || hour < end
    }
}
fn proactive_target_allowed(scene: &Scene, target: &str, sender: &str, owners: &[String]) -> bool {
    let identity = if *scene == Scene::Private {
        target
    } else {
        sender
    };
    matches!(scene, Scene::Private | Scene::GuildDm) && owners.iter().any(|owner| owner == identity)
}
pub async fn worker_loop(engine: Engine, mut rx: mpsc::Receiver<Event>) {
    let mut pending = VecDeque::new();
    loop {
        let mut e = match pending.pop_front() {
            Some(e) => e,
            None => match rx.recv().await {
                Some(e) => e,
                None => break,
            },
        };
        if e.scene == Scene::Group && engine.cfg.chat.group_debounce_ms > 0 {
            sleep(Duration::from_millis(engine.cfg.chat.group_debounce_ms)).await;
            while let Ok(next) = rx.try_recv() {
                pending.push_back(next)
            }
            let mut rest = VecDeque::new();
            while let Some(next) = pending.pop_front() {
                if next.session() == e.session() {
                    e.text
                        .push_str(&format!("\n{}: {}", next.sender_name, next.text));
                    e.attachments.extend(next.attachments);
                } else {
                    rest.push_back(next)
                }
            }
            pending = rest;
        }
        if let Err(err) = engine.process(e.clone()).await {
            engine
                .store
                .trace(&e.session(), "handler_error", &err.to_string());
        }
    }
}
fn extract_sticker(text: &str) -> (String, Option<i64>) {
    let Some(start) = text.rfind("[[sticker:") else {
        return (text.to_owned(), None);
    };
    let Some(end_rel) = text[start..].find("]]") else {
        return (text.to_owned(), None);
    };
    let end = start + end_rel + 2;
    let id = text[start + 10..end - 2].trim().parse::<i64>().ok();
    let mut clean = text.to_owned();
    clean.replace_range(start..end, " ");
    (clean, id)
}

fn mood_signal(text: &str) -> Option<f32> {
    if [
        "不喜欢",
        "讨厌",
        "别再",
        "不要再",
        "难过",
        "伤心",
        "生气",
        "失望",
    ]
    .iter()
    .any(|signal| text.contains(signal))
    {
        Some(-0.35)
    } else if [
        "喜欢",
        "最爱",
        "谢谢",
        "开心",
        "高兴",
        "真棒",
        "太好了",
        "爱你",
    ]
    .iter()
    .any(|signal| text.contains(signal))
    {
        Some(0.35)
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Permission;
    use std::path::Path;

    fn official_group_engine() -> (tempfile::TempDir, Engine) {
        let data = tempfile::tempdir().unwrap();
        let mut cfg = Config::default();
        cfg.server.data_dir = data.path().to_string_lossy().into_owned();
        let store = Store::open(Path::new(":memory:")).unwrap();
        let engine = Engine::new(Arc::new(cfg), store.clone()).unwrap();
        store
            .set_group_settings(&crate::store::StoredGroupSettings {
                group_openid: "group".into(),
                learning_enabled: true,
                moderation_enabled: false,
                last_full_message_at: None,
                recv_mode: None,
                capability_json: serde_json::json!({
                    "status": "available",
                    "recv_msg_setting": "all",
                    "checked_at": now(),
                })
                .to_string(),
                updated_at: now(),
            })
            .unwrap();
        (data, engine)
    }

    fn official_group_event(
        kind: GroupEventKind,
        id: &str,
        mentions_bot: bool,
    ) -> OfficialGroupEvent {
        OfficialGroupEvent {
            message_id: id.into(),
            dispatch_sequence: None,
            event_kind: kind,
            group_openid: "group".into(),
            member_openid: "member".into(),
            role: GroupRole::Member,
            timestamp: now(),
            timing: None,
            text: "a useful answer".into(),
            mentions_bot,
        }
    }

    fn official_chat_event(id: &str, mentioned: bool) -> Event {
        Event {
            id: id.into(),
            channel: Channel::Official,
            scene: Scene::Group,
            target: "group".into(),
            sender: "member".into(),
            sender_name: "Member".into(),
            text: "a useful answer".into(),
            mentioned,
            timestamp: now(),
            attachments: Vec::new(),
            reply_to: Some(id.into()),
            proactive: false,
        }
    }

    async fn route_official_test_event(
        engine: &Engine,
        event: OfficialGroupEvent,
        chat: Option<Event>,
        backoff: &mut HashMap<String, Instant>,
    ) {
        engine
            .route_official_group_event(event, chat, &[], backoff)
            .await
            .unwrap();
    }

    fn activate_test_model(engine: &Engine) {
        let profile = crate::model::ModelProfile {
            id: "test-profile".into(),
            label: "Test model".into(),
            base_url: crate::model::validate_model_url("https://model.example/v1").unwrap(),
            model_id: "test-model".into(),
            timeout: Duration::from_secs(30),
            max_tokens: 128,
            temperature: 0.3,
            capabilities: crate::model::ModelCapabilities::default(),
            secret_ref: crate::model::SecretRef::EnvVar("UNUSED_TEST_KEY".into()),
        };
        engine
            .model_runtime
            .upsert_profile(&profile, Some("test-key"), None)
            .unwrap();
        engine.model_runtime.activate(&profile.id).unwrap();
    }

    #[tokio::test]
    async fn official_group_at_and_full_events_are_idempotent_in_either_order() {
        for full_first in [false, true] {
            let (_data, engine) = official_group_engine();
            let (tx, mut rx) = mpsc::channel(8);
            *engine.queue.lock().await = Some(vec![tx]);

            let question =
                official_group_event(GroupEventKind::GroupAtMessageCreate, "question", true);
            assert!(engine.learning.open_unknown_window(&question, "question"));
            let observer_bytes_before = engine.learning.group_bytes();

            let at_event =
                official_group_event(GroupEventKind::GroupAtMessageCreate, "reply", true);
            let full_event =
                official_group_event(GroupEventKind::GroupMessageCreate, "reply", true);
            let chat = official_chat_event("reply", true);
            let mut backoff = HashMap::new();

            if full_first {
                route_official_test_event(
                    &engine,
                    full_event.clone(),
                    Some(chat.clone()),
                    &mut backoff,
                )
                .await;
            } else {
                route_official_test_event(
                    &engine,
                    at_event.clone(),
                    Some(chat.clone()),
                    &mut backoff,
                )
                .await;
                assert_eq!(engine.learning.group_bytes(), observer_bytes_before);
                route_official_test_event(
                    &engine,
                    full_event.clone(),
                    Some(chat.clone()),
                    &mut backoff,
                )
                .await;
            }

            let observer_bytes_after_full = engine.learning.group_bytes();
            assert!(observer_bytes_after_full > observer_bytes_before);

            if full_first {
                route_official_test_event(&engine, at_event, Some(chat.clone()), &mut backoff)
                    .await;
                assert_eq!(engine.learning.group_bytes(), observer_bytes_after_full);
            }
            route_official_test_event(&engine, full_event, Some(chat), &mut backoff).await;

            assert_eq!(engine.learning.group_bytes(), observer_bytes_after_full);
            assert_eq!(rx.try_recv().unwrap().id, "reply");
            assert!(rx.try_recv().is_err());
        }
    }

    #[tokio::test]
    async fn official_group_unmentioned_full_events_are_observed_without_entering_chat_queue() {
        let (_data, engine) = official_group_engine();
        let (tx, mut rx) = mpsc::channel(8);
        *engine.queue.lock().await = Some(vec![tx]);
        let mut backoff = HashMap::new();
        let event = official_group_event(GroupEventKind::GroupMessageCreate, "unmentioned", false);

        route_official_test_event(&engine, event, None, &mut backoff).await;

        assert!(engine.learning.group_bytes() > 0);
        assert!(rx.try_recv().is_err());
    }

    #[test]
    fn bounded_qq_reply_chunks_preserve_unicode_and_refuse_overflow() {
        let text = "问答\n你 好🐟，再见";
        let parts = bounded_message_chunks(text, 4, 3);
        assert_eq!(parts.len(), 3);
        assert!(parts.iter().all(|part| part.chars().count() <= 4));
        assert_eq!(parts.concat(), text);
        assert!(bounded_message_chunks(text, 4, 2).is_empty());
        assert!(bounded_message_chunks(text, 0, 3).is_empty());
    }

    #[test]
    fn official_passive_reply_quotas_match_only_supported_scenes() {
        assert_eq!(
            official_passive_reply_quota(&Scene::Group),
            Some(("group", QQ_GROUP_REPLY_PARTS))
        );
        assert_eq!(
            official_passive_reply_quota(&Scene::Private),
            Some(("c2c", QQ_C2C_REPLY_PARTS))
        );
        assert_eq!(official_passive_reply_quota(&Scene::Guild), None);
        assert_eq!(official_passive_reply_quota(&Scene::GuildDm), None);
    }

    #[test]
    fn maintenance_prunes_obey_cadence_and_retry_after_failure() {
        let last_prune_at = AtomicI64::new(0);
        let calls = AtomicI64::new(0);
        let prune = || {
            calls.fetch_add(1, Ordering::Relaxed);
            Ok(0)
        };

        run_prune_if_due(&last_prune_at, 600, 10_000, prune).unwrap();
        run_prune_if_due(&last_prune_at, 600, 10_599, || Ok(0)).unwrap();
        assert_eq!(last_prune_at.load(Ordering::Relaxed), 10_000);
        run_prune_if_due(&last_prune_at, 600, 10_600, || Ok(0)).unwrap();
        assert_eq!(last_prune_at.load(Ordering::Relaxed), 10_600);
        assert!(
            run_prune_if_due(&last_prune_at, 600, 11_200, || Err(anyhow::anyhow!(
                "temporary"
            )))
            .is_err()
        );
        assert_eq!(last_prune_at.load(Ordering::Relaxed), 10_600);
        run_prune_if_due(&last_prune_at, 600, 11_201, || Ok(0)).unwrap();
        assert_eq!(last_prune_at.load(Ordering::Relaxed), 11_201);
        assert_eq!(calls.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn delayed_group_notification_shares_the_original_reply_quota() {
        let data = tempfile::tempdir().unwrap();
        let mut cfg = Config::default();
        cfg.server.data_dir = data.path().to_str().unwrap().to_owned();
        let engine =
            Engine::new(Arc::new(cfg), Store::open(Path::new(":memory:")).unwrap()).unwrap();
        let source = OfficialGroupEvent {
            message_id: "source".into(),
            dispatch_sequence: None,
            event_kind: GroupEventKind::GroupAtMessageCreate,
            group_openid: "group".into(),
            member_openid: "member".into(),
            role: GroupRole::Member,
            timestamp: now() - 300,
            timing: None,
            text: "question".into(),
            mentions_bot: true,
        };
        let mut reply = group_reply_event(&source);
        assert!(
            engine
                .ensure_official_reply_window(&reply, engine.cfg.official.reply_window_secs)
                .is_err()
        );
        assert!(
            engine
                .ensure_official_reply_window(&reply, QQ_PASSIVE_REPLY_WINDOW_SECS)
                .is_ok()
        );
        assert_eq!(engine.reserve_official_msg_sequences(&reply, 1).unwrap(), 1);
        assert_eq!(engine.reserve_official_msg_sequences(&reply, 4).unwrap(), 2);
        assert!(engine.reserve_official_msg_sequences(&reply, 1).is_err());

        reply.scene = Scene::Private;
        assert_eq!(engine.reserve_official_msg_sequences(&reply, 4).unwrap(), 1);
        assert!(engine.reserve_official_msg_sequences(&reply, 1).is_err());
    }

    #[test]
    fn model_calls_must_be_in_the_tools_advertised_for_this_reply() {
        let call = ToolCall {
            id: "call".into(),
            name: "search_memory".into(),
            arguments: serde_json::json!({}),
        };
        assert!(validate_tool_calls(&[], std::slice::from_ref(&call)).is_err());
        let tools = ModelClient::tool_schemas(false, false, false);
        assert!(validate_tool_calls(&tools, std::slice::from_ref(&call)).is_ok());
        assert!(
            validate_tool_calls(
                &tools,
                &[
                    call,
                    ToolCall {
                        id: "unadvertised".into(),
                        name: "remember".into(),
                        arguments: serde_json::json!({}),
                    }
                ]
            )
            .is_err()
        );
    }

    #[test]
    fn rag_context_keeps_only_the_internal_unknown_signal_tool() {
        let mut tools = vec![
            serde_json::json!({"type":"function","function":{"name":"search_memory"}}),
            serde_json::json!({"type":"function","function":{"name":"mark_unknown"}}),
            serde_json::json!({"type":"function","function":{"name":"send_sticker"}}),
        ];

        let allow_sticker_marker = configure_reply_tools(&mut tools, true, true);

        let names: Vec<_> = tools
            .iter()
            .filter_map(|tool| tool["function"]["name"].as_str())
            .collect();
        assert_eq!(names, ["mark_unknown"]);
        assert!(!allow_sticker_marker);
    }

    #[test]
    fn reply_tools_require_tool_capability_and_disable_sticker_markers_with_rag() {
        let mut no_rag_tools = vec![
            serde_json::json!({"type":"function","function":{"name":"search_memory"}}),
            serde_json::json!({"type":"function","function":{"name":"send_sticker"}}),
        ];
        assert!(configure_reply_tools(&mut no_rag_tools, false, true));
        assert_eq!(no_rag_tools.len(), 2);

        assert!(!configure_reply_tools(&mut no_rag_tools, false, false));
        assert!(no_rag_tools.is_empty());
    }

    #[test]
    fn negative_mood_signals_take_precedence_over_positive_substrings() {
        assert_eq!(mood_signal("我不喜欢这个"), Some(-0.35));
        assert_eq!(mood_signal("谢谢你"), Some(0.35));
        assert_eq!(mood_signal("我的生日是今天"), None);
    }

    #[tokio::test]
    async fn mood_feedback_does_not_depend_on_automatic_memory() {
        let data = tempfile::tempdir().unwrap();
        let mut cfg = Config::default();
        cfg.server.data_dir = data.path().to_string_lossy().into_owned();
        cfg.chat.enabled = true;
        cfg.chat.dry_run = true;
        cfg.chat.auto_memory = false;
        let store = Store::open(Path::new(":memory:")).unwrap();
        let engine = Engine::new(Arc::new(cfg), store.clone()).unwrap();
        activate_test_model(&engine);
        let event = Event {
            id: "mood-test".into(),
            channel: Channel::Onebot,
            scene: Scene::Private,
            target: "user-1".into(),
            sender: "user-1".into(),
            sender_name: "User".into(),
            text: "谢谢你，我很开心".into(),
            mentioned: false,
            timestamp: now(),
            attachments: vec![],
            reply_to: None,
            proactive: false,
        };
        let session = event.session();
        engine.process_event(event).await.unwrap();
        assert!(store.mood(&session) > 0.0);
    }

    #[tokio::test]
    async fn interrupt_stops_processing_and_cleans_up_the_session() {
        let data = tempfile::tempdir().unwrap();
        let mut cfg = Config::default();
        cfg.server.data_dir = data.path().to_string_lossy().into_owned();
        let cfg = Arc::new(cfg);
        let store = Store::open(Path::new(":memory:")).unwrap();
        let engine = Engine::new(cfg, store).unwrap();
        activate_test_model(&engine);
        let held_permits = engine.permit.clone().acquire_many_owned(8).await.unwrap();
        let event = Event {
            id: "interrupt-test".into(),
            channel: Channel::Onebot,
            scene: Scene::Private,
            target: "user-1".into(),
            sender: "user-1".into(),
            sender_name: "User".into(),
            text: "hello".into(),
            mentioned: false,
            timestamp: now(),
            attachments: vec![],
            reply_to: None,
            proactive: false,
        };
        let key = event.session();
        let worker = engine.clone();
        let task = tokio::spawn(async move { worker.process(event).await });
        tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                if engine.active.lock().await.contains_key(&key) {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("request should become active");

        assert!(engine.interrupt(&key).await);
        assert!(task.await.unwrap().is_ok());
        assert!(!engine.active.lock().await.contains_key(&key));
        assert!(
            engine
                .store
                .traces(10)
                .unwrap()
                .iter()
                .any(|trace| trace.kind == "interrupted" && trace.session == key)
        );
        drop(held_permits);
    }

    #[test]
    fn permission_is_denied_for_group_by_default() {
        assert!(!Store::permission_allowed(
            Permission::OwnerPrivate,
            true,
            false
        ));
    }
    #[test]
    fn sticker_marker_is_removed_and_parsed() {
        let (text, id) = extract_sticker("Here [[sticker:42]] now");
        assert_eq!(id, Some(42));
        assert_eq!(text, "Here   now");
        assert_eq!(extract_sticker("no marker").1, None);
    }
    #[test]
    fn awake_window_supports_overnight_ranges() {
        assert!(is_awake(9, 8, 23));
        assert!(!is_awake(23, 8, 23));
        assert!(is_awake(23, 22, 6));
        assert!(is_awake(5, 22, 6));
        assert!(!is_awake(12, 22, 6));
        assert!(!is_awake(12, 12, 12));
    }
    #[test]
    fn proactive_targets_are_owner_private_only() {
        let owners = vec!["owner-id".to_owned()];
        assert!(proactive_target_allowed(
            &Scene::Private,
            "owner-id",
            "owner-id",
            &owners
        ));
        assert!(proactive_target_allowed(
            &Scene::GuildDm,
            "guild-id",
            "owner-id",
            &owners
        ));
        assert!(!proactive_target_allowed(
            &Scene::Group,
            "owner-id",
            "owner-id",
            &owners
        ));
        assert!(!proactive_target_allowed(
            &Scene::Private,
            "other-id",
            "other-id",
            &owners
        ));
    }
}
