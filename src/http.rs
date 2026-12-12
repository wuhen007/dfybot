use crate::{
    adapters::official,
    config::Config,
    engine::Engine,
    store::{
        KnowledgeDraft, KnowledgeEntry, KnowledgeImportDraft, KnowledgeScope, KnowledgeStatus,
        MAX_KNOWLEDGE_ARCHIVE_BYTES, MemoryDraft, MemoryKind, Settings, Store,
    },
    types::now,
};
use axum::{
    Json, Router,
    body::{Body, Bytes},
    extract::{Path, Query, State},
    handler::Handler,
    http::{HeaderMap, HeaderValue, Method, Request, StatusCode},
    middleware::{self, Next},
    response::{Html, IntoResponse, Response},
    routing::{get, post, put},
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{path::PathBuf, sync::Arc};
use tower_http::{set_header::SetResponseHeaderLayer, trace::TraceLayer};

mod groups;
mod models;
use groups::*;
use models::*;

#[derive(Clone)]
pub struct AppState {
    pub engine: Engine,
    pub store: Store,
    pub cfg: Arc<Config>,
    pub admin_hash: Arc<String>,
}
#[derive(Deserialize)]
pub struct Limit {
    #[serde(default = "default_limit")]
    limit: usize,
}
fn default_limit() -> usize {
    100
}
#[derive(Deserialize)]
pub struct MemoryQuery {
    #[serde(default)]
    session: String,
    #[serde(default)]
    offset: usize,
    #[serde(default)]
    q: String,
    #[serde(default = "default_limit")]
    limit: usize,
}
#[derive(Deserialize)]
pub struct MemoryInput {
    session: String,
    #[serde(default = "default_memory_kind")]
    kind: MemoryKind,
    subject: String,
    text: String,
    #[serde(default = "default_importance")]
    importance: u8,
}
fn default_memory_kind() -> MemoryKind {
    MemoryKind::Fact
}
fn default_importance() -> u8 {
    2
}
#[derive(Deserialize)]
pub struct PersonaInput {
    name: String,
    content: String,
}
#[derive(Deserialize)]
pub struct SessionPersona {
    persona: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct KnowledgeQuery {
    scope: Option<String>,
    #[serde(default)]
    q: String,
    #[serde(default = "default_limit")]
    limit: usize,
    #[serde(default)]
    offset: usize,
    status: Option<KnowledgeStatus>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct KnowledgeInput {
    question: String,
    answer: String,
    scope: KnowledgeScope,
    #[serde(default)]
    status: Option<KnowledgeStatus>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct KnowledgeUpdateInput {
    question: String,
    answer: String,
    #[serde(default)]
    status: Option<KnowledgeStatus>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct KnowledgeStatusInput {
    status: KnowledgeStatus,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum KnowledgeWriteInput {
    Content(KnowledgeUpdateInput),
    Status(KnowledgeStatusInput),
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct KnowledgeScopeInput {
    scope: KnowledgeScope,
    #[serde(default)]
    confirm_shared: bool,
}

fn parse_knowledge_scope(value: &str) -> Result<KnowledgeScope, ApiError> {
    match value {
        "shared" => Ok(KnowledgeScope::Shared),
        value if value.starts_with("group:") => {
            let id = &value[6..];
            if !KnowledgeScope::valid_group_openid(id) {
                Err(ApiError::bad("invalid knowledge scope"))
            } else {
                Ok(KnowledgeScope::Group(id.to_owned()))
            }
        }
        _ => Err(ApiError::bad("scope must be shared or group:<openid>")),
    }
}

fn valid_knowledge(question: &str, answer: &str, scope: &KnowledgeScope) -> bool {
    !question.trim().is_empty()
        && question.chars().count() <= 1000
        && !answer.trim().is_empty()
        && answer.chars().count() <= 4000
        && match scope {
            KnowledgeScope::Shared => true,
            KnowledgeScope::Group(id) => KnowledgeScope::valid_group_openid(id),
        }
}

fn knowledge_entry(entry: KnowledgeEntry) -> Value {
    let source_message_count = entry.source_message_ids.len();
    json!({
        "id":entry.id,
        "question":entry.question,
        "answer":entry.answer,
        "scope":entry.scope,
        "status":entry.status,
        "source_candidate_id":entry.source_candidate_id,
        "source_message_count":source_message_count,
        "created_at":entry.created_at,
        "updated_at":entry.updated_at,
        "version":entry.version,
    })
}

pub fn router(engine: Engine, cfg: Arc<Config>, token: &str) -> Router {
    let store = engine.store().clone();
    let state = AppState {
        engine,
        store,
        cfg,
        admin_hash: Arc::new(hex::encode(sha2::Sha256::digest(token.as_bytes()))),
    };
    Router::new()
        .route("/", get(index))
        .route("/panel.css", get(panel_css))
        .route("/panel.js", get(panel_js))
        .route("/health", get(health))
        .route("/official/webhook", post(official_webhook))
        .route("/api/status", get(status))
        .route("/api/pet/state", get(pet_state))
        .route("/api/sessions", get(sessions))
        .route("/api/proactive/sessions", get(proactive_sessions))
        .route("/api/sessions/{key}", get(session).delete(delete_session))
        .route("/api/sessions/{key}/interrupt", post(interrupt_session))
        .route("/api/sessions/{key}/interject", post(interject))
        .route("/api/traces", get(traces))
        .route("/api/settings", get(get_settings).put(put_settings))
        .route("/api/personas", get(personas).post(put_persona))
        .route(
            "/api/sessions/{key}/persona",
            get(get_persona).put(set_persona),
        )
        .route("/api/memories", get(memories).post(add_memory))
        .route("/api/memories/import", post(import_memories))
        .route("/api/memories/{id}/sources", get(memory_sources))
        .route(
            "/api/knowledge",
            get(knowledge_list)
                .post(knowledge_create.layer(axum::extract::DefaultBodyLimit::max(32 * 1024))),
        )
        .route("/api/knowledge/export", get(knowledge_export))
        .route(
            "/api/knowledge/import",
            post(knowledge_import).layer(axum::extract::DefaultBodyLimit::max(
                MAX_KNOWLEDGE_ARCHIVE_BYTES,
            )),
        )
        .route(
            "/api/knowledge/{id}",
            get(knowledge_get)
                .put(knowledge_update.layer(axum::extract::DefaultBodyLimit::max(32 * 1024)))
                .delete(knowledge_delete),
        )
        .route(
            "/api/knowledge/{id}/scope",
            post(knowledge_set_scope.layer(axum::extract::DefaultBodyLimit::max(4 * 1024))),
        )
        .route(
            "/api/models",
            get(models).post(save_model.layer(axum::extract::DefaultBodyLimit::max(64 * 1024))),
        )
        .route(
            "/api/models/catalog",
            get(cached_models)
                .post(discover_models.layer(axum::extract::DefaultBodyLimit::max(16 * 1024))),
        )
        .route(
            "/api/models/{id}",
            put(update_model.layer(axum::extract::DefaultBodyLimit::max(64 * 1024)))
                .delete(delete_model),
        )
        .route(
            "/api/models/active",
            axum::routing::put(activate_model_from_body)
                .layer(axum::extract::DefaultBodyLimit::max(64 * 1024)),
        )
        .route(
            "/api/models/test",
            post(test_model_from_body).layer(axum::extract::DefaultBodyLimit::max(64 * 1024)),
        )
        .route("/api/models/{id}/activate", post(activate_model))
        .route("/api/models/{id}/test", post(test_model))
        .route("/api/official/groups", get(official_groups))
        .route(
            "/api/official/groups/{group}/settings",
            put(official_group_update_settings)
                .layer(axum::extract::DefaultBodyLimit::max(4 * 1024)),
        )
        .route("/api/qq/groups", get(official_groups))
        .route(
            "/api/qq/groups/{group}/settings",
            put(official_group_update_settings)
                .layer(axum::extract::DefaultBodyLimit::max(4 * 1024)),
        )
        .route(
            "/api/official/groups/{group}/candidates",
            get(official_group_candidates),
        )
        .route(
            "/api/official/groups/{group}/audit",
            get(official_group_audit),
        )
        .route(
            "/api/official/groups/{group}/join-requests",
            get(official_group_join_requests),
        )
        .route(
            "/api/qq/groups/{group}/candidates",
            get(official_group_candidates),
        )
        .route("/api/qq/groups/{group}/audit", get(official_group_audit))
        .route(
            "/api/qq/groups/{group}/join-requests",
            get(official_group_join_requests),
        )
        .route("/api/learning/candidates", get(all_learning_candidates))
        .route(
            "/api/learning/candidates/{id}",
            put(edit_learning_candidate).delete(delete_learning_candidate),
        )
        .route(
            "/api/learning/members/{group}/{member}",
            axum::routing::delete(erase_learning_member),
        )
        .route(
            "/api/memories/{id}",
            put(update_memory).delete(delete_memory),
        )
        .route("/api/stickers", get(stickers))
        .route(
            "/api/stickers/{id}",
            put(update_sticker).delete(delete_sticker),
        )
        .route("/api/maintenance", post(maintenance))
        .route("/api/backup", get(backup))
        .route(
            "/api/restore",
            post(restore).layer(axum::extract::DefaultBodyLimit::max(256 * 1024 * 1024)),
        )
        .layer(middleware::from_fn_with_state(state.clone(), authenticate))
        .layer(TraceLayer::new_for_http())
        .layer(SetResponseHeaderLayer::if_not_present(
            axum::http::header::X_CONTENT_TYPE_OPTIONS,
            HeaderValue::from_static("nosniff"),
        ))
        .layer(middleware::from_fn(api_no_store))
        .with_state(state)
}

async fn knowledge_list(
    State(s): State<AppState>,
    Query(q): Query<KnowledgeQuery>,
) -> Result<Json<Value>, ApiError> {
    if q.q.chars().count() > 256 || q.offset > 20_000 {
        return Err(ApiError::bad(
            "knowledge search query or offset is outside limits",
        ));
    }
    let scope = q.scope.as_deref().map(parse_knowledge_scope).transpose()?;
    let rows = s
        .store
        .list_knowledge(scope.as_ref(), &q.q, q.status, q.limit, q.offset)?;
    Ok(Json(Value::Array(
        rows.into_iter().map(knowledge_entry).collect(),
    )))
}

async fn knowledge_get(
    State(s): State<AppState>,
    Path(id): Path<i64>,
) -> Result<Response, ApiError> {
    let Some(entry) = s.store.knowledge(id)? else {
        return Ok(StatusCode::NOT_FOUND.into_response());
    };
    Ok(Json(knowledge_entry(entry)).into_response())
}

async fn knowledge_create(
    State(s): State<AppState>,
    Json(v): Json<KnowledgeInput>,
) -> Result<Json<Value>, ApiError> {
    if v.status
        .as_ref()
        .is_some_and(|status| *status != KnowledgeStatus::Approved)
    {
        return Err(ApiError::bad(
            "new manual knowledge is approved on creation; use PUT to disable it later",
        ));
    }
    if !valid_knowledge(&v.question, &v.answer, &v.scope) {
        return Err(ApiError::bad(
            "invalid knowledge question, answer, or scope",
        ));
    }
    let id = s
        .store
        .save_knowledge(&KnowledgeDraft {
            question: v.question,
            answer: v.answer,
            scope: v.scope,
        })
        .map_err(knowledge_write_error)?;
    Ok(Json(json!({"id":id})))
}

async fn knowledge_update(
    State(s): State<AppState>,
    Path(id): Path<i64>,
    Json(v): Json<KnowledgeWriteInput>,
) -> Result<Json<Value>, ApiError> {
    let updated = match v {
        KnowledgeWriteInput::Content(v) => {
            if v.question.trim().is_empty()
                || v.question.chars().count() > 1000
                || v.answer.trim().is_empty()
                || v.answer.chars().count() > 4000
            {
                return Err(ApiError::bad("invalid knowledge question or answer"));
            }
            s.store
                .update_knowledge(id, &v.question, &v.answer, v.status)
                .map_err(knowledge_write_error)?
        }
        KnowledgeWriteInput::Status(v) => {
            if !s.store.set_knowledge_status(id, v.status)? {
                return Err(ApiError::new(
                    StatusCode::NOT_FOUND,
                    "knowledge entry not found",
                ));
            }
            true
        }
    };
    Ok(Json(json!({"updated":updated})))
}

async fn knowledge_delete(
    State(s): State<AppState>,
    Path(id): Path<i64>,
) -> Result<Json<Value>, ApiError> {
    Ok(Json(json!({"deleted":s.store.delete_knowledge(id)?})))
}

async fn knowledge_set_scope(
    State(s): State<AppState>,
    Path(id): Path<i64>,
    Json(v): Json<KnowledgeScopeInput>,
) -> Result<Json<Value>, ApiError> {
    if let KnowledgeScope::Group(group) = &v.scope {
        if !KnowledgeScope::valid_group_openid(group) {
            return Err(ApiError::bad("invalid group knowledge scope"));
        }
    }
    if v.scope == KnowledgeScope::Shared && !v.confirm_shared {
        return Err(ApiError::bad(
            "changing knowledge scope to shared requires confirm_shared=true",
        ));
    }
    let updated = s
        .store
        .set_knowledge_scope(id, &v.scope)
        .map_err(knowledge_write_error)?
        .ok_or_else(|| ApiError::new(StatusCode::NOT_FOUND, "knowledge entry not found"))?;
    Ok(Json(json!({"updated":updated})))
}

fn knowledge_write_error(error: anyhow::Error) -> ApiError {
    let message = error.to_string();
    if message.contains("knowledge entry not found") {
        ApiError::new(StatusCode::NOT_FOUND, &message)
    } else if message.contains("duplicate conflict")
        || message.contains("capacity reached")
        || message == "learned knowledge origin is missing"
    {
        ApiError::conflict(&message)
    } else if message.contains("learned knowledge can only move to")
        || message.contains("knowledge question is empty after normalization")
        || message.contains("knowledge contents exceed allowed length")
        || message.contains("knowledge question or answer is outside the allowed length")
        || message.contains("knowledge group scope is invalid")
    {
        ApiError::bad(&message)
    } else {
        ApiError::from(error)
    }
}

async fn knowledge_export(
    State(s): State<AppState>,
    Query(q): Query<KnowledgeExportQuery>,
) -> Result<Response, ApiError> {
    let scope = q.scope.as_deref().map(parse_knowledge_scope).transpose()?;
    let bytes = s.store.export_knowledge_json(scope.as_ref())?;
    let mut response = Response::new(Body::from(bytes));
    *response.status_mut() = StatusCode::OK;
    response.headers_mut().insert(
        axum::http::header::CONTENT_TYPE,
        HeaderValue::from_static("application/json; charset=utf-8"),
    );
    response.headers_mut().insert(
        axum::http::header::CONTENT_DISPOSITION,
        HeaderValue::from_static("attachment; filename=dfybot-knowledge.json"),
    );
    Ok(response)
}

async fn knowledge_import(State(s): State<AppState>, body: Bytes) -> Result<Json<Value>, ApiError> {
    if body.len() > MAX_KNOWLEDGE_ARCHIVE_BYTES {
        return Err(ApiError::new(
            StatusCode::PAYLOAD_TOO_LARGE,
            "knowledge import exceeds 10 MiB",
        ));
    }
    let archive: Value = serde_json::from_slice(&body)
        .map_err(|_| ApiError::bad("knowledge import must be a valid JSON archive"))?;
    let version = archive.get("version").and_then(Value::as_u64);
    let Some(entries) = archive.get("entries").and_then(Value::as_array) else {
        return Err(ApiError::bad(
            "knowledge import field entries must be an array",
        ));
    };
    if version != Some(1) || entries.len() > 5000 {
        return Err(ApiError::bad(
            "knowledge import archive version or entry count is invalid",
        ));
    }
    let drafts = entries
        .iter()
        .enumerate()
        .map(|(index, entry)| {
            if entry.as_object().is_none_or(|object| {
                !["question", "answer", "scope"]
                    .iter()
                    .all(|key| object.contains_key(*key))
                    || object.keys().any(|key| {
                        !["question", "answer", "scope", "status"].contains(&key.as_str())
                    })
            }) {
                return Err(ApiError::bad(&format!(
                    "entry {} must contain only question, answer, scope, and optional status",
                    index + 1
                )));
            }
            serde_json::from_value::<KnowledgeImportDraft>(entry.clone()).map_err(|error| {
                ApiError::bad(&format!("entry {} has invalid fields: {error}", index + 1))
            })
        })
        .collect::<Result<Vec<_>, _>>()?;
    if archive.as_object().is_none_or(|object| object.len() != 2) {
        return Err(ApiError::bad(
            "knowledge import archive may contain only version and entries",
        ));
    }
    let ids = s.store.import_knowledge(&drafts).map_err(|error| {
        let message = error.to_string();
        if message.starts_with("entry ") && message.contains("duplicate conflict") {
            ApiError::conflict(&message)
        } else if message.starts_with("entry ") || message.starts_with("knowledge import exceeds ")
        {
            ApiError::bad(&message)
        } else {
            ApiError::from(error)
        }
    })?;
    Ok(Json(json!({"imported":ids.len(),"ids":ids})))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct KnowledgeExportQuery {
    scope: Option<String>,
}
async fn official_webhook(State(s): State<AppState>, headers: HeaderMap, body: Bytes) -> Response {
    official::handle_webhook(&s.cfg, &s.engine, headers, body).await
}
async fn authenticate(State(s): State<AppState>, req: Request<Body>, next: Next) -> Response {
    if req.method() == Method::GET && req.uri().path() == "/"
        || req.method() == Method::GET && matches!(req.uri().path(), "/panel.css" | "/panel.js")
        || req.uri().path() == "/health"
        || req.uri().path() == "/official/webhook"
            && s.cfg.official.enabled
            && s.cfg.official.transport == "webhook"
    {
        return next.run(req).await;
    }
    let got = req
        .headers()
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|x| x.to_str().ok())
        .and_then(|x| x.strip_prefix("Bearer "))
        .unwrap_or("");
    let hash = hex::encode(sha2::Sha256::digest(got.as_bytes()));
    if constant_eq(&hash, &s.admin_hash) {
        next.run(req).await
    } else {
        (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error":"unauthorized"})),
        )
            .into_response()
    }
}
async fn api_no_store(req: Request<Body>, next: Next) -> Response {
    let is_api = req.uri().path() == "/api" || req.uri().path().starts_with("/api/");
    let mut response = next.run(req).await;
    if is_api {
        response.headers_mut().insert(
            axum::http::header::CACHE_CONTROL,
            HeaderValue::from_static("no-store"),
        );
    }
    response
}
fn constant_eq(a: &str, b: &str) -> bool {
    use subtle::ConstantTimeEq;
    a.as_bytes().ct_eq(b.as_bytes()).into()
}
async fn index() -> Html<&'static str> {
    Html(include_str!("panel.html"))
}
async fn panel_css() -> Response {
    (
        [(
            axum::http::header::CONTENT_TYPE,
            HeaderValue::from_static("text/css; charset=utf-8"),
        )],
        include_str!("panel.css"),
    )
        .into_response()
}
async fn panel_js() -> Response {
    (
        [(
            axum::http::header::CONTENT_TYPE,
            HeaderValue::from_static("text/javascript; charset=utf-8"),
        )],
        include_str!("panel.js"),
    )
        .into_response()
}
async fn health() -> Json<Value> {
    Json(json!({"ok":true,"time":now()}))
}
async fn status(State(s): State<AppState>) -> Json<Value> {
    let st = s.engine.settings_handle().lock().await.clone();
    let official_connection = s.engine.official_connection_state().await;
    Json(
        json!({"ok":true,"enabled":st.enabled,"dry_run":st.dry_run,"official_enabled":s.cfg.official.enabled,"official_connection":official_connection,"onebot_enabled":s.cfg.onebot.enabled,"voice_enabled":s.cfg.voice.enabled,"queue_capacity":s.cfg.server.queue_capacity,"workers":s.cfg.server.workers}),
    )
}
async fn pet_state(State(s): State<AppState>) -> Result<Json<Value>, ApiError> {
    let settings = s.engine.settings_handle().lock().await.clone();
    let mut mood_sum = 0.0_f32;
    let mut count = 0_u32;
    let mut latest_user = 0_i64;
    let mut latest_assistant = 0_i64;
    for session in s.store.sessions(500)? {
        if !validate_proactive_session(&s.store, &session.key, &s.cfg.chat.owners)? {
            continue;
        }
        mood_sum += s.store.mood(&session.key);
        count += 1;
        if let Ok((user, assistant)) = s.store.activity(&session.key) {
            latest_user = latest_user.max(user.unwrap_or(0));
            latest_assistant = latest_assistant.max(assistant.unwrap_or(0));
        }
    }
    let mood = if count == 0 {
        0.0
    } else {
        mood_sum / count as f32
    };
    let local = (chrono::Utc::now().timestamp() + i64::from(settings.utc_offset_hours) * 3600)
        .rem_euclid(86400) as u32
        / 3600;
    let sleeping = !is_awake(local, settings.awake_start, settings.awake_end);
    let thinking = latest_user > latest_assistant && now() - latest_user < 180;
    let activity = if sleeping {
        "sleeping"
    } else if thinking {
        "thinking"
    } else {
        "idle"
    };
    let mood_label = if mood > 0.8 {
        "开心"
    } else if mood < -0.8 {
        "低落"
    } else {
        "平静"
    };
    Ok(Json(
        json!({"name":"大肥鱼","activity":activity,"mood":mood,"mood_label":mood_label,"owner_sessions":count,"chat_enabled":settings.enabled,"proactive_enabled":settings.proactive}),
    ))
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
async fn sessions(
    State(s): State<AppState>,
    Query(q): Query<Limit>,
) -> Result<Json<Value>, ApiError> {
    Ok(Json(json!(s.store.sessions(q.limit)?)))
}
async fn proactive_sessions(State(s): State<AppState>) -> Result<Json<Value>, ApiError> {
    let sessions = s.store.sessions(500)?;
    let allowed: Vec<_> = sessions
        .into_iter()
        .filter(|session| {
            if session.scene == "private" {
                s.cfg
                    .chat
                    .owners
                    .iter()
                    .any(|owner| owner == &session.target)
            } else if session.scene == "guild_dm" {
                s.store
                    .last_user_sender(&session.key)
                    .ok()
                    .flatten()
                    .is_some_and(|sender| s.cfg.chat.owners.iter().any(|owner| owner == &sender))
            } else {
                false
            }
        })
        .collect();
    Ok(Json(json!(allowed)))
}
fn validate_proactive_session(
    store: &Store,
    key: &str,
    owners: &[String],
) -> Result<bool, ApiError> {
    let (channel, scene, target) =
        Store::session_parts(key).map_err(|_| ApiError::bad("invalid proactive session"))?;
    if !["onebot", "official"].contains(&channel.as_str())
        || !["private", "guild_dm"].contains(&scene.as_str())
    {
        return Ok(false);
    }
    let identity = if scene == "private" {
        target
    } else {
        store
            .last_user_sender(key)?
            .ok_or_else(|| ApiError::bad("proactive session has no owner messages"))?
    };
    Ok(owners.iter().any(|owner| owner == &identity))
}
async fn session(
    State(s): State<AppState>,
    Path(key): Path<String>,
    Query(q): Query<Limit>,
) -> Result<Json<Value>, ApiError> {
    if key.len() > 512 {
        return Err(ApiError::bad("invalid session key"));
    }
    Ok(Json(json!(s.store.messages(&key, q.limit)?)))
}
async fn delete_session(
    State(s): State<AppState>,
    Path(key): Path<String>,
) -> Result<Json<Value>, ApiError> {
    if key.len() > 512 {
        return Err(ApiError::bad("invalid session key"));
    }
    s.store.forget_session(&key)?;
    Ok(Json(json!({"ok":true})))
}
async fn interrupt_session(
    State(s): State<AppState>,
    Path(key): Path<String>,
) -> Result<Json<Value>, ApiError> {
    if key.len() > 512 {
        return Err(ApiError::bad("invalid session key"));
    }
    Store::session_parts(&key).map_err(|_| ApiError::bad("invalid session key"))?;
    let interrupted = s.engine.interrupt(&key).await;
    Ok(Json(json!({"interrupted":interrupted})))
}
#[derive(Deserialize)]
struct Interjection {
    text: String,
}
async fn interject(
    State(s): State<AppState>,
    Path(key): Path<String>,
    Json(v): Json<Interjection>,
) -> Result<Json<Value>, ApiError> {
    if v.text.trim().is_empty() || v.text.len() > 4000 {
        return Err(ApiError::bad("message must be 1..4000 characters"));
    }
    s.engine.interject(&key, &v.text).await?;
    Ok(Json(json!({"queued":true})))
}
async fn traces(
    State(s): State<AppState>,
    Query(q): Query<Limit>,
) -> Result<Json<Value>, ApiError> {
    Ok(Json(json!(s.store.traces(q.limit)?)))
}
async fn get_settings(State(s): State<AppState>) -> Json<Value> {
    let x = s.engine.settings_handle().lock().await.clone();
    let model = s.engine.model_runtime().snapshot();
    let active_model_profile_id = model.as_ref().map(|snapshot| snapshot.profile.id.as_str());
    let model_label = model
        .as_ref()
        .map(|snapshot| snapshot.profile.label.as_str());
    let model_id = model
        .as_ref()
        .map(|snapshot| snapshot.profile.model_id.as_str());
    let vision = model
        .as_ref()
        .map(|snapshot| snapshot.profile.capabilities.vision);
    Json(
        json!({"enabled":x.enabled,"dry_run":x.dry_run,"persona":x.persona,"group_mode":x.group_mode,"voice_replies":x.voice_replies,"proactive":x.proactive,"context_messages":x.context_messages,"group_keywords":x.group_keywords,"cooldown_secs":x.cooldown_secs,"memory_limit":x.memory_limit,"memory_recall":x.memory_recall,"memory_extract_every":x.memory_extract_every,"auto_memory":x.auto_memory,"awake_start":x.awake_start,"awake_end":x.awake_end,"utc_offset_hours":x.utc_offset_hours,"proactive_interval_minutes":x.proactive_interval_minutes,"proactive_sessions":x.proactive_sessions,"proactive_goals":x.proactive_goals,"night_message":x.night_message,"night_message_hour":x.night_message_hour,"max_reply_chars":s.cfg.chat.max_reply_chars,"max_reply_parts":s.cfg.chat.max_reply_parts,"active_model_profile_id":active_model_profile_id,"model_label":model_label,"model_id":model_id,"model_name":model_id,"vision":vision,"tts_model":s.cfg.voice.tts_model,"asr_model":s.cfg.voice.asr_model,"tts_voice":s.cfg.voice.tts_voice,"sticker_count":s.store.stickers(100).map(|x|x.len()).unwrap_or(0)}),
    )
}
async fn put_settings(
    State(s): State<AppState>,
    Json(v): Json<Settings>,
) -> Result<Json<Value>, ApiError> {
    if v.persona.len() > 50
        || !(1..=100).contains(&v.context_messages)
        || !["mention", "keyword", "all"].contains(&v.group_mode.as_str())
        || !(1..=100_000).contains(&v.memory_limit)
        || v.memory_recall > 20
        || !(1..=20).contains(&v.memory_extract_every)
        || v.awake_start > 23
        || !(1..=24).contains(&v.awake_end)
        || !(-12..=14).contains(&v.utc_offset_hours)
        || !(5..=1440).contains(&v.proactive_interval_minutes)
        || v.night_message_hour > 23
        || v.proactive_goals.is_empty()
        || v.proactive_goals.len() > 12
        || v.proactive_goals
            .iter()
            .any(|g| g.trim().is_empty() || g.len() > 200)
        || v.group_keywords.len() > 50
        || v.group_keywords.iter().any(|x| x.len() > 100)
        || v.proactive_sessions.len() > 500
        || v.proactive_sessions.iter().any(|x| x.len() > 512)
    {
        return Err(ApiError::bad("invalid settings"));
    }
    if !s
        .store
        .personas(&s.cfg.chat.personas)?
        .contains_key(&v.persona)
    {
        return Err(ApiError::bad("unknown persona"));
    }
    for key in &v.proactive_sessions {
        if !validate_proactive_session(&s.store, key, &s.cfg.chat.owners)? {
            return Err(ApiError::bad(
                "proactive sessions must be owner private chats",
            ));
        }
    }
    let handle = s.engine.settings_handle();
    let mut live = handle.lock().await;
    *live = v.clone();
    s.store.set_settings(&v)?;
    s.store.trace("panel", "settings", "chat settings updated");
    Ok(Json(json!({"ok":true,"settings":v})))
}
async fn personas(State(s): State<AppState>) -> Result<Json<Value>, ApiError> {
    Ok(Json(json!(s.store.personas(&s.cfg.chat.personas)?)))
}
async fn get_persona(
    State(s): State<AppState>,
    Path(key): Path<String>,
) -> Result<Json<Value>, ApiError> {
    if key.len() > 512 {
        return Err(ApiError::bad("invalid session key"));
    }
    Ok(Json(json!({"persona":s.store.session_persona(&key)})))
}
async fn put_persona(
    State(s): State<AppState>,
    Json(v): Json<PersonaInput>,
) -> Result<Json<Value>, ApiError> {
    if v.name.trim().is_empty()
        || v.name.len() > 50
        || v.content.trim().is_empty()
        || v.content.len() > 32000
    {
        return Err(ApiError::bad("invalid persona"));
    }
    s.store.set_persona(&v.name, &v.content)?;
    s.store.trace("panel", "persona", &v.name);
    Ok(Json(json!({"ok":true})))
}
async fn set_persona(
    State(s): State<AppState>,
    Path(key): Path<String>,
    Json(v): Json<SessionPersona>,
) -> Result<Json<Value>, ApiError> {
    if key.len() > 512 {
        return Err(ApiError::bad("invalid session key"));
    }
    if let Some(name) = &v.persona {
        if !s.store.personas(&s.cfg.chat.personas)?.contains_key(name) {
            return Err(ApiError::bad("unknown persona"));
        }
    }
    s.store.set_session_persona(&key, v.persona.as_deref())?;
    Ok(Json(json!({"ok":true})))
}
async fn memories(
    State(s): State<AppState>,
    Query(q): Query<MemoryQuery>,
) -> Result<Json<Value>, ApiError> {
    Ok(Json(json!(
        s.store.memories(&q.session, &q.q, q.limit, q.offset)?
    )))
}
#[derive(Deserialize)]
struct MemorySourceQuery {
    session: String,
}
async fn memory_sources(
    State(s): State<AppState>,
    Path(id): Path<i64>,
    Query(q): Query<MemorySourceQuery>,
) -> Result<Json<Value>, ApiError> {
    if q.session.is_empty() || q.session.len() > 512 {
        return Err(ApiError::bad("invalid memory session"));
    }
    let Some(sources) = s.store.sources(id, &q.session)? else {
        return Err(ApiError::new(StatusCode::NOT_FOUND, "memory not found"));
    };
    Ok(Json(json!(sources)))
}
async fn add_memory(
    State(s): State<AppState>,
    Json(v): Json<MemoryInput>,
) -> Result<Json<Value>, ApiError> {
    if v.session.len() > 512 || !valid_memory(&v) {
        return Err(ApiError::bad("invalid memory"));
    }
    s.store.add_typed_memory(
        &v.session,
        v.kind,
        &v.subject,
        &v.text,
        v.importance,
        s.cfg.chat.memory_limit,
    )?;
    Ok(Json(json!({"ok":true})))
}
async fn update_memory(
    State(s): State<AppState>,
    Path(id): Path<i64>,
    Json(v): Json<MemoryInput>,
) -> Result<Json<Value>, ApiError> {
    if !valid_memory(&v) {
        return Err(ApiError::bad("invalid memory"));
    }
    let draft = MemoryDraft {
        session: v.session,
        kind: v.kind,
        subject: v.subject,
        text: v.text,
        importance: v.importance,
    };
    Ok(Json(json!({"updated":s.store.update_memory(id,&draft)?})))
}
async fn import_memories(
    State(s): State<AppState>,
    Json(values): Json<Vec<MemoryInput>>,
) -> Result<Json<Value>, ApiError> {
    if values.len() > 500 || values.iter().any(|v| !valid_memory(v)) {
        return Err(ApiError::bad(
            "archive must contain at most 500 valid memories",
        ));
    }
    let drafts: Vec<_> = values
        .into_iter()
        .map(|v| MemoryDraft {
            session: v.session,
            kind: v.kind,
            subject: v.subject,
            text: v.text,
            importance: v.importance,
        })
        .collect();
    let count = drafts.len();
    s.store.add_memories(&drafts, s.cfg.chat.memory_limit)?;
    Ok(Json(json!({"imported":count})))
}
fn valid_memory(v: &MemoryInput) -> bool {
    !v.session.is_empty()
        && v.session.len() <= 512
        && !v.text.trim().is_empty()
        && v.text.len() <= 2000
        && v.subject.len() <= 100
        && v.importance <= 5
}
async fn delete_memory(
    State(s): State<AppState>,
    Path(id): Path<i64>,
) -> Result<Json<Value>, ApiError> {
    Ok(Json(json!({"deleted":s.store.delete_memory(id)?})))
}
async fn stickers(
    State(s): State<AppState>,
    Query(q): Query<Limit>,
) -> Result<Json<Value>, ApiError> {
    Ok(Json(json!(s.store.stickers(q.limit)?)))
}
#[derive(Deserialize)]
struct StickerUpdate {
    name: String,
    tags: String,
}
async fn update_sticker(
    State(s): State<AppState>,
    Path(id): Path<i64>,
    Json(v): Json<StickerUpdate>,
) -> Result<Json<Value>, ApiError> {
    if v.name.len() > 100 || v.tags.len() > 300 {
        return Err(ApiError::bad("name/tags too long"));
    }
    Ok(Json(
        json!({"updated":s.store.update_sticker(id,&v.name,&v.tags)?}),
    ))
}
async fn delete_sticker(
    State(s): State<AppState>,
    Path(id): Path<i64>,
) -> Result<Json<Value>, ApiError> {
    Ok(Json(json!({"deleted":s.store.delete_sticker(id)?})))
}
async fn maintenance(State(s): State<AppState>) -> Result<Json<Value>, ApiError> {
    s.store
        .janitor(s.cfg.server.retention_days, s.cfg.chat.memory_limit)?;
    Ok(Json(json!({"ok":true})))
}
async fn backup(State(s): State<AppState>) -> Result<Response, ApiError> {
    let bytes = s.store.backup()?;
    let mut r = Response::new(Body::from(bytes));
    *r.status_mut() = StatusCode::OK;
    r.headers_mut().insert(
        axum::http::header::CONTENT_TYPE,
        HeaderValue::from_static("application/vnd.sqlite3"),
    );
    r.headers_mut().insert(
        axum::http::header::CONTENT_DISPOSITION,
        HeaderValue::from_static("attachment; filename=dfybot-backup.sqlite"),
    );
    Ok(r)
}
async fn restore(State(s): State<AppState>, body: Bytes) -> Result<Json<Value>, ApiError> {
    if body.len() > 256 * 1024 * 1024 {
        return Err(ApiError::new(
            StatusCode::PAYLOAD_TOO_LARGE,
            "backup too large",
        ));
    }
    if body.is_empty() {
        return Err(ApiError::bad("backup is empty"));
    }
    let tmp = PathBuf::from(&s.cfg.server.data_dir)
        .join(format!("restore-{}.sqlite", uuid::Uuid::new_v4()));
    std::fs::write(&tmp, &body)?;
    let valid_backup = Store::open(&tmp).and_then(|candidate| candidate.sessions(1));
    if valid_backup.is_err() {
        std::fs::remove_file(&tmp)?;
        return Err(ApiError::bad("invalid or corrupt backup database"));
    }
    let result = s.engine.restore_database(&tmp).await;
    std::fs::remove_file(&tmp)?;
    result?;
    s.store.trace("panel", "restore", "database restored");
    Ok(Json(json!({"ok":true})))
}
#[derive(Debug)]
pub struct ApiError(StatusCode, String);
impl ApiError {
    pub(crate) fn bad(s: &str) -> Self {
        Self(StatusCode::BAD_REQUEST, s.into())
    }
    pub(crate) fn new(c: StatusCode, s: &str) -> Self {
        Self(c, s.into())
    }
    pub(crate) fn conflict(s: &str) -> Self {
        Self(StatusCode::CONFLICT, s.into())
    }
}
impl From<anyhow::Error> for ApiError {
    fn from(e: anyhow::Error) -> Self {
        tracing::error!(error=%e,"management API failed");
        Self(StatusCode::INTERNAL_SERVER_ERROR, "request failed".into())
    }
}
impl From<rusqlite::Error> for ApiError {
    fn from(e: rusqlite::Error) -> Self {
        anyhow::Error::from(e).into()
    }
}
impl From<std::io::Error> for ApiError {
    fn from(e: std::io::Error) -> Self {
        anyhow::Error::from(e).into()
    }
}
impl axum::response::IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (self.0, Json(json!({"error":self.1}))).into_response()
    }
}
use sha2::Digest;
#[cfg(test)]
mod tests {
    use super::*;
    use std::path::Path;
    use tower::ServiceExt;

    fn isolated_test_config() -> (Arc<Config>, tempfile::TempDir) {
        let data_dir = tempfile::tempdir().unwrap();
        let mut config = Config::default();
        config.server.data_dir = data_dir.path().to_string_lossy().into_owned();
        (Arc::new(config), data_dir)
    }

    #[test]
    fn token_hash_comparison_is_exact() {
        assert!(constant_eq("abc", "abc"));
        assert!(!constant_eq("abc", "abd"));
    }

    #[tokio::test]
    async fn backup_restore_routes_reject_corrupt_and_empty_backup() {
        let data = tempfile::tempdir().unwrap();
        let mut config = Config::default();
        config.server.data_dir = data.path().to_string_lossy().into_owned();
        let cfg = Arc::new(config);
        let store = Store::open(Path::new(":memory:")).unwrap();
        let id = store
            .save_knowledge(&KnowledgeDraft {
                question: "known entry".into(),
                answer: "still present after a rejected restore".into(),
                scope: KnowledgeScope::Shared,
            })
            .unwrap();
        let app = router(
            Engine::new(cfg.clone(), store.clone()).unwrap(),
            cfg,
            "a sufficiently long test token value",
        );

        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/restore")
                    .header(
                        axum::http::header::AUTHORIZATION,
                        "Bearer a sufficiently long test token value",
                    )
                    .body(Body::from("not a SQLite backup"))
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        assert_eq!(
            store.knowledge(id).unwrap().unwrap().answer,
            "still present after a rejected restore"
        );

        let response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/restore")
                    .header(
                        axum::http::header::AUTHORIZATION,
                        "Bearer a sufficiently long test token value",
                    )
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        assert_eq!(
            store.knowledge(id).unwrap().unwrap().answer,
            "still present after a rejected restore"
        );
    }

    #[tokio::test]
    async fn restore_rejects_current_version_database_missing_required_tables() {
        let data = tempfile::tempdir().unwrap();
        let mut config = Config::default();
        config.server.data_dir = data.path().to_string_lossy().into_owned();
        let cfg = Arc::new(config);
        let store = Store::open(Path::new(":memory:")).unwrap();
        let id = store
            .save_knowledge(&KnowledgeDraft {
                question: "sentinel knowledge".into(),
                answer: "must survive invalid restore".into(),
                scope: KnowledgeScope::Shared,
            })
            .unwrap();
        let app = router(
            Engine::new(cfg.clone(), store.clone()).unwrap(),
            cfg,
            "a sufficiently long test token value",
        );

        let malformed = data.path().join("current-version-incomplete.sqlite");
        {
            let candidate = rusqlite::Connection::open(&malformed).unwrap();
            candidate
                .execute_batch(
                    "CREATE TABLE messages(id INTEGER PRIMARY KEY,session TEXT NOT NULL,role TEXT NOT NULL,sender TEXT NOT NULL,content TEXT NOT NULL,created_at INTEGER NOT NULL);
                     INSERT INTO messages VALUES(1,'private:partial','user','user','valid session probe',1);
                     ",
                )
                .unwrap();
            candidate
                .pragma_update(None, "user_version", crate::store::LATEST_SCHEMA_VERSION)
                .unwrap();
        }
        let response = app
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/restore")
                    .header(
                        axum::http::header::AUTHORIZATION,
                        "Bearer a sufficiently long test token value",
                    )
                    .body(Body::from(std::fs::read(malformed).unwrap()))
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        assert_eq!(
            store.knowledge(id).unwrap().unwrap().answer,
            "must survive invalid restore"
        );
    }

    #[tokio::test]
    async fn backup_restore_routes_require_bearer_auth() {
        let data = tempfile::tempdir().unwrap();
        let mut config = Config::default();
        config.server.data_dir = data.path().to_string_lossy().into_owned();
        let cfg = Arc::new(config);
        let store = Store::open(Path::new(":memory:")).unwrap();
        let app = router(
            Engine::new(cfg.clone(), store).unwrap(),
            cfg,
            "a sufficiently long test token value",
        );

        for (method, uri) in [(Method::GET, "/api/backup"), (Method::POST, "/api/restore")] {
            let response = app
                .clone()
                .oneshot(
                    Request::builder()
                        .method(method)
                        .uri(uri)
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::UNAUTHORIZED, "{uri}");
        }
    }

    #[tokio::test]
    async fn backup_restore_routes_roundtrip_domain_row() {
        let data = tempfile::tempdir().unwrap();
        let mut config = Config::default();
        config.server.data_dir = data.path().to_string_lossy().into_owned();
        let cfg = Arc::new(config);
        let store = Store::open(Path::new(":memory:")).unwrap();
        let id = store
            .save_knowledge(&KnowledgeDraft {
                question: "backup roundtrip".into(),
                answer: "restored answer".into(),
                scope: KnowledgeScope::Shared,
            })
            .unwrap();
        let app = router(
            Engine::new(cfg.clone(), store.clone()).unwrap(),
            cfg,
            "a sufficiently long test token value",
        );
        let auth = "Bearer a sufficiently long test token value";

        let backup = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/backup")
                    .header(axum::http::header::AUTHORIZATION, auth)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(backup.status(), StatusCode::OK);
        assert_eq!(
            backup.headers()[axum::http::header::CONTENT_TYPE],
            "application/vnd.sqlite3"
        );
        assert_eq!(
            backup.headers()[axum::http::header::CONTENT_DISPOSITION],
            "attachment; filename=dfybot-backup.sqlite"
        );
        let bytes = http_body_util::BodyExt::collect(backup.into_body())
            .await
            .unwrap()
            .to_bytes();
        assert!(!bytes.is_empty());

        assert!(store.delete_knowledge(id).unwrap());
        assert!(store.knowledge(id).unwrap().is_none());
        let restore = app
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/restore")
                    .header(axum::http::header::AUTHORIZATION, auth)
                    .header(axum::http::header::CONTENT_TYPE, "application/octet-stream")
                    .body(Body::from(bytes))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(restore.status(), StatusCode::OK);
        let restored: Value = serde_json::from_slice(
            &http_body_util::BodyExt::collect(restore.into_body())
                .await
                .unwrap()
                .to_bytes(),
        )
        .unwrap();
        assert_eq!(restored, json!({"ok": true}));
        let row = store.knowledge(id).unwrap().unwrap();
        assert_eq!(row.question, "backup roundtrip");
        assert_eq!(row.answer, "restored answer");
    }

    #[tokio::test]
    async fn backup_restore_routes_reject_oversized_upload() {
        let data = tempfile::tempdir().unwrap();
        let mut config = Config::default();
        config.server.data_dir = data.path().to_string_lossy().into_owned();
        let cfg = Arc::new(config);
        let store = Store::open(Path::new(":memory:")).unwrap();
        let app = router(
            Engine::new(cfg.clone(), store).unwrap(),
            cfg,
            "a sufficiently long test token value",
        );
        let chunk = Bytes::from(vec![0; 64 * 1024]);
        let body = Body::from_stream(futures_util::stream::iter(
            std::iter::repeat_with(move || Ok::<_, std::convert::Infallible>(chunk.clone()))
                .take(4097),
        ));

        let response = app
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/restore")
                    .header(
                        axum::http::header::AUTHORIZATION,
                        "Bearer a sufficiently long test token value",
                    )
                    .body(body)
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
    }

    #[tokio::test]
    async fn official_group_route_exposes_cursor_pages() {
        let data = tempfile::tempdir().unwrap();
        let mut config = Config::default();
        config.server.data_dir = data.path().to_string_lossy().into_owned();
        let cfg = Arc::new(config);
        let store = Store::open(Path::new(":memory:")).unwrap();
        for group in ["group-a", "group-b", "group-c"] {
            store
                .record_official_group_message(
                    group,
                    &format!("{group}-message"),
                    "member",
                    "member",
                    now(),
                )
                .unwrap();
        }
        let app = router(
            Engine::new(cfg.clone(), store).unwrap(),
            cfg,
            "a sufficiently long test token value",
        );
        let first = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/qq/groups?limit=2")
                    .header(
                        axum::http::header::AUTHORIZATION,
                        "Bearer a sufficiently long test token value",
                    )
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(first.status(), StatusCode::OK);
        let body = http_body_util::BodyExt::collect(first.into_body())
            .await
            .unwrap()
            .to_bytes();
        let first: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(first["groups"][0]["group_openid"], "group-a");
        assert_eq!(first["groups"][1]["group_openid"], "group-b");
        assert_eq!(first["next_cursor"], "group-b");

        let second = app
            .oneshot(
                Request::builder()
                    .uri("/api/qq/groups?limit=2&cursor=group-b")
                    .header(
                        axum::http::header::AUTHORIZATION,
                        "Bearer a sufficiently long test token value",
                    )
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(second.status(), StatusCode::OK);
        let body = http_body_util::BodyExt::collect(second.into_body())
            .await
            .unwrap()
            .to_bytes();
        let second: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(second["groups"].as_array().unwrap().len(), 1);
        assert_eq!(second["groups"][0]["group_openid"], "group-c");
        assert!(second["next_cursor"].is_null());
    }

    #[tokio::test]
    async fn official_group_settings_route_updates_learning_and_moderation_switches() {
        let (cfg, _data) = isolated_test_config();
        let store = Store::open(Path::new(":memory:")).unwrap();
        store
            .record_official_group_message("group-settings", "message-1", "owner", "owner", now())
            .unwrap();
        let app = router(
            Engine::new(cfg.clone(), store.clone()).unwrap(),
            cfg,
            "a sufficiently long test token value",
        );
        let response = app
            .oneshot(
                Request::builder()
                    .method(Method::PUT)
                    .uri("/api/qq/groups/group-settings/settings")
                    .header(
                        axum::http::header::AUTHORIZATION,
                        "Bearer a sufficiently long test token value",
                    )
                    .header(axum::http::header::CONTENT_TYPE, "application/json")
                    .body(Body::from(
                        r#"{"learning_enabled":true,"moderation_enabled":true}"#,
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::OK);
        let body: Value = serde_json::from_slice(
            &http_body_util::BodyExt::collect(response.into_body())
                .await
                .unwrap()
                .to_bytes(),
        )
        .unwrap();
        assert_eq!(body["learning_enabled"], true);
        assert_eq!(body["moderation_enabled"], true);
        let settings = store.group_settings("group-settings").unwrap().unwrap();
        assert!(settings.learning_enabled);
        assert!(settings.moderation_enabled);
    }

    #[tokio::test]
    async fn model_catalog_route_returns_saved_endpoint_catalog() {
        let (cfg, _data) = isolated_test_config();
        let store = Store::open(Path::new(":memory:")).unwrap();
        store
            .save_model_catalog(
                "https://api.example.com/v1",
                &["model-a".to_owned(), "model-b".to_owned()],
                true,
            )
            .unwrap();
        let app = router(
            Engine::new(cfg.clone(), store).unwrap(),
            cfg,
            "a sufficiently long test token value",
        );
        let response = app
            .oneshot(
                Request::builder()
                    .uri("/api/models/catalog?base_url=https://api.example.com/v1")
                    .header(
                        axum::http::header::AUTHORIZATION,
                        "Bearer a sufficiently long test token value",
                    )
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::OK);
        let body: Value = serde_json::from_slice(
            &http_body_util::BodyExt::collect(response.into_body())
                .await
                .unwrap()
                .to_bytes(),
        )
        .unwrap();
        assert_eq!(body["cached"], true);
        assert_eq!(body["truncated"], true);
        assert_eq!(body["models"], json!(["model-a", "model-b"]));
    }

    #[tokio::test]
    async fn management_routes_require_a_bearer_token() {
        let mut config = Config::default();
        let data_dir = tempfile::tempdir().unwrap();
        config.server.data_dir = data_dir.path().to_string_lossy().into_owned();
        let cfg = Arc::new(config);
        let store = Store::open(Path::new(":memory:")).unwrap();
        let engine = Engine::new(cfg.clone(), store).unwrap();
        let app = router(engine, cfg, "a sufficiently long test token value");
        for (uri, content_type) in [
            ("/", "text/html"),
            ("/panel.css", "text/css; charset=utf-8"),
            ("/panel.js", "text/javascript; charset=utf-8"),
        ] {
            let response = app
                .clone()
                .oneshot(Request::builder().uri(uri).body(Body::empty()).unwrap())
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            if uri != "/" {
                assert_eq!(
                    response
                        .headers()
                        .get(axum::http::header::CONTENT_TYPE)
                        .unwrap(),
                    content_type
                );
            }
        }
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/status")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
        let response = app
            .oneshot(
                Request::builder()
                    .uri("/api/settings")
                    .header(
                        axum::http::header::AUTHORIZATION,
                        "Bearer a sufficiently long test token value",
                    )
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = http_body_util::BodyExt::collect(response.into_body())
            .await
            .unwrap()
            .to_bytes();
        let settings: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(settings["group_mode"], "mention");
    }

    #[tokio::test]
    async fn api_responses_are_not_cached_without_changing_static_asset_headers() {
        let (cfg, _data_dir) = isolated_test_config();
        let store = Store::open(Path::new(":memory:")).unwrap();
        let app = router(
            Engine::new(cfg.clone(), store).unwrap(),
            cfg,
            "a sufficiently long test token value",
        );

        let unauthorized = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/status")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(unauthorized.status(), StatusCode::UNAUTHORIZED);
        assert_eq!(
            unauthorized.headers()[axum::http::header::CACHE_CONTROL],
            "no-store"
        );

        let authorized = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/status")
                    .header(
                        axum::http::header::AUTHORIZATION,
                        "Bearer a sufficiently long test token value",
                    )
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(authorized.status(), StatusCode::OK);
        assert_eq!(
            authorized.headers()[axum::http::header::CACHE_CONTROL],
            "no-store"
        );

        let stylesheet = app
            .oneshot(
                Request::builder()
                    .uri("/panel.css")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(stylesheet.status(), StatusCode::OK);
        assert!(
            stylesheet
                .headers()
                .get(axum::http::header::CACHE_CONTROL)
                .is_none()
        );
    }

    #[tokio::test]
    async fn interrupt_route_requires_auth_and_reports_when_idle() {
        let (cfg, _data_dir) = isolated_test_config();
        let store = Store::open(Path::new(":memory:")).unwrap();
        let engine = Engine::new(cfg.clone(), store).unwrap();
        let app = router(engine, cfg, "a sufficiently long test token value");
        let uri = "/api/sessions/%5B%22onebot%22%2C%22private%22%2C%22user-1%22%5D/interrupt";
        let unauthorized = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(uri)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(unauthorized.status(), StatusCode::UNAUTHORIZED);

        let response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(uri)
                    .header(
                        axum::http::header::AUTHORIZATION,
                        "Bearer a sufficiently long test token value",
                    )
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = http_body_util::BodyExt::collect(response.into_body())
            .await
            .unwrap()
            .to_bytes();
        let result: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(result["interrupted"], false);
    }

    #[tokio::test]
    async fn pet_state_is_authenticated_and_does_not_include_chat_text() {
        let (cfg, _data_dir) = isolated_test_config();
        let store = Store::open(Path::new(":memory:")).unwrap();
        let engine = Engine::new(cfg.clone(), store).unwrap();
        let app = router(engine, cfg, "a sufficiently long test token value");
        let unauthorized = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/pet/state")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(unauthorized.status(), StatusCode::UNAUTHORIZED);
        let response = app
            .oneshot(
                Request::builder()
                    .uri("/api/pet/state")
                    .header(
                        axum::http::header::AUTHORIZATION,
                        "Bearer a sufficiently long test token value",
                    )
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let bytes = http_body_util::BodyExt::collect(response.into_body())
            .await
            .unwrap()
            .to_bytes();
        let state: Value = serde_json::from_slice(&bytes).unwrap();
        assert!(state.get("activity").is_some());
        assert!(state.get("messages").is_none());
        assert!(state.get("text").is_none());
    }

    #[tokio::test]
    async fn memory_api_searches_edits_and_imports_categories() {
        let (cfg, _data_dir) = isolated_test_config();
        let store = Store::open(Path::new(":memory:")).unwrap();
        let engine = Engine::new(cfg.clone(), store).unwrap();
        let app = router(engine, cfg, "a sufficiently long test token value");
        let auth = "Bearer a sufficiently long test token value";
        let response = app.clone().oneshot(Request::builder().method("POST").uri("/api/memories").header(axum::http::header::AUTHORIZATION,auth).header(axum::http::header::CONTENT_TYPE,"application/json").body(Body::from(r#"{"session":"*","kind":"profile","subject":"food","text":"likes tea","importance":3}"#)).unwrap()).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/memories?session=*&q=tea")
                    .header(axum::http::header::AUTHORIZATION, auth)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let bytes = http_body_util::BodyExt::collect(response.into_body())
            .await
            .unwrap()
            .to_bytes();
        let found: Value = serde_json::from_slice(&bytes).unwrap();
        let id = found[0]["id"].as_i64().unwrap();
        assert_eq!(found[0]["kind"], "profile");
        let response = app.clone().oneshot(Request::builder().method("PUT").uri(format!("/api/memories/{id}")).header(axum::http::header::AUTHORIZATION,auth).header(axum::http::header::CONTENT_TYPE,"application/json").body(Body::from(r#"{"session":"*","kind":"style","subject":"answers","text":"prefers brief replies","importance":4}"#)).unwrap()).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let response = app.oneshot(Request::builder().method("POST").uri("/api/memories/import").header(axum::http::header::AUTHORIZATION,auth).header(axum::http::header::CONTENT_TYPE,"application/json").body(Body::from(r#"[{"session":"*","kind":"experience","subject":"conversation","text":"enjoys discussing music","importance":2}]"#)).unwrap()).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let bytes = http_body_util::BodyExt::collect(response.into_body())
            .await
            .unwrap()
            .to_bytes();
        assert_eq!(
            serde_json::from_slice::<Value>(&bytes).unwrap()["imported"],
            1
        );
    }

    #[tokio::test]
    async fn knowledge_api_keeps_shared_confirmation_and_import_atomicity() {
        let (cfg, _data_dir) = isolated_test_config();
        let store = Store::open(Path::new(":memory:")).unwrap();
        let engine = Engine::new(cfg.clone(), store).unwrap();
        let app = router(engine, cfg, "a sufficiently long test token value");
        let auth = "Bearer a sufficiently long test token value";

        let created = app.clone().oneshot(Request::builder()
            .method("POST").uri("/api/knowledge")
            .header(axum::http::header::AUTHORIZATION, auth)
            .header(axum::http::header::CONTENT_TYPE, "application/json")
            .body(Body::from(r#"{"question":"青竹配置","answer":"打开设置","scope":{"kind":"group","group_openid":"g1"}}"#)).unwrap())
            .await.unwrap();
        assert_eq!(created.status(), StatusCode::OK);
        let created_json: Value = serde_json::from_slice(
            &http_body_util::BodyExt::collect(created.into_body())
                .await
                .unwrap()
                .to_bytes(),
        )
        .unwrap();
        let id = created_json["id"].as_i64().unwrap();

        let fetched = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri(format!("/api/knowledge/{id}"))
                    .header(axum::http::header::AUTHORIZATION, auth)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(fetched.status(), StatusCode::OK);
        let fetched_json: Value = serde_json::from_slice(
            &http_body_util::BodyExt::collect(fetched.into_body())
                .await
                .unwrap()
                .to_bytes(),
        )
        .unwrap();
        assert_eq!(fetched_json["scope"]["kind"], "group");
        assert_eq!(fetched_json["question"], "青竹配置");
        assert!(fetched_json.get("source_message_ids").is_none());

        let unknown_field = app.clone().oneshot(Request::builder()
            .method("POST").uri("/api/knowledge")
            .header(axum::http::header::AUTHORIZATION, auth)
            .header(axum::http::header::CONTENT_TYPE, "application/json")
            .body(Body::from(r#"{"question":"别名问题","answer":"答案","scope":{"kind":"group","group_openid":"g1"},"qq_number":"123"}"#)).unwrap())
            .await.unwrap();
        assert_eq!(unknown_field.status(), StatusCode::UNPROCESSABLE_ENTITY);

        let unknown_scope_field = app.clone().oneshot(Request::builder()
            .method("POST").uri("/api/knowledge")
            .header(axum::http::header::AUTHORIZATION, auth)
            .header(axum::http::header::CONTENT_TYPE, "application/json")
            .body(Body::from(r#"{"question":"错拼作用域","answer":"答案","scope":{"kind":"group","qq_number":"123"}}"#)).unwrap())
            .await.unwrap();
        assert_eq!(
            unknown_scope_field.status(),
            StatusCode::UNPROCESSABLE_ENTITY
        );

        let empty_status_filter = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/knowledge?scope=shared&status=")
                    .header(axum::http::header::AUTHORIZATION, auth)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(empty_status_filter.status(), StatusCode::BAD_REQUEST);

        let oversized_body = app.clone().oneshot(Request::builder()
            .method("POST").uri("/api/knowledge")
            .header(axum::http::header::AUTHORIZATION, auth)
            .header(axum::http::header::CONTENT_TYPE, "application/json")
            .body(Body::from(format!("{{\"question\":\"q\",\"answer\":\"{}\",\"scope\":{{\"kind\":\"shared\"}}}}", "x".repeat(40 * 1024)))).unwrap())
            .await.unwrap();
        assert_eq!(oversized_body.status(), StatusCode::PAYLOAD_TOO_LARGE);

        let scope_change = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(format!("/api/knowledge/{id}/scope"))
                    .header(axum::http::header::AUTHORIZATION, auth)
                    .header(axum::http::header::CONTENT_TYPE, "application/json")
                    .body(Body::from(r#"{"scope":{"kind":"shared"}}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(scope_change.status(), StatusCode::BAD_REQUEST);

        let second = app.clone().oneshot(Request::builder()
            .method("POST").uri("/api/knowledge")
            .header(axum::http::header::AUTHORIZATION, auth)
            .header(axum::http::header::CONTENT_TYPE, "application/json")
            .body(Body::from(r#"{"question":"帮助方式","answer":"查看帮助页","scope":{"kind":"group","group_openid":"g1"}}"#)).unwrap())
            .await.unwrap();
        assert_eq!(second.status(), StatusCode::OK);
        let second_json: Value = serde_json::from_slice(
            &http_body_util::BodyExt::collect(second.into_body())
                .await
                .unwrap()
                .to_bytes(),
        )
        .unwrap();
        let second_id = second_json["id"].as_i64().unwrap();

        let duplicate_edit = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri(format!("/api/knowledge/{second_id}"))
                    .header(axum::http::header::AUTHORIZATION, auth)
                    .header(axum::http::header::CONTENT_TYPE, "application/json")
                    .body(Body::from(r#"{"question":"青竹配置","answer":"覆盖答案"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(duplicate_edit.status(), StatusCode::CONFLICT);

        let content_edit = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri(format!("/api/knowledge/{second_id}"))
                    .header(axum::http::header::AUTHORIZATION, auth)
                    .header(axum::http::header::CONTENT_TYPE, "application/json")
                    .body(Body::from(
                        r#"{"question":"新的帮助方式","answer":"打开新版帮助页"}"#,
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(content_edit.status(), StatusCode::OK);

        let update_status = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri(format!("/api/knowledge/{second_id}"))
                    .header(axum::http::header::AUTHORIZATION, auth)
                    .header(axum::http::header::CONTENT_TYPE, "application/json")
                    .body(Body::from(r#"{"status":"disabled"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(update_status.status(), StatusCode::OK);
        let fetched = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri(format!("/api/knowledge/{second_id}"))
                    .header(axum::http::header::AUTHORIZATION, auth)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let fetched_json: Value = serde_json::from_slice(
            &http_body_util::BodyExt::collect(fetched.into_body())
                .await
                .unwrap()
                .to_bytes(),
        )
        .unwrap();
        assert_eq!(fetched_json["status"], "disabled");
        assert_eq!(fetched_json["question"], "新的帮助方式");
        assert_eq!(fetched_json["answer"], "打开新版帮助页");

        let exported = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/knowledge/export?scope=group%3Ag1")
                    .header(axum::http::header::AUTHORIZATION, auth)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(exported.status(), StatusCode::OK);
        assert_eq!(
            exported.headers()[axum::http::header::CONTENT_TYPE],
            "application/json; charset=utf-8"
        );
        let exported: Value = serde_json::from_slice(
            &http_body_util::BodyExt::collect(exported.into_body())
                .await
                .unwrap()
                .to_bytes(),
        )
        .unwrap();
        assert_eq!(exported["entries"].as_array().unwrap().len(), 2);

        let deleted = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("DELETE")
                    .uri(format!("/api/knowledge/{second_id}"))
                    .header(axum::http::header::AUTHORIZATION, auth)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(deleted.status(), StatusCode::OK);
        let missing = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri(format!("/api/knowledge/{second_id}"))
                    .header(axum::http::header::AUTHORIZATION, auth)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(missing.status(), StatusCode::NOT_FOUND);

        let imported = app.clone().oneshot(Request::builder()
            .method("POST").uri("/api/knowledge/import")
            .header(axum::http::header::AUTHORIZATION, auth)
            .header(axum::http::header::CONTENT_TYPE, "application/json")
            .body(Body::from(r#"{"version":1,"entries":[{"question":"新问题","answer":"新答案","scope":{"kind":"shared"}},{"question":"青竹配置","answer":"duplicate","scope":{"kind":"group","group_openid":"g1"}}]}"#)).unwrap())
            .await.unwrap();
        assert_eq!(imported.status(), StatusCode::CONFLICT);

        let list = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/knowledge?scope=shared")
                    .header(axum::http::header::AUTHORIZATION, auth)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let entries: Value = serde_json::from_slice(
            &http_body_util::BodyExt::collect(list.into_body())
                .await
                .unwrap()
                .to_bytes(),
        )
        .unwrap();
        assert!(entries.as_array().unwrap().is_empty());

        let promoted = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(format!("/api/knowledge/{id}/scope"))
                    .header(axum::http::header::AUTHORIZATION, auth)
                    .header(axum::http::header::CONTENT_TYPE, "application/json")
                    .body(Body::from(
                        r#"{"scope":{"kind":"shared"},"confirm_shared":true}"#,
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(promoted.status(), StatusCode::OK);
        let list = app
            .oneshot(
                Request::builder()
                    .uri("/api/knowledge?scope=shared")
                    .header(axum::http::header::AUTHORIZATION, auth)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let entries: Value = serde_json::from_slice(
            &http_body_util::BodyExt::collect(list.into_body())
                .await
                .unwrap()
                .to_bytes(),
        )
        .unwrap();
        assert_eq!(entries.as_array().unwrap().len(), 1);
        assert_eq!(entries[0]["id"], id);
    }

    #[tokio::test]
    async fn legacy_memory_json_without_new_fields_remains_editable_and_exportable() {
        let (cfg, _data_dir) = isolated_test_config();
        let store = Store::open(Path::new(":memory:")).unwrap();
        let legacy_session = serde_json::to_string(&("onebot", "private", "legacy-user")).unwrap();
        let engine = Engine::new(cfg.clone(), store).unwrap();
        let app = router(engine, cfg, "a sufficiently long test token value");
        let auth = "Bearer a sufficiently long test token value";

        // Existing JSON exports omitted `kind` and `source_count`.
        let imported = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/memories/import")
                    .header(axum::http::header::AUTHORIZATION, auth)
                    .header(axum::http::header::CONTENT_TYPE, "application/json")
                    .body(Body::from(
                        json!([{
                            "session": legacy_session,
                            "subject": "旧主题",
                            "text": "旧版导入记录",
                            "importance": 2
                        }])
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(imported.status(), StatusCode::OK);
        let listed = app.clone().oneshot(
            Request::builder().uri("/api/memories?session=%5B%22onebot%22%2C%22private%22%2C%22legacy-user%22%5D")
                .header(axum::http::header::AUTHORIZATION, auth)
                .body(Body::empty()).unwrap()
        ).await.unwrap();
        assert_eq!(listed.status(), StatusCode::OK);
        let bytes = http_body_util::BodyExt::collect(listed.into_body())
            .await
            .unwrap()
            .to_bytes();
        let exported: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(exported.as_array().unwrap().len(), 1);
        let old = &exported[0];
        assert_eq!(old["kind"], "fact");
        assert_eq!(old["source_count"], 0);

        let updated = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri(format!("/api/memories/{}", old["id"]))
                    .header(axum::http::header::AUTHORIZATION, auth)
                    .header(axum::http::header::CONTENT_TYPE, "application/json")
                    .body(Body::from(
                        json!({
                            "session": old["session"],
                            "subject": old["subject"],
                            "text": old["text"],
                            "importance": old["importance"]
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(updated.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn settings_roundtrip_exposes_and_validates_memory_extract_threshold() {
        let (cfg, _data_dir) = isolated_test_config();
        let store = Store::open(Path::new(":memory:")).unwrap();
        let engine = Engine::new(cfg.clone(), store).unwrap();
        let app = router(engine, cfg, "a sufficiently long test token value");
        let auth = "Bearer a sufficiently long test token value";
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/settings")
                    .header(axum::http::header::AUTHORIZATION, auth)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let bytes = http_body_util::BodyExt::collect(response.into_body())
            .await
            .unwrap()
            .to_bytes();
        let settings: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(settings["memory_extract_every"], 4);
        assert_eq!(settings["memory_recall"], 6);
        let mut put = settings.as_object().unwrap().clone();
        put.insert("memory_recall".into(), json!(0));
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/api/settings")
                    .header(axum::http::header::AUTHORIZATION, auth)
                    .header(axum::http::header::CONTENT_TYPE, "application/json")
                    .body(Body::from(Value::Object(put).to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/settings")
                    .header(axum::http::header::AUTHORIZATION, auth)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let bytes = http_body_util::BodyExt::collect(response.into_body())
            .await
            .unwrap()
            .to_bytes();
        assert_eq!(
            serde_json::from_slice::<Value>(&bytes).unwrap()["memory_recall"],
            0
        );
        let mut put = settings.as_object().unwrap().clone();
        put.insert("memory_recall".into(), json!(20));
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/api/settings")
                    .header(axum::http::header::AUTHORIZATION, auth)
                    .header(axum::http::header::CONTENT_TYPE, "application/json")
                    .body(Body::from(Value::Object(put).to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let mut put = settings.as_object().unwrap().clone();
        put.insert("memory_recall".into(), json!(21));
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/api/settings")
                    .header(axum::http::header::AUTHORIZATION, auth)
                    .header(axum::http::header::CONTENT_TYPE, "application/json")
                    .body(Body::from(Value::Object(put).to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        let mut put = settings.as_object().unwrap().clone();
        put.insert("memory_recall".into(), json!(-1));
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/api/settings")
                    .header(axum::http::header::AUTHORIZATION, auth)
                    .header(axum::http::header::CONTENT_TYPE, "application/json")
                    .body(Body::from(Value::Object(put).to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::UNPROCESSABLE_ENTITY);
        let mut put = settings.as_object().unwrap().clone();
        put.insert("memory_extract_every".into(), json!(1));
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/api/settings")
                    .header(axum::http::header::AUTHORIZATION, auth)
                    .header(axum::http::header::CONTENT_TYPE, "application/json")
                    .body(Body::from(Value::Object(put).to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let mut put = settings.as_object().unwrap().clone();
        put.insert("memory_extract_every".into(), json!(0));
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/api/settings")
                    .header(axum::http::header::AUTHORIZATION, auth)
                    .header(axum::http::header::CONTENT_TYPE, "application/json")
                    .body(Body::from(Value::Object(put).to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        let mut put = settings.as_object().unwrap().clone();
        put.insert("memory_extract_every".into(), json!(20));
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/api/settings")
                    .header(axum::http::header::AUTHORIZATION, auth)
                    .header(axum::http::header::CONTENT_TYPE, "application/json")
                    .body(Body::from(Value::Object(put).to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let mut put = settings.as_object().unwrap().clone();
        put.insert("memory_extract_every".into(), json!(21));
        let response = app
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/api/settings")
                    .header(axum::http::header::AUTHORIZATION, auth)
                    .header(axum::http::header::CONTENT_TYPE, "application/json")
                    .body(Body::from(Value::Object(put).to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn memory_sources_are_authenticated_scoped_and_return_reference_metadata() {
        let (cfg, _data_dir) = isolated_test_config();
        let store = Store::open(Path::new(":memory:")).unwrap();
        let shared = MemoryDraft {
            session: "*".into(),
            kind: MemoryKind::Profile,
            subject: "饮品偏好".into(),
            text: "喜欢茶".into(),
            importance: 3,
        };
        let personal = MemoryDraft {
            session: serde_json::to_string(&("onebot", "private", "alice")).unwrap(),
            kind: MemoryKind::Fact,
            subject: "会话偏好".into(),
            text: "喜欢简短回复".into(),
            importance: 2,
        };
        let event = crate::types::Event {
            id: "source-test".into(),
            channel: crate::types::Channel::Onebot,
            scene: crate::types::Scene::Private,
            target: "alice".into(),
            sender: "alice".into(),
            sender_name: "Alice".into(),
            text: String::new(),
            mentioned: false,
            timestamp: 123,
            attachments: vec![],
            reply_to: None,
            proactive: false,
        };
        let source_session = event.session();
        let original = "茶".repeat(400);
        store.record(&event, &original, "已记下", 10).unwrap();
        store
            .add_memories_with_sources(
                &[
                    (
                        shared,
                        vec![crate::store::MemorySourceInput {
                            source_session: source_session.clone(),
                            message_id: 1,
                            role: "user".into(),
                            created_at: 123,
                        }],
                    ),
                    (
                        personal,
                        vec![crate::store::MemorySourceInput {
                            source_session: source_session.clone(),
                            message_id: 1,
                            role: "user".into(),
                            created_at: 123,
                        }],
                    ),
                ],
                10,
            )
            .unwrap();
        let id = store.memories("*", "饮品", 10, 0).unwrap()[0].id;
        let personal_id = store.memories("*", "会话", 10, 0).unwrap()[0].id;
        let engine = Engine::new(cfg.clone(), store.clone()).unwrap();
        let app = router(engine, cfg, "a sufficiently long test token value");
        let uri = format!("/api/memories/{id}/sources?session=*");
        let unauthorized = app
            .clone()
            .oneshot(Request::builder().uri(&uri).body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(unauthorized.status(), StatusCode::UNAUTHORIZED);

        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri(&uri)
                    .header(
                        axum::http::header::AUTHORIZATION,
                        "Bearer a sufficiently long test token value",
                    )
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let bytes = http_body_util::BodyExt::collect(response.into_body())
            .await
            .unwrap()
            .to_bytes();
        let sources: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(sources.as_array().unwrap().len(), 1);
        assert_eq!(sources[0]["source_session"], source_session);
        assert_eq!(sources[0]["message_id"], 1);
        assert_eq!(sources[0]["original_present"], true);
        assert_eq!(sources[0]["preview"].as_str().unwrap().chars().count(), 300);
        let shared_in_session = app.clone().oneshot(
            Request::builder().uri(format!("/api/memories/{id}/sources?session=%5B%22onebot%22%2C%22private%22%2C%22alice%22%5D"))
                .header(axum::http::header::AUTHORIZATION, "Bearer a sufficiently long test token value")
                .body(Body::empty()).unwrap()
        ).await.unwrap();
        assert_eq!(shared_in_session.status(), StatusCode::OK);
        let bytes = http_body_util::BodyExt::collect(shared_in_session.into_body())
            .await
            .unwrap()
            .to_bytes();
        assert_eq!(
            serde_json::from_slice::<Value>(&bytes).unwrap()[0]["source_session"],
            source_session
        );

        let personal_in_all = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri(format!("/api/memories/{personal_id}/sources?session=*"))
                    .header(
                        axum::http::header::AUTHORIZATION,
                        "Bearer a sufficiently long test token value",
                    )
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(personal_in_all.status(), StatusCode::OK);
        let bytes = http_body_util::BodyExt::collect(personal_in_all.into_body())
            .await
            .unwrap()
            .to_bytes();
        assert_eq!(
            serde_json::from_slice::<Value>(&bytes)
                .unwrap()
                .as_array()
                .unwrap()
                .len(),
            1
        );
        let personal_in_session = app.clone().oneshot(
            Request::builder().uri(format!("/api/memories/{personal_id}/sources?session=%5B%22onebot%22%2C%22private%22%2C%22alice%22%5D"))
                .header(axum::http::header::AUTHORIZATION, "Bearer a sufficiently long test token value")
                .body(Body::empty()).unwrap()
        ).await.unwrap();
        assert_eq!(personal_in_session.status(), StatusCode::OK);
        let bytes = http_body_util::BodyExt::collect(personal_in_session.into_body())
            .await
            .unwrap()
            .to_bytes();
        assert_eq!(
            serde_json::from_slice::<Value>(&bytes)
                .unwrap()
                .as_array()
                .unwrap()
                .len(),
            1
        );
        let wrong_session = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri(format!(
                        "/api/memories/{personal_id}/sources?session=private%3Abob"
                    ))
                    .header(
                        axum::http::header::AUTHORIZATION,
                        "Bearer a sufficiently long test token value",
                    )
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(wrong_session.status(), StatusCode::NOT_FOUND);

        store
            .add_typed_memory("*", MemoryKind::Fact, "manual", "manual note", 2, 10)
            .unwrap();
        let manual = store.memories("*", "manual", 10, 0).unwrap()[0].id;
        let empty = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri(format!("/api/memories/{manual}/sources?session=*"))
                    .header(
                        axum::http::header::AUTHORIZATION,
                        "Bearer a sufficiently long test token value",
                    )
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(empty.status(), StatusCode::OK);
        let bytes = http_body_util::BodyExt::collect(empty.into_body())
            .await
            .unwrap()
            .to_bytes();
        assert_eq!(serde_json::from_slice::<Value>(&bytes).unwrap(), json!([]));

        let missing = app
            .oneshot(
                Request::builder()
                    .uri(format!("/api/memories/999999/sources?session=*"))
                    .header(
                        axum::http::header::AUTHORIZATION,
                        "Bearer a sufficiently long test token value",
                    )
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(missing.status(), StatusCode::NOT_FOUND);
    }

    #[test]
    fn proactive_allowlist_rejects_groups_and_non_owner_chats() {
        let store = Store::open(Path::new(":memory:")).unwrap();
        let owners = vec!["owner".to_owned()];
        let group = serde_json::to_string(&("onebot", "group", "room")).unwrap();
        let stranger = serde_json::to_string(&("onebot", "private", "stranger")).unwrap();
        let owner_dm = serde_json::to_string(&("onebot", "private", "owner")).unwrap();
        assert!(!validate_proactive_session(&store, &group, &owners).unwrap());
        assert!(!validate_proactive_session(&store, &stranger, &owners).unwrap());
        assert!(validate_proactive_session(&store, &owner_dm, &owners).unwrap());
    }
}
