use crate::{
    config::Config,
    engine::{Engine, OfficialGatewayEvent},
    types::{
        Attachment, Channel, Event, GroupEventKind, GroupRole, OfficialConnectionState,
        OfficialGroupEvent, OfficialGroupTiming, OfficialMemberEvent, OfficialMemberEventKind,
        Scene,
    },
};
use anyhow::{Result, bail};
use axum::{
    body::Bytes,
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
};
use ed25519_dalek::{Signature, Signer, SigningKey, Verifier};
use futures_util::{SinkExt, StreamExt};
use serde_json::Value;
use std::{
    collections::VecDeque,
    time::{Duration, Instant},
};
use tokio::sync::oneshot;
use tokio::time::{sleep, timeout};
use tokio_tungstenite::{
    connect_async_with_config,
    tungstenite::{Message, protocol::WebSocketConfig},
};

const GROUP_AND_C2C_EVENT: i64 = 1 << 25;
const GROUP_MEMBER_EVENT: i64 = 1 << 24;
const MAX_OFFICIAL_PAYLOAD_BYTES: usize = 2 * 1024 * 1024;
const MAX_MESSAGE_TEXT_BYTES: usize = 24 * 1024;
const MAX_IDENTIFIER_BYTES: usize = 512;
const MAX_MESSAGE_ELEMENTS: usize = 64;
const MAX_ATTACHMENTS: usize = 8;
const MAX_ATTACHMENT_URL_BYTES: usize = 4 * 1024;
const MAX_DISPLAY_NAME_BYTES: usize = 512;
const MAX_ASR_NAME_BYTES: usize = 4 * 1024;
const MAX_GATEWAY_PENDING_DISPATCHES: usize = 64;
const MAX_GATEWAY_ENGINE_RECEIPTS: usize = 8;
const GATEWAY_CLOSE_RECEIPT_GRACE: Duration = Duration::from_secs(2);

fn key(secret: &str) -> Result<SigningKey> {
    if !secret.is_ascii() || secret.is_empty() {
        bail!("QQ bot secret must contain ASCII characters")
    };
    let mut seed = Vec::new();
    while seed.len() < 32 {
        seed.extend_from_slice(secret.as_bytes());
    }
    seed.truncate(32);
    Ok(SigningKey::from_bytes(seed.as_slice().try_into()?))
}
fn verify(secret: &str, timestamp: &str, body: &[u8], header: &str) -> Result<bool> {
    if !is_ascii_digits(timestamp) || header.len() != 128 {
        return Ok(false);
    }
    let raw = hex::decode(header)?;
    let sig = Signature::from_slice(&raw)?;
    let k = key(secret)?;
    let mut message = timestamp.as_bytes().to_vec();
    message.extend_from_slice(body);
    Ok(k.verifying_key().verify(&message, &sig).is_ok())
}
fn sign(secret: &str, message: &str) -> Result<String> {
    Ok(hex::encode(
        key(secret)?.sign(message.as_bytes()).to_bytes(),
    ))
}

fn validation_challenge(timestamp: &str, plain_token: &str) -> Option<String> {
    if !is_ascii_digits(timestamp)
        || !is_opaque_token(plain_token)
        || timestamp.len() + plain_token.len() > 256
    {
        return None;
    }
    Some(format!("{timestamp}{plain_token}"))
}

fn is_ascii_digits(value: &str) -> bool {
    !value.is_empty() && value.len() <= 32 && value.bytes().all(|byte| byte.is_ascii_digit())
}

fn is_opaque_token(value: &str) -> bool {
    // The challenge and JSON callback use the same signing key and encoding.
    !value.is_empty()
        && value.len() <= 256
        && value.bytes().all(|byte| {
            byte.is_ascii_graphic()
                && !matches!(byte, b'{' | b'}' | b'[' | b']' | b'"' | b'\\' | b':' | b',')
        })
}

pub async fn handle_webhook(
    cfg: &Config,
    engine: &Engine,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let received_at = Instant::now();
    if !cfg.official.enabled || cfg.official.transport != "webhook" {
        return StatusCode::NOT_FOUND.into_response();
    }
    if body.len() > MAX_OFFICIAL_PAYLOAD_BYTES {
        return (
            StatusCode::PAYLOAD_TOO_LARGE,
            "request too large".to_owned(),
        )
            .into_response();
    }
    let payload: Value = match serde_json::from_slice(&body) {
        Ok(v) => v,
        Err(_) => return (StatusCode::BAD_REQUEST, "invalid JSON".to_owned()).into_response(),
    };
    let op = payload["op"].as_i64().unwrap_or(-1);
    if op == 13 {
        let plain = payload["d"]["plain_token"].as_str().unwrap_or("");
        let ts = payload["d"]["event_ts"].as_str().unwrap_or("");
        let Some(challenge) = validation_challenge(ts, plain) else {
            return (StatusCode::BAD_REQUEST, "invalid validation".to_owned()).into_response();
        };
        let secret = std::env::var(&cfg.official.secret_env).unwrap_or_default();
        return match sign(&secret, &challenge) {
            Ok(signature) => {
                axum::Json(serde_json::json!({"plain_token":plain,"signature":signature}))
                    .into_response()
            }
            Err(_) => (
                StatusCode::INTERNAL_SERVER_ERROR,
                "validation failed".to_owned(),
            )
                .into_response(),
        };
    }
    let timestamp = headers
        .get("x-signature-timestamp")
        .and_then(|x| x.to_str().ok())
        .unwrap_or("");
    let signature = headers
        .get("x-signature-ed25519")
        .and_then(|x| x.to_str().ok())
        .unwrap_or("");
    let secret = std::env::var(&cfg.official.secret_env).unwrap_or_default();
    if !verify(&secret, timestamp, &body, signature).unwrap_or(false) {
        return (StatusCode::UNAUTHORIZED, "invalid signature".to_owned()).into_response();
    }
    if op == 0 {
        match dispatch_event(engine, &payload, received_at).await {
            Ok(true) => {
                engine
                    .set_official_connection_state(OfficialConnectionState::WebhookObserved)
                    .await
            }
            Ok(false) => {}
            Err(err) => {
                tracing::warn!(error=%err,"QQ webhook event dispatch failed");
                return (
                    StatusCode::SERVICE_UNAVAILABLE,
                    "message queue unavailable".to_owned(),
                )
                    .into_response();
            }
        }
    }
    (
        StatusCode::OK,
        axum::Json(serde_json::json!({"op":12,"d":0})),
    )
        .into_response()
}

/// Route group events through the identity-aware group entry point exactly once.
/// Return whether a supported event was parsed and accepted by the engine.
async fn dispatch_event(engine: &Engine, payload: &Value, received_at: Instant) -> Result<bool> {
    match parse_dispatch_event_at(payload, received_at) {
        Some(ParsedOfficialEvent::Group(event, chat)) => {
            engine.enqueue_official_group_event(event, chat).await?;
        }
        Some(ParsedOfficialEvent::Message(event)) => engine.submit(event).await?,
        Some(ParsedOfficialEvent::Member(event)) => {
            engine.enqueue_official_member_event(event).await?
        }
        None => return Ok(false),
    }
    Ok(true)
}

async fn enqueue_gateway_dispatch(
    engine: &Engine,
    payload: &Value,
    received_at: Instant,
) -> Result<Option<oneshot::Receiver<Result<()>>>> {
    let event = match parse_dispatch_event_at(payload, received_at) {
        Some(ParsedOfficialEvent::Group(event, chat)) => OfficialGatewayEvent::Group(event, chat),
        Some(ParsedOfficialEvent::Message(event)) => OfficialGatewayEvent::Message(event),
        Some(ParsedOfficialEvent::Member(event)) => OfficialGatewayEvent::Member(event),
        None => return Ok(None),
    };
    engine.enqueue_official_gateway_event(event).await.map(Some)
}

enum ParsedOfficialEvent {
    Group(OfficialGroupEvent, Option<Event>),
    Message(Event),
    Member(OfficialMemberEvent),
}

fn parse_dispatch_event_at(payload: &Value, received_at: Instant) -> Option<ParsedOfficialEvent> {
    match payload["t"].as_str()? {
        "GROUP_MESSAGE_CREATE" | "GROUP_AT_MESSAGE_CREATE" => {
            parse_group_event_at(payload, received_at).map(|event| {
                let chat = event.mentions_bot.then(|| parse_event(payload)).flatten();
                ParsedOfficialEvent::Group(event, chat)
            })
        }
        "GROUP_MEMBER_ADD" | "GROUP_MEMBER_REMOVE" | "GROUP_JOIN_REQUEST" => {
            parse_member_event_at(payload).map(ParsedOfficialEvent::Member)
        }
        _ => parse_event(payload).map(ParsedOfficialEvent::Message),
    }
}

pub fn parse_member_event(p: &Value) -> Option<OfficialMemberEvent> {
    parse_member_event_at(p)
}

fn parse_member_event_at(p: &Value) -> Option<OfficialMemberEvent> {
    let event_kind = match p["t"].as_str()? {
        "GROUP_MEMBER_ADD" => OfficialMemberEventKind::GroupMemberAdd,
        "GROUP_MEMBER_REMOVE" => OfficialMemberEventKind::GroupMemberRemove,
        "GROUP_JOIN_REQUEST" => OfficialMemberEventKind::GroupJoinRequest,
        _ => return None,
    };
    let d = &p["d"];
    let group_openid = identifier(d["group_openid"].as_str()?)?.to_owned();
    let member_value = d["member_openid"]
        .as_str()
        .or_else(|| d["user_openid"].as_str())?;
    let member_openid = identifier(member_value)?.to_owned();
    let operator_openid = d["op_member_openid"]
        .as_str()
        .and_then(identifier)
        .map(str::to_owned);
    let join_request_id = d["join_request_id"]
        .as_str()
        .or_else(|| d["request_id"].as_str())
        .and_then(identifier)
        .map(str::to_owned);
    let join_request_id = if event_kind == OfficialMemberEventKind::GroupJoinRequest {
        Some(join_request_id?)
    } else {
        join_request_id
    };
    let timestamp = match event_kind {
        OfficialMemberEventKind::GroupJoinRequest => {
            member_event_timestamp_field(d, "apply_at").or_else(|| member_event_timestamp(d))?
        }
        OfficialMemberEventKind::GroupMemberAdd | OfficialMemberEventKind::GroupMemberRemove => {
            member_event_timestamp(d)?
        }
    };
    Some(OfficialMemberEvent {
        dispatch_sequence: p["s"].as_u64(),
        event_kind,
        group_openid,
        member_openid,
        operator_openid,
        join_request_id,
        timestamp,
    })
}

fn member_event_timestamp(data: &Value) -> Option<i64> {
    if let Some(value) = data["timestamp"]
        .as_str()
        .or_else(|| data["event_ts"].as_str())
    {
        return chrono::DateTime::parse_from_rfc3339(value)
            .ok()
            .map(|timestamp| timestamp.timestamp());
    }
    data["timestamp"]
        .as_i64()
        .or_else(|| data["event_ts"].as_i64())
}

fn member_event_timestamp_field(data: &Value, field: &str) -> Option<i64> {
    let value = data[field].as_str()?;
    chrono::DateTime::parse_from_rfc3339(value)
        .ok()
        .map(|timestamp| timestamp.timestamp())
}

pub fn parse_event(p: &Value) -> Option<Event> {
    let kind = p["t"].as_str()?;
    let d = &p["d"];
    let author = &d["author"];
    if author["bot"].as_bool() == Some(true) {
        return None;
    }
    let username = author["username"].as_str();
    let qq_name = username
        .or_else(|| author["member_nickname"].as_str())
        .unwrap_or("");
    let (scene, target, sender, name, mention) = match kind {
        "C2C_MESSAGE_CREATE" => (
            Scene::Private,
            author["user_openid"].as_str()?,
            author["user_openid"].as_str()?,
            qq_name,
            false,
        ),
        "GROUP_AT_MESSAGE_CREATE" | "GROUP_MESSAGE_CREATE" => (
            Scene::Group,
            d["group_openid"].as_str()?,
            author["member_openid"].as_str()?,
            qq_name,
            kind == "GROUP_AT_MESSAGE_CREATE" || full_group_event_mentions_bot(d),
        ),
        "AT_MESSAGE_CREATE" | "MESSAGE_CREATE" => (
            Scene::Guild,
            d["channel_id"].as_str()?,
            author["id"].as_str()?,
            username.unwrap_or(""),
            kind == "AT_MESSAGE_CREATE",
        ),
        "DIRECT_MESSAGE_CREATE" => (
            Scene::GuildDm,
            d["guild_id"].as_str()?,
            author["id"].as_str()?,
            username.unwrap_or(""),
            true,
        ),
        _ => return None,
    };
    let rid = identifier(d["id"].as_str()?)?;
    let target = identifier(target)?;
    let sender = identifier(sender)?;
    let timestamp = chrono::DateTime::parse_from_rfc3339(d["timestamp"].as_str()?)
        .ok()?
        .timestamp();
    let mut text = message_text(d)?;
    if kind == "GROUP_MESSAGE_CREATE" {
        strip_current_bot_mentions(d, &mut text);
    }
    let mut attachments = Vec::new();
    append_attachments(&mut attachments, &d["attachments"]);
    if let Some(elements) = d["msg_elements"].as_array() {
        for element in elements.iter().take(MAX_MESSAGE_ELEMENTS) {
            if let Some(s) = element["content"].as_str() {
                if text.len() < MAX_MESSAGE_TEXT_BYTES {
                    let separator = usize::from(!text.is_empty());
                    let available = MAX_MESSAGE_TEXT_BYTES
                        .saturating_sub(text.len())
                        .saturating_sub(separator);
                    if separator != 0 {
                        text.push('\n');
                    }
                    text.push_str(utf8_prefix(s, available));
                }
            }
            append_attachments(&mut attachments, &element["attachments"]);
        }
    }
    Some(Event {
        id: rid.into(),
        channel: Channel::Official,
        scene,
        target: target.into(),
        sender: sender.into(),
        sender_name: utf8_prefix(name, MAX_DISPLAY_NAME_BYTES).into(),
        text,
        mentioned: mention,
        timestamp,
        attachments,
        reply_to: Some(rid.into()),
        proactive: false,
    })
}

pub fn parse_group_event(p: &Value) -> Option<OfficialGroupEvent> {
    parse_group_event_at(p, Instant::now())
}

fn parse_group_event_at(p: &Value, received_at: Instant) -> Option<OfficialGroupEvent> {
    let event_kind = match p["t"].as_str()? {
        "GROUP_MESSAGE_CREATE" => GroupEventKind::GroupMessageCreate,
        "GROUP_AT_MESSAGE_CREATE" => GroupEventKind::GroupAtMessageCreate,
        _ => return None,
    };
    let d = &p["d"];
    let message_id = identifier(d["id"].as_str()?)?;
    let group_openid = identifier(d["group_openid"].as_str()?)?;
    let member_openid = identifier(d["author"]["member_openid"].as_str()?)?;
    if d["author"]["bot"].as_bool() == Some(true) {
        return None;
    }
    let sent_at = chrono::DateTime::parse_from_rfc3339(d["timestamp"].as_str()?)
        .ok()?
        .to_utc();
    let mut text = message_text(d)?;
    if event_kind == GroupEventKind::GroupMessageCreate {
        strip_current_bot_mentions(d, &mut text);
    }
    let role = match d["author"]["member_role"].as_str() {
        Some("member") => GroupRole::Member,
        Some("admin") => GroupRole::Admin,
        Some("owner") => GroupRole::Owner,
        _ => GroupRole::Unknown,
    };
    Some(OfficialGroupEvent {
        message_id: message_id.to_owned(),
        dispatch_sequence: p["s"].as_u64(),
        event_kind,
        group_openid: group_openid.to_owned(),
        member_openid: member_openid.to_owned(),
        role,
        timestamp: sent_at.timestamp(),
        timing: Some(OfficialGroupTiming {
            sent_at,
            received_at,
        }),
        text,
        mentions_bot: event_kind == GroupEventKind::GroupAtMessageCreate
            || full_group_event_mentions_bot(d),
    })
}

fn full_group_event_mentions_bot(data: &Value) -> bool {
    current_bot_mentions(data).next().is_some()
}

fn current_bot_mentions(data: &Value) -> impl Iterator<Item = &Value> {
    data["mentions"]
        .as_array()
        .into_iter()
        .flatten()
        .take(MAX_MESSAGE_ELEMENTS)
        .filter(|mention| {
            mention["is_you"].as_bool() == Some(true) && mention["scope"].as_str() == Some("single")
        })
}

fn strip_current_bot_mentions(data: &Value, content: &mut String) {
    if !data["mentions"].is_array() {
        return;
    }
    for mention in current_bot_mentions(data) {
        let Some(openid) = mention["member_openid"]
            .as_str()
            .or_else(|| mention["id"].as_str())
            .and_then(identifier)
        else {
            continue;
        };
        let token = format!("<@{openid}>");
        *content = content.replace(&token, " ");
    }
    *content = content.trim_start().to_owned();
}

fn append_attachments(attachments: &mut Vec<Attachment>, values: &Value) {
    let Some(values) = values.as_array() else {
        return;
    };
    for value in values.iter().take(MAX_MESSAGE_ELEMENTS) {
        if attachments.len() >= MAX_ATTACHMENTS {
            break;
        }
        let content_type = value["content_type"].as_str().unwrap_or_default();
        let url = attachment_url(&value["url"]);
        let raw_voice_url = &value["voice_wav_url"];
        if content_type == "voice" || raw_voice_url.as_str().is_some_and(|url| !url.is_empty()) {
            let voice_url = attachment_url(raw_voice_url);
            let asr = utf8_prefix(
                value["asr_refer_text"].as_str().unwrap_or_default(),
                MAX_ASR_NAME_BYTES - "ASR:".len(),
            );
            if voice_url.is_empty() && url.is_empty() && asr.is_empty() {
                continue;
            }
            attachments.push(Attachment {
                kind: "audio".into(),
                url: if !voice_url.is_empty() {
                    voice_url
                } else {
                    url
                }
                .into(),
                name: if !asr.is_empty() {
                    format!("ASR:{asr}")
                } else if !voice_url.is_empty() {
                    "voice.wav".into()
                } else {
                    utf8_prefix(
                        value["filename"].as_str().unwrap_or("voice"),
                        MAX_DISPLAY_NAME_BYTES,
                    )
                    .into()
                },
                sticker: false,
            });
            continue;
        }
        if url.is_empty() {
            continue;
        }
        attachments.push(Attachment {
            kind: if content_type.starts_with("audio/") {
                "audio"
            } else if content_type.starts_with("image/") {
                "image"
            } else {
                "file"
            }
            .into(),
            url: url.into(),
            name: utf8_prefix(
                value["filename"].as_str().unwrap_or(content_type),
                MAX_DISPLAY_NAME_BYTES,
            )
            .into(),
            sticker: false,
        });
    }
}

fn identifier(value: &str) -> Option<&str> {
    (value.len() <= MAX_IDENTIFIER_BYTES && !value.trim().is_empty()).then_some(value)
}

fn message_text(data: &Value) -> Option<String> {
    let text = data["content"].as_str().unwrap_or_default();
    // Reject oversized command text intact; a truncated command could change its meaning.
    (text.len() <= MAX_MESSAGE_TEXT_BYTES).then(|| text.to_owned())
}

fn attachment_url(value: &Value) -> &str {
    value
        .as_str()
        .filter(|url| url.len() <= MAX_ATTACHMENT_URL_BYTES)
        .unwrap_or("")
}

fn utf8_prefix(value: &str, max_bytes: usize) -> &str {
    let mut end = value.len().min(max_bytes);
    while !value.is_char_boundary(end) {
        end -= 1;
    }
    &value[..end]
}

pub async fn gateway(engine: Engine) {
    let mut delay = 1u64;
    let mut session = GatewaySession::default();
    loop {
        engine
            .set_official_connection_state(OfficialConnectionState::Connecting)
            .await;
        let result = gateway_once(&engine, &mut session).await;
        engine
            .set_official_connection_state(OfficialConnectionState::Disconnected)
            .await;
        if let Err(err) = result {
            tracing::warn!(error=%err,"QQ official gateway disconnected")
        };
        sleep(Duration::from_secs(delay)).await;
        delay = (delay * 2).min(60);
    }
}

#[derive(Default)]
struct GatewaySession {
    session_id: Option<String>,
    // Resume uses the last dispatch fully accepted by local routing. Heartbeat
    // reports the newest dispatch received from QQ, even while routing waits.
    sequence: Option<u64>,
    received_sequence: Option<u64>,
}

impl GatewaySession {
    fn can_resume(&self) -> bool {
        self.session_id.is_some() && self.sequence.is_some()
    }

    fn resume_payload(&self, token: &str) -> Option<Value> {
        Some(serde_json::json!({
            "op": 6,
            "d": {
                "token": token,
                "session_id": self.session_id.as_ref()?,
                "seq": self.sequence?,
            }
        }))
    }

    fn record_ready(&mut self, payload: &Value) {
        self.session_id = payload["d"]["session_id"]
            .as_str()
            .filter(|value| !value.is_empty())
            .map(str::to_owned);
        // A READY establishes a new session, so its cursor is independent of
        // the sequence range used by the previous session.
        self.sequence = payload["s"].as_u64();
        self.received_sequence = self.sequence;
    }

    fn record_processed_sequence(&mut self, sequence: Option<u64>) {
        record_sequence_max(&mut self.sequence, sequence);
    }

    fn record_received(&mut self, payload: &Value) {
        self.record_received_sequence(payload["s"].as_u64());
    }

    fn record_received_sequence(&mut self, sequence: Option<u64>) {
        record_sequence_max(&mut self.received_sequence, sequence);
    }

    fn invalidate(&mut self) {
        self.session_id = None;
        self.sequence = None;
        self.received_sequence = None;
    }
}

fn record_sequence_max(cursor: &mut Option<u64>, sequence: Option<u64>) {
    if let Some(sequence) = sequence {
        *cursor = Some((*cursor).map_or(sequence, |current| current.max(sequence)));
    }
}

enum GatewayCompletion {
    Accepted(Option<u64>),
    Receipt {
        sequence: Option<u64>,
        receiver: oneshot::Receiver<Result<()>>,
    },
}

async fn wait_for_oldest_gateway_receipt(
    completions: &mut VecDeque<GatewayCompletion>,
) -> (Option<u64>, Result<()>) {
    let Some(GatewayCompletion::Receipt { sequence, receiver }) = completions.front_mut() else {
        return std::future::pending().await;
    };
    let sequence = *sequence;
    match (&mut *receiver).await {
        Ok(result) => (sequence, result),
        Err(_) => (
            sequence,
            Err(anyhow::anyhow!("official gateway ingress worker stopped")),
        ),
    }
}

fn advance_gateway_completions(
    session: &mut GatewaySession,
    completions: &mut VecDeque<GatewayCompletion>,
) -> Result<()> {
    loop {
        match completions.front_mut() {
            Some(GatewayCompletion::Accepted(_)) => {
                let Some(GatewayCompletion::Accepted(sequence)) = completions.pop_front() else {
                    unreachable!();
                };
                session.record_processed_sequence(sequence);
            }
            Some(GatewayCompletion::Receipt { sequence, receiver }) => match receiver.try_recv() {
                Ok(Ok(())) => {
                    let sequence = *sequence;
                    completions.pop_front();
                    session.record_processed_sequence(sequence);
                }
                Ok(Err(error)) => return Err(error),
                Err(tokio::sync::oneshot::error::TryRecvError::Empty) => return Ok(()),
                Err(tokio::sync::oneshot::error::TryRecvError::Closed) => {
                    bail!("official gateway ingress worker stopped")
                }
            },
            None => return Ok(()),
        }
    }
}

fn gateway_receipt_count(completions: &VecDeque<GatewayCompletion>) -> usize {
    completions
        .iter()
        .filter(|completion| matches!(completion, GatewayCompletion::Receipt { .. }))
        .count()
}

async fn finish_gateway_receipts_on_close(
    session: &mut GatewaySession,
    completions: &mut VecDeque<GatewayCompletion>,
) {
    // Close codes 4006/4007 and Opcode 9 invalidate the session before this
    // point. Old receipts cannot affect the next Identify's session cursor.
    if session.session_id.is_none() {
        return;
    }
    let finish = async {
        loop {
            advance_gateway_completions(session, completions)?;
            if completions.is_empty() {
                return Ok::<(), anyhow::Error>(());
            }
            let (sequence, result) = wait_for_oldest_gateway_receipt(completions).await;
            result?;
            session.record_processed_sequence(sequence);
            completions.pop_front();
        }
    };
    match timeout(GATEWAY_CLOSE_RECEIPT_GRACE, finish).await {
        Ok(Ok(())) => {}
        Ok(Err(error)) => {
            tracing::warn!(error=%error,"QQ gateway ingress failed while the socket was closing")
        }
        Err(_) => tracing::debug!("QQ gateway closed before local routing receipt completed"),
    }
}

fn gateway_close_requires_identify(code: u16) -> bool {
    matches!(code, 4006 | 4007)
}

async fn gateway_once(engine: &Engine, session: &mut GatewaySession) -> Result<()> {
    let api = engine.official_api().await?;
    let url = api.gateway_url().await?;
    let authorization = api.authorization_header()?;
    let limits = WebSocketConfig::default()
        .read_buffer_size(16 * 1024)
        .max_message_size(Some(MAX_OFFICIAL_PAYLOAD_BYTES))
        .max_frame_size(Some(MAX_OFFICIAL_PAYLOAD_BYTES));
    let (mut ws, _) = timeout(
        Duration::from_secs(20),
        connect_async_with_config(url.as_str(), Some(limits), false),
    )
    .await??;
    let resuming = session.can_resume();
    let ready_deadline = sleep(Duration::from_secs(if resuming { 120 } else { 30 }));
    tokio::pin!(ready_deadline);
    let mut heartbeat = tokio::time::interval(Duration::from_secs(45));
    heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut authenticated = false;
    let mut can_dispatch = false;
    let mut ready = false;
    let mut heartbeat_outstanding = false;
    let mut pending_dispatches: VecDeque<(Value, Instant)> = VecDeque::new();
    let mut completions = VecDeque::new();
    loop {
        advance_gateway_completions(session, &mut completions)?;
        while !pending_dispatches.is_empty()
            && gateway_receipt_count(&completions) < MAX_GATEWAY_ENGINE_RECEIPTS
        {
            let (payload, received_at) =
                pending_dispatches.pop_front().expect("queue was not empty");
            let sequence = payload["s"].as_u64();
            if payload["t"].as_str() == Some("RESUMED") {
                completions.push_back(GatewayCompletion::Accepted(sequence));
                continue;
            }
            match enqueue_gateway_dispatch(engine, &payload, received_at).await? {
                Some(receiver) => {
                    completions.push_back(GatewayCompletion::Receipt { sequence, receiver })
                }
                None => completions.push_back(GatewayCompletion::Accepted(sequence)),
            }
        }
        tokio::select! {
            biased;
            receipt = wait_for_oldest_gateway_receipt(&mut completions), if gateway_receipt_count(&completions) > 0 => {
                let Some(GatewayCompletion::Receipt { sequence: _, .. }) = completions.pop_front() else {
                    bail!("official gateway completion order changed unexpectedly");
                };
                let (sequence, result) = receipt;
                result?;
                session.record_processed_sequence(sequence);
            }
            _ = heartbeat.tick(), if authenticated => {
                if heartbeat_outstanding {
                    bail!("QQ gateway heartbeat acknowledgement timed out");
                }
                ws.send(Message::Text(serde_json::json!({"op":1,"d":session.received_sequence}).to_string().into())).await?;
                heartbeat_outstanding = true;
            }
            msg = ws.next() => {
                let Some(msg) = msg else { break };
                let msg = msg?;
                if let Message::Close(Some(frame)) = &msg {
                    // QQ documents 4006 (invalid session) and 4007 (invalid
                    // sequence) as cases where Resume is unavailable and
                    // Identify may be retried.
                    if gateway_close_requires_identify(u16::from(frame.code)) {
                        session.invalidate();
                    }
                    break;
                }
                if msg.is_close() { break }
                if !msg.is_text() { continue }
                let received_at = Instant::now();
                let payload: Value = serde_json::from_str(msg.to_text()?)?;
                let op = payload["op"].as_i64().unwrap_or(-1);
                match op {
                    10 => {
                        let ms = payload["d"]["heartbeat_interval"].as_u64().unwrap_or(45000).max(1000);
                        heartbeat = tokio::time::interval(Duration::from_millis(ms));
                        heartbeat.tick().await;
                        if !authenticated {
                            let login = if let Some(resume) = session.resume_payload(&authorization) {
                                can_dispatch = true;
                                resume
                            } else {
                                serde_json::json!({
                                    "op":2,
                                    "d":{
                                        "token":authorization,
                                        "intents":(1i64<<9)|(1i64<<12)|GROUP_MEMBER_EVENT|GROUP_AND_C2C_EVENT|(1i64<<30),
                                        "shard":[0,1]
                                    }
                                })
                            };
                            ws.send(Message::Text(login.to_string().into())).await?;
                            authenticated = true;
                        }
                    }
                    11 => heartbeat_outstanding = false,
                    1 if authenticated => {
                        ws.send(Message::Text(serde_json::json!({"op":1,"d":session.received_sequence}).to_string().into())).await?;
                        heartbeat_outstanding = true;
                    }
                    0 if authenticated && payload["t"].as_str() == Some("READY") => {
                        ready = true;
                        can_dispatch = true;
                        // Any buffered replay or unfinished receipts belong
                        // to the previous session, even on the same socket.
                        pending_dispatches.clear();
                        completions.clear();
                        session.record_ready(&payload);
                        engine.set_official_connection_state(OfficialConnectionState::Connected).await;
                    }
                    0 if authenticated && payload["t"].as_str() == Some("RESUMED") => {
                        ready = true;
                        session.record_received(&payload);
                        if pending_dispatches.len() + completions.len() >= MAX_GATEWAY_PENDING_DISPATCHES {
                            bail!("QQ gateway dispatch buffer is full");
                        }
                        pending_dispatches.push_back((payload, received_at));
                        engine.set_official_connection_state(OfficialConnectionState::Connected).await;
                    }
                    0 if can_dispatch => {
                        session.record_received(&payload);
                        if pending_dispatches.len() + completions.len() >= MAX_GATEWAY_PENDING_DISPATCHES {
                            bail!("QQ gateway dispatch buffer is full");
                        }
                        pending_dispatches.push_back((payload, received_at));
                    }
                    7 => break,
                    9 => {
                        // Opcode 9 means an Identify/Resume payload was
                        // rejected. The protocol does not distinguish which
                        // field failed, so retry from a clean Identify state.
                        session.invalidate();
                        break;
                    }
                    _ => {}
                }
            },
            _ = &mut ready_deadline, if !ready => {
                bail!("QQ Gateway did not reach READY in time");
            }
        }
    }
    finish_gateway_receipts_on_close(session, &mut completions).await;
    Ok(())
}
#[cfg(test)]
mod tests {
    use super::*;

    fn parse_dispatch_event(payload: &Value) -> Option<ParsedOfficialEvent> {
        parse_dispatch_event_at(payload, Instant::now())
    }

    #[test]
    fn group_dispatch_preserves_platform_precision_and_the_ingress_instant() {
        let received_at = Instant::now();
        let payload = serde_json::json!({"t":"GROUP_MESSAGE_CREATE","d":{
            "id":"m1", "group_openid":"g1", "content":"answer",
            "timestamp":"2026-01-01T08:00:00.345678901+08:00",
            "author":{"member_openid":"u1","member_role":"member"}
        }});
        let Some(ParsedOfficialEvent::Group(event, None)) =
            parse_dispatch_event_at(&payload, received_at)
        else {
            panic!("expected a group observation without a chat trigger");
        };
        let timing = event.timing.unwrap();
        assert_eq!(timing.received_at, received_at);
        assert_eq!(timing.sent_at.timestamp_subsec_nanos(), 345_678_901);
        assert_eq!(event.timestamp, 1_767_225_600);
    }

    #[test]
    fn gateway_resume_uses_ready_session_and_last_processed_sequence() {
        let mut session = GatewaySession::default();
        assert!(!session.can_resume());

        session.record_ready(&serde_json::json!({
            "s": 10,
            "d": {"session_id":"session-fixture"}
        }));
        assert_eq!(
            session.resume_payload("QQBot fixture-token").unwrap(),
            serde_json::json!({
                "op":6,
                "d":{"token":"QQBot fixture-token","session_id":"session-fixture","seq":10}
            })
        );

        session.record_received(&serde_json::json!({"s":12}));
        session.record_processed_sequence(Some(11));
        assert_eq!(session.sequence, Some(11));
        assert_eq!(session.received_sequence, Some(12));
        assert_eq!(session.resume_payload("token").unwrap()["d"]["seq"], 11);

        session.record_received_sequence(Some(10));
        session.record_processed_sequence(Some(9));
        assert_eq!(session.received_sequence, Some(12));
        assert_eq!(session.sequence, Some(11));

        session.invalidate();
        assert!(session.resume_payload("token").is_none());
        assert_eq!(session.received_sequence, None);
    }

    #[test]
    fn gateway_ready_resets_both_cursors_to_the_new_session() {
        let mut session = GatewaySession::default();
        session.record_ready(&serde_json::json!({"s": 100, "d": {"session_id": "old"}}));
        session.record_processed_sequence(Some(120));
        session.record_received_sequence(Some(130));

        session.record_ready(&serde_json::json!({"s": 2, "d": {"session_id": "new"}}));

        let resume = session.resume_payload("fixture").unwrap();
        assert_eq!(resume["d"]["session_id"], "new");
        assert_eq!(resume["d"]["seq"], 2);
        assert_eq!(session.received_sequence, Some(2));
    }

    #[tokio::test]
    async fn gateway_close_cannot_repopulate_an_invalidated_cursor_with_old_receipts() {
        let mut session = GatewaySession::default();
        session.record_ready(&serde_json::json!({"s": 100, "d": {"session_id": "old"}}));
        let (sender, receiver) = oneshot::channel();
        sender.send(Ok(())).unwrap();
        let mut completions = VecDeque::from([GatewayCompletion::Receipt {
            sequence: Some(120),
            receiver,
        }]);

        session.invalidate();
        finish_gateway_receipts_on_close(&mut session, &mut completions).await;

        assert_eq!(session.sequence, None);
        assert_eq!(session.received_sequence, None);
        session.record_ready(&serde_json::json!({"s": 2, "d": {"session_id": "new"}}));
        assert_eq!(session.resume_payload("fixture").unwrap()["d"]["seq"], 2);
    }

    #[test]
    fn gateway_invalid_session_close_codes_force_identify_but_expired_connections_resume() {
        assert!(gateway_close_requires_identify(4006));
        assert!(gateway_close_requires_identify(4007));
        assert!(!gateway_close_requires_identify(4009));
        assert!(!gateway_close_requires_identify(4000));
    }

    #[test]
    fn signature_validation_roundtrips() {
        let secret = ["fixture", "only"].join("-");
        let ts = "1234567890";
        let body = b"{\"op\":0}";
        let sig = sign(&secret, &format!("{ts}{}", String::from_utf8_lossy(body))).unwrap();
        assert!(verify(&secret, ts, body, &sig).unwrap());
        assert!(!verify(&secret, "1234567891", body, &sig).unwrap());
    }

    #[test]
    fn webhook_signature_rejects_empty_timestamp_and_wrong_length_signature() {
        let signature = sign("fixture-secret", "body").unwrap();
        assert!(!verify("fixture-secret", "", b"body", &signature).unwrap());
        assert!(!verify("fixture-secret", "1234567890", b"body", "00").unwrap());
    }

    #[test]
    fn webhook_validation_challenge_accepts_opaque_token_and_separates_json_events() {
        let timestamp = "1725442341";
        let plain_token = "qq_challenge_fixture";
        let challenge = validation_challenge(timestamp, plain_token).unwrap();
        assert_eq!(challenge, "1725442341qq_challenge_fixture");

        let secret = ["fixture", "secret"].join("-");
        let signature = sign(&secret, &challenge).unwrap();
        assert!(
            !verify(
                &secret,
                timestamp,
                br#"{"op":0,"t":"GROUP_MESSAGE_CREATE"}"#,
                &signature
            )
            .unwrap()
        );
        assert!(is_opaque_token("token+/=value"));
        for invalid in ["two words", "{\"op\":13}", "token\n"] {
            assert!(validation_challenge(timestamp, invalid).is_none());
        }
        assert!(validation_challenge(timestamp, &"x".repeat(256)).is_none());
        assert!(validation_challenge("", plain_token).is_none());
        assert!(validation_challenge("123abc", plain_token).is_none());
    }

    #[test]
    fn group_command_text_uses_only_top_level_message_content() {
        let payload = serde_json::json!({"t":"GROUP_MESSAGE_CREATE","d":{"id":"m1","group_openid":"g1","content":"ordinary speech","timestamp":"2026-01-01T00:00:00Z","msg_elements":[{"type":"text","content":"/dfybot 群管 开启"}],"author":{"member_openid":"u1","member_role":"member"}}});
        let event = parse_group_event(&payload).unwrap();
        assert_eq!(event.text, "ordinary speech");
    }
    #[test]
    fn parses_group_message_without_using_qq_numbers() {
        let p = serde_json::json!({"t":"GROUP_AT_MESSAGE_CREATE","d":{"id":"m1","group_openid":"go","content":"hi","timestamp":"2026-01-01T00:00:00Z","author":{"member_openid":"uo","username":"friend"}}});
        let e = parse_event(&p).unwrap();
        assert_eq!(e.target, "go");
        assert_eq!(e.sender, "uo");
    }

    #[test]
    fn parses_full_group_event_with_kind_identity_and_role() {
        let p = serde_json::json!({"s":42,"t":"GROUP_MESSAGE_CREATE","d":{"id":"m1","group_openid":"go","content":"hi","timestamp":"2026-01-01T00:00:00Z","author":{"member_openid":"uo","member_role":"owner","username":"owner"}}});
        let event = parse_group_event(&p).unwrap();
        assert_eq!(event.message_id, "m1");
        assert_eq!(event.dispatch_sequence, Some(42));
        assert_eq!(event.event_kind, GroupEventKind::GroupMessageCreate);
        assert_eq!(event.role, GroupRole::Owner);
        assert!(!event.mentions_bot);
    }

    #[test]
    fn full_group_event_mentions_only_trigger_for_current_bot_single_mention() {
        let payload = serde_json::json!({"t":"GROUP_MESSAGE_CREATE","d":{"id":"m1","group_openid":"g1","content":"<@bot-member> hello","timestamp":"2026-01-01T00:00:00Z","mentions":[{"id":"bot-member","member_openid":"bot-member","is_you":true,"scope":"single"}],"author":{"member_openid":"u1","member_role":"member","member_nickname":"Friend"}}});
        let group = parse_group_event(&payload).unwrap();
        assert!(group.mentions_bot);
        let Some(ParsedOfficialEvent::Group(_, Some(chat))) = parse_dispatch_event(&payload) else {
            panic!("a verified direct bot mention should include a reply event");
        };
        assert!(chat.mentioned);
        assert_eq!(chat.text, "hello");
        assert_eq!(chat.sender_name, "Friend");
    }

    #[test]
    fn group_full_event_ignores_other_and_everyone_mentions_as_bot_triggers() {
        for mentions in [
            serde_json::json!([{"id":"other-bot","is_you":false,"scope":"single"}]),
            serde_json::json!([{"id":"bot-member","is_you":true,"scope":"all"}]),
        ] {
            let payload = serde_json::json!({"t":"GROUP_MESSAGE_CREATE","d":{"id":"m1","group_openid":"g1","content":"hello","timestamp":"2026-01-01T00:00:00Z","mentions":mentions,"author":{"member_openid":"u1","member_role":"member"}}});
            let group = parse_group_event(&payload).unwrap();
            assert!(!group.mentions_bot);
            assert!(matches!(
                parse_dispatch_event(&payload),
                Some(ParsedOfficialEvent::Group(_, None))
            ));
        }
    }

    #[test]
    fn parses_official_group_voice_attachment_and_asr_reference() {
        let payload = serde_json::json!({"t":"GROUP_AT_MESSAGE_CREATE","d":{"id":"m1","group_openid":"g1","content":"","timestamp":"2026-01-01T00:00:00Z","attachments":[{"url":"https://voice.example/audio.wav","content_type":"voice","voice_wav_url":"https://voice.example/transcoded.wav","asr_refer_text":"recognize these words"}],"author":{"member_openid":"u1","member_role":"member"}}});
        let Some(ParsedOfficialEvent::Group(_, Some(chat))) = parse_dispatch_event(&payload) else {
            panic!("@ event should include a reply event");
        };
        assert_eq!(chat.attachments.len(), 1);
        assert_eq!(chat.attachments[0].kind, "audio");
        assert_eq!(
            chat.attachments[0].url,
            "https://voice.example/transcoded.wav"
        );
        assert_eq!(chat.attachments[0].name, "ASR:recognize these words");

        let no_asr = serde_json::json!({"t":"GROUP_AT_MESSAGE_CREATE","d":{"id":"m2","group_openid":"g1","content":"","timestamp":"2026-01-01T00:00:00Z","attachments":[{"url":"https://voice.example/audio.wav","content_type":"voice","voice_wav_url":"https://voice.example/transcoded.wav","filename":"recording.silk"}],"author":{"member_openid":"u1","member_role":"member"}}});
        let Some(ParsedOfficialEvent::Group(_, Some(chat))) = parse_dispatch_event(&no_asr) else {
            panic!("@ event should include a reply event");
        };
        assert_eq!(chat.attachments[0].name, "voice.wav");
    }

    #[test]
    fn retains_unknown_role_and_distinguishes_mention_event() {
        let p = serde_json::json!({"t":"GROUP_AT_MESSAGE_CREATE","d":{"id":"m2","group_openid":"go","timestamp":"2026-01-01T00:00:00Z","author":{"member_openid":"uo","member_role":"future_role"}}});
        let event = parse_group_event(&p).unwrap();
        assert_eq!(event.event_kind, GroupEventKind::GroupAtMessageCreate);
        assert_eq!(event.role, GroupRole::Unknown);
        assert!(event.mentions_bot);
    }

    #[test]
    fn rejects_group_events_without_stable_identity() {
        let p = serde_json::json!({"t":"GROUP_MESSAGE_CREATE","d":{"group_openid":"go","timestamp":"2026-01-01T00:00:00Z","author":{"member_openid":"uo"}}});
        assert!(parse_group_event(&p).is_none());
    }

    #[test]
    fn dispatcher_routes_both_group_event_kinds_through_identity_aware_type() {
        for kind in ["GROUP_MESSAGE_CREATE", "GROUP_AT_MESSAGE_CREATE"] {
            let payload = serde_json::json!({"t":kind,"d":{"id":"m1","group_openid":"g1","timestamp":"2026-01-01T00:00:00Z","author":{"member_openid":"u1","member_role":"owner"}}});
            assert!(matches!(
                parse_dispatch_event(&payload),
                Some(ParsedOfficialEvent::Group(_, _))
            ));
        }
    }

    #[test]
    fn join_request_member_event_uses_apply_timestamp_and_dedupes_as_a_member_event() {
        let payload = serde_json::json!({
            "s":17,
            "t":"GROUP_JOIN_REQUEST",
            "d":{
                "group_openid":"g1",
                "member_openid":"u1",
                "join_request_id":"request-1",
                "apply_at":"2026-12-17T10:20:30+08:00"
            }
        });
        let Some(ParsedOfficialEvent::Member(event)) = parse_dispatch_event(&payload) else {
            panic!("join request must be dispatched as an independent member event");
        };
        assert_eq!(event.timestamp, 1_797_474_030);
        assert_eq!(event.dispatch_sequence, Some(17));
        assert_eq!(event.dedupe_key(), "g1:GROUP_JOIN_REQUEST:u1:1797474030");

        let fallback = serde_json::json!({
            "t":"GROUP_JOIN_REQUEST",
            "d":{
                "group_openid":"g1",
                "user_openid":"u2",
                "join_request_id":"request-2",
                "timestamp":"2026-12-17T10:20:31+08:00"
            }
        });
        assert_eq!(parse_member_event(&fallback).unwrap().member_openid, "u2");
    }

    #[test]
    fn add_and_remove_events_stay_out_of_the_ordinary_message_path() {
        for (kind, member_field) in [
            ("GROUP_MEMBER_ADD", "member_openid"),
            ("GROUP_MEMBER_REMOVE", "user_openid"),
        ] {
            let mut data = serde_json::json!({
                "group_openid":"g1",
                "timestamp":"2026-12-17T10:20:30+08:00"
            });
            data[member_field] = serde_json::json!("u1");
            let payload = serde_json::json!({"t":kind,"d":data});
            assert!(matches!(
                parse_dispatch_event(&payload),
                Some(ParsedOfficialEvent::Member(_))
            ));
        }
        assert_eq!(GROUP_MEMBER_EVENT, 1i64 << 24);
    }

    #[test]
    fn malformed_group_event_never_falls_through_to_ordinary_llm_event() {
        let payload = serde_json::json!({"t":"GROUP_MESSAGE_CREATE","d":{"id":"m1","group_openid":"g1","content":"ordinary text","author":{"member_openid":"u1"}}});
        assert!(parse_dispatch_event(&payload).is_none());
    }

    #[test]
    fn c2c_passive_reply_keeps_the_platform_timestamp_and_full_media_url() {
        let url = "https://media.example/audio.wav?part=%2F&signature=%2B%3D";
        let mut payload = serde_json::json!({"t":"C2C_MESSAGE_CREATE","d":{"id":"m1","author":{"user_openid":"u1"},"content":"你好","attachments":[{"content_type":"voice","voice_wav_url":url}]}});
        assert!(parse_dispatch_event(&payload).is_none());
        payload["d"]["timestamp"] = serde_json::json!("bad timestamp");
        assert!(parse_dispatch_event(&payload).is_none());
        payload["d"]["timestamp"] = serde_json::json!("2026-01-01T00:00:00Z");
        let Some(ParsedOfficialEvent::Message(event)) = parse_dispatch_event(&payload) else {
            panic!("a timestamped official C2C message should be accepted");
        };
        assert_eq!(event.timestamp, 1_767_225_600);
        assert_eq!(event.reply_to.as_deref(), Some("m1"));
        assert_eq!(event.attachments[0].url, url);
    }

    #[test]
    fn both_official_message_scenes_reject_oversized_content_and_timestamps() {
        for kind in ["C2C_MESSAGE_CREATE", "AT_MESSAGE_CREATE"] {
            let mut payload = serde_json::json!({"t":kind,"d":{"id":"m1","content":"hello","timestamp":"2026-01-01T00:00:00Z","channel_id":"channel","author":{"id":"user","user_openid":"user"}}});
            assert!(parse_dispatch_event(&payload).is_some());
            payload["d"]["content"] = serde_json::json!("x".repeat(MAX_MESSAGE_TEXT_BYTES + 1));
            assert!(parse_dispatch_event(&payload).is_none());
            payload["d"]["content"] = serde_json::json!("hello");
            payload["d"]["timestamp"] = serde_json::json!("invalid");
            assert!(parse_dispatch_event(&payload).is_none());
        }
    }

    #[test]
    fn rejects_oversized_top_level_group_text_without_turning_its_prefix_into_a_command() {
        let text = format!(
            "/dfybot 群管 关闭{}extra",
            " ".repeat(MAX_MESSAGE_TEXT_BYTES)
        );
        let payload = serde_json::json!({"t":"GROUP_AT_MESSAGE_CREATE","d":{"id":"m1","group_openid":"g1","timestamp":"2026-01-01T00:00:00Z","content":text,"author":{"member_openid":"u1","member_role":"owner"}}});
        assert!(parse_dispatch_event(&payload).is_none());
    }

    #[test]
    fn queues_bounded_media_and_preserves_usable_transcripts() {
        let oversized_url = format!(
            "https://voice.example/{}",
            "q".repeat(MAX_ATTACHMENT_URL_BYTES)
        );
        let oversized_asr = "鱼".repeat(MAX_ASR_NAME_BYTES);
        let image =
            serde_json::json!({"url":"https://media.example/image.png","content_type":"image/png"});
        let payload = serde_json::json!({"t":"GROUP_AT_MESSAGE_CREATE","d":{"id":"m1","group_openid":"g1","timestamp":"2026-01-01T00:00:00Z","attachments":[{"url":oversized_url,"content_type":"voice","asr_refer_text":oversized_asr}],"msg_elements":[{"content":"你好","attachments":vec![image; MAX_ATTACHMENTS]}],"author":{"member_openid":"u1"}}});
        let Some(ParsedOfficialEvent::Group(_, Some(chat))) = parse_dispatch_event(&payload) else {
            panic!("a bounded message and its usable attachments should be accepted");
        };
        assert_eq!(chat.text, "你好");
        assert_eq!(chat.attachments.len(), MAX_ATTACHMENTS);
        assert!(chat.attachments[0].url.is_empty());
        assert!(chat.attachments[0].name.starts_with("ASR:鱼"));
        assert!(chat.attachments[0].name.len() <= MAX_ASR_NAME_BYTES);
        assert_eq!(
            chat.attachments.last().unwrap().url,
            "https://media.example/image.png"
        );
    }
}
