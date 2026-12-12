use super::AppState;
use crate::{
    adapters::official_api::{OfficialApiErrorKind, api_error},
    store::{CandidateStatus, LearningCandidate, ModerationAudit, StoredGroupSettings},
};
use axum::{
    Json,
    extract::{Path, Query, State},
    http::StatusCode,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

const PANEL_JOIN_REQUEST_COOLDOWN_SECS: i64 = 10;

#[derive(Debug, Deserialize)]
pub(super) struct GroupPage {
    #[serde(default = "default_group_limit")]
    limit: usize,
    cursor: Option<String>,
}
fn default_group_limit() -> usize {
    100
}

#[derive(Debug, Deserialize)]
pub(super) struct CandidateQuery {
    group: Option<String>,
    status: Option<CandidateStatus>,
    #[serde(default = "default_group_limit")]
    limit: usize,
    #[serde(default)]
    offset: usize,
}

#[derive(Debug, Deserialize)]
pub(super) struct CandidateUpdate {
    question: String,
    answer: String,
    #[serde(alias = "expected_version")]
    version: i64,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ErasureRequest {
    confirm: bool,
}

#[derive(Debug, Deserialize)]
pub(super) struct GroupJoinPageInput {
    cursor: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct OfficialGroupSettingsUpdate {
    learning_enabled: Option<bool>,
    moderation_enabled: Option<bool>,
}
#[derive(Debug, Serialize)]
struct GroupJoinPageItem {
    member_openid: String,
    request_id: String,
    created_at: Option<i64>,
}
#[derive(Debug, Serialize)]
struct GroupJoinPage {
    group_openid: String,
    items: Vec<GroupJoinPageItem>,
    next_cursor: Option<String>,
    capability: String,
    checked_at: Option<i64>,
    platform_error_code: Option<i64>,
}

pub(super) async fn official_groups(
    State(state): State<AppState>,
    Query(query): Query<GroupPage>,
) -> Result<Json<Value>, super::ApiError> {
    if let Some(cursor) = query.cursor.as_deref() {
        validate_openid(cursor, "cursor")?;
    }
    let (groups, next_cursor) = state
        .store
        .groups_with_settings_page(query.cursor.as_deref(), query.limit)?;
    let pending = state.store.group_pending_candidate_counts()?;
    let observer_receipts_full = state.store.group_event_receipts_full()?;
    let learning_model = state.engine.model_runtime().snapshot().map(|snapshot| json!({
        "label":snapshot.profile.label,
        "model_id":snapshot.profile.model_id,
        "tools_ready":snapshot.profile.capabilities.tools && snapshot.profile.capabilities.tools_verified,
    }));
    let official_connection = state.engine.official_connection_state().await;
    Ok(Json(json!({
        "groups": groups.into_iter().map(|group| {
            let pending_candidates = pending.get(&group.group_openid).copied().unwrap_or(0);
            group_json(group, pending_candidates)
        }).collect::<Vec<_>>(),
        "next_cursor":next_cursor,
        "observer_receipts_full":observer_receipts_full,
        "official_enabled":state.cfg.official.enabled,
        "learning_model":learning_model,
        "official_connection":official_connection,
    })))
}

pub(super) async fn official_group_update_settings(
    State(state): State<AppState>,
    Path(group): Path<String>,
    Json(input): Json<OfficialGroupSettingsUpdate>,
) -> Result<Json<Value>, super::ApiError> {
    validate_openid(&group, "group_openid")?;
    if input.learning_enabled.is_none() && input.moderation_enabled.is_none() {
        return Err(super::ApiError::bad("请至少指定一个群功能开关"));
    }
    if !state.store.official_group_seen(&group)? {
        return Err(super::ApiError::new(
            StatusCode::NOT_FOUND,
            "official group has not been observed",
        ));
    }
    if let Some(enabled) = input.learning_enabled {
        state
            .store
            .set_group_feature_enabled(&group, true, enabled)?;
    }
    if let Some(enabled) = input.moderation_enabled {
        state
            .store
            .set_group_feature_enabled(&group, false, enabled)?;
    }
    let settings = state
        .store
        .group_settings(&group)?
        .ok_or_else(|| super::ApiError::bad("群设置暂不可用"))?;
    Ok(Json(json!({
        "group_openid":group,
        "learning_enabled":settings.learning_enabled,
        "moderation_enabled":settings.moderation_enabled,
        "updated_at":settings.updated_at,
    })))
}

pub(super) async fn official_group_candidates(
    State(state): State<AppState>,
    Path(group): Path<String>,
    Query(query): Query<GroupPage>,
) -> Result<Json<Value>, super::ApiError> {
    validate_openid(&group, "group_openid")?;
    let candidates = state.store.learning_candidates(
        Some(&group),
        Some(CandidateStatus::Pending),
        query.limit.min(100),
        0,
    )?;
    Ok(Json(
        json!({"group_openid":group,"candidates":candidates.iter().map(candidate_json).collect::<Vec<_>>()}),
    ))
}

pub(super) async fn official_group_audit(
    State(state): State<AppState>,
    Path(group): Path<String>,
    Query(query): Query<GroupPage>,
) -> Result<Json<Value>, super::ApiError> {
    validate_openid(&group, "group_openid")?;
    let audits = state
        .store
        .moderation_audits(&group, query.limit.min(500))?;
    Ok(Json(
        json!({"group_openid":group,"audits":audits.iter().map(audit_json).collect::<Vec<_>>()}),
    ))
}

pub(super) async fn all_learning_candidates(
    State(state): State<AppState>,
    Query(query): Query<CandidateQuery>,
) -> Result<Json<Value>, super::ApiError> {
    if query.offset > 100_000 {
        return Err(super::ApiError::bad("candidate offset is outside limits"));
    }
    if let Some(group) = &query.group {
        validate_openid(group, "group_openid")?;
    }
    let candidates = state.store.learning_candidates(
        query.group.as_deref(),
        query.status,
        query.limit.min(500),
        query.offset,
    )?;
    Ok(Json(
        json!({"candidates":candidates.iter().map(candidate_json).collect::<Vec<_>>()}),
    ))
}

pub(super) async fn edit_learning_candidate(
    State(state): State<AppState>,
    Path(id): Path<i64>,
    Json(input): Json<CandidateUpdate>,
) -> Result<Json<Value>, super::ApiError> {
    if id <= 0
        || input.version <= 0
        || input.question.trim().is_empty()
        || input.question.chars().count() > 1000
        || input.answer.trim().is_empty()
        || input.answer.chars().count() > 2000
    {
        return Err(super::ApiError::bad("candidate update fields are invalid"));
    }
    let updated = state
        .store
        .edit_pending_candidate(id, input.version, &input.question, &input.answer)
        .map_err(map_candidate_error)?;
    if !updated {
        return Err(super::ApiError::new(
            StatusCode::CONFLICT,
            "candidate is no longer pending or its version changed",
        ));
    }
    Ok(Json(json!({"updated":true,"version":input.version + 1})))
}

pub(super) async fn delete_learning_candidate(
    State(state): State<AppState>,
    Path(id): Path<i64>,
) -> Result<Json<Value>, super::ApiError> {
    if id <= 0 {
        return Err(super::ApiError::bad("candidate id must be positive"));
    }
    if !state.store.delete_learning_candidate(id)? {
        return Err(super::ApiError::new(
            StatusCode::NOT_FOUND,
            "learning candidate not found",
        ));
    }
    Ok(Json(json!({"deleted":true})))
}

pub(super) async fn erase_learning_member(
    State(state): State<AppState>,
    Path((group, member)): Path<(String, String)>,
    Json(input): Json<ErasureRequest>,
) -> Result<Json<Value>, super::ApiError> {
    validate_openid(&group, "group_openid")?;
    validate_openid(&member, "member_openid")?;
    if !input.confirm {
        return Err(super::ApiError::bad("member erasure requires confirm=true"));
    }
    let stats = state.engine.erase_learning_member(&group, &member)?;
    Ok(Json(json!({
        "ok":true,
        "deleted_candidates":stats.deleted_candidates,
        "deleted_knowledge":stats.deleted_knowledge,
        "deleted_sources":stats.deleted_sources,
    })))
}

pub(super) async fn official_group_join_requests(
    State(state): State<AppState>,
    Path(group): Path<String>,
    Query(query): Query<GroupJoinPageInput>,
) -> Result<Json<Value>, super::ApiError> {
    validate_openid(&group, "group_openid")?;
    if query.cursor.as_ref().is_some_and(|value| {
        value.is_empty() || value.len() > 512 || value.chars().any(char::is_control)
    }) {
        return Err(super::ApiError::bad("join request pagination is invalid"));
    }
    if !state.store.official_group_seen(&group)? {
        return Err(super::ApiError::new(
            StatusCode::NOT_FOUND,
            "official group has not been observed",
        ));
    }
    if !state.cfg.official.enabled {
        return Ok(Json(
            json!({"group_openid":group,"capability":"unavailable","items":[],"next_cursor":null,"checked_at":null,"platform_error_code":null}),
        ));
    }
    let cached_state = state
        .store
        .group_settings(&group)?
        .map(|settings| group_capabilities(&settings))
        .unwrap_or_default();
    let cached_capability = cached_join_capability(&cached_state);
    if let Some(status @ ("whitelist_unavailable" | "unavailable")) = cached_capability {
        return Ok(Json(json!({
            "capability":status,"items":[],"next_cursor":null,
            "checked_at":cached_state["join_requests_checked_at"].as_i64(),
            "platform_error_code":cached_state["join_requests_error_code"].as_i64(),
            "cached":true,
        })));
    }
    let panel_identity = hex::encode(state.admin_hash.as_bytes());
    if !state.store.claim_cooldown(
        &format!("qq-join:{group}"),
        &panel_identity,
        PANEL_JOIN_REQUEST_COOLDOWN_SECS,
    )? {
        return if let Some("available") = cached_capability {
            Ok(Json(json!({
                "group_openid":group,"capability":"available","items":[],"next_cursor":null,
                "checked_at":cached_state["join_requests_checked_at"].as_i64(),
                "platform_error_code":null,"cached":true,"rate_limited":true,
            })))
        } else {
            Err(super::ApiError::new(
                StatusCode::TOO_MANY_REQUESTS,
                "join request reads are rate limited",
            ))
        };
    }
    let api = state.engine.official_api().await.map_err(|_| {
        super::ApiError::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "QQ group API is unavailable",
        )
    })?;
    let response = match api
        .list_join_requests(&group, query.cursor.as_deref(), 50)
        .await
    {
        Ok(value) => value,
        Err(error) => {
            let platform_error = api_error(&error);
            if let Some(error) =
                platform_error.filter(|error| error.kind == OfficialApiErrorKind::RateLimited)
            {
                return Ok(Json(json!({
                    "group_openid":group,
                    "capability":cached_capability.unwrap_or("unknown"),
                    "items":[],"next_cursor":null,
                    "checked_at":cached_capability.and_then(|_| cached_state["join_requests_checked_at"].as_i64()),
                    "platform_error_code":cached_capability.and_then(|_| cached_state["join_requests_error_code"].as_i64()),
                    "cached":cached_capability.is_some(),
                    "rate_limited":true,
                    "retry_after_seconds":error.retry_after_seconds,
                })));
            }
            let capability = platform_error
                .map(|error| match error.kind {
                    OfficialApiErrorKind::WhitelistUnavailable => Some("whitelist_unavailable"),
                    OfficialApiErrorKind::PermissionDenied
                    | OfficialApiErrorKind::PermissionDisabled => Some("unavailable"),
                    _ => None,
                })
                .flatten();
            let checked_at = crate::types::now();
            let platform_error_code = platform_error.and_then(|error| error.business_code);
            if let Some(capability) = capability {
                state.store.set_group_join_capability(
                    &group,
                    capability,
                    checked_at,
                    platform_error_code,
                )?;
            }
            return Ok(Json(json!({
                "group_openid":group,"capability":capability.unwrap_or("unknown"),"items":[],"next_cursor":null,
                "platform_error_code":platform_error_code,
                "checked_at":checked_at,
            })));
        }
    };
    let checked_at = crate::types::now();
    state
        .store
        .set_group_join_capability(&group, "available", checked_at, None)?;
    let items = response
        .list
        .into_iter()
        .map(|item| GroupJoinPageItem {
            member_openid: item.member_openid,
            request_id: item.join_request_id,
            created_at: item.apply_at.and_then(|value| {
                chrono::DateTime::parse_from_rfc3339(&value)
                    .ok()
                    .map(|time| time.timestamp())
            }),
        })
        .collect();
    Ok(Json(json!(GroupJoinPage {
        group_openid: group,
        items,
        next_cursor: if response.next_cursor.is_empty() {
            None
        } else {
            Some(response.next_cursor)
        },
        capability: "available".into(),
        checked_at: Some(checked_at),
        platform_error_code: None,
    })))
}

fn group_capabilities(settings: &StoredGroupSettings) -> Value {
    serde_json::from_str(&settings.capability_json).unwrap_or_else(|_| json!({"status":"unknown"}))
}

const JOIN_REQUEST_CAPABILITY_CACHE_SECS: i64 = 5 * 60;
const JOIN_REQUEST_WHITELIST_CACHE_SECS: i64 = 60 * 60;

fn cached_join_capability(settings: &Value) -> Option<&'static str> {
    let ttl = match settings["join_requests"].as_str()? {
        "available" | "unavailable" => JOIN_REQUEST_CAPABILITY_CACHE_SECS,
        "whitelist_unavailable" => JOIN_REQUEST_WHITELIST_CACHE_SECS,
        _ => return None,
    };
    let checked_at = settings["join_requests_checked_at"].as_i64()?;
    if !(0..ttl).contains(&crate::types::now().saturating_sub(checked_at)) {
        return None;
    }
    match settings["join_requests"].as_str()? {
        "available" => Some("available"),
        "unavailable" => Some("unavailable"),
        "whitelist_unavailable" => Some("whitelist_unavailable"),
        _ => None,
    }
}

fn group_json(settings: StoredGroupSettings, pending_candidates: usize) -> Value {
    let capabilities = group_capabilities(&settings);
    json!({
        "group_openid":settings.group_openid,
        "learning_enabled":settings.learning_enabled,
        "moderation_enabled":settings.moderation_enabled,
        "last_full_message_at":settings.last_full_message_at,
        "recv_mode":settings.recv_mode,
        "capabilities":capabilities,
        "updated_at":settings.updated_at,
        "pending_candidates":pending_candidates,
        "full_message_observed":settings.recv_mode.as_deref()==Some("observed_full_event"),
    })
}

fn candidate_json(candidate: &LearningCandidate) -> Value {
    json!({
        "id":candidate.id,
        "group_openid":candidate.group_openid,
        "question":candidate.question,
        "answer":candidate.answer,
        "status":candidate.status,
        "version":candidate.version,
        "created_at":candidate.created_at,
        "expires_at":candidate.expires_at,
        "reviewed_at":candidate.reviewed_at,
    })
}

fn audit_json(audit: &ModerationAudit) -> Value {
    json!({
        "id":audit.id,
        "group_openid":audit.group_openid,
        "operator_openid":audit.operator_openid,
        "operator_role":audit.operator_role,
        "action":audit.action,
        "target_id":audit.target_id,
        "request_id":audit.request_id,
        "command_message_id":audit.command_message_id,
        "result":audit.result,
        "platform_error_code":audit.platform_error_code,
        "mute_minutes":audit.mute_minutes,
        "created_at":audit.created_at,
    })
}

fn validate_openid(value: &str, field: &str) -> Result<(), super::ApiError> {
    if value.is_empty()
        || value.len() > 256
        || value
            .chars()
            .any(|ch| ch.is_whitespace() || ch.is_control())
    {
        return Err(super::ApiError::bad(&format!("invalid {field}")));
    }
    Ok(())
}

fn map_candidate_error(error: anyhow::Error) -> super::ApiError {
    let message = error.to_string();
    if message.contains("duplicate") {
        super::ApiError::new(
            StatusCode::CONFLICT,
            "candidate question conflicts with another approved or pending question",
        )
    } else if message.contains("outside allowed bounds") {
        super::ApiError::bad("candidate update is outside allowed bounds")
    } else {
        super::ApiError::from(error)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cached_join_capability_only_recognizes_documented_states() {
        let now = crate::types::now();
        assert_eq!(
            cached_join_capability(
                &json!({"join_requests":"whitelist_unavailable", "join_requests_checked_at":now})
            ),
            Some("whitelist_unavailable")
        );
        assert_eq!(
            cached_join_capability(
                &json!({"join_requests":"available", "join_requests_checked_at":now})
            ),
            Some("available")
        );
        assert_eq!(
            cached_join_capability(
                &json!({"join_requests":"unavailable", "join_requests_checked_at":now})
            ),
            Some("unavailable")
        );
        assert_eq!(
            cached_join_capability(
                &json!({"join_requests":"unexpected", "join_requests_checked_at":now})
            ),
            None
        );
        assert_eq!(cached_join_capability(&Value::Null), None);
        assert_eq!(
            cached_join_capability(
                &json!({"join_requests":"available", "join_requests_checked_at":now - 301})
            ),
            None
        );
        assert_eq!(
            cached_join_capability(
                &json!({"join_requests":"whitelist_unavailable", "join_requests_checked_at":now - 3601})
            ),
            None
        );
    }

    #[test]
    fn candidate_panel_view_omits_member_and_message_identifiers() {
        let candidate = LearningCandidate {
            id: 1,
            group_openid: "group-secret".into(),
            questioner_openid: "questioner-secret".into(),
            question: "question".into(),
            answer: "answer".into(),
            question_message_id: "question-message-secret".into(),
            answer_message_ids: vec!["answer-message-secret".into()],
            answerer_openids: vec!["answerer-secret".into()],
            status: CandidateStatus::Pending,
            version: 1,
            created_at: 1,
            expires_at: 2,
            reviewed_at: None,
            reviewer_openid: Some("reviewer-secret".into()),
            reviewer_message_id: Some("review-message-secret".into()),
            rejection_reason: Some("internal reason".into()),
        };

        let panel_view = candidate_json(&candidate);
        for field in [
            "questioner_openid",
            "question_message_id",
            "answer_message_ids",
            "answerer_openids",
            "reviewer_openid",
            "reviewer_message_id",
            "rejection_reason",
        ] {
            assert!(panel_view.get(field).is_none(), "unexpected field {field}");
        }
        assert_eq!(panel_view["question"], "question");
        assert_eq!(panel_view["answer"], "answer");
        assert_eq!(panel_view["group_openid"], "group-secret");
        assert_eq!(panel_view["status"], "pending");
    }
}
