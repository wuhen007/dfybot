use super::Engine;
use crate::{
    adapters::official_api::{
        self, GroupCapabilityStatus, JoinRequestDecision, JoinRequestOperation, JoinRequestPage,
        MemberMuteChange, MuteOperation, OfficialApiError, OfficialApiErrorKind, OfficialGroupApi,
    },
    moderation::{self, DfybotCommand, ModerationAction},
    store::ModerationAudit,
    types::{GroupRole, OfficialGroupEvent, now},
};
use anyhow::{Context, Result};
use serde_json::{Value, json};

const CONFIRMATION_TTL_SECS: i64 = 120;
const TARGET_ROLE_MAX_AGE_SECS: i64 = 10 * 60;
const MAX_AUDIT_TARGET_LEN: usize = 256;
const MAX_RATE_LIMIT_GROUPS: usize = 512;
const GROUP_CAPABILITY_TTL_SECS: i64 = 5 * 60;
const WHITELIST_CAPABILITY_TTL_SECS: i64 = 60 * 60;
const GROUP_JOIN_PAGE_SIZE: usize = 20;
const MAX_JOIN_REQUEST_REPLY_CHARS: usize = 5 * 340;
const CONFIRMATION_UNAVAILABLE: &str = "确认码无效、已过期或不属于当前操作者。";
const CONFIRMATION_CORRUPTED: &str = "确认记录无效，已拒绝执行。";

#[derive(Debug)]
struct ModerationDenied(&'static str);

impl std::fmt::Display for ModerationDenied {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.0)
    }
}

impl std::error::Error for ModerationDenied {}

enum TargetValidationError {
    Rejected(&'static str),
    Operational(anyhow::Error),
}

fn is_whitelist_error(error: &anyhow::Error) -> bool {
    official_api::api_error(error)
        .is_some_and(|value| value.kind == OfficialApiErrorKind::WhitelistUnavailable)
}

fn bounded_value(value: &Value, max_chars: usize) -> Option<&str> {
    value.as_str().filter(|text| valid_token(text, max_chars))
}

fn valid_token(text: &str, max_chars: usize) -> bool {
    !text.is_empty()
        && text.chars().count() <= max_chars
        && !text.chars().any(|ch| ch.is_control() || ch.is_whitespace())
}

fn render_join_request_page(page: &JoinRequestPage) -> Option<String> {
    if !page.next_cursor.is_empty() && !valid_token(&page.next_cursor, moderation::MAX_CURSOR_CHARS)
    {
        return None;
    }
    let mut text = if page.list.is_empty() {
        "当前没有待处理的入群申请。".to_owned()
    } else {
        format!(
            "入群申请（{} 项；每行依次为成员 OpenID、申请 ID）：",
            page.list.len()
        )
    };
    for row in &page.list {
        if !valid_token(&row.join_request_id, moderation::MAX_JOIN_REQUEST_ID_CHARS)
            || !valid_token(&row.member_openid, moderation::MAX_IDENTIFIER_CHARS)
        {
            return None;
        }
        text.push('\n');
        text.push_str(&row.member_openid);
        text.push(' ');
        text.push_str(&row.join_request_id);
    }
    if !page.next_cursor.is_empty() {
        text.push_str("\n下一页：/dfybot 入群申请 ");
        text.push_str(&page.next_cursor);
    }
    (text.chars().count() <= MAX_JOIN_REQUEST_REPLY_CHARS).then_some(text)
}

fn confirmation_summary(
    group: &str,
    action: ModerationAction,
    target: &str,
    parameters: &Value,
    nonce: &str,
) -> String {
    let operation = match action {
        ModerationAction::Mute => format!(
            "禁言 {} 分钟",
            parameters["minutes"].as_u64().unwrap_or_default()
        ),
        ModerationAction::Remove => "移除群成员".into(),
        ModerationAction::ApproveJoin => format!(
            "通过入群申请 {}",
            parameters["request_id"].as_str().unwrap_or_default()
        ),
        ModerationAction::RejectJoin => format!(
            "拒绝入群申请 {}",
            parameters["request_id"].as_str().unwrap_or_default()
        ),
        _ => unreachable!("only high-risk actions have a confirmation summary"),
    };
    format!(
        "请先核对下方操作。同一操作者可在 2 分钟内确认或取消：\n/dfybot 确认 {nonce}\n/dfybot 取消 {nonce}\n群：{group}\n成员：{target}\n动作：{operation}"
    )
}

fn proposal_mute_minutes(action: ModerationAction, parameters: &Value) -> Option<u32> {
    if action != ModerationAction::Mute {
        return None;
    }
    let minutes = u32::try_from(parameters.get("minutes")?.as_u64()?).ok()?;
    (1..=moderation::MAX_MUTE_MINUTES)
        .contains(&minutes)
        .then_some(minutes)
}

fn whitelist_error() -> anyhow::Error {
    anyhow::Error::new(OfficialApiError {
        kind: OfficialApiErrorKind::WhitelistUnavailable,
        http_status: None,
        business_code: Some(11253),
        retry_after_seconds: None,
    })
}

fn cached_join_request_error(state: &Value, now_at: i64) -> Option<anyhow::Error> {
    let status = state["join_requests"].as_str()?;
    let ttl = match status {
        "whitelist_unavailable" => WHITELIST_CAPABILITY_TTL_SECS,
        "unavailable" => GROUP_CAPABILITY_TTL_SECS,
        _ => return None,
    };
    if !in_capability_cache(&state["join_requests_checked_at"], now_at, ttl) {
        return None;
    }
    if status == "whitelist_unavailable" {
        return Some(whitelist_error());
    }
    let business_code = state["join_requests_error_code"].as_i64();
    let kind = match business_code {
        Some(40103011 | 40103012) => OfficialApiErrorKind::PermissionDisabled,
        _ => OfficialApiErrorKind::PermissionDenied,
    };
    Some(anyhow::Error::new(OfficialApiError {
        kind,
        http_status: None,
        business_code,
        retry_after_seconds: None,
    }))
}

fn join_request_cache_status(response: &Result<JoinRequestPage>) -> Option<&'static str> {
    match response {
        Ok(_) => Some("available"),
        Err(error) if is_whitelist_error(error) => Some("whitelist_unavailable"),
        Err(error)
            if official_api::api_error(error).is_some_and(|error| {
                matches!(
                    error.kind,
                    OfficialApiErrorKind::PermissionDenied
                        | OfficialApiErrorKind::PermissionDisabled
                )
            }) =>
        {
            Some("unavailable")
        }
        Err(_) => None,
    }
}

fn in_capability_cache(checked_at: &Value, now_at: i64, ttl: i64) -> bool {
    checked_at
        .as_i64()
        .is_some_and(|at| (0..ttl).contains(&now_at.saturating_sub(at)))
}

pub(super) fn cached_bot_state(state: &Value, now_at: i64) -> bool {
    let ttl = match state["status"].as_str() {
        Some("available") => GROUP_CAPABILITY_TTL_SECS,
        Some("whitelist_unavailable") => WHITELIST_CAPABILITY_TTL_SECS,
        _ => return false,
    };
    in_capability_cache(&state["checked_at"], now_at, ttl)
}

fn cached_bot_openid(state: &Value, now_at: i64) -> Option<String> {
    if state["status"].as_str() != Some("available") || !cached_bot_state(state, now_at) {
        return None;
    }
    bounded_value(&state["member_openid"], moderation::MAX_IDENTIFIER_CHARS).map(str::to_owned)
}

impl Engine {
    async fn read_join_page(
        &self,
        api: &OfficialGroupApi,
        group: &str,
        cursor: Option<&str>,
        limit: usize,
    ) -> Result<JoinRequestPage> {
        let state = self.qq_group_capability(group)?;
        if let Some(error) = cached_join_request_error(&state, now()) {
            return Err(error);
        }
        let response = api.list_join_requests(group, cursor, limit).await;
        let status = join_request_cache_status(&response);
        if let Some(status) = status {
            let code = response
                .as_ref()
                .err()
                .and_then(official_api::api_error)
                .and_then(|error| error.business_code);
            self.store
                .set_group_join_capability(group, status, now(), code)?;
        }
        response
    }

    pub(super) async fn claim_group_command_rate(
        &self,
        event: &OfficialGroupEvent,
        kind: moderation::RateLimitKind,
    ) -> Option<moderation::RateLimitDecision> {
        let at = now();
        let mut rates = self.moderation_rates.lock().await;
        if rates.len() >= MAX_RATE_LIMIT_GROUPS && !rates.contains_key(&event.group_openid) {
            rates.retain(|_, state| !state.is_idle(at));
            if rates.len() >= MAX_RATE_LIMIT_GROUPS {
                return None;
            }
        }
        Some(
            rates
                .entry(event.group_openid.clone())
                .or_default()
                .check_and_record(kind, &event.member_openid, at),
        )
    }

    async fn enforce_moderation_rate(
        &self,
        event: &OfficialGroupEvent,
        action: ModerationAction,
        kind: moderation::RateLimitKind,
        mute_minutes: Option<u32>,
    ) -> Result<bool> {
        let (result, message) = match self.claim_group_command_rate(event, kind).await {
            Some(decision) if decision.allowed => return Ok(true),
            Some(decision) => (
                "rate_limited",
                format!(
                    "操作过于频繁，请 {} 秒后重试。",
                    decision.retry_after_seconds
                ),
            ),
            None => ("rate_state_full", "群管理限流状态已满，请稍后重试。".into()),
        };
        self.deny_moderation_with_mute(
            event,
            action.as_str(),
            "",
            None,
            result,
            &message,
            mute_minutes,
        )
        .await?;
        Ok(false)
    }

    pub(super) async fn handle_moderation_command(
        &self,
        event: &OfficialGroupEvent,
        command: DfybotCommand,
    ) -> Result<()> {
        let action = command.action();
        let mute_minutes = match &command {
            DfybotCommand::Mute { minutes, .. } => Some(*minutes),
            _ => None,
        };
        let permitted = match &command {
            DfybotCommand::Confirm { .. } | DfybotCommand::Cancel { .. } => {
                matches!(event.role, GroupRole::Owner | GroupRole::Admin)
            }
            _ => moderation::authorize(event.role, &command).is_ok(),
        };
        if !permitted {
            return self
                .deny_moderation_with_mute(
                    event,
                    action.as_str(),
                    "",
                    None,
                    "denied_role",
                    "你的群角色不能执行这个命令。",
                    mute_minutes,
                )
                .await;
        }

        if needs_moderation_enabled(&command) && !self.moderation_enabled(&event.group_openid)? {
            return self
                .deny_moderation_with_mute(
                    event,
                    action.as_str(),
                    "",
                    None,
                    "denied_disabled",
                    "本群群管功能当前已关闭。",
                    mute_minutes,
                )
                .await;
        }
        if needs_moderation_enabled(&command)
            && command.is_write()
            && self.settings.lock().await.dry_run
        {
            self.audit_moderation(
                event,
                action.as_str(),
                "",
                None,
                "dry_run",
                None,
                mute_minutes,
            )?;
            return Ok(());
        }

        if let Some(kind) = command.rate_limit_kind() {
            let safety_action = matches!(
                &command,
                DfybotCommand::SetModeration { enabled: false } | DfybotCommand::Cancel { .. }
            );
            if !safety_action
                && !self
                    .enforce_moderation_rate(event, action, kind, mute_minutes)
                    .await?
            {
                return Ok(());
            }
        }

        match command {
            DfybotCommand::Help => self.help(event).await,
            DfybotCommand::SetModeration { enabled } => {
                self.set_group_moderation(event, enabled).await
            }
            DfybotCommand::SetLearning { .. }
            | DfybotCommand::KnowledgePending
            | DfybotCommand::KnowledgePreview { .. }
            | DfybotCommand::KnowledgeConfirm { .. }
            | DfybotCommand::KnowledgeReject { .. } => {
                anyhow::bail!("learning commands must be dispatched to the learning handler")
            }
            DfybotCommand::Recall { message_id } => self.recall_message(event, &message_id).await,
            DfybotCommand::Mute {
                member_openid,
                minutes,
            } => {
                self.propose_moderation(
                    event,
                    ModerationAction::Mute,
                    json!({"member_openid":member_openid,"minutes":minutes}),
                )
                .await
            }
            DfybotCommand::Remove { member_openid } => {
                self.propose_moderation(
                    event,
                    ModerationAction::Remove,
                    json!({"member_openid":member_openid}),
                )
                .await
            }
            DfybotCommand::ApproveJoin {
                member_openid,
                request_id,
                cursor,
            } => {
                self.propose_moderation(
                    event,
                    ModerationAction::ApproveJoin,
                    json!({"member_openid":member_openid,"request_id":request_id,"cursor":cursor}),
                )
                .await
            }
            DfybotCommand::RejectJoin {
                member_openid,
                request_id,
                cursor,
            } => {
                self.propose_moderation(
                    event,
                    ModerationAction::RejectJoin,
                    json!({"member_openid":member_openid,"request_id":request_id,"cursor":cursor}),
                )
                .await
            }
            DfybotCommand::Unmute { member_openid } => {
                self.execute_unmute(event, &member_openid).await
            }
            DfybotCommand::JoinRequests { cursor } => {
                self.list_join_requests(event, cursor.as_deref()).await
            }
            DfybotCommand::Confirm { code } => self.confirm_moderation(event, &code).await,
            DfybotCommand::Cancel { code } => self.cancel_moderation(event, &code).await,
        }
    }

    async fn help(&self, event: &OfficialGroupEvent) -> Result<()> {
        self.reply_group(event, concat!(
            "命令（均以 /dfybot 开头）：学习 开启|关闭；知识待审；知识预览 <id>；知识确认|知识拒绝 <id> <code>。\n",
            "群管 开启|关闭；撤回 <消息id>；禁言 <成员openid> <分钟>；解禁 <成员openid>；移除 <成员openid>；",
            "入群申请 [cursor]；入群通过|入群拒绝 <成员openid> <申请id> [cursor]（后续页填查询该页时的游标）。\n",
            "高风险操作先提出，再用 /dfybot 确认 <code> 执行或 /dfybot 取消 <code> 取消。"
        ).into()).await
    }

    fn moderation_enabled(&self, group: &str) -> Result<bool> {
        Ok(self
            .store
            .group_settings(group)?
            .is_some_and(|settings| settings.moderation_enabled))
    }

    async fn set_group_moderation(&self, event: &OfficialGroupEvent, enabled: bool) -> Result<()> {
        self.store
            .set_group_feature_enabled(&event.group_openid, false, enabled)?;
        self.audit_moderation(
            event,
            "set_moderation",
            if enabled { "enabled" } else { "disabled" },
            None,
            "success",
            None,
            None,
        )?;
        self.reply_group(
            event,
            if enabled {
                "群管功能已开启。"
            } else {
                "群管功能已关闭。"
            }
            .into(),
        )
        .await
    }

    async fn official_admin_api(&self, group: &str) -> Result<(OfficialGroupApi, Option<String>)> {
        let api = self.official_api().await?;
        // bot_state is a whitelist-only capability. The current command's
        // member_role authorizes the human operator, while each concrete
        // moderation API independently enforces the Bot's platform role and
        // switches. Use a fresh cached Bot ID for extra self-target checks
        // when available, but do not block other endpoints on bot_state.
        let bot = cached_bot_openid(&self.qq_group_capability(group)?, now());
        Ok((api, bot))
    }

    fn qq_group_capability(&self, group: &str) -> Result<Value> {
        Ok(self.store.group_settings(group)?.map_or_else(
            || json!({}),
            |settings| {
                serde_json::from_str(&settings.capability_json).unwrap_or_else(|_| json!({}))
            },
        ))
    }

    async fn deny_moderation(
        &self,
        event: &OfficialGroupEvent,
        action: &str,
        target: &str,
        request_id: Option<String>,
        result: &str,
        message: &str,
    ) -> Result<()> {
        self.deny_moderation_with_mute(event, action, target, request_id, result, message, None)
            .await
    }

    async fn deny_moderation_with_mute(
        &self,
        event: &OfficialGroupEvent,
        action: &str,
        target: &str,
        request_id: Option<String>,
        result: &str,
        message: &str,
        mute_minutes: Option<u32>,
    ) -> Result<()> {
        self.audit_moderation(
            event,
            action,
            target,
            request_id,
            result,
            None,
            mute_minutes,
        )?;
        self.reply_group(event, message.to_owned()).await
    }

    /// Refreshes the persisted flat capability snapshot. Store merges this
    /// object with existing group fields so join-request state is preserved.
    pub(super) async fn refresh_qq_group_capability(
        &self,
        group: &str,
        api: &OfficialGroupApi,
    ) -> Result<Value> {
        let snapshot = match api.group_capability(group).await {
            Ok(capability) if capability.status == GroupCapabilityStatus::WhitelistUnavailable => {
                json!({"status":"whitelist_unavailable", "checked_at":now(), "error_code":11253})
            }
            Ok(capability) => {
                let bot = capability.bot_state.context("QQ bot state was missing")?;
                json!({
                    "status":"available", "checked_at":now(),
                    "member_openid":bot.member_openid, "member_role":bot.member_role,
                    "recv_msg_setting":bot.recv_msg_setting, "allow_proactive_msg":bot.allow_proactive_msg,
                    "joined_at":bot.joined_at,
                })
            }
            Err(error) if is_whitelist_error(&error) => {
                json!({"status":"whitelist_unavailable", "checked_at":now(), "error_code":11253})
            }
            Err(error) => return Err(error),
        };
        self.store.update_group_qq_capability(group, &snapshot)?;
        Ok(snapshot)
    }

    async fn recall_message(&self, event: &OfficialGroupEvent, message_id: &str) -> Result<()> {
        let Some((_member, role, created_at)) = self
            .store
            .official_group_message(&event.group_openid, message_id)?
        else {
            return self
                .deny_moderation(
                    event,
                    "recall",
                    message_id,
                    None,
                    "denied_missing_target",
                    "消息不在最近可撤回账本中。",
                )
                .await;
        };
        let deny_expired = || {
            self.deny_moderation(
                event,
                "recall",
                message_id,
                None,
                "denied_expired",
                "消息已超过两分钟撤回窗口。",
            )
        };
        if !moderation::validate_recall_age(now(), created_at) {
            return deny_expired().await;
        }
        let api = match self.official_api().await {
            Ok(api) => api,
            Err(error) => {
                return self
                    .reply_api_failure(event, "recall", message_id, None, error, None)
                    .await;
            }
        };
        if role != "bot" && role != "member" {
            return self
                .deny_moderation(
                    event,
                    "recall",
                    message_id,
                    None,
                    "denied_target_role",
                    "机器人只能撤回自身或普通成员发送的消息。",
                )
                .await;
        }
        if !moderation::validate_recall_age(now(), created_at) {
            return deny_expired().await;
        }
        let result = api.recall(&event.group_openid, message_id).await;
        match result {
            Ok(_) => {
                self.audit_moderation(event, "recall", message_id, None, "success", None, None)?;
                self.reply_group(event, "已撤回该消息。".into()).await
            }
            Err(error) => {
                self.reply_api_failure(event, "recall", message_id, None, error, None)
                    .await
            }
        }
    }

    async fn list_join_requests(
        &self,
        event: &OfficialGroupEvent,
        cursor: Option<&str>,
    ) -> Result<()> {
        if cursor.is_some_and(|value| !valid_token(value, moderation::MAX_CURSOR_CHARS)) {
            return self
                .deny_moderation(
                    event,
                    "join_requests",
                    "",
                    None,
                    "invalid_cursor",
                    "分页游标无效或过长。",
                )
                .await;
        }
        // The platform endpoint performs the Bot-admin authorization itself;
        // bot_state is an optional whitelist capability used by write actions.
        let api = match self.official_api().await {
            Ok(value) => value,
            Err(error) => {
                return self
                    .reply_api_failure(event, "join_requests", "", None, error, None)
                    .await;
            }
        };
        // Re-fetch from the same cursor if the full page cannot be displayed.
        // Advancing the cursor of a clipped page would skip applications.
        for limit in [GROUP_JOIN_PAGE_SIZE, 1] {
            let page = match self
                .read_join_page(&api, &event.group_openid, cursor, limit)
                .await
            {
                Ok(page) => page,
                Err(error) => {
                    return self
                        .reply_api_failure(event, "join_requests", "", None, error, None)
                        .await;
                }
            };
            if let Some(reply) = render_join_request_page(&page) {
                self.audit_moderation(event, "join_requests", "", None, "success", None, None)?;
                return self.reply_group(event, reply).await;
            }
        }
        self.deny_moderation(
            event,
            "join_requests",
            "",
            None,
            "invalid_page",
            "QQ 返回的申请标识或游标无法完整显示，请在管理面板查看。",
        )
        .await
    }

    async fn propose_moderation(
        &self,
        event: &OfficialGroupEvent,
        action: ModerationAction,
        parameters: Value,
    ) -> Result<()> {
        let target = parameters["member_openid"].as_str().unwrap_or_default();
        let request_id = parameters["request_id"].as_str().map(str::to_owned);
        let mute_minutes = proposal_mute_minutes(action, &parameters);
        if let Err(error) = self
            .validate_moderation_target(event, action, &parameters)
            .await
        {
            return self
                .reply_invalid_target(event, action, target, request_id, error, mute_minutes)
                .await;
        }
        if !self.moderation_enabled(&event.group_openid)? {
            self.audit_moderation(
                event,
                action.as_str(),
                target,
                request_id,
                "denied_disabled",
                None,
                mute_minutes,
            )?;
            return self
                .reply_group(event, "本群群管功能当前已关闭。".into())
                .await;
        }
        let nonce = moderation::new_confirmation_nonce();
        let nonce_hash = moderation::hash_confirmation_nonce(&nonce).map_err(anyhow::Error::msg)?;
        let proposal = moderation::ConfirmationProposal {
            group_openid: event.group_openid.clone(),
            operator_openid: event.member_openid.clone(),
            action,
            parameters_json: serde_json::to_string(&parameters)?,
        };
        let stored = serde_json::json!({
            "proposal_hash": proposal.binding_hash(),
            "parameters": parameters
        });
        self.store.issue_confirmation(
            &nonce_hash,
            &event.group_openid,
            &event.member_openid,
            action.as_str(),
            &stored.to_string(),
            now() + CONFIRMATION_TTL_SECS,
        )?;
        self.audit_moderation(
            event,
            action.as_str(),
            target,
            request_id,
            "proposal_created",
            None,
            mute_minutes,
        )?;
        self.reply_group(
            event,
            confirmation_summary(&event.group_openid, action, target, &parameters, &nonce),
        )
        .await
    }

    async fn validate_moderation_target(
        &self,
        event: &OfficialGroupEvent,
        action: ModerationAction,
        parameters: &Value,
    ) -> std::result::Result<OfficialGroupApi, TargetValidationError> {
        let Some(target) = bounded_value(
            &parameters["member_openid"],
            moderation::MAX_IDENTIFIER_CHARS,
        ) else {
            return Err(TargetValidationError::Rejected("目标成员标识无效。"));
        };
        if target == event.member_openid {
            return Err(TargetValidationError::Rejected(
                "不能对当前操作者执行该成员操作。",
            ));
        }
        let join = match action {
            ModerationAction::Mute | ModerationAction::Remove => {
                let role = self
                    .recent_target_role(&event.group_openid, target)
                    .map_err(TargetValidationError::Operational)?;
                if role.as_deref() != Some("member") {
                    return Err(TargetValidationError::Rejected(
                        "无法从近期群消息确认目标为普通群成员，已拒绝操作。",
                    ));
                }
                if action == ModerationAction::Mute
                    && proposal_mute_minutes(action, parameters).is_none()
                {
                    return Err(TargetValidationError::Rejected("禁言时长无效。"));
                }
                None
            }
            ModerationAction::ApproveJoin | ModerationAction::RejectJoin => {
                let Some(request_id) = bounded_value(
                    &parameters["request_id"],
                    moderation::MAX_JOIN_REQUEST_ID_CHARS,
                ) else {
                    return Err(TargetValidationError::Rejected("申请编号无效。"));
                };
                let cursor = if parameters["cursor"].is_null() {
                    None
                } else {
                    Some(
                        bounded_value(&parameters["cursor"], moderation::MAX_CURSOR_CHARS)
                            .ok_or(TargetValidationError::Rejected("申请分页游标无效或过长。"))?,
                    )
                };
                Some((request_id, cursor))
            }
            _ => return Err(TargetValidationError::Rejected("不支持为该操作创建确认。")),
        };
        let (api, bot_openid) = self
            .official_admin_api(&event.group_openid)
            .await
            .map_err(TargetValidationError::Operational)?;
        if bot_openid.as_deref() == Some(target) {
            return Err(TargetValidationError::Rejected(
                "不能对机器人自身执行该成员操作。",
            ));
        }
        if let Some((request_id, cursor)) = join {
            let page = self
                .read_join_page(&api, &event.group_openid, cursor, GROUP_JOIN_PAGE_SIZE)
                .await
                .map_err(TargetValidationError::Operational)?;
            if !page
                .list
                .iter()
                .any(|row| row.member_openid == target && row.join_request_id == request_id)
            {
                return Err(TargetValidationError::Rejected(
                    "该入群申请已不存在或与命令参数不匹配。",
                ));
            }
        }
        Ok(api)
    }

    async fn reply_invalid_target(
        &self,
        event: &OfficialGroupEvent,
        action: ModerationAction,
        target: &str,
        request_id: Option<String>,
        error: TargetValidationError,
        mute_minutes: Option<u32>,
    ) -> Result<()> {
        match error {
            TargetValidationError::Rejected(message) => {
                self.audit_moderation(
                    event,
                    action.as_str(),
                    target,
                    request_id,
                    "denied_target",
                    None,
                    mute_minutes,
                )?;
                self.reply_group(event, message.into()).await
            }
            TargetValidationError::Operational(error) => {
                self.reply_api_failure(
                    event,
                    action.as_str(),
                    target,
                    request_id,
                    error,
                    mute_minutes,
                )
                .await
            }
        }
    }

    async fn confirm_moderation(&self, event: &OfficialGroupEvent, code: &str) -> Result<()> {
        let nonce_hash = match moderation::hash_confirmation_nonce(code) {
            Ok(hash) => hash,
            Err(_) => {
                return self
                    .deny_moderation(
                        event,
                        "confirm",
                        "",
                        None,
                        "invalid_confirmation",
                        CONFIRMATION_UNAVAILABLE,
                    )
                    .await;
            }
        };
        let Some(pending) = self.store.pending_confirmation(
            &nonce_hash,
            &event.group_openid,
            &event.member_openid,
        )?
        else {
            return self
                .deny_moderation(
                    event,
                    "confirm",
                    "",
                    None,
                    "invalid_confirmation",
                    CONFIRMATION_UNAVAILABLE,
                )
                .await;
        };
        let Some(action) = action_from_str(&pending.action) else {
            return self
                .deny_moderation(
                    event,
                    "confirm",
                    "",
                    None,
                    "invalid_confirmation",
                    CONFIRMATION_UNAVAILABLE,
                )
                .await;
        };
        if let Err(error) = moderation::authorize_action(event.role, action) {
            return self
                .deny_moderation(
                    event,
                    "confirm",
                    action.as_str(),
                    None,
                    "denied_role",
                    &format!("权限不足：{error}"),
                )
                .await;
        }
        let stored: Value = match serde_json::from_str(&pending.parameters_json) {
            Ok(value) => value,
            Err(_) => {
                return self
                    .deny_moderation(
                        event,
                        "confirm",
                        action.as_str(),
                        None,
                        "invalid_proposal",
                        CONFIRMATION_CORRUPTED,
                    )
                    .await;
            }
        };
        let Some(parameters) = stored.get("parameters") else {
            return self
                .deny_moderation(
                    event,
                    "confirm",
                    action.as_str(),
                    None,
                    "invalid_proposal",
                    CONFIRMATION_CORRUPTED,
                )
                .await;
        };
        let proposal = moderation::ConfirmationProposal {
            group_openid: event.group_openid.clone(),
            operator_openid: event.member_openid.clone(),
            action,
            parameters_json: serde_json::to_string(parameters)?,
        };
        if stored["proposal_hash"].as_str() != Some(proposal.binding_hash().as_str()) {
            return self
                .deny_moderation(
                    event,
                    "confirm",
                    action.as_str(),
                    None,
                    "invalid_proposal",
                    CONFIRMATION_CORRUPTED,
                )
                .await;
        }
        let target = parameters["member_openid"].as_str().unwrap_or_default();
        let request_id = parameters["request_id"].as_str().map(str::to_owned);
        let mute_minutes = proposal_mute_minutes(action, parameters);
        let api = match self
            .validate_moderation_target(event, action, parameters)
            .await
        {
            Ok(api) => api,
            Err(error) => {
                return self
                    .reply_invalid_target(event, action, target, request_id, error, mute_minutes)
                    .await;
            }
        };
        let now_at = now();
        let consumed = self.store.consume_confirmation_if_parameters_match(
            &nonce_hash,
            &event.group_openid,
            &event.member_openid,
            &pending.action,
            &pending.parameters_json,
            true,
        )?;
        if !consumed {
            self.audit_moderation(
                event,
                action.as_str(),
                target,
                request_id,
                "confirmation_not_consumed",
                None,
                mute_minutes,
            )?;
            return self
                .reply_group(
                    event,
                    "确认码已失效、已使用或状态发生变化，操作已拒绝。".into(),
                )
                .await;
        }

        let result = match action {
            ModerationAction::Mute => {
                let minutes = mute_minutes.context("validated mute duration is missing")?;
                let expires_at = chrono::DateTime::<chrono::Utc>::from_timestamp(
                    now_at + i64::from(minutes) * 60,
                    0,
                )
                .context("invalid mute expiration")?
                .to_rfc3339();
                api.set_member_restrictions(
                    &event.group_openid,
                    &[MemberMuteChange {
                        op: MuteOperation::Add,
                        member_openid: target.to_owned(),
                        mute_expire_at: Some(expires_at),
                    }],
                )
                .await
            }
            ModerationAction::Remove => {
                api.remove_members(&event.group_openid, &[target.to_owned()])
                    .await
            }
            ModerationAction::ApproveJoin | ModerationAction::RejectJoin => {
                let approve = action == ModerationAction::ApproveJoin;
                api.review_join_request(
                    &event.group_openid,
                    target,
                    &JoinRequestDecision {
                        op: if approve {
                            JoinRequestOperation::Approve
                        } else {
                            JoinRequestOperation::Decline
                        },
                        join_request_id: request_id.clone(),
                        reject_reason: None,
                        add_to_member_blacklist: None,
                    },
                )
                .await
            }
            _ => unreachable!("confirmed action checked above"),
        };
        match result {
            Ok(_) => {
                self.audit_moderation(
                    event,
                    action.as_str(),
                    target,
                    request_id,
                    "success",
                    None,
                    mute_minutes,
                )?;
                self.reply_group(event, "操作已完成。".into()).await
            }
            Err(error) => {
                let platform = official_api::api_error(&error);
                let kind = platform.map(|value| value.kind);
                let retry_after = platform.and_then(|value| value.retry_after_seconds);
                let audit_result = match kind {
                    Some(OfficialApiErrorKind::RateLimited) => {
                        rate_limited_audit_result("rate_limited_confirmation_consumed", retry_after)
                    }
                    _ => "failed_confirmation_consumed".to_owned(),
                };
                self.audit_moderation(
                    event,
                    action.as_str(),
                    target,
                    request_id,
                    &audit_result,
                    platform.and_then(|e| e.business_code),
                    mute_minutes,
                )?;
                self.reply_group(
                    event,
                    format!(
                        "{} 确认码已使用，请先核实群内的实际状态。",
                        moderation_api_failure_text(kind, retry_after),
                    ),
                )
                .await
            }
        }
    }

    async fn cancel_moderation(&self, event: &OfficialGroupEvent, code: &str) -> Result<()> {
        let nonce_hash = match moderation::hash_confirmation_nonce(code) {
            Ok(hash) => hash,
            Err(_) => {
                return self
                    .deny_moderation(
                        event,
                        "cancel",
                        "",
                        None,
                        "invalid_confirmation",
                        CONFIRMATION_UNAVAILABLE,
                    )
                    .await;
            }
        };
        let Some(pending) = self.store.pending_confirmation(
            &nonce_hash,
            &event.group_openid,
            &event.member_openid,
        )?
        else {
            return self
                .deny_moderation(
                    event,
                    "cancel",
                    "",
                    None,
                    "invalid_confirmation",
                    CONFIRMATION_UNAVAILABLE,
                )
                .await;
        };
        let Some(action) = action_from_str(&pending.action) else {
            return self
                .deny_moderation(
                    event,
                    "cancel",
                    "",
                    None,
                    "invalid_confirmation",
                    CONFIRMATION_UNAVAILABLE,
                )
                .await;
        };
        if let Err(error) = moderation::authorize_action(event.role, action) {
            return self
                .deny_moderation(
                    event,
                    "cancel",
                    action.as_str(),
                    None,
                    "denied_role",
                    &format!("权限不足：{error}"),
                )
                .await;
        }
        if !self.store.consume_confirmation_if_parameters_match(
            &nonce_hash,
            &event.group_openid,
            &event.member_openid,
            &pending.action,
            &pending.parameters_json,
            false,
        )? {
            return self
                .deny_moderation(
                    event,
                    "cancel",
                    action.as_str(),
                    None,
                    "confirmation_not_consumed",
                    CONFIRMATION_UNAVAILABLE,
                )
                .await;
        }
        self.audit_moderation(
            event,
            "cancel",
            action.as_str(),
            None,
            "success",
            None,
            None,
        )?;
        self.reply_group(event, "已取消该操作。".into()).await
    }

    async fn execute_unmute(&self, event: &OfficialGroupEvent, member: &str) -> Result<()> {
        if member == event.member_openid {
            return self
                .deny_moderation(
                    event,
                    "unmute",
                    member,
                    None,
                    "denied_target",
                    "不能对当前操作者执行解禁操作。",
                )
                .await;
        }
        if self
            .recent_target_role(&event.group_openid, member)?
            .as_deref()
            != Some("member")
        {
            return self
                .deny_moderation(
                    event,
                    "unmute",
                    member,
                    None,
                    "denied_target_role",
                    "无法从近期群消息确认目标为普通成员，已拒绝解禁。",
                )
                .await;
        }
        let (api, bot_openid) = match self.official_admin_api(&event.group_openid).await {
            Ok(value) => value,
            Err(error) => {
                return self
                    .reply_api_failure(event, "unmute", member, None, error, None)
                    .await;
            }
        };
        if bot_openid.as_deref() == Some(member) {
            return self
                .deny_moderation(
                    event,
                    "unmute",
                    member,
                    None,
                    "denied_target",
                    "不能对机器人自身执行解禁。",
                )
                .await;
        }
        let response = api
            .set_member_restrictions(
                &event.group_openid,
                &[MemberMuteChange {
                    op: MuteOperation::Del,
                    member_openid: member.to_owned(),
                    mute_expire_at: None,
                }],
            )
            .await;
        match response {
            Ok(_) => {
                self.audit_moderation(event, "unmute", member, None, "success", None, None)?;
                self.reply_group(event, "已解除禁言。".into()).await
            }
            Err(error) => {
                self.reply_api_failure(event, "unmute", member, None, error, None)
                    .await
            }
        }
    }

    fn recent_target_role(&self, group: &str, member: &str) -> Result<Option<String>> {
        self.store.official_group_member_role_recent(
            group,
            member,
            now() - TARGET_ROLE_MAX_AGE_SECS,
        )
    }

    async fn reply_api_failure(
        &self,
        event: &OfficialGroupEvent,
        action: &str,
        target: &str,
        request_id: Option<String>,
        error: anyhow::Error,
        mute_minutes: Option<u32>,
    ) -> Result<()> {
        if let Some(denied) = error.downcast_ref::<ModerationDenied>() {
            self.audit_moderation(
                event,
                action,
                target,
                request_id,
                "denied_bot_capability",
                None,
                mute_minutes,
            )?;
            return self.reply_group(event, denied.to_string()).await;
        }
        let structured = official_api::api_error(&error);
        let code = structured.and_then(|value| value.business_code);
        let kind = structured.map(|value| value.kind);
        let retry_after = structured.and_then(|value| value.retry_after_seconds);
        let audit_result = match kind {
            Some(OfficialApiErrorKind::RateLimited) => {
                rate_limited_audit_result("rate_limited", retry_after)
            }
            _ => "failed".to_owned(),
        };
        self.audit_moderation(
            event,
            action,
            target,
            request_id,
            &audit_result,
            code,
            mute_minutes,
        )?;
        self.reply_group(event, moderation_api_failure_text(kind, retry_after))
            .await
    }

    fn audit_moderation(
        &self,
        event: &OfficialGroupEvent,
        action: &str,
        target: &str,
        request_id: Option<String>,
        result: &str,
        error_code: Option<i64>,
        mute_minutes: Option<u32>,
    ) -> Result<()> {
        self.store.add_moderation_audit(&ModerationAudit {
            id: 0,
            group_openid: event.group_openid.clone(),
            operator_openid: event.member_openid.clone(),
            operator_role: group_role_name(event.role).into(),
            action: action.chars().take(64).collect(),
            target_id: target.chars().take(MAX_AUDIT_TARGET_LEN).collect(),
            request_id: request_id.map(|value| value.chars().take(MAX_AUDIT_TARGET_LEN).collect()),
            command_message_id: event
                .message_id
                .chars()
                .take(MAX_AUDIT_TARGET_LEN)
                .collect(),
            result: result.into(),
            platform_error_code: error_code,
            mute_minutes,
            created_at: now(),
        })?;
        Ok(())
    }
}

fn needs_moderation_enabled(command: &DfybotCommand) -> bool {
    matches!(
        command,
        DfybotCommand::Recall { .. }
            | DfybotCommand::Mute { .. }
            | DfybotCommand::Unmute { .. }
            | DfybotCommand::Remove { .. }
            | DfybotCommand::JoinRequests { .. }
            | DfybotCommand::ApproveJoin { .. }
            | DfybotCommand::RejectJoin { .. }
            | DfybotCommand::Confirm { .. }
    )
}

fn action_from_str(action: &str) -> Option<ModerationAction> {
    match action {
        "mute" => Some(ModerationAction::Mute),
        "remove" => Some(ModerationAction::Remove),
        "approve_join" => Some(ModerationAction::ApproveJoin),
        "reject_join" => Some(ModerationAction::RejectJoin),
        _ => None,
    }
}

fn rate_limited_audit_result(prefix: &str, retry_after_seconds: Option<u64>) -> String {
    match retry_after_seconds {
        Some(seconds) => format!("{prefix}_{seconds}s"),
        None => prefix.to_owned(),
    }
}

fn moderation_api_failure_text(
    kind: Option<OfficialApiErrorKind>,
    retry_after_seconds: Option<u64>,
) -> String {
    match kind {
        Some(OfficialApiErrorKind::WhitelistUnavailable) => {
            "该群管接口暂未向当前机器人开放（白名单权限）。".to_owned()
        }
        Some(OfficialApiErrorKind::PermissionDisabled) => {
            "QQ 管理权限或群主授权开关未开启，操作未执行。".to_owned()
        }
        Some(OfficialApiErrorKind::PermissionDenied) => {
            "QQ 平台拒绝本次操作，请检查机器人群角色和授权。".to_owned()
        }
        Some(OfficialApiErrorKind::AuthExpired) => {
            "QQ 身份验证失败，访问令牌刷新后仍被拒绝，请检查应用凭据。".to_owned()
        }
        Some(OfficialApiErrorKind::RateLimited) => match retry_after_seconds {
            Some(seconds) => format!("QQ 接口限流，请在 {seconds} 秒后重试。"),
            None => "QQ 接口限流，请稍后重试。".to_owned(),
        },
        _ => "QQ 管理接口暂时不可用，操作未确认成功。".to_owned(),
    }
}

fn group_role_name(role: GroupRole) -> &'static str {
    match role {
        GroupRole::Member => "member",
        GroupRole::Admin => "admin",
        GroupRole::Owner => "owner",
        GroupRole::Unknown => "unknown",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        config::Config,
        store::{Store, StoredGroupSettings},
        types::GroupEventKind,
    };
    use std::{
        path::Path,
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
    };

    #[derive(Default)]
    struct OfflineQq(AtomicUsize);

    impl reqwest::dns::Resolve for OfflineQq {
        fn resolve(&self, _name: reqwest::dns::Name) -> reqwest::dns::Resolving {
            self.0.fetch_add(1, Ordering::Relaxed);
            Box::pin(async { Err(std::io::Error::other("offline QQ fixture").into()) })
        }
    }

    struct ModerationFixture {
        engine: Engine,
        qq: Arc<OfflineQq>,
        _data_dir: tempfile::TempDir,
    }

    impl ModerationFixture {
        async fn new() -> Self {
            let data_dir = tempfile::tempdir().unwrap();
            let mut cfg = Config::default();
            cfg.server.data_dir = data_dir.path().to_str().unwrap().to_owned();
            cfg.chat.dry_run = false;
            cfg.official.secret_env.clear();
            let store = Store::open(Path::new(":memory:")).unwrap();
            let mut engine = Engine::new(Arc::new(cfg), store).unwrap();
            let qq = Arc::new(OfflineQq::default());
            engine.client = reqwest::Client::builder()
                .no_proxy()
                .dns_resolver(qq.clone())
                .build()
                .unwrap();
            *engine.official_token.lock().await = Some(("offline-test-token".into(), now() + 3600));
            Self {
                engine,
                qq,
                _data_dir: data_dir,
            }
        }

        fn group(&self, group: &str, enabled: bool) {
            let at = now();
            let store = self.engine.store();
            store
                .set_group_settings(&StoredGroupSettings {
                    group_openid: group.into(),
                    learning_enabled: false,
                    moderation_enabled: enabled,
                    last_full_message_at: None,
                    recv_mode: None,
                    capability_json: json!({
                        "status":"available", "checked_at":at,
                        "member_role":"admin", "member_openid":"test-bot",
                    })
                    .to_string(),
                    updated_at: at,
                })
                .unwrap();
            store
                .record_official_group_message(group, "recent", "", "bot", at)
                .unwrap();
            store
                .record_official_group_message(group, "expired", "", "bot", at - 180)
                .unwrap();
            store
                .record_official_group_message(group, "target-message", "target", "member", at)
                .unwrap();
        }

        async fn command(
            &self,
            group: &str,
            operator: &str,
            role: GroupRole,
            text: &str,
            expected_audit: &str,
        ) -> usize {
            // Exercise authorization and replay independently of the group's live cooldown.
            self.engine.moderation_rates.lock().await.remove(group);
            let event = OfficialGroupEvent {
                message_id: uuid::Uuid::new_v4().to_string(),
                dispatch_sequence: None,
                event_kind: GroupEventKind::GroupAtMessageCreate,
                group_openid: group.into(),
                member_openid: operator.into(),
                role,
                // Expire only the passive reply so it cannot count as a moderation request.
                timestamp: now() - 3601,
                timing: None,
                text: text.into(),
                mentions_bot: true,
            };
            let before = self.qq.0.load(Ordering::Relaxed);
            let reply_error = self
                .engine
                .handle_official_command(&event)
                .await
                .unwrap_err();
            assert_eq!(
                reply_error.to_string(),
                "QQ official passive reply window expired"
            );
            let audit = self
                .engine
                .store()
                .moderation_audits(group, 1)
                .unwrap()
                .remove(0);
            assert_eq!(audit.command_message_id, event.message_id);
            assert_eq!(audit.result, expected_audit);
            self.qq.0.load(Ordering::Relaxed) - before
        }
    }

    #[tokio::test]
    async fn moderation_denials_do_not_attempt_qq_requests() {
        let fixture = ModerationFixture::new().await;
        fixture.group("enabled", true);
        fixture.group("disabled", false);

        for (group, operator, role, command, audit) in [
            (
                "enabled",
                "member",
                GroupRole::Member,
                "/dfybot 撤回 recent",
                "denied_role",
            ),
            (
                "enabled",
                "unknown",
                GroupRole::Unknown,
                "/dfybot 撤回 recent",
                "denied_role",
            ),
            (
                "disabled",
                "owner",
                GroupRole::Owner,
                "/dfybot 撤回 recent",
                "denied_disabled",
            ),
            (
                "enabled",
                "admin",
                GroupRole::Admin,
                "/dfybot 撤回 expired",
                "denied_expired",
            ),
        ] {
            assert_eq!(
                fixture.command(group, operator, role, command, audit).await,
                0
            );
        }
        assert!(
            fixture
                .command(
                    "enabled",
                    "owner",
                    GroupRole::Owner,
                    "/dfybot 撤回 recent",
                    "failed"
                )
                .await
                > 0
        );
    }

    #[tokio::test]
    async fn recall_expires_while_waiting_for_the_qq_token() {
        let fixture = ModerationFixture::new().await;
        fixture.group("home", true);
        let event = OfficialGroupEvent {
            message_id: "expired-recall-command".into(),
            dispatch_sequence: None,
            event_kind: GroupEventKind::GroupAtMessageCreate,
            group_openid: "home".into(),
            member_openid: "owner".into(),
            role: GroupRole::Owner,
            timestamp: now() - 3601,
            timing: None,
            text: "/dfybot 撤回 near-deadline".into(),
            mentions_bot: true,
        };
        let held_token = fixture.engine.official_token.lock().await;
        let created_at = now() - 118;
        fixture
            .engine
            .store()
            .record_official_group_message("home", "near-deadline", "", "bot", created_at)
            .unwrap();
        let mut recall = std::pin::pin!(fixture.engine.recall_message(&event, "near-deadline"));
        assert!(futures_util::poll!(recall.as_mut()).is_pending());

        let wait_secs = (created_at + 121 - now()).max(0) as u64;
        tokio::time::sleep(std::time::Duration::from_secs(wait_secs)).await;
        drop(held_token);
        assert_eq!(
            recall.await.unwrap_err().to_string(),
            "QQ official passive reply window expired"
        );
        let audit = fixture.engine.store().moderation_audits("home", 1).unwrap();
        assert_eq!(audit[0].result, "denied_expired");
        assert_eq!(fixture.qq.0.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn failed_observer_probe_backs_off_without_overriding_platform_settings() {
        let mut fixture = ModerationFixture::new().await;
        let at = now();
        let mut observer_probe_backoff = std::collections::HashMap::new();
        for (group, capability, probes, observable) in [
            ("unknown", json!({}), true, true),
            (
                "mention-only",
                json!({"status":"available","checked_at":at - 600,"recv_msg_setting":"at"}),
                true,
                false,
            ),
            (
                "whitelist-unavailable",
                json!({"status":"whitelist_unavailable","checked_at":at - 600,"error_code":11253}),
                false,
                true,
            ),
        ] {
            // Each independent group probe gets a clean endpoint bucket so
            // this test measures per-group backoff rather than shared quota.
            fixture.engine.official_api_rate_limiter =
                crate::adapters::official_api::OfficialApiRateLimiter::new();
            let store = fixture.engine.store();
            store
                .set_group_settings(&StoredGroupSettings {
                    group_openid: group.into(),
                    learning_enabled: true,
                    moderation_enabled: false,
                    last_full_message_at: Some(at - 601),
                    recv_mode: Some("observed_full_event".into()),
                    capability_json: capability.to_string(),
                    updated_at: at,
                })
                .unwrap();
            if group == "mention-only" {
                assert!(
                    !fixture
                        .engine
                        .official_group_learning_observable(group)
                        .unwrap()
                );
            }
            let mut event = OfficialGroupEvent {
                message_id: "first-message".into(),
                dispatch_sequence: None,
                event_kind: GroupEventKind::GroupMessageCreate,
                group_openid: group.into(),
                member_openid: "member".into(),
                role: GroupRole::Member,
                timestamp: at,
                timing: None,
                text: "群友消息".into(),
                mentions_bot: false,
            };
            let before = fixture.qq.0.load(Ordering::Relaxed);
            fixture
                .engine
                .route_official_group_event(event.clone(), None, &[], &mut observer_probe_backoff)
                .await
                .unwrap();
            let after = fixture.qq.0.load(Ordering::Relaxed);
            assert_eq!(after > before, probes);
            event.message_id = "second-message".into();
            fixture
                .engine
                .route_official_group_event(event, None, &[], &mut observer_probe_backoff)
                .await
                .unwrap();
            assert_eq!(fixture.qq.0.load(Ordering::Relaxed), after);
            let settings = store.group_settings(group).unwrap().unwrap();
            assert_eq!(settings.capability_json, capability.to_string());
            assert_eq!(
                settings.recv_mode.as_deref(),
                Some(if observable {
                    "observed_full_event"
                } else {
                    "not_observed"
                })
            );
            assert_eq!(
                fixture
                    .engine
                    .official_group_learning_observable(group)
                    .unwrap(),
                observable
            );
        }
    }

    #[tokio::test]
    async fn mute_proposal_and_failed_execution_audits_record_only_validated_minutes() {
        let fixture = ModerationFixture::new().await;
        fixture.group("home", true);

        fixture
            .command(
                "home",
                "admin",
                GroupRole::Admin,
                "/dfybot 禁言 target 7",
                "proposal_created",
            )
            .await;
        let proposal_audit = fixture
            .engine
            .store()
            .moderation_audits("home", 1)
            .unwrap()
            .remove(0);
        assert_eq!(proposal_audit.mute_minutes, Some(7));

        let nonce = moderation::new_confirmation_nonce();
        let nonce_hash = moderation::hash_confirmation_nonce(&nonce).unwrap();
        let parameters = json!({"member_openid":"target","minutes":9});
        let proposal = moderation::ConfirmationProposal {
            group_openid: "home".into(),
            operator_openid: "owner".into(),
            action: ModerationAction::Mute,
            parameters_json: parameters.to_string(),
        };
        let stored = json!({"proposal_hash":proposal.binding_hash(),"parameters":parameters});
        fixture
            .engine
            .store()
            .issue_confirmation(
                &nonce_hash,
                "home",
                "owner",
                "mute",
                &stored.to_string(),
                now() + CONFIRMATION_TTL_SECS,
            )
            .unwrap();

        fixture
            .command(
                "home",
                "owner",
                GroupRole::Owner,
                &format!("/dfybot 确认 {nonce}"),
                "failed_confirmation_consumed",
            )
            .await;
        let execution_audit = fixture
            .engine
            .store()
            .moderation_audits("home", 1)
            .unwrap()
            .remove(0);
        assert_eq!(execution_audit.mute_minutes, Some(9));
    }

    #[tokio::test]
    async fn only_the_bound_owner_can_attempt_the_confirmed_operation_once() {
        let fixture = ModerationFixture::new().await;
        fixture.group("home", true);
        fixture.group("other", true);
        let nonce = moderation::new_confirmation_nonce();
        let nonce_hash = moderation::hash_confirmation_nonce(&nonce).unwrap();
        let parameters = json!({"member_openid":"target"});
        let proposal = moderation::ConfirmationProposal {
            group_openid: "home".into(),
            operator_openid: "owner".into(),
            action: ModerationAction::Remove,
            parameters_json: parameters.to_string(),
        };
        let stored = json!({"proposal_hash":proposal.binding_hash(), "parameters":parameters});
        fixture
            .engine
            .store()
            .issue_confirmation(
                &nonce_hash,
                "home",
                "owner",
                "remove",
                &stored.to_string(),
                now() + CONFIRMATION_TTL_SECS,
            )
            .unwrap();
        let confirm = format!("/dfybot 确认 {nonce}");

        for (group, operator, role, audit) in [
            ("other", "owner", GroupRole::Owner, "invalid_confirmation"),
            (
                "home",
                "different-owner",
                GroupRole::Owner,
                "invalid_confirmation",
            ),
            ("home", "owner", GroupRole::Admin, "denied_role"),
        ] {
            assert_eq!(
                fixture
                    .command(group, operator, role, &confirm, audit)
                    .await,
                0
            );
        }

        assert!(
            fixture
                .command(
                    "home",
                    "owner",
                    GroupRole::Owner,
                    &confirm,
                    "failed_confirmation_consumed"
                )
                .await
                > 0
        );
        assert_eq!(
            fixture
                .command(
                    "home",
                    "owner",
                    GroupRole::Owner,
                    &confirm,
                    "invalid_confirmation"
                )
                .await,
            0
        );
    }

    #[test]
    fn high_risk_commands_require_moderation_switch() {
        assert!(needs_moderation_enabled(&DfybotCommand::Mute {
            member_openid: "m".into(),
            minutes: 1,
        }));
        assert!(needs_moderation_enabled(&DfybotCommand::Confirm {
            code: "0".repeat(64),
        }));
        assert!(!needs_moderation_enabled(&DfybotCommand::SetModeration {
            enabled: true
        }));
        assert!(!needs_moderation_enabled(&DfybotCommand::KnowledgePending));
    }

    #[test]
    fn confirmation_action_decoder_is_closed_over_write_actions() {
        assert_eq!(action_from_str("mute"), Some(ModerationAction::Mute));
        assert_eq!(action_from_str("remove"), Some(ModerationAction::Remove));
        assert_eq!(action_from_str("join_requests"), None);
        assert_eq!(action_from_str("unknown"), None);
    }

    #[test]
    fn join_request_permission_and_whitelist_failures_use_distinct_cache_windows() {
        let checked_at = 10_000;
        let permission_disabled = json!({
            "join_requests":"unavailable",
            "join_requests_checked_at":checked_at,
            "join_requests_error_code":40103011,
        });
        let cached = cached_join_request_error(
            &permission_disabled,
            checked_at + GROUP_CAPABILITY_TTL_SECS - 1,
        )
        .unwrap();
        assert_eq!(
            official_api::api_error(&cached).unwrap().kind,
            OfficialApiErrorKind::PermissionDisabled
        );
        assert!(
            cached_join_request_error(&permission_disabled, checked_at + GROUP_CAPABILITY_TTL_SECS)
                .is_none()
        );

        let permission_denied = json!({
            "join_requests":"unavailable",
            "join_requests_checked_at":checked_at,
            "join_requests_error_code":40062003,
        });
        let cached = cached_join_request_error(
            &permission_denied,
            checked_at + GROUP_CAPABILITY_TTL_SECS - 1,
        )
        .unwrap();
        assert_eq!(
            official_api::api_error(&cached).unwrap().kind,
            OfficialApiErrorKind::PermissionDenied
        );

        let whitelist = json!({
            "join_requests":"whitelist_unavailable",
            "join_requests_checked_at":checked_at,
            "join_requests_error_code":11253,
        });
        let cached =
            cached_join_request_error(&whitelist, checked_at + WHITELIST_CAPABILITY_TTL_SECS - 1)
                .unwrap();
        assert_eq!(
            official_api::api_error(&cached).unwrap().kind,
            OfficialApiErrorKind::WhitelistUnavailable
        );
        assert!(
            cached_join_request_error(&whitelist, checked_at + WHITELIST_CAPABILITY_TTL_SECS)
                .is_none()
        );
    }

    #[test]
    fn successful_join_request_check_is_not_hidden_by_an_old_failure_cache() {
        let available = json!({
            "join_requests":"available",
            "join_requests_checked_at":10_000,
        });
        assert!(cached_join_request_error(&available, 10_001).is_none());
    }

    #[test]
    fn authentication_failures_do_not_become_cached_group_permission_denials() {
        let auth_failure: Result<JoinRequestPage> = Err(anyhow::Error::new(OfficialApiError {
            kind: OfficialApiErrorKind::AuthExpired,
            http_status: Some(401),
            business_code: None,
            retry_after_seconds: None,
        }));
        assert_eq!(join_request_cache_status(&auth_failure), None);

        let permission_denied: Result<JoinRequestPage> =
            Err(anyhow::Error::new(OfficialApiError {
                kind: OfficialApiErrorKind::PermissionDenied,
                http_status: Some(403),
                business_code: None,
                retry_after_seconds: None,
            }));
        assert_eq!(
            join_request_cache_status(&permission_denied),
            Some("unavailable")
        );
    }

    fn join_row(member: String, request: String) -> official_api::JoinRequestSummary {
        official_api::JoinRequestSummary {
            join_request_id: request,
            member_openid: member,
            username: None,
            apply_at: None,
            apply_source: None,
            bot: false,
            verification_method: None,
        }
    }

    #[test]
    fn join_page_does_not_skip_rows_to_fit_a_reply() {
        let member = "m".repeat(moderation::MAX_IDENTIFIER_CHARS);
        let request = "r".repeat(moderation::MAX_JOIN_REQUEST_ID_CHARS);
        let cursor = "c".repeat(moderation::MAX_CURSOR_CHARS);
        let row = join_row(member.clone(), request.clone());
        let page = JoinRequestPage {
            list: vec![row.clone(), row.clone()],
            next_cursor: cursor.clone(),
        };
        assert!(render_join_request_page(&page).is_none());

        let reply = render_join_request_page(&JoinRequestPage {
            list: vec![row],
            next_cursor: cursor.clone(),
        })
        .unwrap();
        assert!(reply.contains(&format!("\n{member} {request}\n")));
        assert!(reply.ends_with(&format!("/dfybot 入群申请 {cursor}")));
    }

    #[test]
    fn join_page_rejects_a_cursor_that_cannot_be_used_by_the_command_parser() {
        let page = JoinRequestPage {
            list: vec![join_row("member".into(), "request".into())],
            next_cursor: "invalid cursor".into(),
        };
        assert!(render_join_request_page(&page).is_none());
    }

    #[test]
    fn confirmation_keeps_full_identifiers_without_splitting_the_nonce() {
        let group = "g".repeat(moderation::MAX_IDENTIFIER_CHARS);
        let member = "m".repeat(moderation::MAX_IDENTIFIER_CHARS);
        let request = "\\\"".repeat(moderation::MAX_JOIN_REQUEST_ID_CHARS / 2);
        let nonce = "f".repeat(moderation::MIN_CONFIRMATION_NONCE_CHARS);
        let cursor = "c".repeat(moderation::MAX_CURSOR_CHARS);
        let parameters = json!({"request_id":request,"cursor":cursor});
        let text = confirmation_summary(
            &group,
            ModerationAction::RejectJoin,
            &member,
            &parameters,
            &nonce,
        );
        let first_chunk: String = text.chars().take(340).collect();
        assert!(first_chunk.contains(&format!("/dfybot 确认 {nonce}\n")));
        assert!(first_chunk.contains(&format!("/dfybot 取消 {nonce}\n")));
        assert!(text.contains(&group) && text.contains(&member));
        assert!(text.contains(&request));
        assert!(text.chars().count() <= MAX_JOIN_REQUEST_REPLY_CHARS);
    }
}
