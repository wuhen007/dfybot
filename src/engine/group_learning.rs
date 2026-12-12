use super::Engine;
use crate::{
    moderation::{self, DfybotCommand},
    store::{CandidateReview, CandidateReviewOutcome, CandidateStatus, ModerationAudit},
    types::{GroupRole, OfficialGroupEvent, now, truncate},
};
use anyhow::{Result, bail};

const MAX_AUDIT_ID_CHARS: usize = 256;
const QQ_REPLY_PART_CHARS: usize = 800;
const MAX_PASSIVE_REPLY_PARTS: usize = 5;
const MAX_PREVIEW_CONTENT_PARTS: usize = MAX_PASSIVE_REPLY_PARTS - 1;

enum PreviewFailure {
    NotFound,
    NotPending,
    TooLarge,
    Stale,
    Other(anyhow::Error),
}

impl Engine {
    pub(super) async fn handle_learning_command(
        &self,
        event: &OfficialGroupEvent,
        command: DfybotCommand,
    ) -> Result<()> {
        let target = match &command {
            DfybotCommand::SetLearning { enabled } => {
                if *enabled {
                    "enabled".into()
                } else {
                    "disabled".into()
                }
            }
            DfybotCommand::KnowledgePending => String::new(),
            DfybotCommand::KnowledgePreview { candidate_id }
            | DfybotCommand::KnowledgeConfirm { candidate_id, .. }
            | DfybotCommand::KnowledgeReject { candidate_id, .. } => candidate_id.to_string(),
            _ => bail!("non-learning command passed to learning handler"),
        };
        let action = command.action().as_str();

        if moderation::authorize(event.role, &command).is_err() {
            self.audit_learning(event, action, &target, "denied_role")?;
            return self
                .reply_group(event, "只有本群群主可以处理知识学习设置和待审内容。".into())
                .await;
        }

        if let Some(kind) = command.rate_limit_kind() {
            let is_learning_shutdown =
                matches!(&command, DfybotCommand::SetLearning { enabled: false });
            if !is_learning_shutdown {
                match self.claim_group_command_rate(event, kind).await {
                    Some(decision) if decision.allowed => {}
                    Some(decision) => {
                        self.audit_learning(event, action, &target, "rate_limited")?;
                        return self
                            .reply_group(
                                event,
                                format!(
                                    "操作过于频繁，请 {} 秒后重试。",
                                    decision.retry_after_seconds
                                ),
                            )
                            .await;
                    }
                    None => {
                        self.audit_learning(event, action, &target, "rate_state_full")?;
                        return self
                            .reply_group(event, "群内操作限流状态已满，请稍后重试。".into())
                            .await;
                    }
                }
            }
        }

        match command {
            DfybotCommand::SetLearning { enabled } => self.set_group_learning(event, enabled).await,
            DfybotCommand::KnowledgePending => self.list_pending_learning(event).await,
            DfybotCommand::KnowledgePreview { candidate_id } => {
                self.preview_learning_candidate(event, candidate_id).await
            }
            DfybotCommand::KnowledgeConfirm { candidate_id, code } => {
                self.review_learning_candidate(event, candidate_id, &code, true)
                    .await
            }
            DfybotCommand::KnowledgeReject { candidate_id, code } => {
                self.review_learning_candidate(event, candidate_id, &code, false)
                    .await
            }
            _ => unreachable!("command variant checked before dispatch"),
        }
    }

    async fn set_group_learning(&self, event: &OfficialGroupEvent, enabled: bool) -> Result<()> {
        {
            let _guard = self
                .learning_writes
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            self.store
                .set_group_feature_enabled(&event.group_openid, true, enabled)?;
            if !enabled {
                self.learning.clear_group(&event.group_openid);
            }
        }
        self.audit_learning(
            event,
            "set_learning",
            if enabled { "enabled" } else { "disabled" },
            "success",
        )?;
        self.reply_group(
            event,
            if enabled {
                "本群知识学习已开启。只观察 QQ 平台实际投递的群消息；原文仅短期保存在内存，待审内容需群主确认后才会入库。".into()
            } else {
                "本群知识学习已关闭，临时观察文本和未完成的问题窗口已清除；已有待审候选保留至处理或过期。".into()
            },
        ).await
    }

    async fn list_pending_learning(&self, event: &OfficialGroupEvent) -> Result<()> {
        let items = self.store.learning_candidates(
            Some(&event.group_openid),
            Some(CandidateStatus::Pending),
            20,
            0,
        )?;
        self.audit_learning(event, "knowledge_pending", "", "success")?;
        if items.is_empty() {
            return self.reply_group(event, "当前没有待审核知识。".into()).await;
        }
        let rows = items
            .iter()
            .map(|item| {
                format!(
                    "#{} {}（剩余 {} 小时）",
                    item.id,
                    truncate(&item.question, 48),
                    (item.expires_at - now()).max(0) / 3600
                )
            })
            .collect::<Vec<_>>()
            .join("\n");
        let list = format!("待审核知识：\n{rows}");
        let Some(parts) = split_text_parts(&list, MAX_PASSIVE_REPLY_PARTS) else {
            return self
                .reply_group(event, "待审核列表超出 QQ 单次回复容量，请稍后重试。".into())
                .await;
        };
        self.reply_group_parts(event, &parts).await
    }

    async fn preview_learning_candidate(
        &self,
        event: &OfficialGroupEvent,
        candidate_id: i64,
    ) -> Result<()> {
        // Restore uses the same gate; fetch and sign one immutable preview before releasing it.
        let preview = {
            let _guard = self
                .learning_writes
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            (|| -> std::result::Result<(String, Vec<String>), PreviewFailure> {
                let candidate = self
                    .store
                    .learning_candidate(candidate_id)
                    .map_err(PreviewFailure::Other)?
                    .ok_or(PreviewFailure::NotFound)?;
                if candidate.group_openid != event.group_openid
                    || candidate.status != CandidateStatus::Pending
                    || candidate.expires_at <= now()
                {
                    return Err(PreviewFailure::NotPending);
                }
                let preview = format!("问题：{}\n答案：{}", candidate.question, candidate.answer);
                let parts = split_text_parts(&preview, MAX_PREVIEW_CONTENT_PARTS)
                    .ok_or(PreviewFailure::TooLarge)?;
                let code = moderation::new_confirmation_nonce();
                let nonce_hash = moderation::hash_confirmation_nonce(&code)
                    .map_err(|error| PreviewFailure::Other(anyhow::Error::msg(error)))?;
                if let Err(error) = self.store.issue_candidate_review_confirmation_for_version(
                    candidate.id,
                    &event.group_openid,
                    &event.member_openid,
                    &nonce_hash,
                    candidate.version,
                ) {
                    if error
                        .to_string()
                        .contains("pending candidate was not found")
                    {
                        return Err(PreviewFailure::Stale);
                    }
                    return Err(PreviewFailure::Other(error));
                }
                Ok((code, parts))
            })()
        };
        let (code, mut parts) = match preview {
            Ok(preview) => preview,
            Err(failure) => {
                let (result, message) = match failure {
                    PreviewFailure::NotFound => (
                        "not_found",
                        "候选不存在或已不属于本群待审内容。".to_owned(),
                    ),
                    PreviewFailure::NotPending => (
                        "not_pending",
                        "候选不存在或已不属于本群待审内容。".to_owned(),
                    ),
                    PreviewFailure::TooLarge => (
                        "too_large",
                        "该候选超出 QQ 五条被动回复的完整预览容量；请先在面板缩短问题或答案，再重新预览。".to_owned(),
                    ),
                    PreviewFailure::Stale => (
                        "stale",
                        "候选内容刚有变化或已处理，请重新查询待审核列表。".to_owned(),
                    ),
                    PreviewFailure::Other(error) => {
                        self.audit_learning(
                            event,
                            "knowledge_preview",
                            &candidate_id.to_string(),
                            "failed",
                        )?;
                        return Err(error);
                    }
                };
                self.audit_learning(
                    event,
                    "knowledge_preview",
                    &candidate_id.to_string(),
                    result,
                )?;
                return self.reply_group(event, message).await;
            }
        };

        self.audit_learning(
            event,
            "knowledge_preview",
            &candidate_id.to_string(),
            "success",
        )?;
        parts.push(format!(
            "请核对以上完整内容。确认码（5 分钟有效）：{}\n确认：/dfybot 知识确认 {} {}\n拒绝：/dfybot 知识拒绝 {} {}",
            code,
            candidate_id,
            code,
            candidate_id,
            code,
        ));
        self.reply_group_parts(event, &parts).await
    }

    async fn review_learning_candidate(
        &self,
        event: &OfficialGroupEvent,
        candidate_id: i64,
        code: &str,
        approve: bool,
    ) -> Result<()> {
        let action = if approve {
            "knowledge_confirm"
        } else {
            "knowledge_reject"
        };
        let target = candidate_id.to_string();
        let nonce_hash = moderation::hash_confirmation_nonce(code).map_err(anyhow::Error::msg)?;
        let result = {
            let _guard = self
                .learning_writes
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            self.store.review_learning_candidate(&CandidateReview {
                candidate_id,
                group_openid: event.group_openid.clone(),
                operator_openid: event.member_openid.clone(),
                operator_role: role_name(event.role).into(),
                message_id: event.message_id.clone(),
                nonce_hash,
                approve,
            })
        };
        let outcome = match result {
            Ok(outcome) => outcome,
            Err(error) => {
                let message = error.to_string();
                if message.starts_with("knowledge capacity reached") {
                    self.audit_learning(event, action, &target, "capacity")?;
                    return self.reply_group(
                        event,
                        "知识库已达到容量上限，本次未批准候选，确认码仍可重试。请清理知识库空间后重新确认。".into(),
                    ).await;
                }
                if message.starts_with("knowledge duplicate conflict") {
                    self.audit_learning(event, action, &target, "duplicate_conflict")?;
                    return self
                        .reply_group(
                            event,
                            "本群已有相同问题的知识，候选未入库；请在面板检查并整理重复内容。"
                                .into(),
                        )
                        .await;
                }
                if message.contains("pending candidate was not found")
                    || message.contains("candidate changed after owner preview")
                    || message.contains("confirmation token")
                {
                    self.audit_learning(event, action, &target, "stale")?;
                    return self.reply_group(
                        event,
                        "确认码无效、已过期，或候选在预览后发生变化；请重新查看待审列表并预览。".into(),
                    ).await;
                }
                self.audit_learning(event, action, &target, "failed")?;
                return Err(error);
            }
        };
        let (audit_result, message) = match outcome {
            CandidateReviewOutcome::Approved(id) => (
                "success",
                format!("已将审核通过的内容保存为本群知识 #{id}。"),
            ),
            CandidateReviewOutcome::Rejected => ("success", "已拒绝该候选。".into()),
            CandidateReviewOutcome::Expired => ("expired", "该候选已过期。".into()),
        };
        self.audit_learning(event, action, &target, audit_result)?;
        self.reply_group(event, message).await
    }

    fn audit_learning(
        &self,
        event: &OfficialGroupEvent,
        action: &str,
        target_id: &str,
        result: &str,
    ) -> Result<()> {
        self.store.add_moderation_audit(&ModerationAudit {
            id: 0,
            group_openid: event
                .group_openid
                .chars()
                .take(MAX_AUDIT_ID_CHARS)
                .collect(),
            operator_openid: event
                .member_openid
                .chars()
                .take(MAX_AUDIT_ID_CHARS)
                .collect(),
            operator_role: role_name(event.role).into(),
            action: action.chars().take(64).collect(),
            target_id: target_id.chars().take(MAX_AUDIT_ID_CHARS).collect(),
            request_id: None,
            command_message_id: event.message_id.chars().take(MAX_AUDIT_ID_CHARS).collect(),
            result: result.into(),
            platform_error_code: None,
            mute_minutes: None,
            created_at: now(),
        })?;
        Ok(())
    }
}

fn role_name(role: GroupRole) -> &'static str {
    match role {
        GroupRole::Member => "member",
        GroupRole::Admin => "admin",
        GroupRole::Owner => "owner",
        GroupRole::Unknown => "unknown",
    }
}

fn split_text_parts(text: &str, max_parts: usize) -> Option<Vec<String>> {
    let char_count = text.chars().count();
    if char_count == 0 || char_count > max_parts.checked_mul(QQ_REPLY_PART_CHARS)? {
        return None;
    }
    Some(
        text.chars()
            .collect::<Vec<_>>()
            .chunks(QQ_REPLY_PART_CHARS)
            .map(|chunk| chunk.iter().collect())
            .collect(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn preview_chunking_is_unicode_bounded_and_never_truncates() {
        let text = "群友答案。".repeat(600);
        let parts = split_text_parts(&text, MAX_PREVIEW_CONTENT_PARTS).unwrap();
        assert!(parts.len() <= MAX_PREVIEW_CONTENT_PARTS);
        assert!(
            parts
                .iter()
                .all(|part| part.chars().count() <= QQ_REPLY_PART_CHARS)
        );
        assert_eq!(parts.concat(), text);
        assert!(split_text_parts(&"语".repeat(801), 1).is_none());
        assert!(split_text_parts(&"语".repeat(3_201), MAX_PREVIEW_CONTENT_PARTS).is_none());
    }
}
