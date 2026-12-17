//! Pure command and policy helpers for explicit QQ group moderation commands.
//!
//! This module deliberately has no network or persistence code.  The engine
//! should parse a command and apply the policy before it asks the official QQ
//! adapter to make a request.  Keeping this boundary pure makes it possible
//! to prove that rejected commands do not reach the adapter.

use crate::types::GroupRole;
use sha2::{Digest, Sha256};
use std::{collections::HashMap, fmt};

pub const COMMAND_PREFIX: &str = "/dfybot";
pub const MAX_IDENTIFIER_CHARS: usize = 256;
pub const MAX_JOIN_REQUEST_ID_CHARS: usize = 512;
pub const MAX_CURSOR_CHARS: usize = 512;
pub const MAX_MEMBER_PAGE_CURSOR_CHARS: usize = 720;
pub const MAX_WELCOME_TEMPLATE_CHARS: usize = 200;
pub const MAX_CONFIRMATION_NONCE_CHARS: usize = 128;
pub const MIN_CONFIRMATION_NONCE_CHARS: usize = 64;
pub const MAX_MUTE_MINUTES: u32 = 43_200;
pub const MAX_JOIN_REQUEST_PAGE: usize = 50;
pub const WRITE_COOLDOWN_SECONDS: i64 = 5;
pub const WRITE_HOURLY_LIMIT: usize = 10;
pub const JOIN_REQUEST_READ_COOLDOWN_SECONDS: i64 = 10;
pub const MAX_RATE_LIMIT_ACTORS: usize = 64;

/// Whether a message begins with the exact command token. Call this before
/// normal mention/debounce/LLM routing, then pass true results to
/// [`parse_command`]. Malformed commands remain intercepted and cannot fall
/// through as ordinary chat.
pub fn is_command_text(input: &str) -> bool {
    input.trim_start().split_whitespace().next() == Some(COMMAND_PREFIX)
}

/// Commands accepted by the explicit `/dfybot` parser.
///
/// The parser intentionally has no catch-all/free-form moderation variant:
/// callers must handle every action explicitly before making a platform call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DfybotCommand {
    Help,
    SetLearning {
        enabled: bool,
    },
    SetModeration {
        enabled: bool,
    },
    SetWelcome {
        enabled: bool,
    },
    SetWelcomeTemplate {
        template: String,
    },
    GroupInfo,
    Members {
        cursor: Option<String>,
    },
    Member {
        member_openid: String,
    },
    MuteStatus,
    KnowledgePending,
    KnowledgePreview {
        candidate_id: i64,
    },
    KnowledgeConfirm {
        candidate_id: i64,
        code: String,
    },
    KnowledgeReject {
        candidate_id: i64,
        code: String,
    },
    Recall {
        message_id: String,
    },
    Mute {
        member_openid: String,
        minutes: u32,
    },
    Unmute {
        member_openid: String,
    },
    Remove {
        member_openid: String,
    },
    JoinRequests {
        cursor: Option<String>,
    },
    ApproveJoin {
        member_openid: String,
        request_id: String,
        cursor: Option<String>,
    },
    RejectJoin {
        member_openid: String,
        request_id: String,
        cursor: Option<String>,
    },
    Confirm {
        code: String,
    },
    Cancel {
        code: String,
    },
}

impl DfybotCommand {
    /// The policy action used for authorization, auditing and confirmations.
    pub const fn action(&self) -> ModerationAction {
        match self {
            Self::Help => ModerationAction::Help,
            Self::SetLearning { .. } => ModerationAction::SetLearning,
            Self::SetModeration { .. } => ModerationAction::SetModeration,
            Self::SetWelcome { .. } | Self::SetWelcomeTemplate { .. } => {
                ModerationAction::SetWelcome
            }
            Self::GroupInfo => ModerationAction::GroupInfo,
            Self::Members { .. } => ModerationAction::Members,
            Self::Member { .. } => ModerationAction::Member,
            Self::MuteStatus => ModerationAction::MuteStatus,
            Self::KnowledgePending => ModerationAction::KnowledgePending,
            Self::KnowledgePreview { .. } => ModerationAction::KnowledgePreview,
            Self::KnowledgeConfirm { .. } => ModerationAction::KnowledgeConfirm,
            Self::KnowledgeReject { .. } => ModerationAction::KnowledgeReject,
            Self::Recall { .. } => ModerationAction::Recall,
            Self::Mute { .. } => ModerationAction::Mute,
            Self::Unmute { .. } => ModerationAction::Unmute,
            Self::Remove { .. } => ModerationAction::Remove,
            Self::JoinRequests { .. } => ModerationAction::JoinRequests,
            Self::ApproveJoin { .. } => ModerationAction::ApproveJoin,
            Self::RejectJoin { .. } => ModerationAction::RejectJoin,
            Self::Confirm { .. } => ModerationAction::Confirm,
            Self::Cancel { .. } => ModerationAction::Cancel,
        }
    }

    /// Returns the bounded, deterministic parameter representation used by a
    /// confirmation record.  Non-destructive commands do not need a nonce.
    pub fn confirmation_parameters(&self) -> Option<String> {
        match self {
            Self::Mute {
                member_openid,
                minutes,
            } => Some(format!(
                "{{\"member_openid\":{},\"minutes\":{}}}",
                json_string(member_openid),
                minutes
            )),
            Self::Remove { member_openid } => Some(format!(
                "{{\"member_openid\":{}}}",
                json_string(member_openid)
            )),
            Self::ApproveJoin {
                member_openid,
                request_id,
                cursor,
            } => Some(format!(
                "{{\"member_openid\":{},\"request_id\":{},\"cursor\":{}}}",
                json_string(member_openid),
                json_string(request_id),
                cursor
                    .as_deref()
                    .map(json_string)
                    .unwrap_or_else(|| "null".into())
            )),
            Self::RejectJoin {
                member_openid,
                request_id,
                cursor,
            } => Some(format!(
                "{{\"member_openid\":{},\"request_id\":{},\"cursor\":{}}}",
                json_string(member_openid),
                json_string(request_id),
                cursor
                    .as_deref()
                    .map(json_string)
                    .unwrap_or_else(|| "null".into())
            )),
            Self::Confirm { .. } | Self::Cancel { .. } => None,
            _ => None,
        }
    }

    pub const fn requires_confirmation(&self) -> bool {
        self.action().requires_confirmation()
    }

    /// The write budget counts command admissions, including local proposals and confirmations.
    /// With ten admissions per group per hour, two-step actions can use the budget after five actions.
    pub const fn rate_limit_kind(&self) -> Option<RateLimitKind> {
        match self {
            Self::JoinRequests { .. } => Some(RateLimitKind::JoinRequestRead),
            Self::SetLearning { .. }
            | Self::SetModeration { .. }
            | Self::SetWelcome { .. }
            | Self::SetWelcomeTemplate { .. }
            | Self::KnowledgeConfirm { .. }
            | Self::KnowledgeReject { .. }
            | Self::Recall { .. }
            | Self::Mute { .. }
            | Self::Unmute { .. }
            | Self::Remove { .. }
            | Self::ApproveJoin { .. }
            | Self::RejectJoin { .. }
            | Self::Confirm { .. }
            | Self::Cancel { .. } => Some(RateLimitKind::Write),
            _ => None,
        }
    }

    pub const fn is_write(&self) -> bool {
        matches!(
            self,
            Self::SetLearning { .. }
                | Self::SetModeration { .. }
                | Self::SetWelcome { .. }
                | Self::SetWelcomeTemplate { .. }
                | Self::KnowledgeConfirm { .. }
                | Self::KnowledgeReject { .. }
                | Self::Recall { .. }
                | Self::Mute { .. }
                | Self::Unmute { .. }
                | Self::Remove { .. }
                | Self::ApproveJoin { .. }
                | Self::RejectJoin { .. }
                | Self::Confirm { .. }
                | Self::Cancel { .. }
        )
    }
}

/// Actions used in policy and audit rows.  Keep the strings stable because
/// they are persisted in `moderation_audit` and `pending_confirmations`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ModerationAction {
    Help,
    SetLearning,
    SetModeration,
    SetWelcome,
    GroupInfo,
    Members,
    Member,
    MuteStatus,
    KnowledgePending,
    KnowledgePreview,
    KnowledgeConfirm,
    KnowledgeReject,
    Recall,
    Mute,
    Unmute,
    Remove,
    JoinRequests,
    ApproveJoin,
    RejectJoin,
    Confirm,
    Cancel,
}

impl ModerationAction {
    pub const fn requires_confirmation(self) -> bool {
        matches!(
            self,
            Self::Mute | Self::Remove | Self::ApproveJoin | Self::RejectJoin
        )
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Help => "help",
            Self::SetLearning => "set_learning",
            Self::SetModeration => "set_moderation",
            Self::SetWelcome => "set_welcome",
            Self::GroupInfo => "group_info",
            Self::Members => "members",
            Self::Member => "member",
            Self::MuteStatus => "mute_status",
            Self::KnowledgePending => "knowledge_pending",
            Self::KnowledgePreview => "knowledge_preview",
            Self::KnowledgeConfirm => "knowledge_confirm",
            Self::KnowledgeReject => "knowledge_reject",
            Self::Recall => "recall",
            Self::Mute => "mute",
            Self::Unmute => "unmute",
            Self::Remove => "remove",
            Self::JoinRequests => "join_requests",
            Self::ApproveJoin => "approve_join",
            Self::RejectJoin => "reject_join",
            Self::Confirm => "confirm",
            Self::Cancel => "cancel",
        }
    }
}

impl fmt::Display for ModerationAction {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CommandParseError {
    Empty,
    NotCommand,
    UnknownCommand(String),
    WrongArgumentCount,
    InvalidArgument(&'static str),
    ArgumentTooLong(&'static str),
}

impl fmt::Display for CommandParseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Empty => f.write_str("empty command"),
            Self::NotCommand => f.write_str("not a dfybot command"),
            Self::UnknownCommand(command) => write!(f, "unknown dfybot command: {command}"),
            Self::WrongArgumentCount => f.write_str("wrong argument count"),
            Self::InvalidArgument(name) => write!(f, "invalid {name}"),
            Self::ArgumentTooLong(name) => write!(f, "{name} is too long"),
        }
    }
}

impl std::error::Error for CommandParseError {}

/// Parse only the explicit command grammar. Welcome template text is preserved
/// exactly after its command separator, including trailing spaces.
pub fn parse_command(input: &str) -> Result<DfybotCommand, CommandParseError> {
    let leading_trimmed = input.trim_start();
    let template_prefix = "/dfybot 欢迎 文案 ";
    if let Some(template) = leading_trimmed.strip_prefix(template_prefix) {
        validate_welcome_template(template)?;
        return Ok(DfybotCommand::SetWelcomeTemplate {
            template: template.to_owned(),
        });
    }
    let input = input.trim();
    if input.is_empty() {
        return Err(CommandParseError::Empty);
    }
    let words = input.split_whitespace().collect::<Vec<_>>();
    if words.first().copied() != Some(COMMAND_PREFIX) {
        return Err(CommandParseError::NotCommand);
    }
    let command = words.get(1).copied().unwrap_or("help");
    match command {
        "help" if words.len() == 2 => Ok(DfybotCommand::Help),
        "学习" if words.len() == 3 => Ok(DfybotCommand::SetLearning {
            enabled: parse_switch(words[2])?,
        }),
        "群管" if words.len() == 3 => Ok(DfybotCommand::SetModeration {
            enabled: parse_switch(words[2])?,
        }),
        "欢迎" if words.len() == 3 => Ok(DfybotCommand::SetWelcome {
            enabled: parse_switch(words[2])?,
        }),
        "群信息" if words.len() == 2 => Ok(DfybotCommand::GroupInfo),
        "成员列表" if words.len() == 2 || words.len() == 3 => Ok(DfybotCommand::Members {
            cursor: words
                .get(2)
                .map(|cursor| {
                    bounded_identifier_with_limit(cursor, "cursor", MAX_MEMBER_PAGE_CURSOR_CHARS)
                })
                .transpose()?,
        }),
        "成员" if words.len() == 3 => Ok(DfybotCommand::Member {
            member_openid: bounded_identifier(words[2], "member openid")?,
        }),
        "禁言状态" if words.len() == 2 => Ok(DfybotCommand::MuteStatus),
        "知识待审" if words.len() == 2 => Ok(DfybotCommand::KnowledgePending),
        "知识预览" if words.len() == 3 => Ok(DfybotCommand::KnowledgePreview {
            candidate_id: parse_positive_id(words[2])?,
        }),
        "知识确认" if words.len() == 4 => Ok(DfybotCommand::KnowledgeConfirm {
            candidate_id: parse_positive_id(words[2])?,
            code: bounded_identifier(words[3], "confirmation code")?,
        }),
        "知识拒绝" if words.len() == 4 => Ok(DfybotCommand::KnowledgeReject {
            candidate_id: parse_positive_id(words[2])?,
            code: bounded_identifier(words[3], "confirmation code")?,
        }),
        "撤回" if words.len() == 3 => Ok(DfybotCommand::Recall {
            message_id: bounded_identifier(words[2], "message id")?,
        }),
        "禁言" if words.len() == 4 => Ok(DfybotCommand::Mute {
            member_openid: bounded_identifier(words[2], "member openid")?,
            minutes: parse_mute_minutes(words[3])?,
        }),
        "解禁" if words.len() == 3 => Ok(DfybotCommand::Unmute {
            member_openid: bounded_identifier(words[2], "member openid")?,
        }),
        "移除" if words.len() == 3 => Ok(DfybotCommand::Remove {
            member_openid: bounded_identifier(words[2], "member openid")?,
        }),
        "入群申请" if (words.len() == 2 || words.len() == 3) => {
            Ok(DfybotCommand::JoinRequests {
                cursor: words
                    .get(2)
                    .map(|cursor| bounded_identifier_with_limit(cursor, "cursor", MAX_CURSOR_CHARS))
                    .transpose()?,
            })
        }
        "入群通过" if (4..=5).contains(&words.len()) => Ok(DfybotCommand::ApproveJoin {
            member_openid: bounded_identifier(words[2], "member openid")?,
            request_id: bounded_identifier_with_limit(
                words[3],
                "request id",
                MAX_JOIN_REQUEST_ID_CHARS,
            )?,
            cursor: words
                .get(4)
                .map(|cursor| bounded_identifier_with_limit(cursor, "cursor", MAX_CURSOR_CHARS))
                .transpose()?,
        }),
        "入群拒绝" if (4..=5).contains(&words.len()) => Ok(DfybotCommand::RejectJoin {
            member_openid: bounded_identifier(words[2], "member openid")?,
            request_id: bounded_identifier_with_limit(
                words[3],
                "request id",
                MAX_JOIN_REQUEST_ID_CHARS,
            )?,
            cursor: words
                .get(4)
                .map(|cursor| bounded_identifier_with_limit(cursor, "cursor", MAX_CURSOR_CHARS))
                .transpose()?,
        }),
        "确认" if words.len() == 3 => Ok(DfybotCommand::Confirm {
            code: bounded_confirmation_code(words[2])?,
        }),
        "取消" if words.len() == 3 => Ok(DfybotCommand::Cancel {
            code: bounded_confirmation_code(words[2])?,
        }),
        _ if words.len() < 2 => Err(CommandParseError::WrongArgumentCount),
        _ if is_known_command(command) => Err(CommandParseError::WrongArgumentCount),
        _ => Err(CommandParseError::UnknownCommand(command.to_owned())),
    }
}

fn is_known_command(command: &str) -> bool {
    matches!(
        command,
        "help"
            | "学习"
            | "群管"
            | "欢迎"
            | "群信息"
            | "成员列表"
            | "成员"
            | "禁言状态"
            | "知识待审"
            | "知识预览"
            | "知识确认"
            | "知识拒绝"
            | "撤回"
            | "禁言"
            | "解禁"
            | "移除"
            | "入群申请"
            | "入群通过"
            | "入群拒绝"
            | "确认"
            | "取消"
    )
}

pub fn validate_welcome_template(template: &str) -> Result<(), CommandParseError> {
    let length = template.chars().count();
    if length == 0 || template.trim().is_empty() {
        return Err(CommandParseError::InvalidArgument("welcome template"));
    }
    if length > MAX_WELCOME_TEMPLATE_CHARS {
        return Err(CommandParseError::ArgumentTooLong("welcome template"));
    }
    let mut rest = template;
    let mut seen_member = false;
    let mut seen_group = false;
    while let Some(open) = rest.find(['{', '}']) {
        if rest.as_bytes()[open] == b'}' {
            return Err(CommandParseError::InvalidArgument(
                "welcome template variable",
            ));
        }
        let after_open = &rest[open + 1..];
        let Some(close) = after_open.find('}') else {
            return Err(CommandParseError::InvalidArgument(
                "welcome template variable",
            ));
        };
        let variable = &after_open[..close];
        match variable {
            "member_openid" if !seen_member => seen_member = true,
            "group_name" if !seen_group => seen_group = true,
            _ => {
                return Err(CommandParseError::InvalidArgument(
                    "welcome template variable",
                ));
            }
        }
        rest = &after_open[close + 1..];
    }
    Ok(())
}

fn parse_switch(value: &str) -> Result<bool, CommandParseError> {
    match value {
        "开启" => Ok(true),
        "关闭" => Ok(false),
        _ => Err(CommandParseError::InvalidArgument("switch")),
    }
}

fn parse_positive_id(value: &str) -> Result<i64, CommandParseError> {
    let id = value
        .parse::<i64>()
        .map_err(|_| CommandParseError::InvalidArgument("id"))?;
    if id <= 0 {
        return Err(CommandParseError::InvalidArgument("id"));
    }
    Ok(id)
}

fn parse_mute_minutes(value: &str) -> Result<u32, CommandParseError> {
    let minutes = value
        .parse::<u32>()
        .map_err(|_| CommandParseError::InvalidArgument("mute minutes"))?;
    if !(1..=MAX_MUTE_MINUTES).contains(&minutes) {
        return Err(CommandParseError::InvalidArgument("mute minutes"));
    }
    Ok(minutes)
}

fn bounded_identifier(value: &str, name: &'static str) -> Result<String, CommandParseError> {
    bounded_identifier_with_limit(value, name, MAX_IDENTIFIER_CHARS)
}

fn bounded_confirmation_code(value: &str) -> Result<String, CommandParseError> {
    if value.len() > MAX_CONFIRMATION_NONCE_CHARS {
        return Err(CommandParseError::ArgumentTooLong("confirmation code"));
    }
    if value.len() < MIN_CONFIRMATION_NONCE_CHARS
        || !value.bytes().all(|byte| byte.is_ascii_hexdigit())
    {
        return Err(CommandParseError::InvalidArgument("confirmation code"));
    }
    Ok(value.to_owned())
}

fn bounded_identifier_with_limit(
    value: &str,
    name: &'static str,
    max_chars: usize,
) -> Result<String, CommandParseError> {
    if value.is_empty() {
        return Err(CommandParseError::InvalidArgument(name));
    }
    if value.chars().count() > max_chars {
        return Err(CommandParseError::ArgumentTooLong(name));
    }
    if value
        .chars()
        .any(|character| character.is_control() || character.is_whitespace())
    {
        return Err(CommandParseError::InvalidArgument(name));
    }
    Ok(value.to_owned())
}

/// Actions that require an owner, or an owner/admin, according to the frozen
/// group policy.  Unknown roles are never elevated.
pub fn authorize(role: GroupRole, command: &DfybotCommand) -> Result<(), AuthorizationError> {
    authorize_action(role, command.action())
}

/// Authorize a generic confirmation after its stored proposal has been
/// loaded.  The original action, group and operator binding must be validated
/// before this helper is called.
pub fn authorize_action(
    role: GroupRole,
    action: ModerationAction,
) -> Result<(), AuthorizationError> {
    let allowed = match action {
        ModerationAction::Help => true,
        ModerationAction::SetLearning
        | ModerationAction::SetModeration
        | ModerationAction::SetWelcome
        | ModerationAction::KnowledgePending
        | ModerationAction::KnowledgePreview
        | ModerationAction::KnowledgeConfirm
        | ModerationAction::KnowledgeReject
        | ModerationAction::Remove
        | ModerationAction::RejectJoin => role == GroupRole::Owner,
        ModerationAction::Recall
        | ModerationAction::Mute
        | ModerationAction::Unmute
        | ModerationAction::GroupInfo
        | ModerationAction::Members
        | ModerationAction::Member
        | ModerationAction::MuteStatus
        | ModerationAction::JoinRequests
        | ModerationAction::ApproveJoin => {
            matches!(role, GroupRole::Owner | GroupRole::Admin)
        }
        ModerationAction::Confirm | ModerationAction::Cancel => false,
    };
    if allowed {
        Ok(())
    } else {
        Err(AuthorizationError { action, role })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AuthorizationError {
    pub action: ModerationAction,
    pub role: GroupRole,
}

impl fmt::Display for AuthorizationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "role {:?} is not allowed to perform {}",
            self.role, self.action
        )
    }
}

impl std::error::Error for AuthorizationError {}

/// A canonical action binding.  Store this alongside the nonce hash in a
/// confirmation row; the same value must be recomputed when the confirmation
/// command arrives.  Length framing prevents concatenation ambiguity.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfirmationProposal {
    pub group_openid: String,
    pub operator_openid: String,
    pub action: ModerationAction,
    pub parameters_json: String,
}

impl ConfirmationProposal {
    pub fn from_command(
        group_openid: &str,
        operator_openid: &str,
        command: &DfybotCommand,
    ) -> Option<Self> {
        Some(Self {
            group_openid: bounded_identifier(group_openid, "group openid").ok()?,
            operator_openid: bounded_identifier(operator_openid, "operator openid").ok()?,
            action: command.action(),
            parameters_json: command.confirmation_parameters()?,
        })
    }

    pub fn binding_hash(&self) -> String {
        let mut hasher = Sha256::new();
        hasher.update(b"dfybot-moderation-proposal-v1\0");
        frame_hash_field(&mut hasher, &self.group_openid);
        frame_hash_field(&mut hasher, &self.operator_openid);
        frame_hash_field(&mut hasher, self.action.as_str());
        frame_hash_field(&mut hasher, &self.parameters_json);
        hex::encode(hasher.finalize())
    }
}

/// Create a 256-bit hex-encoded nonce from two UUIDv4 values (244 random bits
/// total). A UUIDv4 contains 122 random bits because version and variant bits
/// are fixed.
pub fn new_confirmation_nonce() -> String {
    format!(
        "{}{}",
        uuid::Uuid::new_v4().simple(),
        uuid::Uuid::new_v4().simple()
    )
}

fn frame_hash_field(hasher: &mut Sha256, field: &str) {
    hasher.update((field.len() as u64).to_be_bytes());
    hasher.update(field.as_bytes());
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfirmationBinding {
    pub nonce_hash: String,
    pub proposal_hash: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConfirmationError {
    InvalidNonce,
}

impl fmt::Display for ConfirmationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidNonce => {
                f.write_str("confirmation nonce must be 128-bit-or-longer hex text")
            }
        }
    }
}

impl std::error::Error for ConfirmationError {}

/// Hash a displayed one-time nonce.  The plaintext nonce must never be put in
/// SQLite or audit rows; only the returned hash belongs in `nonce_hash`.
pub fn hash_confirmation_nonce(nonce: &str) -> Result<String, ConfirmationError> {
    let length = nonce.chars().count();
    if !(MIN_CONFIRMATION_NONCE_CHARS..=MAX_CONFIRMATION_NONCE_CHARS).contains(&length)
        || !nonce.bytes().all(|byte| byte.is_ascii_hexdigit())
    {
        return Err(ConfirmationError::InvalidNonce);
    }
    Ok(hex::encode(Sha256::digest(nonce.as_bytes())))
}

pub fn confirmation_binding(
    nonce: &str,
    proposal: &ConfirmationProposal,
) -> Result<ConfirmationBinding, ConfirmationError> {
    Ok(ConfirmationBinding {
        nonce_hash: hash_confirmation_nonce(nonce)?,
        proposal_hash: proposal.binding_hash(),
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TargetRoleError {
    NotOrdinaryMember,
}

/// QQ's restrict-chat endpoint only accepts ordinary group members for
/// add/update. Unknown and privileged roles fail closed too.
pub fn authorize_mute_target(role: GroupRole) -> Result<(), TargetRoleError> {
    if role == GroupRole::Member {
        Ok(())
    } else {
        Err(TargetRoleError::NotOrdinaryMember)
    }
}

/// The recall endpoint only accepts messages no older than two minutes. A
/// future timestamp is rejected because it can indicate bad event data.
pub fn validate_recall_age(now: i64, message_timestamp: i64) -> bool {
    now >= message_timestamp && now.saturating_sub(message_timestamp) <= 120
}

/// Clamp a requested join-request page size to QQ's documented maximum.
/// Zero is invalid; callers should never send a larger limit to the adapter.
pub fn validate_join_request_page_size(limit: usize) -> Result<usize, CommandParseError> {
    if (1..=MAX_JOIN_REQUEST_PAGE).contains(&limit) {
        Ok(limit)
    } else {
        Err(CommandParseError::InvalidArgument("join request page size"))
    }
}

/// Validate the maximum bulk operation size documented by QQ.
pub fn validate_bulk_member_count(count: usize) -> Result<usize, CommandParseError> {
    if (1..=20).contains(&count) {
        Ok(count)
    } else {
        Err(CommandParseError::InvalidArgument("member batch size"))
    }
}

/// An in-memory rate bucket for one group. It enforces the shared per-group
/// hourly write quota and per-operator cooldowns. Persistence is not required;
/// platform-side limits remain authoritative after restart.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RateLimitState {
    group_write_times: Vec<i64>,
    operator_last_write: HashMap<String, i64>,
    operator_last_join_read: HashMap<String, i64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RateLimitKind {
    Write,
    JoinRequestRead,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RateLimitDecision {
    pub allowed: bool,
    pub retry_after_seconds: i64,
}

impl RateLimitDecision {
    const fn allow() -> Self {
        Self {
            allowed: true,
            retry_after_seconds: 0,
        }
    }

    const fn reject(retry_after_seconds: i64) -> Self {
        Self {
            allowed: false,
            retry_after_seconds,
        }
    }
}

impl RateLimitState {
    pub fn is_idle(&self, now: i64) -> bool {
        self.group_write_times
            .iter()
            .all(|timestamp| *timestamp <= now.saturating_sub(3600))
            && self
                .operator_last_write
                .values()
                .all(|timestamp| *timestamp <= now.saturating_sub(WRITE_COOLDOWN_SECONDS))
            && self.operator_last_join_read.values().all(|timestamp| {
                *timestamp <= now.saturating_sub(JOIN_REQUEST_READ_COOLDOWN_SECONDS)
            })
    }

    pub fn check_command(
        &mut self,
        command: &DfybotCommand,
        operator_openid: &str,
        now: i64,
    ) -> RateLimitDecision {
        match command.rate_limit_kind() {
            Some(kind) => self.check_and_record(kind, operator_openid, now),
            None => RateLimitDecision::allow(),
        }
    }

    pub fn check_and_record(
        &mut self,
        kind: RateLimitKind,
        operator_openid: &str,
        now: i64,
    ) -> RateLimitDecision {
        if now < 0 {
            return RateLimitDecision::reject(1);
        }
        if operator_openid.is_empty() || operator_openid.len() > MAX_IDENTIFIER_CHARS {
            return RateLimitDecision::reject(1);
        }
        self.group_write_times
            .retain(|timestamp| *timestamp > now.saturating_sub(3600));
        self.operator_last_write
            .retain(|_, timestamp| *timestamp > now.saturating_sub(WRITE_COOLDOWN_SECONDS));
        self.operator_last_join_read.retain(|_, timestamp| {
            *timestamp > now.saturating_sub(JOIN_REQUEST_READ_COOLDOWN_SECONDS)
        });
        match kind {
            RateLimitKind::Write => {
                if let Some(last) = self.operator_last_write.get(operator_openid).copied() {
                    let elapsed = now.saturating_sub(last);
                    if elapsed < WRITE_COOLDOWN_SECONDS {
                        return RateLimitDecision::reject(WRITE_COOLDOWN_SECONDS - elapsed);
                    }
                }
                if self.group_write_times.len() >= WRITE_HOURLY_LIMIT {
                    let oldest = self.group_write_times.iter().copied().min().unwrap_or(now);
                    return RateLimitDecision::reject(
                        (oldest.saturating_add(3600).saturating_sub(now)).max(1),
                    );
                }
                if self.operator_last_write.len() >= MAX_RATE_LIMIT_ACTORS
                    && !self.operator_last_write.contains_key(operator_openid)
                {
                    return RateLimitDecision::reject(1);
                }
                self.group_write_times.push(now);
                self.operator_last_write
                    .insert(operator_openid.to_owned(), now);
                RateLimitDecision::allow()
            }
            RateLimitKind::JoinRequestRead => {
                if let Some(last) = self.operator_last_join_read.get(operator_openid).copied() {
                    let elapsed = now.saturating_sub(last);
                    if elapsed < JOIN_REQUEST_READ_COOLDOWN_SECONDS {
                        return RateLimitDecision::reject(
                            JOIN_REQUEST_READ_COOLDOWN_SECONDS - elapsed,
                        );
                    }
                }
                if self.operator_last_join_read.len() >= MAX_RATE_LIMIT_ACTORS
                    && !self.operator_last_join_read.contains_key(operator_openid)
                {
                    return RateLimitDecision::reject(1);
                }
                self.operator_last_join_read
                    .insert(operator_openid.to_owned(), now);
                RateLimitDecision::allow()
            }
        }
    }
}

fn json_string(value: &str) -> String {
    // These values have already passed the control/whitespace check.  Using
    // serde_json here keeps quotes and backslashes safe without exposing a
    // general-purpose free-form parser to the command path.
    serde_json::to_string(value).unwrap_or_else(|_| "\"\"".to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parser_accepts_only_explicit_bounded_commands() {
        assert!(is_command_text("  /dfybot 禁言"));
        assert!(!is_command_text("/dfybot-admin 禁言"));
        assert_eq!(
            parse_command(" /dfybot 禁言 member-1 43200 ").unwrap(),
            DfybotCommand::Mute {
                member_openid: "member-1".into(),
                minutes: 43_200,
            }
        );
        assert_eq!(
            parse_command("/dfybot 入群申请").unwrap(),
            DfybotCommand::JoinRequests { cursor: None }
        );
        assert_eq!(
            parse_command("/dfybot 入群申请 next-page").unwrap(),
            DfybotCommand::JoinRequests {
                cursor: Some("next-page".into())
            }
        );
        assert_eq!(
            parse_command("/dfybot 入群通过 member-1 request-1 next-page").unwrap(),
            DfybotCommand::ApproveJoin {
                member_openid: "member-1".into(),
                request_id: "request-1".into(),
                cursor: Some("next-page".into()),
            }
        );
        assert!(matches!(
            parse_command("/dfybot 禁言 member-1 43201"),
            Err(CommandParseError::InvalidArgument("mute minutes"))
        ));
        assert!(matches!(
            parse_command("/dfybot 移除 member-1 extra"),
            Err(CommandParseError::WrongArgumentCount)
        ));
        assert!(is_command_text("/dfybot 移除 member-1 extra"));
        assert!(matches!(
            parse_command("请把 member-1 禁言"),
            Err(CommandParseError::NotCommand)
        ));
        assert!(matches!(
            parse_command("/dfybot 自由管理 member-1"),
            Err(CommandParseError::UnknownCommand(_))
        ));
        assert!(matches!(
            parse_command(
                "/dfybot 确认 0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
            ),
            Ok(DfybotCommand::Confirm { .. })
        ));
        assert!(parse_command("/dfybot 确认 not-a-hex-code").is_err());
    }

    #[test]
    fn welcome_and_read_only_commands_preserve_and_bound_arguments() {
        assert_eq!(
            parse_command("/dfybot 欢迎 开启").unwrap(),
            DfybotCommand::SetWelcome { enabled: true }
        );
        assert_eq!(
            parse_command("/dfybot 欢迎 文案 欢迎 {member_openid} 来到 {group_name}  ").unwrap(),
            DfybotCommand::SetWelcomeTemplate {
                template: "欢迎 {member_openid} 来到 {group_name}  ".into(),
            }
        );
        assert_eq!(
            parse_command("/dfybot 群信息").unwrap(),
            DfybotCommand::GroupInfo
        );
        assert_eq!(
            parse_command("/dfybot 成员列表 page-2").unwrap(),
            DfybotCommand::Members {
                cursor: Some("page-2".into())
            }
        );
        assert_eq!(
            parse_command("/dfybot 成员 member-1").unwrap(),
            DfybotCommand::Member {
                member_openid: "member-1".into()
            }
        );
        assert_eq!(
            parse_command("/dfybot 禁言状态").unwrap(),
            DfybotCommand::MuteStatus
        );
        for invalid in [
            "/dfybot 欢迎 文案   ",
            "/dfybot 欢迎 文案 {unknown}",
            "/dfybot 欢迎 文案 {member_openid} {member_openid}",
            "/dfybot 欢迎 文案 {group_name",
            "/dfybot 欢迎 文案 }",
        ] {
            assert!(parse_command(invalid).is_err(), "accepted {invalid:?}");
        }
        assert!(validate_welcome_template(&"x".repeat(MAX_WELCOME_TEMPLATE_CHARS)).is_ok());
        assert!(validate_welcome_template(&"x".repeat(MAX_WELCOME_TEMPLATE_CHARS + 1)).is_err());
    }

    #[test]
    fn authorization_matches_frozen_owner_admin_matrix() {
        let owner = GroupRole::Owner;
        let admin = GroupRole::Admin;
        let member = GroupRole::Member;
        let unknown = GroupRole::Unknown;
        let remove = DfybotCommand::Remove {
            member_openid: "m".into(),
        };
        let mute = DfybotCommand::Mute {
            member_openid: "m".into(),
            minutes: 1,
        };
        let reject = DfybotCommand::RejectJoin {
            member_openid: "m".into(),
            request_id: "r".into(),
            cursor: None,
        };
        assert!(authorize(owner, &remove).is_ok());
        assert!(authorize(admin, &remove).is_err());
        assert!(authorize(admin, &mute).is_ok());
        assert!(authorize(member, &mute).is_err());
        assert!(authorize(unknown, &reject).is_err());
        assert!(authorize_action(owner, ModerationAction::Remove).is_ok());
        assert!(authorize_action(admin, ModerationAction::RejectJoin).is_err());
        assert!(authorize_mute_target(GroupRole::Member).is_ok());
        assert!(authorize_mute_target(GroupRole::Owner).is_err());
        assert!(validate_recall_age(120, 0));
        assert!(!validate_recall_age(121, 0));
        assert!(!validate_recall_age(100, 101));
        assert_eq!(validate_join_request_page_size(50), Ok(50));
        assert!(validate_join_request_page_size(51).is_err());
        assert_eq!(validate_bulk_member_count(20), Ok(20));
        assert!(validate_bulk_member_count(21).is_err());

        let owner_only = [
            DfybotCommand::SetLearning { enabled: true },
            DfybotCommand::SetModeration { enabled: true },
            DfybotCommand::SetWelcome { enabled: true },
            DfybotCommand::SetWelcomeTemplate {
                template: "hello".into(),
            },
            DfybotCommand::KnowledgePending,
            DfybotCommand::KnowledgePreview { candidate_id: 1 },
            DfybotCommand::KnowledgeConfirm {
                candidate_id: 1,
                code: "c".into(),
            },
            DfybotCommand::KnowledgeReject {
                candidate_id: 1,
                code: "c".into(),
            },
            remove.clone(),
            reject.clone(),
        ];
        let owner_or_admin = [
            DfybotCommand::Recall {
                message_id: "msg".into(),
            },
            mute.clone(),
            DfybotCommand::Unmute {
                member_openid: "m".into(),
            },
            DfybotCommand::JoinRequests { cursor: None },
            DfybotCommand::GroupInfo,
            DfybotCommand::Members { cursor: None },
            DfybotCommand::Member {
                member_openid: "m".into(),
            },
            DfybotCommand::MuteStatus,
            DfybotCommand::ApproveJoin {
                member_openid: "m".into(),
                request_id: "r".into(),
                cursor: None,
            },
        ];
        for command in owner_only {
            assert!(authorize(owner, &command).is_ok());
            assert!(authorize(admin, &command).is_err());
            assert!(authorize(member, &command).is_err());
            assert!(authorize(unknown, &command).is_err());
        }
        for command in owner_or_admin {
            assert!(authorize(owner, &command).is_ok());
            assert!(authorize(admin, &command).is_ok());
            assert!(authorize(member, &command).is_err());
            assert!(authorize(unknown, &command).is_err());
        }
    }

    #[test]
    fn confirmation_binding_changes_when_scope_operator_or_parameters_change() {
        let command = DfybotCommand::Remove {
            member_openid: "member-1".into(),
        };
        let proposal = ConfirmationProposal::from_command("group-1", "owner-1", &command).unwrap();
        let original = proposal.binding_hash();
        let mut changed = proposal.clone();
        changed.group_openid = "group-2".into();
        assert_ne!(original, changed.binding_hash());
        changed = proposal.clone();
        changed.parameters_json = r#"{"member_openid":"member-2"}"#.into();
        assert_ne!(original, changed.binding_hash());
        let binding = confirmation_binding(
            &"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
            &proposal,
        )
        .unwrap();
        assert_eq!(binding.nonce_hash.len(), 64);
        assert_eq!(binding.proposal_hash, original);
        assert!(hash_confirmation_nonce("0123456789abcdef0123456789abcdef").is_err());
        assert_eq!(new_confirmation_nonce().len(), 64);
    }

    #[test]
    fn rate_limits_write_burst_and_join_reads_without_queuing() {
        let mut state = RateLimitState::default();
        assert!(
            state
                .check_and_record(RateLimitKind::Write, "owner", 100)
                .allowed
        );
        assert_eq!(
            state.check_and_record(RateLimitKind::Write, "owner", 104),
            RateLimitDecision {
                allowed: false,
                retry_after_seconds: 1
            }
        );
        assert!(
            state
                .check_and_record(RateLimitKind::Write, "owner", 105)
                .allowed
        );
        for timestamp in [110, 115, 120, 125, 130, 135, 140, 145] {
            assert!(
                state
                    .check_and_record(RateLimitKind::Write, "owner", timestamp)
                    .allowed
            );
        }
        assert!(
            !state
                .check_and_record(RateLimitKind::Write, "owner", 150)
                .allowed
        );
        assert!(
            !state
                .check_and_record(RateLimitKind::Write, "admin", 150)
                .allowed
        );
        assert!(
            state
                .check_and_record(RateLimitKind::JoinRequestRead, "owner", 150)
                .allowed
        );
        assert!(
            !state
                .check_and_record(RateLimitKind::JoinRequestRead, "owner", 159)
                .allowed
        );
        assert!(
            state
                .check_and_record(RateLimitKind::JoinRequestRead, "owner", 160)
                .allowed
        );
        assert_eq!(
            DfybotCommand::JoinRequests { cursor: None }.rate_limit_kind(),
            Some(RateLimitKind::JoinRequestRead)
        );
    }

    #[test]
    fn rate_limit_actor_buckets_have_a_bounded_fail_closed_capacity() {
        let mut reads = RateLimitState::default();
        for index in 0..MAX_RATE_LIMIT_ACTORS {
            assert!(
                reads
                    .check_and_record(
                        RateLimitKind::JoinRequestRead,
                        &format!("member-{index}"),
                        100
                    )
                    .allowed
            );
        }
        let capped = reads.clone();
        assert_eq!(
            reads.check_and_record(RateLimitKind::JoinRequestRead, "another-member", 100),
            RateLimitDecision::reject(1)
        );
        assert_eq!(reads, capped);
        assert!(
            reads
                .check_and_record(RateLimitKind::JoinRequestRead, "another-member", 110)
                .allowed
        );
    }

    #[test]
    fn rate_bucket_can_be_reclaimed_without_losing_active_quota() {
        let mut state = RateLimitState::default();
        assert!(state.is_idle(100));
        assert!(
            state
                .check_and_record(RateLimitKind::JoinRequestRead, "owner", 100)
                .allowed
        );
        assert!(!state.is_idle(109));
        assert!(state.is_idle(110));
        assert!(
            state
                .check_and_record(RateLimitKind::Write, "owner", 110)
                .allowed
        );
        assert!(!state.is_idle(3709));
        assert!(state.is_idle(3710));
    }
}
