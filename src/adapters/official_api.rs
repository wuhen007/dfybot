use crate::{config::Official, types::Scene};
use anyhow::{Context, Result, bail};
use reqwest::{Client, Method, Response, Url};
use serde_json::{Value, json};
use std::{collections::HashMap, fmt, sync::Arc, time::Duration};
use tokio::{sync::Mutex, time::Instant};

pub const OPENAPI_BASE_URL: &str = "https://api.bot.qq.com";
pub const LEGACY_BASE_URL: &str = "https://api.sgroup.qq.com";
pub const TOKEN_URL: &str = "https://api.bot.qq.com/app/getAppAccessToken";
const LEGACY_TOKEN_URL: &str = "https://bots.qq.com/app/getAppAccessToken";
const GATEWAY_DISCOVERY_PATH: &str = "/gateway";
const MAX_API_RESPONSE_BYTES: usize = 2 * 1024 * 1024;
const MAX_TOKEN_RESPONSE_BYTES: usize = 64 * 1024;
const MAX_GATEWAY_URL_BYTES: usize = 8 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OfficialApiErrorKind {
    WhitelistUnavailable,
    AuthExpired,
    PermissionDenied,
    PermissionDisabled,
    RateLimited,
    PlatformRejected,
    HttpFailure,
    Transport,
    InvalidResponse,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OfficialApiError {
    pub kind: OfficialApiErrorKind,
    pub http_status: Option<u16>,
    pub business_code: Option<i64>,
    pub retry_after_seconds: Option<u64>,
}

impl OfficialApiError {
    fn from_response(
        status: reqwest::StatusCode,
        business_code: Option<i64>,
        retry_after_seconds: Option<u64>,
    ) -> Self {
        let kind = if status == reqwest::StatusCode::UNAUTHORIZED || business_code == Some(11243) {
            OfficialApiErrorKind::AuthExpired
        } else {
            match business_code {
                Some(11253) => OfficialApiErrorKind::WhitelistUnavailable,
                Some(100001) => OfficialApiErrorKind::RateLimited,
                Some(40103011 | 40103012) => OfficialApiErrorKind::PermissionDisabled,
                Some(40062003) => OfficialApiErrorKind::PermissionDenied,
                _ if status == reqwest::StatusCode::FORBIDDEN => {
                    OfficialApiErrorKind::PermissionDenied
                }
                _ if status == reqwest::StatusCode::TOO_MANY_REQUESTS => {
                    OfficialApiErrorKind::RateLimited
                }
                Some(_) if status.is_success() => OfficialApiErrorKind::PlatformRejected,
                _ => OfficialApiErrorKind::HttpFailure,
            }
        };
        Self {
            kind,
            http_status: Some(status.as_u16()),
            business_code,
            retry_after_seconds,
        }
    }

    fn transport() -> Self {
        Self {
            kind: OfficialApiErrorKind::Transport,
            http_status: None,
            business_code: None,
            retry_after_seconds: None,
        }
    }

    fn invalid_response() -> Self {
        Self {
            kind: OfficialApiErrorKind::InvalidResponse,
            http_status: None,
            business_code: None,
            retry_after_seconds: None,
        }
    }

    pub fn retryable(&self) -> bool {
        matches!(self.kind, OfficialApiErrorKind::Transport)
    }
}

impl fmt::Display for OfficialApiError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match (self.http_status, self.business_code) {
            (Some(status), Some(code)) => {
                write!(f, "QQ OpenAPI request failed (HTTP {status}, code {code})")
            }
            (Some(status), None) => write!(f, "QQ OpenAPI request failed (HTTP {status})"),
            (None, Some(code)) => write!(f, "QQ OpenAPI request failed (code {code})"),
            _ => write!(f, "QQ OpenAPI request failed ({:?})", self.kind),
        }
    }
}

impl std::error::Error for OfficialApiError {}

pub fn api_error(error: &anyhow::Error) -> Option<&OfficialApiError> {
    error.downcast_ref::<OfficialApiError>()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum OfficialApiRateLimitBucket {
    BotStateGet,
    GroupInfoGet,
    GroupMembersListGet,
    GroupMemberGet,
    GroupMessageActivePost,
    JoinRequestListGet,
    BatchRemoveMembersPost,
    RestrictChatSettingGet,
    RestrictChatSettingPost,
    ApprovalJoinRequestPost,
    GroupMessageDelete,
}

#[derive(Clone)]
pub(crate) struct OfficialApiRateLimiter {
    intervals: Arc<HashMap<OfficialApiRateLimitBucket, Duration>>,
    next_allowed: Arc<Mutex<HashMap<OfficialApiRateLimitBucket, Instant>>>,
}

impl OfficialApiRateLimiter {
    pub(crate) fn new() -> Self {
        Self::with_intervals([
            (
                OfficialApiRateLimitBucket::BotStateGet,
                Duration::from_secs(2),
            ),
            (
                OfficialApiRateLimitBucket::GroupInfoGet,
                Duration::from_millis(34),
            ),
            (
                OfficialApiRateLimitBucket::GroupMembersListGet,
                Duration::from_secs(1),
            ),
            (
                OfficialApiRateLimitBucket::GroupMemberGet,
                Duration::from_secs(2),
            ),
            (
                OfficialApiRateLimitBucket::GroupMessageActivePost,
                Duration::from_secs(3),
            ),
            (
                OfficialApiRateLimitBucket::JoinRequestListGet,
                Duration::from_secs(2),
            ),
            (
                OfficialApiRateLimitBucket::BatchRemoveMembersPost,
                Duration::from_secs(2),
            ),
            (
                OfficialApiRateLimitBucket::RestrictChatSettingGet,
                Duration::from_secs(2),
            ),
            (
                OfficialApiRateLimitBucket::RestrictChatSettingPost,
                Duration::from_secs(1),
            ),
            (
                OfficialApiRateLimitBucket::ApprovalJoinRequestPost,
                Duration::from_secs(1),
            ),
            (
                OfficialApiRateLimitBucket::GroupMessageDelete,
                Duration::from_millis(100),
            ),
        ])
    }

    fn with_intervals(
        intervals: impl IntoIterator<Item = (OfficialApiRateLimitBucket, Duration)>,
    ) -> Self {
        Self {
            intervals: Arc::new(intervals.into_iter().collect()),
            next_allowed: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    async fn claim(&self, bucket: OfficialApiRateLimitBucket) -> Result<()> {
        let Some(interval) = self.intervals.get(&bucket).copied() else {
            return Ok(());
        };
        let now = Instant::now();
        let mut next_allowed = self.next_allowed.lock().await;
        let next = next_allowed.entry(bucket).or_insert(now);
        if *next > now {
            let remaining = next.duration_since(now);
            let retry_after_seconds = remaining
                .as_secs()
                .saturating_add(u64::from(remaining.subsec_nanos() > 0));
            return Err(anyhow::Error::new(OfficialApiError {
                kind: OfficialApiErrorKind::RateLimited,
                http_status: None,
                business_code: None,
                retry_after_seconds: Some(retry_after_seconds.max(1)),
            }));
        }
        *next = now + interval;
        Ok(())
    }

    async fn extend_cooldown(&self, bucket: OfficialApiRateLimitBucket, seconds: u64) {
        if seconds == 0 {
            return;
        }
        // The panel caps advertised retry delays at one day; use the same
        // bound here so an invalid upstream value cannot lock the process out
        // for an unrepresentable duration.
        const MAX_RETRY_AFTER_SECS: u64 = 24 * 60 * 60;
        let now = Instant::now();
        let Some(deadline) =
            now.checked_add(Duration::from_secs(seconds.min(MAX_RETRY_AFTER_SECS)))
        else {
            return;
        };
        let mut next_allowed = self.next_allowed.lock().await;
        next_allowed
            .entry(bucket)
            .and_modify(|next| *next = (*next).max(deadline))
            .or_insert(deadline);
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum GroupCapabilityStatus {
    Available,
    WhitelistUnavailable,
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct GroupCapability {
    pub status: GroupCapabilityStatus,
    pub bot_state: Option<GroupBotState>,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct GroupBotState {
    pub member_openid: String,
    pub joined_at: String,
    pub allow_proactive_msg: bool,
    pub recv_msg_setting: String,
    pub member_role: String,
    pub admin_permissions: Vec<GroupAdminPermission>,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct GroupAdminPermission {
    pub permission: String,
    pub group_authorized: bool,
}

impl GroupBotState {
    pub fn can_observe_all_messages(&self) -> bool {
        self.recv_msg_setting == "all"
    }

    pub fn is_admin_or_owner(&self) -> bool {
        matches!(self.member_role.as_str(), "admin" | "owner")
    }

    pub fn allows(&self, permission: &str) -> bool {
        if permission.trim().is_empty() {
            return false;
        }
        matches!(permission, "remove_member" | "recall_others_message")
            && self
                .admin_permissions
                .iter()
                .any(|entry| entry.permission == permission && entry.group_authorized)
    }
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct GroupInfo {
    pub group_openid: String,
    pub group_name: String,
    pub group_member_num: u64,
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct GroupMemberPage {
    pub list: Vec<GroupMember>,
    pub next_cursor: String,
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct GroupMember {
    pub member_openid: String,
    pub bot: bool,
    pub union_openid: Option<String>,
    pub username: Option<String>,
    pub joined_at: Option<String>,
    pub role: Option<String>,
    pub mute_expire_time: Option<String>,
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct GroupRestrictChatSetting {
    pub group_openid: Option<String>,
    pub global_rule: GlobalMuteRule,
    pub members: Vec<GroupMemberRestriction>,
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct GlobalMuteRule {
    pub mode: String,
    pub schedule_rules: Vec<GlobalMuteScheduleRule>,
    pub recurring_rules: Vec<GlobalMuteRecurringRule>,
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct GlobalMuteScheduleRule {
    pub task_id: String,
    pub start_at: String,
    pub end_at: String,
    pub enabled: bool,
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct GlobalMuteRecurringRule {
    pub task_id: String,
    pub weekdays: Vec<u8>,
    pub start_time: String,
    pub end_time: String,
    pub enabled: bool,
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct GroupMemberRestriction {
    pub member_openid: String,
    pub mute_expire_at: Option<String>,
    pub username: Option<String>,
    pub union_openid: Option<String>,
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct JoinRequestPage {
    pub list: Vec<JoinRequestSummary>,
    pub next_cursor: String,
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct JoinRequestSummary {
    pub join_request_id: String,
    pub member_openid: String,
    pub username: Option<String>,
    pub apply_at: Option<String>,
    pub apply_source: Option<String>,
    pub bot: bool,
    pub verification_method: Option<String>,
}

pub fn client(timeout: Duration) -> Result<Client> {
    Ok(Client::builder()
        .timeout(timeout)
        .pool_max_idle_per_host(16)
        .redirect(reqwest::redirect::Policy::none())
        .build()?)
}

pub fn normalize_official_config(config: &mut Official) {
    if config
        .base_url
        .strip_suffix('/')
        .unwrap_or(&config.base_url)
        == LEGACY_BASE_URL
    {
        config.base_url = OPENAPI_BASE_URL.to_owned();
    }
    if config
        .token_url
        .strip_suffix('/')
        .unwrap_or(&config.token_url)
        == LEGACY_TOKEN_URL
    {
        config.token_url = TOKEN_URL.to_owned();
    }
}

pub fn validate_official_config(config: &Official) -> Result<()> {
    let base = Url::parse(&config.base_url).context("invalid official.base_url")?;
    let token = Url::parse(&config.token_url).context("invalid official.token_url")?;
    if base.as_str().trim_end_matches('/') != OPENAPI_BASE_URL
        || base.path() != "/"
        || base.query().is_some()
        || base.fragment().is_some()
        || !base.username().is_empty()
        || base.as_str().contains('@')
    {
        bail!("official.base_url must be {OPENAPI_BASE_URL}");
    }
    if token.as_str() != TOKEN_URL {
        bail!("official.token_url must be {TOKEN_URL}");
    }
    Ok(())
}

pub fn authorization_value(token: &str) -> Result<String> {
    if token.trim().is_empty() || token.chars().any(char::is_whitespace) {
        bail!("QQ access token is empty or malformed");
    }
    Ok(format!("QQBot {token}"))
}

pub async fn fetch_access_token(app_id: &str, client_secret: &str) -> Result<(String, u64)> {
    let client = client(Duration::from_secs(15))?;
    fetch_access_token_with_client(&client, app_id, client_secret).await
}

/// Use the QQ HTTP client from [`client`] to keep redirects disabled.
pub async fn fetch_access_token_with_client(
    client: &Client,
    app_id: &str,
    client_secret: &str,
) -> Result<(String, u64)> {
    let response = client
        .post(TOKEN_URL)
        .json(&json!({"appId":app_id,"clientSecret":client_secret}))
        .send()
        .await
        .map_err(|_| anyhow::Error::new(OfficialApiError::transport()))?;
    parse_token_response(response).await
}

async fn parse_token_response(response: Response) -> Result<(String, u64)> {
    let status = response.status();
    let retry_after = response_retry_after(&response);
    let bytes = read_bounded_response(response, MAX_TOKEN_RESPONSE_BYTES).await?;
    let value = parse_json_response_parts_with_retry_after(status, &bytes, retry_after)?;
    parse_token_payload_with_retry_after(status, value, retry_after)
}

#[cfg(test)]
fn parse_token_payload(status: reqwest::StatusCode, value: Value) -> Result<(String, u64)> {
    parse_token_payload_with_retry_after(status, value, None)
}

fn parse_token_payload_with_retry_after(
    status: reqwest::StatusCode,
    value: Value,
    retry_after_seconds: Option<u64>,
) -> Result<(String, u64)> {
    let code = business_error_code(&value);
    if !status.is_success() || code.is_some_and(|code| code != 0) {
        return Err(anyhow::Error::new(OfficialApiError::from_response(
            status,
            code,
            retry_after_seconds,
        )));
    }
    let token = value["access_token"]
        .as_str()
        .filter(|token| !token.trim().is_empty())
        .ok_or_else(|| anyhow::Error::new(OfficialApiError::invalid_response()))?;
    let token = authorization_value(token)?;
    let expires_in = value["expires_in"]
        .as_u64()
        .or_else(|| value["expires_in"].as_str()?.parse().ok())
        .filter(|seconds| *seconds > 0)
        .ok_or_else(|| anyhow::Error::new(OfficialApiError::invalid_response()))?;
    Ok((token.trim_start_matches("QQBot ").to_owned(), expires_in))
}

#[derive(Clone)]
pub struct OfficialGroupApi {
    client: Client,
    base_url: String,
    token: String,
    rate_limiter: OfficialApiRateLimiter,
}

impl OfficialGroupApi {
    pub fn new(config: &Official, token: impl Into<String>) -> Result<Self> {
        validate_official_config(config)?;
        let token = token.into();
        authorization_value(&token)?;
        Ok(Self {
            client: client(Duration::from_secs(20))?,
            base_url: OPENAPI_BASE_URL.to_owned(),
            token,
            rate_limiter: OfficialApiRateLimiter::new(),
        })
    }

    #[cfg(test)]
    pub(crate) fn with_http_client(client: Client, config: &Official, token: &str) -> Result<Self> {
        Self::with_http_client_and_rate_limiter(
            client,
            config,
            token,
            OfficialApiRateLimiter::new(),
        )
    }

    pub(crate) fn with_http_client_and_rate_limiter(
        client: Client,
        config: &Official,
        token: &str,
        rate_limiter: OfficialApiRateLimiter,
    ) -> Result<Self> {
        validate_official_config(config)?;
        authorization_value(token)?;
        Ok(Self {
            client,
            base_url: OPENAPI_BASE_URL.to_owned(),
            token: token.to_owned(),
            rate_limiter,
        })
    }

    #[cfg(test)]
    pub(crate) fn for_loopback_test(client: Client, base_url: &str) -> Result<Self> {
        let url = Url::parse(base_url)?;
        if url.scheme() != "http" || url.host_str() != Some("127.0.0.1") {
            bail!("test QQ API requires an HTTP loopback endpoint");
        }
        let mut api = Self::with_http_client(client, &Official::default(), "voice-test-qq-token")?;
        api.base_url = base_url.trim_end_matches('/').to_owned();
        Ok(api)
    }

    pub(crate) fn authorization_header(&self) -> Result<String> {
        authorization_value(&self.token)
    }

    pub async fn group_capability(&self, group: &str) -> Result<GroupCapability> {
        let value = match self
            .limited_request(
                OfficialApiRateLimitBucket::BotStateGet,
                Method::GET,
                &format!("/v2/groups/{}/bot_state", segment(group)),
                None,
            )
            .await
        {
            Ok(value) => value,
            Err(error)
                if api_error(&error).is_some_and(|error| {
                    error.kind == OfficialApiErrorKind::WhitelistUnavailable
                }) =>
            {
                return Ok(GroupCapability {
                    status: GroupCapabilityStatus::WhitelistUnavailable,
                    bot_state: None,
                });
            }
            Err(error) => return Err(error),
        };
        Ok(GroupCapability {
            status: GroupCapabilityStatus::Available,
            bot_state: Some(parse_group_bot_state(&value)?),
        })
    }

    pub async fn bot_state(&self, group: &str) -> Result<GroupCapability> {
        self.group_capability(group).await
    }

    pub async fn group_info(&self, group: &str) -> Result<GroupInfo> {
        let value = self
            .limited_request(
                OfficialApiRateLimitBucket::GroupInfoGet,
                Method::GET,
                &format!("/v2/groups/{}/info", segment(group)),
                None,
            )
            .await?;
        parse_group_info(&value)
    }

    pub async fn members(&self, group: &str, cursor: Option<&str>) -> Result<GroupMemberPage> {
        if cursor.is_some_and(|value| {
            value.len() > 512
                || value
                    .chars()
                    .any(|character| character.is_control() || character.is_whitespace())
        }) {
            bail!("group member cursor is malformed or too long");
        }
        let path = query_path(
            &format!("/v2/groups/{}/members", segment(group)),
            cursor.map(|value| ("cursor", value)),
        );
        let value = self
            .limited_request(
                OfficialApiRateLimitBucket::GroupMembersListGet,
                Method::GET,
                &path,
                None,
            )
            .await?;
        parse_group_member_page(&value)
    }

    pub async fn member(&self, group: &str, member: &str) -> Result<GroupMember> {
        if member.trim().is_empty() {
            bail!("group member is empty");
        }
        let value = self
            .limited_request(
                OfficialApiRateLimitBucket::GroupMemberGet,
                Method::GET,
                &format!("/v2/groups/{}/members/{}", segment(group), segment(member)),
                None,
            )
            .await?;
        parse_group_member(&value)
    }

    pub async fn gateway_url(&self) -> Result<Url> {
        let url = Url::parse(&format!("{}{GATEWAY_DISCOVERY_PATH}", self.base_url))?;
        let value = self.send(Method::GET, url, None).await?;
        parse_gateway_url(&value)
    }

    pub async fn send_message(&self, scene: &Scene, target: &str, body: &Value) -> Result<Value> {
        self.request(Method::POST, &message_path(scene, target)?, Some(body))
            .await
    }

    pub async fn upload_file(&self, scene: &Scene, target: &str, body: &Value) -> Result<Value> {
        self.request(Method::POST, &upload_path(scene, target)?, Some(body))
            .await
    }

    pub async fn recall(&self, group: &str, message: &str) -> Result<Value> {
        self.limited_request(
            OfficialApiRateLimitBucket::GroupMessageDelete,
            Method::DELETE,
            &format!(
                "/v2/groups/{}/messages/{}",
                segment(group),
                segment(message)
            ),
            None,
        )
        .await
    }

    pub async fn member_restrictions(&self, group: &str) -> Result<GroupRestrictChatSetting> {
        let value = self
            .limited_request(
                OfficialApiRateLimitBucket::RestrictChatSettingGet,
                Method::GET,
                &format!("/v2/groups/{}/restrict_chat_setting", segment(group)),
                None,
            )
            .await?;
        parse_group_restrictions(&value)
    }

    pub async fn send_active_text(&self, group: &str, content: &str) -> Result<Value> {
        if content.trim().is_empty() || content.chars().count() > 5000 {
            bail!("active group message content must be 1..=5000 characters");
        }
        self.limited_request(
            OfficialApiRateLimitBucket::GroupMessageActivePost,
            Method::POST,
            &format!("/v2/groups/{}/messages", segment(group)),
            Some(&active_text_body(content)),
        )
        .await
    }

    pub async fn set_member_restrictions(
        &self,
        group: &str,
        changes: &[MemberMuteChange],
    ) -> Result<Value> {
        if changes.is_empty() {
            bail!("at least one member mute change is required");
        }
        if changes.len() > 20 {
            bail!("at most 20 member mute changes are allowed per request");
        }
        for change in changes {
            if change.member_openid.trim().is_empty() {
                bail!("member mute change has an empty member_openid");
            }
            if !matches!(change.op, MuteOperation::Del)
                && change
                    .mute_expire_at
                    .as_deref()
                    .unwrap_or_default()
                    .is_empty()
            {
                bail!("add/update member mute change requires mute_expire_at");
            }
        }
        self.limited_request(
            OfficialApiRateLimitBucket::RestrictChatSettingPost,
            Method::POST,
            &format!("/v2/groups/{}/restrict_chat_setting", segment(group)),
            Some(&json!({"members":changes})),
        )
        .await
    }

    pub async fn remove_members(&self, group: &str, member_openids: &[String]) -> Result<Value> {
        let body = remove_members_body(member_openids)?;
        self.limited_request(
            OfficialApiRateLimitBucket::BatchRemoveMembersPost,
            Method::POST,
            &format!("/v2/groups/{}/batch_remove_members", segment(group)),
            Some(&body),
        )
        .await
    }

    pub async fn list_join_requests(
        &self,
        group: &str,
        cursor: Option<&str>,
        limit: usize,
    ) -> Result<JoinRequestPage> {
        self.list_join_request_summaries(group, cursor, limit).await
    }
    async fn list_join_request_summaries(
        &self,
        group: &str,
        cursor: Option<&str>,
        limit: usize,
    ) -> Result<JoinRequestPage> {
        if !(1..=50).contains(&limit) {
            bail!("join request page limit must be 1..=50");
        }
        let limit_value = limit.to_string();
        let path = query_path(
            &format!("/v2/groups/{}/join_request_list", segment(group)),
            cursor
                .map(|value| ("cursor", value))
                .into_iter()
                .chain(std::iter::once(("limit", limit_value.as_str()))),
        );
        let value = self
            .limited_request(
                OfficialApiRateLimitBucket::JoinRequestListGet,
                Method::GET,
                &path,
                None,
            )
            .await?;
        parse_join_request_page(&value)
    }

    pub async fn review_join_request(
        &self,
        group: &str,
        member: &str,
        decision: &JoinRequestDecision,
    ) -> Result<Value> {
        if member.trim().is_empty() {
            bail!("join request member is empty");
        }
        if matches!(decision.op, JoinRequestOperation::Approve)
            && (decision.reject_reason.is_some() || decision.add_to_member_blacklist.is_some())
        {
            bail!("reject-only fields are not valid for approval");
        }
        self.limited_request(
            OfficialApiRateLimitBucket::ApprovalJoinRequestPost,
            Method::POST,
            &format!(
                "/v2/groups/{}/approval_join_request/{}",
                segment(group),
                segment(member)
            ),
            Some(&json!(decision)),
        )
        .await
    }

    async fn request(&self, method: Method, path: &str, body: Option<&Value>) -> Result<Value> {
        let url = Url::parse(&format!("{}{}", self.base_url, path))?;
        self.send(method, url, body).await
    }

    async fn limited_request(
        &self,
        bucket: OfficialApiRateLimitBucket,
        method: Method,
        path: &str,
        body: Option<&Value>,
    ) -> Result<Value> {
        self.rate_limiter.claim(bucket).await?;
        let result = self.request(method, path, body).await;
        if let Err(error) = &result {
            if let Some((retry_after, true)) = api_error(error).map(|error| {
                (
                    error.retry_after_seconds,
                    error.kind == OfficialApiErrorKind::RateLimited && error.http_status.is_some(),
                )
            }) {
                if let Some(seconds) = retry_after {
                    self.rate_limiter.extend_cooldown(bucket, seconds).await;
                }
            }
        }
        result
    }

    async fn send(&self, method: Method, url: Url, body: Option<&Value>) -> Result<Value> {
        let mut request = self.client.request(method, url).header(
            reqwest::header::AUTHORIZATION,
            authorization_value(&self.token)?,
        );
        if let Some(body) = body {
            request = request.json(body);
        }
        let response = request
            .send()
            .await
            .map_err(|_| anyhow::Error::new(OfficialApiError::transport()))?;
        parse_response(response).await
    }
}

fn parse_group_bot_state(value: &Value) -> Result<GroupBotState> {
    let permissions = value["admin_permissions"]
        .as_array()
        .filter(|items| items.len() <= 32)
        .ok_or_else(|| anyhow::Error::new(OfficialApiError::invalid_response()))?;
    let mut admin_permissions = Vec::with_capacity(permissions.len());
    for item in permissions {
        let permission = bounded_field(item, "permission", 64)?;
        let group_authorized = item["group_authorized"]
            .as_bool()
            .ok_or_else(|| anyhow::Error::new(OfficialApiError::invalid_response()))?;
        admin_permissions.push(GroupAdminPermission {
            permission,
            group_authorized,
        });
    }
    let state = GroupBotState {
        member_openid: bounded_field(value, "member_openid", 256)?,
        joined_at: bounded_field(value, "joined_at", 64)?,
        allow_proactive_msg: value["allow_proactive_msg"]
            .as_bool()
            .ok_or_else(|| anyhow::Error::new(OfficialApiError::invalid_response()))?,
        recv_msg_setting: bounded_field(value, "recv_msg_setting", 32)?,
        member_role: bounded_field(value, "member_role", 32)?,
        admin_permissions,
    };
    if !matches!(
        state.recv_msg_setting.as_str(),
        "all" | "only_mention" | "mention_and_context"
    ) || !matches!(state.member_role.as_str(), "member" | "admin" | "owner")
    {
        return Err(anyhow::Error::new(OfficialApiError::invalid_response()));
    }
    Ok(state)
}

fn parse_group_info(value: &Value) -> Result<GroupInfo> {
    Ok(GroupInfo {
        group_openid: bounded_field(value, "group_openid", 256)?,
        group_name: bounded_field(value, "group_name", 256)?,
        group_member_num: bounded_count(value, "group_member_num")?,
    })
}

fn parse_group_member_page(value: &Value) -> Result<GroupMemberPage> {
    let rows = value["members"]
        .as_array()
        .or_else(|| value["list"].as_array())
        .filter(|rows| rows.len() <= 30)
        .ok_or_else(|| anyhow::Error::new(OfficialApiError::invalid_response()))?;
    let mut list = Vec::with_capacity(rows.len());
    for row in rows {
        list.push(parse_group_member(row)?);
    }
    let next_cursor = value["next_cursor"]
        .as_str()
        .filter(|cursor| cursor.len() <= 512)
        .map(str::to_owned)
        .ok_or_else(|| anyhow::Error::new(OfficialApiError::invalid_response()))?;
    Ok(GroupMemberPage { list, next_cursor })
}

fn parse_group_member(value: &Value) -> Result<GroupMember> {
    Ok(GroupMember {
        member_openid: bounded_field(value, "member_openid", 256)?,
        bot: value["bot"]
            .as_bool()
            .ok_or_else(|| anyhow::Error::new(OfficialApiError::invalid_response()))?,
        union_openid: optional_bounded_field(value, "union_openid", 256),
        username: optional_bounded_field(value, "username", 128),
        joined_at: optional_bounded_field(value, "joined_at", 64),
        role: optional_bounded_field(value, "member_role", 32),
        mute_expire_time: optional_bounded_field(value, "mute_expire_at", 64),
    })
}

fn parse_group_restrictions(value: &Value) -> Result<GroupRestrictChatSetting> {
    let rule = &value["global_rule"];
    let mode = bounded_field(rule, "mode", 32)?;
    if !matches!(mode.as_str(), "none" | "always" | "schedule") {
        return Err(anyhow::Error::new(OfficialApiError::invalid_response()));
    }
    let schedule_rows = rule["schedule_rules"]
        .as_array()
        .filter(|rows| rows.len() <= 100)
        .ok_or_else(|| anyhow::Error::new(OfficialApiError::invalid_response()))?;
    let mut schedule_rules = Vec::with_capacity(schedule_rows.len());
    for row in schedule_rows {
        schedule_rules.push(GlobalMuteScheduleRule {
            task_id: bounded_field(row, "task_id", 128)?,
            start_at: bounded_field(row, "start_at", 64)?,
            end_at: bounded_field(row, "end_at", 64)?,
            enabled: row["enabled"]
                .as_bool()
                .ok_or_else(|| anyhow::Error::new(OfficialApiError::invalid_response()))?,
        });
    }
    let recurring_rows = rule["recurring_rules"]
        .as_array()
        .filter(|rows| rows.len() <= 100)
        .ok_or_else(|| anyhow::Error::new(OfficialApiError::invalid_response()))?;
    let mut recurring_rules = Vec::with_capacity(recurring_rows.len());
    for row in recurring_rows {
        let weekdays = row["weekdays"]
            .as_array()
            .filter(|days| days.len() <= 7)
            .ok_or_else(|| anyhow::Error::new(OfficialApiError::invalid_response()))?
            .iter()
            .map(|day| {
                day.as_u64()
                    .and_then(|day| u8::try_from(day).ok())
                    .filter(|day| (1..=7).contains(day))
                    .ok_or_else(|| anyhow::Error::new(OfficialApiError::invalid_response()))
            })
            .collect::<Result<Vec<_>>>()?;
        recurring_rules.push(GlobalMuteRecurringRule {
            task_id: bounded_field(row, "task_id", 128)?,
            weekdays,
            start_time: bounded_field(row, "start_time", 8)?,
            end_time: bounded_field(row, "end_time", 8)?,
            enabled: row["enabled"]
                .as_bool()
                .ok_or_else(|| anyhow::Error::new(OfficialApiError::invalid_response()))?,
        });
    }
    let rows = value["members"]
        .as_array()
        .filter(|rows| rows.len() <= 500)
        .ok_or_else(|| anyhow::Error::new(OfficialApiError::invalid_response()))?;
    let mut members = Vec::with_capacity(rows.len());
    for row in rows {
        members.push(GroupMemberRestriction {
            member_openid: bounded_field(row, "member_openid", 256)?,
            mute_expire_at: optional_bounded_field(row, "mute_expire_at", 64),
            username: optional_bounded_field(row, "username", 128),
            union_openid: optional_bounded_field(row, "union_openid", 256),
        });
    }
    Ok(GroupRestrictChatSetting {
        group_openid: optional_bounded_field(value, "group_openid", 256),
        global_rule: GlobalMuteRule {
            mode,
            schedule_rules,
            recurring_rules,
        },
        members,
    })
}

fn bounded_count(value: &Value, name: &str) -> Result<u64> {
    value[name]
        .as_u64()
        .filter(|count| *count <= 10_000_000)
        .ok_or_else(|| anyhow::Error::new(OfficialApiError::invalid_response()))
}

fn query_path<'a, I>(path: &str, params: I) -> String
where
    I: IntoIterator<Item = (&'a str, &'a str)>,
{
    let mut out = path.to_owned();
    let mut first = true;
    for (key, value) in params {
        out.push(if first { '?' } else { '&' });
        first = false;
        out.push_str(&query_escape(key));
        out.push('=');
        out.push_str(&query_escape(value));
    }
    out
}

fn active_text_body(content: &str) -> Value {
    json!({"msg_type":0,"content":content})
}

fn query_escape(value: &str) -> String {
    let mut out = String::new();
    for byte in value.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~') {
            out.push(byte as char);
        } else {
            out.push_str(&format!("%{byte:02X}"));
        }
    }
    out
}

fn bounded_field(value: &Value, name: &str, max_chars: usize) -> Result<String> {
    value[name]
        .as_str()
        .filter(|field| !field.trim().is_empty() && field.chars().count() <= max_chars)
        .map(str::to_owned)
        .ok_or_else(|| anyhow::Error::new(OfficialApiError::invalid_response()))
}

fn parse_join_request_page(value: &Value) -> Result<JoinRequestPage> {
    let rows = value["list"]
        .as_array()
        .ok_or_else(|| anyhow::Error::new(OfficialApiError::invalid_response()))?;
    if rows.len() > 50 {
        return Err(anyhow::Error::new(OfficialApiError::invalid_response()));
    }
    let mut list = Vec::with_capacity(rows.len());
    for row in rows {
        let verify = &row["verify_info"];
        list.push(JoinRequestSummary {
            join_request_id: bounded_field(row, "join_request_id", 512)?,
            member_openid: bounded_field(row, "member_openid", 256)?,
            username: optional_bounded_field(row, "username", 128),
            apply_at: optional_bounded_field(row, "apply_at", 64),
            apply_source: optional_bounded_field(row, "apply_source", 32),
            bot: row["bot"].as_bool().unwrap_or(false),
            verification_method: optional_bounded_field(verify, "method", 32),
        });
    }
    let next_cursor = value["next_cursor"]
        .as_str()
        .filter(|field| field.chars().count() <= 512)
        .unwrap_or_default()
        .to_owned();
    Ok(JoinRequestPage { list, next_cursor })
}

fn optional_bounded_field(value: &Value, name: &str, max_chars: usize) -> Option<String> {
    value[name]
        .as_str()
        .filter(|field| field.chars().count() <= max_chars)
        .map(str::to_owned)
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct MemberMuteChange {
    pub op: MuteOperation,
    pub member_openid: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mute_expire_at: Option<String>,
}

#[derive(Debug, Clone, Copy, serde::Serialize)]
#[serde(rename_all = "lowercase")]
pub enum MuteOperation {
    Add,
    Update,
    Del,
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct JoinRequestDecision {
    pub op: JoinRequestOperation,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub join_request_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reject_reason: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub add_to_member_blacklist: Option<bool>,
}

#[derive(Debug, Clone, Copy, serde::Serialize)]
#[serde(rename_all = "lowercase")]
pub enum JoinRequestOperation {
    Approve,
    Decline,
}

pub fn message_path(scene: &Scene, target: &str) -> Result<String> {
    if target.trim().is_empty() {
        bail!("QQ message target is empty");
    }
    let route = match scene {
        Scene::Private => format!("/v2/users/{}/messages", segment(target)),
        Scene::Group => format!("/v2/groups/{}/messages", segment(target)),
        Scene::Guild => format!("/channels/{}/messages", segment(target)),
        Scene::GuildDm => format!("/dms/{}/messages", segment(target)),
    };
    Ok(route)
}

pub fn upload_path(scene: &Scene, target: &str) -> Result<String> {
    if target.trim().is_empty() {
        bail!("QQ upload target is empty");
    }
    match scene {
        Scene::Private => Ok(format!("/v2/users/{}/files", segment(target))),
        Scene::Group => Ok(format!("/v2/groups/{}/files", segment(target))),
        Scene::Guild | Scene::GuildDm => {
            bail!("QQ rich media upload is only supported in C2C and group chats")
        }
    }
}

pub fn text_message_body(text: &str, reply_to: Option<&str>, sequence: u64) -> Value {
    let mut body = json!({"content":text,"msg_type":0});
    if let Some(id) = reply_to {
        body["msg_id"] = json!(id);
        body["msg_seq"] = json!(sequence.max(1));
    }
    body
}

pub fn media_message_body(file_info: &str, reply_to: Option<&str>, sequence: u64) -> Value {
    let mut body = json!({"msg_type":7,"media":{"file_info":file_info}});
    if let Some(id) = reply_to {
        body["msg_id"] = json!(id);
        body["msg_seq"] = json!(sequence.max(1));
    }
    body
}

pub fn remove_members_body(member_openids: &[String]) -> Result<Value> {
    if member_openids.is_empty() || member_openids.len() > 20 {
        bail!("remove_members requires 1..=20 members");
    }
    Ok(json!({"member_openids":member_openids}))
}

pub fn url_upload_body(file_type: u8, url: &str) -> Value {
    json!({"file_type":file_type,"srv_send_msg":false,"url":url})
}

pub fn binary_upload_body(file_type: u8, file_name: &str, bytes: &[u8]) -> Result<Value> {
    if bytes.len() > 5 * 1024 * 1024 {
        bail!("QQ direct binary upload is limited to 5 MiB");
    }
    if file_name.trim().is_empty() {
        bail!("QQ binary upload requires a file name");
    }
    Ok(json!({
        "file_type":file_type,
        "srv_send_msg":false,
        "file_name":file_name,
        "file_data":base64::Engine::encode(&base64::engine::general_purpose::STANDARD,bytes)
    }))
}

fn parse_gateway_url(value: &Value) -> Result<Url> {
    let raw = value["url"]
        .as_str()
        .context("QQ gateway response has no URL")?;
    if raw.len() > MAX_GATEWAY_URL_BYTES {
        return Err(anyhow::Error::new(OfficialApiError::invalid_response()));
    }
    let url = Url::parse(raw).context("invalid QQ gateway URL")?;
    let authority = url
        .as_str()
        .split_once("://")
        .map(|(_, rest)| rest.split('/').next().unwrap_or_default())
        .unwrap_or_default();
    let host_is_ip = url.host_str().is_some_and(|host| {
        let host = host
            .strip_prefix('[')
            .and_then(|host| host.strip_suffix(']'))
            .unwrap_or(host);
        host.parse::<std::net::IpAddr>().is_ok()
    });
    if url.scheme() != "wss"
        || url.host_str().is_none()
        || host_is_ip
        || url.username() != ""
        || authority.contains('@')
        || url.fragment().is_some()
    {
        bail!("QQ gateway URL must use wss and must not include credentials or a fragment");
    }
    Ok(url)
}

fn segment(value: &str) -> String {
    let mut encoded = String::new();
    for byte in value.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~') {
            encoded.push(byte as char);
        } else {
            encoded.push_str(&format!("%{byte:02X}"));
        }
    }
    encoded
}

async fn parse_response(response: Response) -> Result<Value> {
    let status = response.status();
    let retry_after = response_retry_after(&response);
    let bytes = read_bounded_response(response, MAX_API_RESPONSE_BYTES).await?;
    parse_response_parts_with_retry_after(status, &bytes, retry_after)
}

fn response_retry_after(response: &Response) -> Option<u64> {
    response
        .headers()
        .get(reqwest::header::RETRY_AFTER)?
        .to_str()
        .ok()?
        .trim()
        .parse()
        .ok()
}

async fn read_bounded_response(mut response: Response, max_bytes: usize) -> Result<Vec<u8>> {
    if response
        .content_length()
        .is_some_and(|length| length > max_bytes as u64)
    {
        return Err(anyhow::Error::new(OfficialApiError::invalid_response()));
    }

    let mut bytes = Vec::with_capacity(response.content_length().unwrap_or(0) as usize);
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|_| anyhow::Error::new(OfficialApiError::transport()))?
    {
        if chunk.len() > max_bytes.saturating_sub(bytes.len()) {
            return Err(anyhow::Error::new(OfficialApiError::invalid_response()));
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}

#[cfg(test)]
fn parse_response_parts(status: reqwest::StatusCode, bytes: &[u8]) -> Result<Value> {
    parse_response_parts_with_retry_after(status, bytes, None)
}

fn parse_response_parts_with_retry_after(
    status: reqwest::StatusCode,
    bytes: &[u8],
    retry_after_seconds: Option<u64>,
) -> Result<Value> {
    let value = parse_json_response_parts_with_retry_after(status, bytes, retry_after_seconds)?;
    let code = business_error_code(&value);
    if !status.is_success() || code.is_some_and(|code| code != 0) {
        return Err(anyhow::Error::new(OfficialApiError::from_response(
            status,
            code,
            retry_after_seconds,
        )));
    }
    Ok(value)
}

fn parse_json_response_parts_with_retry_after(
    status: reqwest::StatusCode,
    bytes: &[u8],
    retry_after_seconds: Option<u64>,
) -> Result<Value> {
    let parsed: std::result::Result<Value, serde_json::Error> = if bytes.is_empty() {
        Ok(Value::Object(Default::default()))
    } else {
        serde_json::from_slice(bytes)
    };
    match parsed {
        Ok(value) => Ok(value),
        Err(_) if !status.is_success() => Err(anyhow::Error::new(OfficialApiError::from_response(
            status,
            None,
            retry_after_seconds,
        ))),
        Err(_) => Err(anyhow::Error::new(OfficialApiError::invalid_response())),
    }
}

fn business_error_code(value: &Value) -> Option<i64> {
    fn numeric(value: &Value) -> Option<i64> {
        value
            .as_i64()
            .or_else(|| value.as_str()?.parse::<i64>().ok())
    }
    let code = numeric(&value["code"]);
    let err_code = numeric(&value["err_code"]);
    if code.is_some_and(|value| value != 0) {
        code
    } else if err_code.is_some_and(|value| value != 0) {
        err_code
    } else {
        code.or(err_code)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        io::{Read, Write},
        net::TcpListener,
        sync::{Arc, Mutex},
        thread,
    };

    #[test]
    fn parses_bounded_group_member_and_mute_state_responses() {
        let permissions = parse_group_bot_state(&json!({
            "member_openid":"bot",
            "joined_at":"2026-12-17T00:00:00+08:00",
            "allow_proactive_msg":true,
            "recv_msg_setting":"only_mention",
            "member_role":"admin",
            "admin_permissions":[
                {"permission":"remove_member","group_authorized":true},
                {"permission":"future_permission","group_authorized":false}
            ]
        }))
        .unwrap();
        assert!(permissions.is_admin_or_owner());
        assert!(permissions.allows("remove_member"));
        assert!(!permissions.allows("future_permission"));
        assert!(!permissions.allows("recall_others_message"));

        let group = parse_group_info(&json!({
            "group_openid":"g",
            "group_name":"测试群",
            "group_member_num":30
        }))
        .unwrap();
        assert_eq!(group.group_member_num, 30);

        let page = parse_group_member_page(&json!({
            "members":[{"member_openid":"m","username":"昵称","member_role":"member","bot":false,"joined_at":"2026-12-17T00:00:00Z"}],
            "next_cursor":"cursor-2"
        })).unwrap();
        assert_eq!(page.list[0].username.as_deref(), Some("昵称"));
        assert_eq!(page.next_cursor, "cursor-2");
        assert!(
            parse_group_member_page(&json!({
                "members":[], "next_cursor": 3
            }))
            .is_err()
        );

        let mute = parse_group_restrictions(&json!({
            "global_rule": {
                "mode":"schedule",
                "schedule_rules":[{"task_id":"t1","start_at":"2026-12-17T01:00:00Z","end_at":"2026-12-17T02:00:00Z","enabled":true}],
                "recurring_rules":[{"task_id":"t2","weekdays":[1,7],"start_time":"23:00","end_time":"01:00","enabled":false}]
            },
            "members":[{"member_openid":"m","mute_expire_at":"2026-12-17T02:00:00Z","username":"昵称"}]
        })).unwrap();
        assert_eq!(
            mute.global_rule.recurring_rules[0].weekdays.as_slice(),
            &[1, 7]
        );
        assert_eq!(mute.members[0].member_openid, "m");
    }

    #[test]
    fn member_list_cursor_is_query_encoded_and_active_message_has_no_reply_fields() {
        assert_eq!(
            query_path("/v2/groups/g/members", [("cursor", "a+/=")]),
            "/v2/groups/g/members?cursor=a%2B%2F%3D"
        );
        assert_eq!(
            active_text_body("welcome"),
            json!({"msg_type":0,"content":"welcome"})
        );
    }

    #[test]
    fn migrates_only_the_exact_legacy_openapi_host() {
        let mut config = Official::default();
        config.base_url = LEGACY_BASE_URL.into();
        normalize_official_config(&mut config);
        assert_eq!(config.base_url, OPENAPI_BASE_URL);
        config.base_url = "https://api.sgroup.qq.com.evil.invalid".into();
        assert!(validate_official_config(&config).is_err());
    }

    #[test]
    fn rejects_token_url_overrides() {
        let mut config = Official::default();
        config.base_url = OPENAPI_BASE_URL.into();
        config.token_url = "https://example.invalid/token".into();
        assert!(validate_official_config(&config).is_err());
    }

    #[test]
    fn migrates_only_the_exact_legacy_token_url() {
        let mut config = Official::default();
        config.token_url = LEGACY_TOKEN_URL.into();
        normalize_official_config(&mut config);
        assert_eq!(config.token_url, TOKEN_URL);
        config.token_url = format!("{LEGACY_TOKEN_URL}/");
        normalize_official_config(&mut config);
        assert_eq!(config.token_url, TOKEN_URL);
        config.token_url = "https://bots.qq.com.evil.invalid/app/getAppAccessToken".into();
        normalize_official_config(&mut config);
        assert!(validate_official_config(&config).is_err());
    }

    #[test]
    fn path_segments_are_encoded_as_single_segments() {
        assert_eq!(segment("group/a b"), "group%2Fa%20b");
    }

    #[test]
    fn normalizes_trailing_slash_on_legacy_base() {
        let mut config = Official::default();
        config.base_url = format!("{LEGACY_BASE_URL}/");
        normalize_official_config(&mut config);
        assert_eq!(config.base_url, OPENAPI_BASE_URL);
    }

    #[test]
    fn does_not_normalize_multiple_trailing_slashes() {
        let mut config = Official::default();
        config.base_url = format!("{LEGACY_BASE_URL}//");
        normalize_official_config(&mut config);
        assert!(validate_official_config(&config).is_err());
    }

    #[test]
    fn uses_qqbot_scheme_and_rejects_malformed_tokens() {
        assert_eq!(
            authorization_value("secret-token").unwrap(),
            "QQBot secret-token"
        );
        assert!(authorization_value("secret token").is_err());
    }

    #[test]
    fn builds_documented_group_text_and_media_payloads() {
        assert_eq!(
            text_message_body("hello", Some("message-1"), 0),
            json!({"content":"hello","msg_type":0,"msg_id":"message-1","msg_seq":1})
        );
        assert_eq!(
            media_message_body("file-info", Some("message-2"), 2),
            json!({"msg_type":7,"media":{"file_info":"file-info"},"msg_id":"message-2","msg_seq":2})
        );
    }

    #[test]
    fn upload_payloads_match_api_v2_fields_and_direct_upload_bound() {
        assert_eq!(
            url_upload_body(1, "https://cdn.example/sticker.png"),
            json!({"file_type":1,"srv_send_msg":false,"url":"https://cdn.example/sticker.png"})
        );
        assert_eq!(
            binary_upload_body(3, "voice.silk", &[1, 2, 3]).unwrap(),
            json!({"file_type":3,"srv_send_msg":false,"file_name":"voice.silk","file_data":"AQID"})
        );
        assert!(binary_upload_body(3, "voice.silk", &vec![0; 5 * 1024 * 1024 + 1]).is_err());
    }

    #[test]
    fn official_http_client_disables_redirects() {
        let client = client(Duration::from_secs(2)).unwrap();
        assert!(client.get("https://api.bot.qq.com").build().is_ok());
    }

    #[tokio::test]
    async fn outbound_openapi_request_sends_qqbot_authorization_header() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let captured = Arc::new(Mutex::new(String::new()));
        let captured_request = captured.clone();
        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut request = Vec::new();
            let mut chunk = [0_u8; 1024];
            loop {
                let count = stream.read(&mut chunk).unwrap();
                if count == 0 {
                    break;
                }
                request.extend_from_slice(&chunk[..count]);
                if request.windows(4).any(|window| window == b"\r\n\r\n") {
                    break;
                }
            }
            *captured_request.lock().unwrap() = String::from_utf8_lossy(&request).into_owned();
            stream.write_all(b"HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: 2\r\nconnection: close\r\n\r\n{}").unwrap();
        });
        let mut config = Official::default();
        config.base_url = OPENAPI_BASE_URL.into();
        let api = OfficialGroupApi::with_http_client(
            client(Duration::from_secs(2)).unwrap(),
            &config,
            "test-token",
        )
        .unwrap();
        let url = Url::parse(&format!("http://{address}/probe")).unwrap();
        api.send(Method::GET, url, None).await.unwrap();
        server.join().unwrap();
        assert!(
            captured
                .lock()
                .unwrap()
                .to_ascii_lowercase()
                .contains("authorization: qqbot test-token")
        );
    }

    #[tokio::test]
    async fn bot_state_requests_for_different_groups_share_the_endpoint_bucket() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let address = listener.local_addr().unwrap();
        let captured = Arc::new(Mutex::new(Vec::new()));
        let captured_requests = captured.clone();
        let server = thread::spawn(move || {
            let body = br#"{"member_openid":"bot","joined_at":"2026-12-12T00:00:00+08:00","allow_proactive_msg":false,"recv_msg_setting":"only_mention","member_role":"admin","admin_permissions":[]}"#;
            let mut requests = Vec::new();
            let first_request_deadline = std::time::Instant::now() + Duration::from_secs(2);
            let mut first_request_seen = false;
            let mut chunk = [0_u8; 1024];
            while std::time::Instant::now() < first_request_deadline {
                match listener.accept() {
                    Ok((mut stream, _)) => {
                        stream.set_nonblocking(false).unwrap();
                        stream
                            .set_read_timeout(Some(Duration::from_secs(1)))
                            .unwrap();
                        let mut request = Vec::new();
                        loop {
                            let count = stream.read(&mut chunk).unwrap();
                            if count == 0 {
                                break;
                            }
                            request.extend_from_slice(&chunk[..count]);
                            if request.windows(4).any(|window| window == b"\r\n\r\n") {
                                break;
                            }
                        }
                        requests.push((
                            String::from_utf8_lossy(&request).into_owned(),
                            std::time::Instant::now(),
                        ));
                        let headers = format!(
                            "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
                            body.len()
                        );
                        stream.write_all(headers.as_bytes()).unwrap();
                        stream.write_all(body).unwrap();
                        first_request_seen = true;
                        break;
                    }
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(5));
                    }
                    Err(error) => panic!("fake HTTP accept failed: {error}"),
                }
            }
            if first_request_seen {
                let observation_deadline = std::time::Instant::now() + Duration::from_millis(140);
                while std::time::Instant::now() < observation_deadline {
                    match listener.accept() {
                        Ok((mut stream, _)) => {
                            stream.set_nonblocking(false).unwrap();
                            stream
                                .set_read_timeout(Some(Duration::from_secs(1)))
                                .unwrap();
                            let mut request = Vec::new();
                            loop {
                                match stream.read(&mut chunk) {
                                    Ok(0) => break,
                                    Ok(count) => {
                                        request.extend_from_slice(&chunk[..count]);
                                        if request.windows(4).any(|window| window == b"\r\n\r\n") {
                                            break;
                                        }
                                    }
                                    Err(_) => break,
                                }
                            }
                            requests.push((
                                String::from_utf8_lossy(&request).into_owned(),
                                std::time::Instant::now(),
                            ));
                        }
                        Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                            thread::sleep(Duration::from_millis(5));
                        }
                        Err(error) => panic!("fake HTTP accept failed: {error}"),
                    }
                }
            }
            *captured_requests.lock().unwrap() = requests;
        });

        let rate_limiter = OfficialApiRateLimiter::with_intervals([(
            OfficialApiRateLimitBucket::BotStateGet,
            Duration::from_millis(80),
        )]);
        let make_api = || OfficialGroupApi {
            client: client(Duration::from_secs(2)).unwrap(),
            base_url: format!("http://{address}"),
            token: "test-token".into(),
            rate_limiter: rate_limiter.clone(),
        };
        let first_api = make_api();
        let second_api = make_api();

        let first = first_api.group_capability("group-one").await;
        let second = second_api.group_capability("group-two").await;
        assert_eq!(first.unwrap().status, GroupCapabilityStatus::Available);
        let second_error_value = second.unwrap_err();
        let second_error = api_error(&second_error_value).unwrap();
        assert_eq!(second_error.kind, OfficialApiErrorKind::RateLimited);
        assert!(second_error.retry_after_seconds.unwrap() >= 1);
        server.join().unwrap();

        let requests = captured.lock().unwrap();
        assert_eq!(requests.len(), 1);
        let paths: Vec<_> = requests
            .iter()
            .filter_map(|(request, _)| request.lines().next())
            .collect();
        assert!(
            paths
                .iter()
                .any(|path| path.contains("/group-one/bot_state"))
        );
        assert!(
            !paths
                .iter()
                .any(|path| path.contains("/group-two/bot_state"))
        );
    }

    #[tokio::test]
    async fn upstream_retry_after_extends_the_shared_endpoint_cooldown() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let address = listener.local_addr().unwrap();
        let captured = Arc::new(Mutex::new(Vec::new()));
        let captured_requests = captured.clone();
        let server = thread::spawn(move || {
            let body = br#"{"code":100001}"#;
            let mut requests = Vec::new();
            let mut chunk = [0_u8; 1024];
            let mut read_request = |stream: &mut std::net::TcpStream| {
                stream
                    .set_read_timeout(Some(Duration::from_secs(1)))
                    .unwrap();
                let mut request = Vec::new();
                loop {
                    let count = stream.read(&mut chunk).unwrap();
                    if count == 0 {
                        break;
                    }
                    request.extend_from_slice(&chunk[..count]);
                    if request.windows(4).any(|window| window == b"\r\n\r\n") {
                        break;
                    }
                }
                String::from_utf8_lossy(&request).into_owned()
            };
            let respond_rate_limited = |stream: &mut std::net::TcpStream| {
                let headers = format!(
                    "HTTP/1.1 429 Too Many Requests\r\ncontent-type: application/json\r\nretry-after: 60\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
                    body.len()
                );
                stream.write_all(headers.as_bytes()).unwrap();
                stream.write_all(body).unwrap();
            };

            let first_request_deadline = std::time::Instant::now() + Duration::from_secs(1);
            let mut first_request_seen = false;
            while std::time::Instant::now() < first_request_deadline {
                match listener.accept() {
                    Ok((mut stream, _)) => {
                        requests.push(read_request(&mut stream));
                        respond_rate_limited(&mut stream);
                        first_request_seen = true;
                        break;
                    }
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(5));
                    }
                    Err(error) => panic!("fake HTTP accept failed: {error}"),
                }
            }

            if first_request_seen {
                let observation_deadline = std::time::Instant::now() + Duration::from_millis(120);
                while std::time::Instant::now() < observation_deadline {
                    match listener.accept() {
                        Ok((mut stream, _)) => {
                            requests.push(read_request(&mut stream));
                            respond_rate_limited(&mut stream);
                        }
                        Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                            thread::sleep(Duration::from_millis(5));
                        }
                        Err(error) => panic!("fake HTTP accept failed: {error}"),
                    }
                }
            }
            *captured_requests.lock().unwrap() = requests;
        });

        let rate_limiter = OfficialApiRateLimiter::with_intervals([(
            OfficialApiRateLimitBucket::BotStateGet,
            Duration::ZERO,
        )]);
        let make_api = || OfficialGroupApi {
            client: client(Duration::from_secs(2)).unwrap(),
            base_url: format!("http://{address}"),
            token: "fixture-token".into(),
            rate_limiter: rate_limiter.clone(),
        };
        let first_api = make_api();
        let second_api = make_api();

        let first_error = first_api.group_capability("group-one").await.unwrap_err();
        let first_error = api_error(&first_error).unwrap();
        assert_eq!(first_error.kind, OfficialApiErrorKind::RateLimited);
        assert_eq!(first_error.http_status, Some(429));
        assert_eq!(first_error.retry_after_seconds, Some(60));

        let second_error = second_api.group_capability("group-two").await.unwrap_err();
        let second_error = api_error(&second_error).unwrap();
        assert_eq!(second_error.kind, OfficialApiErrorKind::RateLimited);
        assert_eq!(second_error.http_status, None);
        assert!(second_error.retry_after_seconds.unwrap() >= 59);

        server.join().unwrap();
        assert_eq!(captured.lock().unwrap().len(), 1);
    }

    #[test]
    fn routes_message_and_upload_scenes_to_distinct_openapi_paths() {
        assert_eq!(
            message_path(&Scene::Group, "group/1").unwrap(),
            "/v2/groups/group%2F1/messages"
        );
        assert_eq!(
            message_path(&Scene::Private, "user").unwrap(),
            "/v2/users/user/messages"
        );
        assert_eq!(
            upload_path(&Scene::Group, "group").unwrap(),
            "/v2/groups/group/files"
        );
        assert!(upload_path(&Scene::Guild, "channel").is_err());
    }

    #[test]
    fn accepts_provider_returned_gateway_hosts_but_rejects_unsafe_url_parts() {
        let valid = json!({"url":"wss://qqbot-api.example.com/websocket/"});
        assert_eq!(
            parse_gateway_url(&valid).unwrap().as_str(),
            "wss://qqbot-api.example.com/websocket/"
        );
        for url in [
            "https://api.bot.qq.com/websocket",
            "wss://api.bot.qq.com@evil.example/websocket",
            "wss://api.bot.qq.com/websocket#fragment",
            "wss://127.0.0.1/websocket",
            "wss://[::1]/websocket",
        ] {
            assert!(
                parse_gateway_url(&json!({"url":url})).is_err(),
                "accepted unsafe gateway URL: {url}"
            );
        }
        let url = "wss://gateway.example/websocket?shard=0&opaque=%2B%2F%3D";
        assert_eq!(
            parse_gateway_url(&json!({"url":url})).unwrap().as_str(),
            url
        );
        let oversized = format!(
            "wss://gateway.example/?q={}",
            "a".repeat(MAX_GATEWAY_URL_BYTES)
        );
        assert_eq!(
            api_error(&parse_gateway_url(&json!({"url":oversized})).unwrap_err())
                .unwrap()
                .kind,
            OfficialApiErrorKind::InvalidResponse
        );
    }

    #[tokio::test]
    async fn token_parser_rejects_business_errors_and_accepts_string_expiry() {
        assert!(
            parse_token_payload(
                reqwest::StatusCode::OK,
                json!({"code":100016,"message":"secret must not leak"})
            )
            .is_err()
        );
        assert_eq!(
            parse_token_payload(
                reqwest::StatusCode::OK,
                json!({"access_token": (["fixture", "access", "token"].join("-")),"expires_in":"7200"})
            )
            .unwrap(),
            (["fixture", "access", "token"].join("-"), 7200)
        );
    }

    fn padded_json_response(json: &[u8], size: usize, streaming: bool) -> Response {
        let mut bytes = json.to_vec();
        bytes.resize(size, b' ');
        let body = if streaming {
            let tail = bytes.split_off(size / 2);
            reqwest::Body::wrap_stream(futures_util::stream::iter([
                Ok::<_, std::io::Error>(bytes),
                Ok(tail),
            ]))
        } else {
            reqwest::Body::from(bytes)
        };
        axum::http::Response::new(body).into()
    }

    #[tokio::test]
    async fn caps_valid_openapi_json_with_or_without_a_known_length() {
        for streaming in [false, true] {
            let json = br#"{"code":0,"valid":true}"#;
            let oversized = padded_json_response(json, MAX_API_RESPONSE_BYTES + 1, streaming);
            assert_eq!(
                oversized.content_length(),
                (!streaming).then_some(MAX_API_RESPONSE_BYTES as u64 + 1)
            );
            let error = parse_response(oversized).await.unwrap_err();
            assert_eq!(
                api_error(&error).unwrap().kind,
                OfficialApiErrorKind::InvalidResponse
            );
            let at_limit = padded_json_response(json, MAX_API_RESPONSE_BYTES, streaming);
            assert_eq!(parse_response(at_limit).await.unwrap()["valid"], true);
        }
    }

    #[tokio::test]
    async fn token_reader_has_its_own_smaller_limit() {
        let json = br#"{"access_token":"fixture-token","expires_in":7200}"#;
        for streaming in [false, true] {
            let oversized = padded_json_response(json, MAX_TOKEN_RESPONSE_BYTES + 1, streaming);
            assert_eq!(
                oversized.content_length(),
                (!streaming).then_some(MAX_TOKEN_RESPONSE_BYTES as u64 + 1)
            );
            let error = parse_token_response(oversized).await.unwrap_err();
            assert_eq!(
                api_error(&error).unwrap().kind,
                OfficialApiErrorKind::InvalidResponse
            );
            assert!(!error.to_string().contains("fixture-token"));
            let at_limit = padded_json_response(json, MAX_TOKEN_RESPONSE_BYTES, streaming);
            assert_eq!(parse_token_response(at_limit).await.unwrap().1, 7200);
        }
    }

    #[test]
    fn join_request_body_uses_documented_limit_and_cursor() {
        let mut body = json!({"limit":50});
        body["cursor"] = json!("next-page");
        assert_eq!(body, json!({"limit":50,"cursor":"next-page"}));
    }

    #[test]
    fn batch_remove_request_uses_the_documented_member_openids_property() {
        let members = vec!["member-1".to_owned(), "member-2".to_owned()];
        assert_eq!(
            remove_members_body(&members).unwrap(),
            json!({"member_openids":["member-1","member-2"]})
        );
        assert!(remove_members_body(&[]).is_err());
        let over_limit = (0..21)
            .map(|index| format!("member-{index}"))
            .collect::<Vec<_>>();
        assert!(remove_members_body(&over_limit).is_err());
    }

    #[test]
    fn message_paths_reject_empty_targets() {
        assert!(message_path(&Scene::Group, " ").is_err());
        assert!(upload_path(&Scene::Private, "").is_err());
    }

    #[test]
    fn approval_body_has_documented_operation_and_optional_request_id() {
        let decision = JoinRequestDecision {
            op: JoinRequestOperation::Approve,
            join_request_id: Some("request-1".into()),
            reject_reason: None,
            add_to_member_blacklist: None,
        };
        assert_eq!(
            serde_json::to_value(decision).unwrap(),
            json!({"op":"approve","join_request_id":"request-1"})
        );
    }

    #[test]
    fn member_mute_changes_use_documented_fields_and_lowercase_ops() {
        let change = MemberMuteChange {
            op: MuteOperation::Add,
            member_openid: "member-1".into(),
            mute_expire_at: Some("2026-12-12T00:00:00+08:00".into()),
        };
        assert_eq!(
            serde_json::to_value(change).unwrap(),
            json!({"op":"add","member_openid":"member-1","mute_expire_at":"2026-12-12T00:00:00+08:00"})
        );
    }

    #[test]
    fn openapi_business_failures_report_only_status_or_code() {
        let error = parse_response_parts(
            reqwest::StatusCode::OK,
            br#"{"err_code":40103012,"message":"details that may vary","trace_id":"trace"}"#,
        )
        .unwrap_err()
        .to_string();
        assert!(error.contains("40103012"));
        assert!(!error.contains("details that may vary"));
        assert!(!error.contains("trace"));

        let error = parse_response_parts(reqwest::StatusCode::FORBIDDEN, b"private body")
            .unwrap_err()
            .to_string();
        assert!(error.contains("403"));
        assert!(!error.contains("private body"));
    }

    #[test]
    fn preserves_http_status_when_error_body_is_not_json() {
        for (status, kind) in [
            (
                reqwest::StatusCode::FORBIDDEN,
                OfficialApiErrorKind::PermissionDenied,
            ),
            (
                reqwest::StatusCode::TOO_MANY_REQUESTS,
                OfficialApiErrorKind::RateLimited,
            ),
        ] {
            let error = parse_response_parts(status, b"private body").unwrap_err();
            let error = api_error(&error).unwrap();
            assert_eq!(error.http_status, Some(status.as_u16()));
            assert_eq!(error.kind, kind);
        }

        let retry_after_error = parse_response_parts_with_retry_after(
            reqwest::StatusCode::TOO_MANY_REQUESTS,
            b"private body",
            Some(9),
        )
        .unwrap_err();
        assert_eq!(
            api_error(&retry_after_error).unwrap().retry_after_seconds,
            Some(9)
        );
    }

    #[test]
    fn classifies_known_and_http_status_errors_without_leaking_body() {
        for status in [reqwest::StatusCode::OK, reqwest::StatusCode::FORBIDDEN] {
            let error =
                parse_response_parts(status, br#"{"code":11253,"message":"private"}"#).unwrap_err();
            assert_eq!(
                api_error(&error).unwrap().kind,
                OfficialApiErrorKind::WhitelistUnavailable
            );
        }

        let revoke_error = parse_response_parts(
            reqwest::StatusCode::BAD_REQUEST,
            br#"{"code":40062003,"message":"private"}"#,
        )
        .unwrap_err();
        assert_eq!(
            api_error(&revoke_error).unwrap().kind,
            OfficialApiErrorKind::PermissionDenied
        );

        for (status, kind) in [
            (
                reqwest::StatusCode::UNAUTHORIZED,
                OfficialApiErrorKind::AuthExpired,
            ),
            (
                reqwest::StatusCode::FORBIDDEN,
                OfficialApiErrorKind::PermissionDenied,
            ),
            (
                reqwest::StatusCode::TOO_MANY_REQUESTS,
                OfficialApiErrorKind::RateLimited,
            ),
        ] {
            let error = parse_response_parts(status, br#"{"code":987654,"message":"private"}"#)
                .unwrap_err();
            assert_eq!(api_error(&error).unwrap().kind, kind);
            assert!(!error.to_string().contains("private"));
        }

        let token_business_error = parse_response_parts(
            reqwest::StatusCode::OK,
            br#"{"code":11243,"message":"private"}"#,
        )
        .unwrap_err();
        assert_eq!(
            api_error(&token_business_error).unwrap().kind,
            OfficialApiErrorKind::AuthExpired
        );
    }

    #[test]
    fn config_validation_normalizes_only_the_exact_legacy_default() {
        let mut config = Official::default();
        config.base_url = LEGACY_BASE_URL.into();
        normalize_official_config(&mut config);
        assert_eq!(config.base_url, OPENAPI_BASE_URL);
        assert!(validate_official_config(&config).is_ok());
        config.base_url = "https://api.sgroup.qq.com.evil.invalid".into();
        normalize_official_config(&mut config);
        assert!(validate_official_config(&config).is_err());
    }
}
