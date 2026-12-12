use super::{ApiError, AppState};
use crate::model::{
    ModelCapabilities, ModelProfile, SecretRef, normalize_model_base_url, validate_model_url,
};
use axum::{
    Json,
    extract::{Path, Query, State, rejection::JsonRejection},
    http::{HeaderValue, StatusCode},
};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{Value, json};
use std::time::Duration;

const PROTOCOL: &str = "openai_chat_completions";
const MAX_API_KEY_BYTES: usize = 4096;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ModelListInput {
    #[serde(default)]
    profile_id: Option<String>,
    #[serde(default)]
    base_url: Option<String>,
    #[serde(default)]
    api_key: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ModelCatalogQuery {
    #[serde(default)]
    profile_id: Option<String>,
    #[serde(default)]
    base_url: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ModelProfileInput {
    #[serde(rename = "id")]
    _id: Option<String>,
    label: String,
    #[serde(default = "default_protocol")]
    protocol: String,
    #[serde(default, deserialize_with = "deserialize_base_url")]
    base_url: Option<String>,
    model_id: String,
    timeout_secs: u64,
    max_tokens: u32,
    temperature: f32,
    #[serde(default)]
    capabilities: ModelCapabilityInput,
    #[serde(default)]
    api_key: Option<String>,
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct ModelCapabilityInput {
    #[serde(default)]
    tools: bool,
    #[serde(default)]
    vision: bool,
}

fn default_protocol() -> String {
    PROTOCOL.into()
}

fn deserialize_base_url<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<String>, D::Error> {
    String::deserialize(deserializer).map(Some)
}

#[derive(Serialize)]
struct ModelProfileView {
    id: String,
    label: String,
    protocol: String,
    provider: &'static str,
    endpoint_host: String,
    model_id: String,
    timeout_secs: u64,
    max_tokens: u32,
    temperature: f32,
    capabilities: ModelCapabilities,
    key_configured: bool,
    enabled: bool,
    updated_at: i64,
}

#[derive(Serialize)]
struct PresetView {
    id: &'static str,
    label: &'static str,
    base_url: &'static str,
}

const PRESETS: &[PresetView] = &[
    PresetView {
        id: "openai",
        label: "OpenAI",
        base_url: "https://api.openai.com/v1",
    },
    PresetView {
        id: "deepseek",
        label: "DeepSeek",
        base_url: "https://api.deepseek.com",
    },
    PresetView {
        id: "qwen",
        label: "通义千问",
        base_url: "https://dashscope.aliyuncs.com/compatible-mode/v1",
    },
    PresetView {
        id: "zhipu",
        label: "智谱",
        base_url: "https://open.bigmodel.cn/api/paas/v4",
    },
    PresetView {
        id: "kimi",
        label: "Moonshot / Kimi",
        base_url: "https://api.moonshot.cn/v1",
    },
    PresetView {
        id: "siliconflow",
        label: "硅基流动",
        base_url: "https://api.siliconflow.cn/v1",
    },
    PresetView {
        id: "openrouter",
        label: "OpenRouter",
        base_url: "https://openrouter.ai/api/v1",
    },
];

pub(super) async fn models(State(state): State<AppState>) -> Result<Json<Value>, ApiError> {
    let active_profile_id = state.store.active_model_profile_id()?;
    let runtime = state.engine.model_runtime();
    let active_runtime_ready = runtime
        .snapshot()
        .is_some_and(|snapshot| active_profile_id.as_deref() == Some(snapshot.profile.id.as_str()));
    let mut profiles = Vec::new();
    for row in state.store.model_profiles()? {
        let key_configured = runtime.secret_configured(&row.id)?;
        let capabilities = serde_json::from_str(&row.capabilities_json).unwrap_or_default();
        let (provider, endpoint_host) = model_endpoint_view(&row.base_url);
        profiles.push(ModelProfileView {
            id: row.id,
            label: row.label,
            protocol: row.protocol,
            provider,
            endpoint_host,
            model_id: row.model_id,
            timeout_secs: row.timeout_secs,
            max_tokens: row.max_tokens,
            temperature: row.temperature,
            capabilities,
            key_configured,
            enabled: row.enabled,
            updated_at: row.updated_at,
        });
    }
    Ok(Json(json!({
        "active_profile_id": active_profile_id,
        "active_runtime_ready": active_runtime_ready,
        "profiles": profiles,
        "presets": PRESETS,
        "checked_at": crate::types::now(),
    })))
}

pub(super) async fn cached_models(
    State(state): State<AppState>,
    Query(query): Query<ModelCatalogQuery>,
) -> Result<Json<Value>, ApiError> {
    if query.profile_id.as_deref().is_some_and(|id| !valid_id(id)) {
        return Err(ApiError::bad("模型配置标识无效"));
    }
    if query.base_url.as_ref().is_some_and(|url| url.len() > 2048) {
        return Err(ApiError::bad("接口地址过长"));
    }
    let endpoint = if let Some(base_url) = query.base_url.as_deref() {
        Some(
            validate_model_url(base_url.trim())
                .map(normalize_model_base_url)
                .map_err(|_| {
                    ApiError::bad(
                        "接口地址必须是有效的 HTTPS 地址，且不能包含账号、密码、查询参数或片段",
                    )
                })?,
        )
    } else if let Some(profile_id) = query.profile_id.as_deref() {
        let Some(profile) = state
            .store
            .model_profiles()?
            .into_iter()
            .find(|profile| profile.id == profile_id)
        else {
            return Err(model_profile_not_found());
        };
        Some(normalize_model_base_url(
            validate_model_url(&profile.base_url).map_err(|_| model_request_failed())?,
        ))
    } else {
        return Ok(Json(
            json!({"models": [], "truncated": false, "cached": false}),
        ));
    };
    let Some(endpoint) = endpoint else {
        return Ok(Json(
            json!({"models": [], "truncated": false, "cached": false}),
        ));
    };
    let cached = state.store.model_catalog(endpoint.as_str())?;
    Ok(Json(match cached {
        Some(catalog) => json!({
            "models": catalog.model_ids,
            "truncated": catalog.truncated,
            "cached": true,
            "updated_at": catalog.updated_at,
        }),
        None => json!({"models": [], "truncated": false, "cached": false}),
    }))
}

pub(super) async fn discover_models(
    State(state): State<AppState>,
    payload: Result<Json<ModelListInput>, JsonRejection>,
) -> Result<Json<Value>, ApiError> {
    let Json(input) = payload.map_err(invalid_model_payload)?;
    if input.profile_id.as_deref().is_some_and(|id| !valid_id(id)) {
        return Err(ApiError::bad("模型配置标识无效"));
    }
    if input.base_url.as_ref().is_some_and(|url| url.len() > 2048) {
        return Err(ApiError::bad("接口地址过长"));
    }
    let endpoint = input
        .base_url
        .as_deref()
        .map(|url| {
            validate_model_url(url.trim())
                .map(normalize_model_base_url)
                .map_err(|_| {
                    ApiError::bad(
                        "接口地址必须是有效的 HTTPS 地址，且不能包含账号、密码、查询参数或片段",
                    )
                })
        })
        .transpose()?;
    let api_key = input.api_key.filter(|key| !key.is_empty());
    if api_key.as_ref().is_some_and(|key| {
        key.trim().is_empty()
            || key.len() > MAX_API_KEY_BYTES
            || reqwest::header::HeaderValue::from_str(key).is_err()
    }) {
        return Err(ApiError::bad("API Key 含有无效字符或长度超出限制"));
    }

    let mut cache_endpoint = endpoint.clone();
    if let Some(profile_id) = input.profile_id.as_deref() {
        let Some(profile) = state
            .store
            .model_profiles()?
            .into_iter()
            .find(|profile| profile.id == profile_id)
        else {
            return Err(model_profile_not_found());
        };
        let saved_endpoint = normalize_model_base_url(
            validate_model_url(&profile.base_url).map_err(|_| model_request_failed())?,
        );
        if endpoint.as_ref().is_some_and(|endpoint| {
            endpoint.as_str().trim_end_matches('/') != saved_endpoint.as_str().trim_end_matches('/')
        }) && api_key.is_none()
        {
            return Err(ApiError::bad(
                "更换接口地址后，请填写可用于该接口的 API Key",
            ));
        }
        if cache_endpoint.is_none() {
            cache_endpoint = Some(saved_endpoint);
        }
    } else if endpoint.is_none() || api_key.is_none() {
        return Err(ApiError::bad("获取模型列表前，请填写接口地址和 API Key"));
    }

    let catalog = state
        .engine
        .model_runtime()
        .list_compatible_models(
            input.profile_id.as_deref(),
            endpoint.as_ref().map(reqwest::Url::as_str),
            api_key.as_deref(),
        )
        .await
        .map_err(map_model_catalog_error)?;
    let cache_endpoint = cache_endpoint.ok_or_else(|| ApiError::bad("模型接口地址无效"))?;
    let updated_at = state.store.save_model_catalog(
        cache_endpoint.as_str(),
        &catalog.model_ids,
        catalog.truncated,
    )?;
    Ok(Json(json!({
        "models": catalog.model_ids,
        "truncated": catalog.truncated,
        "saved_locally": true,
        "updated_at": updated_at,
    })))
}

fn model_endpoint_view(base_url: &str) -> (&'static str, String) {
    let Ok(url) = validate_model_url(base_url) else {
        return ("custom", String::new());
    };
    let Some(host) = url.host_str() else {
        return ("custom", String::new());
    };
    let endpoint_host = match url.port() {
        Some(port) => format!("{host}:{port}"),
        None => host.to_owned(),
    };
    let provider = PRESETS
        .iter()
        .find(|preset| preset.base_url.trim_end_matches('/') == url.as_str().trim_end_matches('/'))
        .map_or("custom", |preset| preset.id);
    (provider, endpoint_host)
}

pub(super) async fn save_model(
    State(state): State<AppState>,
    payload: Result<Json<ModelProfileInput>, JsonRejection>,
) -> Result<Json<Value>, ApiError> {
    let Json(input) = payload.map_err(invalid_model_payload)?;
    // The client may still send the legacy panel field, but identity is always
    // generated by the server and cannot be selected or collided intentionally.
    let id = uuid::Uuid::new_v4().to_string();
    let profile = parse_profile_input(id, input, true)?;
    if state
        .store
        .model_profiles()?
        .iter()
        .any(|saved| saved.id == profile.model.id)
    {
        return Err(ApiError::conflict("模型配置标识已存在"));
    }
    if profile.api_key.is_none() {
        return Err(ApiError::bad("新建模型配置时必须填写 API Key"));
    }
    state
        .engine
        .model_runtime()
        .upsert_profile(&profile.model, profile.api_key.as_deref(), None)
        .map_err(map_model_write_error)?;
    Ok(Json(json!({
        "id": profile.model.id,
        "key_configured": state.engine.model_runtime().secret_configured(&profile.model.id)?,
    })))
}

pub(super) async fn update_model(
    State(state): State<AppState>,
    Path(id): Path<String>,
    payload: Result<Json<ModelProfileInput>, JsonRejection>,
) -> Result<Json<Value>, ApiError> {
    let Json(input) = payload.map_err(invalid_model_payload)?;
    let profile = parse_profile_input(id.clone(), input, false)?;
    let endpoint = profile
        .base_url_provided
        .then(|| profile.model.base_url.clone());
    state
        .engine
        .model_runtime()
        .update_profile(&profile.model, endpoint, profile.api_key.as_deref())
        .map_err(map_model_write_error)?;
    Ok(Json(json!({
        "id": id,
        "key_configured": state.engine.model_runtime().secret_configured(&id)?,
    })))
}

pub(super) async fn delete_model(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<Value>, ApiError> {
    let deleted = state
        .engine
        .model_runtime()
        .delete_profile(&id)
        .map_err(map_model_write_error)?;
    if !deleted {
        return Err(model_profile_not_found());
    }
    Ok(Json(json!({ "deleted": true })))
}

pub(super) async fn activate_model(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<Value>, ApiError> {
    activate_profile(state, id)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ModelProfileIdInput {
    #[serde(alias = "id")]
    profile_id: String,
}

pub(super) async fn activate_model_from_body(
    State(state): State<AppState>,
    payload: Result<Json<ModelProfileIdInput>, JsonRejection>,
) -> Result<Json<Value>, ApiError> {
    let Json(input) = payload.map_err(invalid_model_payload)?;
    activate_profile(state, input.profile_id)
}

fn activate_profile(state: AppState, id: String) -> Result<Json<Value>, ApiError> {
    state
        .engine
        .model_runtime()
        .activate(&id)
        .map_err(map_model_activation_error)?;
    Ok(Json(json!({ "active_profile_id": id })))
}

pub(super) async fn test_model(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<Value>, ApiError> {
    test_profile(state, id).await
}

pub(super) async fn test_model_from_body(
    State(state): State<AppState>,
    payload: Result<Json<ModelProfileIdInput>, JsonRejection>,
) -> Result<Json<Value>, ApiError> {
    let Json(input) = payload.map_err(invalid_model_payload)?;
    test_profile(state, input.profile_id).await
}

async fn test_profile(state: AppState, id: String) -> Result<Json<Value>, ApiError> {
    let Some(profile) = state
        .store
        .model_profiles()?
        .into_iter()
        .find(|profile| profile.id == id)
    else {
        return Err(model_profile_not_found());
    };
    // Test results intentionally use HTTP 200 for provider/configuration failures:
    // the panel can render the bounded failure class without seeing remote bodies.
    match state.engine.model_runtime().test_connection(&id).await {
        Ok(health) => Ok(Json(json!({
            "ok": health.connected,
            "latency_ms": if health.connected { json!(health.latency_ms) } else { Value::Null },
            "model": health.model,
            "error_class": health.error_class,
            "tools_verified": health.tools_verified,
        }))),
        Err(_) => Ok(Json(json!({
            "ok": false,
            "latency_ms": null,
            "model": profile.model_id,
            "error_class": "configuration",
            "tools_verified": false,
        }))),
    }
}

struct ParsedProfile {
    model: ModelProfile,
    api_key: Option<String>,
    base_url_provided: bool,
}

fn parse_profile_input(
    id: String,
    input: ModelProfileInput,
    require_base_url: bool,
) -> Result<ParsedProfile, ApiError> {
    if input.protocol != PROTOCOL {
        return Err(ApiError::bad("当前仅支持兼容 OpenAI 聊天补全接口的模型"));
    }
    if !valid_id(&id) {
        return Err(ApiError::bad("模型配置标识无效"));
    }
    let label = input.label.trim();
    let model_id = input.model_id.trim();
    if label.is_empty() || label.chars().count() > 100 {
        return Err(ApiError::bad("模型名称长度须为 1 至 100 个字符"));
    }
    if model_id.is_empty() || model_id.chars().count() > 200 {
        return Err(ApiError::bad("模型 ID 长度须为 1 至 200 个字符"));
    }
    if input
        .base_url
        .as_ref()
        .is_some_and(|value| value.len() > 2048)
        || !(5..=180).contains(&input.timeout_secs)
        || !(1..=8192).contains(&input.max_tokens)
        || !input.temperature.is_finite()
        || !(0.0..=2.0).contains(&input.temperature)
    {
        return Err(ApiError::bad(
            "模型配置超出允许范围，请检查超时、最大输出令牌数和温度参数",
        ));
    }
    let base_url_provided = input.base_url.is_some();
    let base_url = match input.base_url.as_deref() {
        Some(value) => validate_model_url(value.trim())
            .map(normalize_model_base_url)
            .map_err(|_| {
                ApiError::bad(
                    "接口地址必须是有效的 HTTPS 地址，且不能包含账号、密码、查询参数或片段",
                )
            })?,
        None if require_base_url => {
            return Err(ApiError::bad("新建模型配置时必须填写接口地址"));
        }
        // The update operation replaces this placeholder with the stored URL under its write lock.
        None => validate_model_url("https://example.invalid/").expect("valid placeholder URL"),
    };
    let api_key = input.api_key.filter(|value| !value.is_empty());
    if api_key.as_ref().is_some_and(|key| {
        key.trim().is_empty()
            || key.len() > MAX_API_KEY_BYTES
            || HeaderValue::from_str(key).is_err()
    }) {
        return Err(ApiError::bad("API Key 含有无效字符或长度超出限制"));
    }
    Ok(ParsedProfile {
        model: ModelProfile {
            id,
            label: label.to_owned(),
            base_url,
            model_id: model_id.to_owned(),
            timeout: Duration::from_secs(input.timeout_secs),
            max_tokens: input.max_tokens,
            temperature: input.temperature,
            capabilities: ModelCapabilities {
                tools: input.capabilities.tools,
                tools_verified: false,
                vision: input.capabilities.vision,
            },
            // The runtime writes a new API key to its OS-protected secret store,
            // or preserves this existing reference on a key-omitting update.
            secret_ref: SecretRef::EnvVar("AURABOT_MODEL_KEY".into()),
        },
        api_key,
        base_url_provided,
    })
}

fn valid_id(id: &str) -> bool {
    (1..=80).contains(&id.len())
        && id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
}

fn map_model_write_error(error: anyhow::Error) -> ApiError {
    let message = error.to_string();
    if message == "model profile not found" {
        model_profile_not_found()
    } else if message.contains("capacity reached") {
        ApiError::conflict("模型配置数量已达上限（最多 50 个）")
    } else if message.contains("without a usable key") {
        ApiError::conflict("模型配置没有可用的 API Key，无法激活")
    } else {
        model_request_failed()
    }
}

fn map_model_activation_error(error: anyhow::Error) -> ApiError {
    let message = error.to_string();
    if message == "model profile not found" {
        model_profile_not_found()
    } else if message.contains("secret") || message.contains("key") || message.contains("profile") {
        ApiError::conflict("模型配置没有可用的 API Key，无法激活")
    } else {
        model_request_failed()
    }
}

fn model_profile_not_found() -> ApiError {
    ApiError::new(StatusCode::NOT_FOUND, "找不到此模型配置")
}

fn model_request_failed() -> ApiError {
    ApiError::new(
        StatusCode::INTERNAL_SERVER_ERROR,
        "模型配置操作失败，请稍后重试",
    )
}

fn map_model_catalog_error(error: anyhow::Error) -> ApiError {
    let message = error
        .chain()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join(" ")
        .to_ascii_lowercase();
    if message.contains("http 401") || message.contains("http 403") {
        ApiError::new(
            StatusCode::BAD_GATEWAY,
            "上游拒绝了 API Key，请检查密钥是否正确且具备读取模型列表的权限",
        )
    } else if message.contains("http 404") || message.contains("http 405") {
        ApiError::new(
            StatusCode::BAD_GATEWAY,
            "模型列表接口未找到或不支持 GET 请求，请检查接口地址；完整路径应为 /v1/models，Base URL 填到 /v1 即可",
        )
    } else if message.contains("http 429") {
        ApiError::new(
            StatusCode::BAD_GATEWAY,
            "上游请求过于频繁，请稍后再获取模型列表",
        )
    } else if message.contains("http 5") {
        ApiError::new(
            StatusCode::BAD_GATEWAY,
            "上游模型服务暂时不可用，请稍后重试",
        )
    } else if message.contains("timeout") || message.contains("timed out") {
        ApiError::new(
            StatusCode::GATEWAY_TIMEOUT,
            "连接上游模型服务超时，请检查网络或稍后重试",
        )
    } else if message.contains("dns") || message.contains("public") || message.contains("resolve") {
        ApiError::new(
            StatusCode::BAD_GATEWAY,
            "服务器无法安全连接此上游地址，请确认域名可公开访问且解析正常",
        )
    } else if message.contains("secret")
        || message.contains("api key")
        || message.contains("key is")
    {
        ApiError::bad("未找到可用的 API Key，请检查密钥配置")
    } else if message.contains("invalid model list json")
        || message.contains("no model list")
        || message.contains("no usable model ids")
    {
        ApiError::new(
            StatusCode::BAD_GATEWAY,
            "上游已响应，但返回内容中没有可识别的模型列表；接口需返回 data 数组及模型 id，或 models 数组",
        )
    } else {
        ApiError::new(
            StatusCode::BAD_GATEWAY,
            "获取上游模型列表失败，请检查接口地址、网络连接和上游服务状态",
        )
    }
}

fn invalid_model_payload(_error: JsonRejection) -> ApiError {
    // Serde errors may include an unexpected value or field name from the request.
    ApiError::new(StatusCode::BAD_REQUEST, "模型配置数据格式无效")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{config::Config, engine::Engine, http::router, store::Store};
    use axum::{
        body::Body,
        http::{Request, header},
    };
    use std::path::Path;
    use tower::ServiceExt;

    #[test]
    fn profile_input_rejects_url_credentials() {
        let base = ModelProfileInput {
            _id: None,
            label: "main".into(),
            protocol: PROTOCOL.into(),
            base_url: Some("https://user@example.com/v1".into()),
            model_id: "model".into(),
            timeout_secs: 30,
            max_tokens: 128,
            temperature: 0.5,
            capabilities: ModelCapabilityInput::default(),
            api_key: None,
        };
        assert!(parse_profile_input("main".into(), base, true).is_err());
    }

    #[test]
    fn api_response_does_not_serialize_secret_reference_or_key() {
        let profile = ModelProfileView {
            id: "main".into(),
            label: "Main".into(),
            protocol: PROTOCOL.into(),
            provider: "custom",
            endpoint_host: "api.example.com".into(),
            model_id: "model".into(),
            timeout_secs: 30,
            max_tokens: 128,
            temperature: 0.5,
            capabilities: ModelCapabilities::default(),
            key_configured: true,
            enabled: true,
            updated_at: 0,
        };
        let response = serde_json::to_string(&profile).unwrap();
        assert!(!response.contains("secret_ref"));
        assert!(!response.contains("api_key"));
        assert!(!response.contains("base_url"));
        assert!(response.contains("endpoint_host"));
        assert!(response.contains("key_configured"));
    }

    #[test]
    fn model_endpoint_host_hides_custom_path_and_invalid_url() {
        assert_eq!(
            model_endpoint_view("https://gateway.example.com/custom/access-token/v1"),
            ("custom", "gateway.example.com".into()),
        );
        assert_eq!(
            model_endpoint_view("https://gateway.example.com:8443/v1"),
            ("custom", "gateway.example.com:8443".into())
        );
        assert_eq!(
            model_endpoint_view("http://gateway.example.com/custom/path"),
            ("custom", String::new())
        );
    }

    #[test]
    fn model_provider_requires_the_canonical_preset_endpoint() {
        assert_eq!(
            model_endpoint_view("https://api.openai.com/v1/"),
            ("openai", "api.openai.com".into()),
        );
        assert_eq!(
            model_endpoint_view("https://api.openai.com/custom/v1"),
            ("custom", "api.openai.com".into()),
        );
        assert_eq!(
            model_endpoint_view("https://api.openai.com:8443/v1"),
            ("custom", "api.openai.com:8443".into()),
        );
    }

    #[test]
    fn model_profile_view_does_not_return_gateway_path() {
        let profile = ModelProfileView {
            id: "main".into(),
            label: "Main".into(),
            protocol: PROTOCOL.into(),
            provider: "custom",
            endpoint_host: "gateway.example.com".into(),
            model_id: "model".into(),
            timeout_secs: 30,
            max_tokens: 128,
            temperature: 0.5,
            capabilities: ModelCapabilities::default(),
            key_configured: true,
            enabled: true,
            updated_at: 0,
        };
        let response = serde_json::to_string(&profile).unwrap();
        assert!(response.contains("gateway.example.com"));
        assert!(!response.contains("/custom/path"));
        assert!(!response.contains("access-token"));
    }

    #[test]
    fn only_updates_allow_an_omitted_base_url() {
        let mut payload = json!({
            "label": "main", "model_id": "model", "timeout_secs": 30,
            "max_tokens": 128, "temperature": 0.5,
        });
        let input = |value: &Value| serde_json::from_value::<ModelProfileInput>(value.clone());
        let update = parse_profile_input("main".into(), input(&payload).unwrap(), false).unwrap();
        assert!(!update.base_url_provided);
        assert!(parse_profile_input("main".into(), input(&payload).unwrap(), true).is_err());

        payload["base_url"] = json!("");
        assert!(parse_profile_input("main".into(), input(&payload).unwrap(), false).is_err());
        payload["base_url"] = Value::Null;
        assert!(input(&payload).is_err());
    }

    #[test]
    fn only_connection_test_can_set_tools_verified() {
        let input = json!({
            "label": "main", "base_url": "https://example.com/v1", "model_id": "model",
            "timeout_secs": 30, "max_tokens": 128, "temperature": 0.5,
            "capabilities": {"tools": true, "tools_verified": true},
        });
        assert!(serde_json::from_value::<ModelProfileInput>(input).is_err());
    }

    #[test]
    fn canonical_model_action_input_accepts_profile_id_and_id_alias() {
        assert_eq!(
            serde_json::from_value::<ModelProfileIdInput>(json!({"profile_id":"main"}))
                .unwrap()
                .profile_id,
            "main",
        );
        assert_eq!(
            serde_json::from_value::<ModelProfileIdInput>(json!({"id":"main"}))
                .unwrap()
                .profile_id,
            "main",
        );
    }

    #[tokio::test]
    async fn model_api_preserves_omitted_endpoint_and_redacts_saved_credentials() {
        let temp = tempfile::tempdir().unwrap();
        let mut config = Config::default();
        config.server.data_dir = temp.path().to_string_lossy().into_owned();
        let config = std::sync::Arc::new(config);
        let store = Store::open(Path::new(":memory:")).unwrap();
        let engine = Engine::new(config.clone(), store.clone()).unwrap();
        let app = router(engine, config, "a sufficiently long test token value");
        let auth = "Bearer a sufficiently long test token value";
        let api_key = "dfybot-test-key-not-a-secret";
        let endpoint = "https://gateway.example.com/custom/access-token/v1";

        let created = app.clone().oneshot(Request::builder()
            .method("POST").uri("/api/models")
            .header(header::AUTHORIZATION, auth)
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(json!({
                "label":"Primary", "base_url":endpoint, "model_id":"example-model",
                "timeout_secs":30, "max_tokens":256, "temperature":0.2, "api_key":api_key,
            }).to_string())).unwrap()).await.unwrap();
        assert_eq!(created.status(), StatusCode::OK);
        let created: Value = serde_json::from_slice(
            &http_body_util::BodyExt::collect(created.into_body())
                .await
                .unwrap()
                .to_bytes(),
        )
        .unwrap();
        let id = created["id"].as_str().unwrap();
        let original = store
            .model_profiles()
            .unwrap()
            .into_iter()
            .find(|profile| profile.id == id)
            .unwrap();

        let updated = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri(format!("/api/models/{id}"))
                    .header(header::AUTHORIZATION, auth)
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(
                        json!({
                            "label":"Renamed", "model_id":"example-model-v2", "timeout_secs":30,
                            "max_tokens":512, "temperature":0.2, "api_key":"",
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(updated.status(), StatusCode::OK);
        let saved = store
            .model_profiles()
            .unwrap()
            .into_iter()
            .find(|profile| profile.id == id)
            .unwrap();
        assert_eq!(saved.base_url, endpoint);
        assert_eq!(saved.secret_ref, original.secret_ref);

        let unauthorized = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/models")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(unauthorized.status(), StatusCode::UNAUTHORIZED);

        let listed = app
            .oneshot(
                Request::builder()
                    .uri("/api/models")
                    .header(header::AUTHORIZATION, auth)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(listed.status(), StatusCode::OK);
        let body = http_body_util::BodyExt::collect(listed.into_body())
            .await
            .unwrap()
            .to_bytes();
        let response = String::from_utf8(body.to_vec()).unwrap();
        let listed: Value = serde_json::from_str(&response).unwrap();
        assert_eq!(listed["profiles"][0]["provider"], "custom");
        assert_eq!(
            listed["profiles"][0]["endpoint_host"],
            "gateway.example.com"
        );
        assert_eq!(listed["profiles"][0]["key_configured"], true);
        assert!(listed["profiles"][0].get("base_url").is_none());
        assert!(!response.contains("access-token"));
        assert!(!response.contains(api_key));
    }
}
