use super::{ApiError, AppState};
use crate::model::{ModelCapabilities, ModelProfile, SecretRef, validate_model_url};
use axum::{
    Json,
    extract::{Path, State, rejection::JsonRejection},
    http::{HeaderValue, StatusCode},
};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{Value, json};
use std::time::Duration;

const PROTOCOL: &str = "openai_chat_completions";
const MAX_API_KEY_BYTES: usize = 4096;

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
        return Err(ApiError::conflict("model profile id already exists"));
    }
    if profile.api_key.is_none() {
        return Err(ApiError::bad(
            "api_key is required when creating a model profile",
        ));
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
    if state.store.active_model_profile_id()?.as_deref() == Some(&id) {
        return Err(ApiError::conflict(
            "the active model profile cannot be deleted",
        ));
    }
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
        return Err(ApiError::bad(
            "only OpenAI Chat Completions compatible profiles are supported",
        ));
    }
    if !valid_id(&id) {
        return Err(ApiError::bad("invalid model profile id"));
    }
    let label = input.label.trim();
    let model_id = input.model_id.trim();
    if label.is_empty() || label.chars().count() > 100 {
        return Err(ApiError::bad(
            "profile label must contain 1 to 100 characters",
        ));
    }
    if model_id.is_empty() || model_id.chars().count() > 200 {
        return Err(ApiError::bad("model id must contain 1 to 200 characters"));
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
            "model profile settings are outside supported limits",
        ));
    }
    let base_url_provided = input.base_url.is_some();
    let base_url = match input.base_url.as_deref() {
        Some(value) => validate_model_url(value.trim()).map_err(|_| {
            ApiError::bad(
                "model endpoint must be a valid HTTPS URL without credentials, query, or fragment",
            )
        })?,
        None if require_base_url => {
            return Err(ApiError::bad(
                "base_url is required when creating a model profile",
            ));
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
        return Err(ApiError::bad(
            "api_key has invalid characters or exceeds the supported size",
        ));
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
        ApiError::conflict("model profile capacity reached (maximum 50)")
    } else if message.contains("active model profile cannot be deleted") {
        ApiError::conflict("the active model profile cannot be deleted")
    } else if message.contains("without a usable key") {
        ApiError::conflict("model profile is not ready to activate")
    } else {
        model_request_failed()
    }
}

fn map_model_activation_error(error: anyhow::Error) -> ApiError {
    let message = error.to_string();
    if message == "model profile not found" {
        model_profile_not_found()
    } else if message.contains("secret") || message.contains("key") || message.contains("profile") {
        ApiError::conflict("model profile is not ready to activate")
    } else {
        model_request_failed()
    }
}

fn model_profile_not_found() -> ApiError {
    ApiError::new(StatusCode::NOT_FOUND, "model profile not found")
}

fn model_request_failed() -> ApiError {
    ApiError::new(
        StatusCode::INTERNAL_SERVER_ERROR,
        "model profile request failed",
    )
}

fn invalid_model_payload(error: JsonRejection) -> ApiError {
    // Serde errors may include an unexpected value or field name from the request.
    ApiError::new(error.status(), "invalid model profile JSON")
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
