use super::{Engine, GeneratedReply};
use crate::{
    adapters::{official, official_api::OfficialGroupApi},
    config::Config,
    model::{ModelCapabilities, ModelProfile, SecretRef, validate_model_url},
    store::Store,
    voice::VoiceClient,
};
use axum::{
    Json, Router,
    body::Bytes,
    extract::State,
    http::{HeaderMap, Method, StatusCode, Uri, header},
    response::{IntoResponse, Response},
};
use serde_json::{Value, json};
use std::{
    path::Path,
    sync::{Arc, Mutex},
    time::Duration,
};

const DOWNLOAD: &str = "/recording.wav";
const ASR: &str = "/v1/audio/transcriptions";
const TTS: &str = "/v1/audio/speech";
const UPLOAD: &str = "/v2/groups/voice-group/files";
const MESSAGE: &str = "/v2/groups/voice-group/messages";
const TRANSCRIPT: &str = "请回答这条语音消息";
const REPLY: &str = "收到你的语音了。";

#[derive(Clone)]
pub(super) struct VoiceFixture {
    pub(super) official_api: OfficialGroupApi,
}

impl VoiceFixture {
    pub(super) fn answer(&self, messages: &[Value]) -> GeneratedReply {
        assert_eq!(
            messages.last(),
            Some(&json!({"role": "user", "content": format!("\n[语音识别] {TRANSCRIPT}")})),
            "the ASR result should be the user message sent to the model",
        );
        GeneratedReply::Answer {
            text: REPLY.into(),
            allow_sticker_marker: false,
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Outcome {
    VoiceDelivered,
    TtsUnavailable,
    QqRejectsVoice,
}

struct RecordedRequest {
    method: Method,
    path: String,
    headers: HeaderMap,
    body: Bytes,
}

impl RecordedRequest {
    fn json(&self) -> Value {
        serde_json::from_slice(&self.body).expect("request should contain a JSON body")
    }
}

#[derive(Clone)]
struct MockVoiceHttp {
    outcome: Outcome,
    requests: Arc<Mutex<Vec<RecordedRequest>>>,
}

fn wav(sample: i16) -> Vec<u8> {
    // RIFF/WAVE PCM, mono at 24 kHz, with one 16-bit sample.
    let mut wav = b"RIFF\x26\0\0\0WAVEfmt \x10\0\0\0\x01\0\x01\0\
                    \xc0\x5d\0\0\x80\xbb\0\0\x02\0\x10\0data\x02\0\0\0"
        .to_vec();
    wav.extend_from_slice(&sample.to_le_bytes());
    wav
}

async fn mock_http(
    State(server): State<MockVoiceHttp>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let path = uri.path();
    let response = match (&method, path) {
        (&Method::GET, DOWNLOAD) => {
            ([(header::CONTENT_TYPE, "audio/wav")], wav(100)).into_response()
        }
        (&Method::POST, ASR) => Json(json!({"text": format!("  {TRANSCRIPT}  ")})).into_response(),
        (&Method::POST, TTS) if server.outcome == Outcome::TtsUnavailable => {
            StatusCode::SERVICE_UNAVAILABLE.into_response()
        }
        (&Method::POST, TTS) => ([(header::CONTENT_TYPE, "audio/wav")], wav(200)).into_response(),
        (&Method::POST, UPLOAD) => Json(json!({"file_info": "voice-file-info"})).into_response(),
        (&Method::POST, MESSAGE)
            if server.outcome == Outcome::QqRejectsVoice
                && serde_json::from_slice::<Value>(&body)
                    .is_ok_and(|value| value["msg_type"] == 7) =>
        {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({"code": 500})),
            )
                .into_response()
        }
        (&Method::POST, MESSAGE) => Json(json!({"id": "voice-reply"})).into_response(),
        _ => StatusCode::NOT_FOUND.into_response(),
    };
    server.requests.lock().unwrap().push(RecordedRequest {
        method,
        path: path.into(),
        headers,
        body,
    });
    response
}

async fn exercise_group_voice(outcome: Outcome) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://{}", listener.local_addr().unwrap());
    let requests = Arc::new(Mutex::new(Vec::new()));
    let router = Router::new().fallback(mock_http).with_state(MockVoiceHttp {
        outcome,
        requests: requests.clone(),
    });
    let data = tempfile::tempdir().unwrap();
    let mut cfg = Config::default();
    cfg.server.data_dir = data.path().to_string_lossy().into_owned();
    cfg.chat.enabled = true;
    cfg.chat.dry_run = false;
    cfg.chat.voice_replies = true;
    cfg.chat.stickers = false;
    cfg.official.secret_env.clear();
    cfg.voice.enabled = true;
    cfg.voice.base_url = format!("{base_url}/v1");
    cfg.voice.media_hosts = vec!["127.0.0.1".into()];
    cfg.voice.asr_model = "fake-asr".into();
    cfg.voice.tts_model = "fake-tts".into();
    cfg.voice.tts_voice = "fake-voice".into();
    cfg.voice.tts_format = "wav".into();
    let store = Store::open(Path::new(":memory:")).unwrap();
    let mut engine = Engine::new(Arc::new(cfg), store.clone()).unwrap();
    let http = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap();
    engine.voice = VoiceClient::with_test_http_client(http.clone());
    engine.voice_fixture = Some(VoiceFixture {
        official_api: OfficialGroupApi::for_loopback_test(http, &base_url).unwrap(),
    });
    // The engine requires an active snapshot. Its address is never used by the fixture.
    let profile = ModelProfile {
        id: "voice-test-profile".into(),
        label: "Voice test model".into(),
        base_url: validate_model_url("https://voice-test.invalid/v1").unwrap(),
        model_id: "voice-test-model".into(),
        timeout: Duration::from_secs(5),
        max_tokens: 128,
        temperature: 0.3,
        capabilities: ModelCapabilities::default(),
        secret_ref: SecretRef::EnvVar("UNUSED_VOICE_TEST_MODEL_KEY".into()),
    };
    engine
        .model_runtime
        .upsert_profile(&profile, Some("voice-test-model-key"), None)
        .unwrap();
    engine.model_runtime.activate(&profile.id).unwrap();

    let event = official::parse_event(&json!({
        "t": "GROUP_AT_MESSAGE_CREATE",
        "d": {
            "id": "voice-in",
            "group_openid": "voice-group",
            "author": {"member_openid": "voice-member"},
            "content": "",
            "timestamp": chrono::Utc::now().to_rfc3339(),
            "attachments": [{"content_type": "voice", "voice_wav_url": format!("{base_url}{DOWNLOAD}")}],
        },
    }))
    .expect("QQ group voice event should parse");
    let session = event.session();
    tokio::select! {
        result = tokio::time::timeout(Duration::from_secs(10), engine.process_event(event)) => {
            result.expect("voice chain timed out").unwrap();
        }
        result = async { axum::serve(listener, router).await } => {
            panic!("fake voice HTTP server stopped: {result:?}");
        }
    }

    let requests = requests.lock().unwrap();
    let mut expected = vec![
        (Method::GET, DOWNLOAD),
        (Method::POST, ASR),
        (Method::POST, TTS),
    ];
    if outcome != Outcome::TtsUnavailable {
        expected.push((Method::POST, UPLOAD));
    }
    expected.push((Method::POST, MESSAGE));
    if outcome == Outcome::QqRejectsVoice {
        expected.push((Method::POST, MESSAGE));
    }
    let received: Vec<_> = requests
        .iter()
        .map(|request| (request.method.clone(), request.path.as_str()))
        .collect();
    assert_eq!(received, expected);

    let asr = &requests[1];
    assert_eq!(
        asr.headers[header::AUTHORIZATION],
        "Bearer voice-test-api-key"
    );
    assert!(
        asr.headers[header::CONTENT_TYPE]
            .to_str()
            .unwrap()
            .starts_with("multipart/form-data; boundary=")
    );
    let form = String::from_utf8_lossy(&asr.body);
    assert!(form.contains("name=\"model\"") && form.contains("fake-asr"));
    assert!(form.contains("name=\"file\"; filename=\"voice.wav\""));
    let input_wav = wav(100);
    assert!(
        asr.body
            .windows(input_wav.len())
            .any(|part| part == input_wav.as_slice())
    );

    let tts = &requests[2];
    assert_eq!(
        tts.headers[header::AUTHORIZATION],
        "Bearer voice-test-api-key"
    );
    assert_eq!(
        tts.json(),
        json!({
            "input": REPLY, "model": "fake-tts", "voice": "fake-voice", "response_format": "wav",
        })
    );
    for request in &requests[3..] {
        assert_eq!(
            request.headers[header::AUTHORIZATION],
            "QQBot voice-test-qq-token"
        );
    }
    if outcome != Outcome::TtsUnavailable {
        assert_eq!(
            requests[3].json(),
            json!({
                "file_type": 3, "srv_send_msg": false, "file_name": "voice.wav",
                "file_data": base64::Engine::encode(&base64::engine::general_purpose::STANDARD, wav(200)),
            })
        );
        assert_eq!(
            requests[4].json(),
            json!({
                "msg_type": 7, "media": {"file_info": "voice-file-info"}, "msg_id": "voice-in", "msg_seq": 1,
            })
        );
    }
    if outcome != Outcome::VoiceDelivered {
        let sequence = if outcome == Outcome::QqRejectsVoice {
            2
        } else {
            1
        };
        assert_eq!(
            requests.last().unwrap().json(),
            json!({
                "content": REPLY, "msg_type": 0, "msg_id": "voice-in", "msg_seq": sequence,
            })
        );
    }
    assert_eq!(
        store
            .traces(20)
            .unwrap()
            .iter()
            .any(|trace| { trace.session == session && trace.kind == "voice_fallback" }),
        outcome != Outcome::VoiceDelivered,
    );
}

#[tokio::test]
async fn official_group_voice_reaches_asr_and_sends_a_wav_reply() {
    exercise_group_voice(Outcome::VoiceDelivered).await;
}

#[tokio::test]
async fn official_group_voice_falls_back_to_text_when_tts_is_unavailable() {
    exercise_group_voice(Outcome::TtsUnavailable).await;
}

#[tokio::test]
async fn official_group_voice_falls_back_with_a_new_sequence_when_qq_rejects_the_send() {
    exercise_group_voice(Outcome::QqRejectsVoice).await;
}
