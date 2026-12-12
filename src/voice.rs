use crate::{
    config::{Config, secret},
    types::Attachment,
};
use anyhow::{Context, Result, bail};
use reqwest::{Client, Response};
use serde_json::Value;
use std::{process::Stdio, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    process::Command,
    time::timeout,
};

#[derive(Clone)]
pub struct VoiceClient {
    http: Client,
    #[cfg(test)]
    api_key_override: Option<String>,
    #[cfg(test)]
    allow_http_loopback_media: bool,
}
impl VoiceClient {
    pub fn new() -> Result<Self> {
        Ok(Self {
            http: Client::builder()
                .timeout(Duration::from_secs(45))
                .pool_max_idle_per_host(4)
                .redirect(reqwest::redirect::Policy::none())
                .build()?,
            #[cfg(test)]
            api_key_override: None,
            #[cfg(test)]
            allow_http_loopback_media: false,
        })
    }
    #[cfg(test)]
    pub(crate) fn with_test_http_client(http: Client) -> Self {
        Self {
            http,
            api_key_override: Some("voice-test-api-key".into()),
            allow_http_loopback_media: true,
        }
    }
    fn api_key(&self, c: &Config) -> Result<String> {
        #[cfg(test)]
        if let Some(key) = &self.api_key_override {
            return Ok(key.clone());
        }
        secret(&c.voice.api_key_env)
    }
    pub async fn transcribe(&self, c: &Config, a: &Attachment) -> Result<String> {
        if let Some(t) = a.name.strip_prefix("ASR:") {
            return Ok(t.to_string());
        }
        let bytes = self.download(c, a).await?;
        let key = self.api_key(c)?;
        let url = format!(
            "{}/audio/transcriptions",
            c.voice.base_url.trim_end_matches('/')
        );
        let part = reqwest::multipart::Part::bytes(bytes)
            .file_name(if a.name.is_empty() {
                "voice.wav".into()
            } else {
                a.name.clone()
            })
            .mime_str(&mime(&a.name))?;
        let form = reqwest::multipart::Form::new()
            .text("model", c.voice.asr_model.clone())
            .part("file", part);
        let r = self
            .http
            .post(url)
            .bearer_auth(key)
            .multipart(form)
            .send()
            .await
            .context("speech recognition request")?;
        let status = r.status();
        let v: Value = r.json().await.context("decode ASR response")?;
        if !status.is_success() {
            bail!("ASR returned {status}")
        };
        let text = v["text"].as_str().unwrap_or("").trim().to_string();
        if text.is_empty() {
            bail!("ASR returned empty text")
        };
        Ok(text)
    }
    async fn download(&self, c: &Config, a: &Attachment) -> Result<Vec<u8>> {
        let u = reqwest::Url::parse(&a.url)?;
        #[cfg(test)]
        let test_loopback_http = self.allow_http_loopback_media
            && u.scheme() == "http"
            && u.host_str() == Some("127.0.0.1");
        #[cfg(not(test))]
        let test_loopback_http = false;
        if (u.scheme() != "https" && !test_loopback_http)
            || !c
                .voice
                .media_hosts
                .iter()
                .any(|h| h.eq_ignore_ascii_case(u.host_str().unwrap_or("")))
        {
            bail!("voice URL host is not in voice.media_hosts")
        }
        let response = self.http.get(u).send().await?;
        if !response.status().is_success() {
            bail!("voice download returned {}", response.status())
        }
        read_audio_response(response, c.voice.max_bytes).await
    }
    pub async fn synthesize(&self, c: &Config, text: &str) -> Result<Vec<u8>> {
        if !c.voice.enabled {
            bail!("voice is disabled")
        };
        let key = self.api_key(c)?;
        let url = format!("{}/audio/speech", c.voice.base_url.trim_end_matches('/'));
        let r=self.http.post(url).bearer_auth(key).json(&serde_json::json!({"model":c.voice.tts_model,"voice":c.voice.tts_voice,"input":text,"response_format":c.voice.tts_format})).send().await?;
        let status = r.status();
        if !status.is_success() {
            bail!("TTS returned {status}")
        };
        let audio = read_audio_response(r, c.voice.max_bytes)
            .await
            .context("read TTS audio response")?;
        if audio.is_empty() {
            bail!("TTS response is empty")
        }
        Ok(audio)
    }
    pub async fn encode_silk(&self, c: &Config, audio: &[u8]) -> Result<Vec<u8>> {
        if c.voice.silk_encoder.is_empty() {
            bail!("configure voice.silk_encoder to send SILK voice messages")
        }
        let max_bytes = c.voice.max_bytes;
        if audio.is_empty() || audio.len() > max_bytes {
            bail!("TTS audio is empty or too large")
        }
        let mut ff = Command::new(if c.voice.ffmpeg.is_empty() {
            "ffmpeg"
        } else {
            &c.voice.ffmpeg
        });
        ff.args([
            "-hide_banner",
            "-loglevel",
            "error",
            "-i",
            "pipe:0",
            "-f",
            "wav",
            "-ac",
            "1",
            "-ar",
            "24000",
            "pipe:1",
        ]);
        timeout(Duration::from_secs(30), async {
            let wav = run_audio_command(ff, audio, max_bytes)
                .await
                .context("convert TTS audio to WAV with ffmpeg")?;
            run_audio_command(Command::new(&c.voice.silk_encoder), &wav, max_bytes)
                .await
                .context("convert WAV audio with voice.silk_encoder")
        })
        .await
        .context("SILK conversion timed out")?
    }
    pub async fn send_onebot(
        &self,
        c: &Config,
        http: &Client,
        target: &str,
        group: bool,
        text: &str,
    ) -> Result<()> {
        let audio = self.synthesize(c, text).await?;
        let output = self.encode_silk(c, &audio).await?;
        let url = if group {
            format!("{}/send_group_msg", c.onebot.http_url.trim_end_matches('/'))
        } else {
            format!(
                "{}/send_private_msg",
                c.onebot.http_url.trim_end_matches('/')
            )
        };
        let seg = serde_json::json!([{"type":"record","data":{"file":format!("base64://{}",base64::Engine::encode(&base64::engine::general_purpose::STANDARD,output))}}]);
        let mut req = http.post(url).json(&if group {
            serde_json::json!({"group_id":target,"message":seg})
        } else {
            serde_json::json!({"user_id":target,"message":seg})
        });
        if !c.onebot.token_env.is_empty() {
            if let Ok(t) = std::env::var(&c.onebot.token_env) {
                req = req.header("Authorization", format!("Bearer {t}"));
            }
        }
        let r = req.send().await?;
        if !r.status().is_success() {
            bail!("OneBot rejected voice message: {}", r.status())
        };
        let v: Value = r.json().await?;
        if v["status"] == "failed" {
            bail!("OneBot rejected voice message")
        };
        Ok(())
    }
}
pub fn mime(name: &str) -> String {
    let ext = name.rsplit('.').next().unwrap_or("").to_ascii_lowercase();
    match ext.as_str() {
        "mp3" => "audio/mpeg",
        "wav" => "audio/wav",
        "silk" => "audio/silk",
        "amr" => "audio/amr",
        "ogg" => "audio/ogg",
        "opus" => "audio/opus",
        _ => "application/octet-stream",
    }
    .into()
}
pub fn audio_segment(v: &Value) -> Option<Attachment> {
    if v["type"] != "record" && v["type"] != "audio" {
        return None;
    };
    let d = &v["data"];
    let file = d["url"].as_str().or_else(|| d["file"].as_str())?;
    let name = d["file"].as_str().unwrap_or("voice.amr");
    if name.contains("://") && !name.starts_with("http") {
        return None;
    };
    Some(Attachment {
        kind: "audio".into(),
        url: file.into(),
        name: name.into(),
        sticker: false,
    })
}

async fn read_audio_response(mut response: Response, max_bytes: usize) -> Result<Vec<u8>> {
    if response
        .content_length()
        .is_some_and(|len| len > max_bytes as u64)
    {
        bail!("voice audio exceeds voice.max_bytes")
    }
    let mut output = Vec::new();
    while let Some(chunk) = response.chunk().await? {
        append_limited(&mut output, &chunk, max_bytes)?;
    }
    Ok(output)
}

async fn run_audio_command(
    mut command: Command,
    input: &[u8],
    max_bytes: usize,
) -> Result<Vec<u8>> {
    let mut child = command
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()?;
    let mut stdin = child.stdin.take().context("open audio converter stdin")?;
    let mut stdout = child.stdout.take().context("open audio converter stdout")?;
    // Drain stdout while feeding stdin; either pipe can fill before the child sees EOF.
    let write = async move {
        stdin
            .write_all(input)
            .await
            .context("write audio converter input")
    };
    let read = async move {
        let mut output = Vec::new();
        let mut chunk = [0; 8192];
        loop {
            let n = stdout.read(&mut chunk).await?;
            if n == 0 {
                return Ok::<_, anyhow::Error>(output);
            }
            append_limited(&mut output, &chunk[..n], max_bytes)?;
        }
    };
    let (_, output) = tokio::try_join!(write, read)?;
    let status = child.wait().await?;
    if !status.success() || output.is_empty() {
        bail!("audio converter failed or produced no audio (exit: {status})")
    }
    Ok(output)
}

fn append_limited(output: &mut Vec<u8>, chunk: &[u8], max_bytes: usize) -> Result<()> {
    if chunk.len() > max_bytes.saturating_sub(output.len()) {
        bail!("voice audio exceeds voice.max_bytes")
    }
    output.extend_from_slice(chunk);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        io::{Read, Write},
        net::{TcpListener, TcpStream},
        thread,
    };

    struct FakeResponse {
        status: &'static str,
        content_type: &'static str,
        body: Vec<u8>,
    }

    struct FakeRequest {
        head: String,
        body: Vec<u8>,
    }

    fn response(status: &'static str, content_type: &'static str, body: &[u8]) -> FakeResponse {
        FakeResponse {
            status,
            content_type,
            body: body.to_vec(),
        }
    }

    fn fake_server(responses: Vec<FakeResponse>) -> (String, thread::JoinHandle<Vec<FakeRequest>>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let server = thread::spawn(move || {
            responses
                .into_iter()
                .map(|response| {
                    let (mut stream, _) = listener.accept().unwrap();
                    let request = read_request(&mut stream);
                    write!(
                        stream,
                        "HTTP/1.1 {}\r\ncontent-type: {}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
                        response.status,
                        response.content_type,
                        response.body.len()
                    )
                    .unwrap();
                    stream.write_all(&response.body).unwrap();
                    request
                })
                .collect()
        });
        (format!("http://{address}"), server)
    }

    fn read_request(stream: &mut TcpStream) -> FakeRequest {
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let mut bytes = Vec::new();
        let header_end = loop {
            if let Some(index) = bytes.windows(4).position(|window| window == b"\r\n\r\n") {
                break index + 4;
            }
            let mut chunk = [0; 4096];
            let count = stream.read(&mut chunk).unwrap();
            assert_ne!(count, 0, "request ended before its headers were complete");
            bytes.extend_from_slice(&chunk[..count]);
        };
        let head = String::from_utf8_lossy(&bytes[..header_end - 4]).into_owned();
        let content_length = head
            .lines()
            .find_map(|line| {
                let (name, value) = line.split_once(':')?;
                name.eq_ignore_ascii_case("content-length")
                    .then(|| value.trim().parse::<usize>().unwrap())
            })
            .unwrap_or(0);
        while bytes.len() - header_end < content_length {
            let mut chunk = [0; 4096];
            let count = stream.read(&mut chunk).unwrap();
            assert_ne!(count, 0, "request ended before its body was complete");
            bytes.extend_from_slice(&chunk[..count]);
        }
        FakeRequest {
            head,
            body: bytes[header_end..header_end + content_length].to_vec(),
        }
    }

    fn request_path(request: &FakeRequest) -> &str {
        request
            .head
            .lines()
            .next()
            .unwrap()
            .split_whitespace()
            .nth(1)
            .unwrap()
    }

    fn has_header(request: &FakeRequest, name: &str, value: &str) -> bool {
        request.head.lines().any(|line| {
            line.split_once(':').is_some_and(|(header, content)| {
                header.eq_ignore_ascii_case(name) && content.trim().eq_ignore_ascii_case(value)
            })
        })
    }

    fn contains_bytes(haystack: &[u8], needle: &[u8]) -> bool {
        haystack
            .windows(needle.len())
            .any(|window| window == needle)
    }

    fn voice_config(base_url: String, max_bytes: usize) -> Config {
        let mut config = Config::default();
        config.voice.enabled = true;
        config.voice.base_url = format!("{base_url}/v1");
        config.voice.api_key_env = "UNUSED_VOICE_TEST_KEY".into();
        config.voice.asr_model = "test-asr".into();
        config.voice.tts_model = "test-tts".into();
        config.voice.tts_voice = "test-voice".into();
        config.voice.tts_format = "wav".into();
        config.voice.max_bytes = max_bytes;
        config
    }

    fn voice_client() -> VoiceClient {
        VoiceClient::with_test_http_client(
            Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .build()
                .unwrap(),
        )
    }

    #[test]
    fn audio_mime_recognizes_supported_types() {
        assert_eq!(mime("voice.amr"), "audio/amr");
        assert_eq!(mime("voice.ogg"), "audio/ogg");
    }
    #[test]
    fn rejects_non_audio_segments() {
        assert!(
            audio_segment(&serde_json::json!({"type":"image","data":{"url":"https://x"}}))
                .is_none()
        );
    }

    #[test]
    fn streamed_audio_obeys_size_limit_across_chunks() {
        let mut output = Vec::new();
        append_limited(&mut output, b"123", 5).unwrap();
        assert!(append_limited(&mut output, b"456", 5).is_err());
        assert_eq!(output, b"123");
    }

    #[tokio::test]
    async fn transcribe_downloads_allowed_loopback_audio_and_sends_multipart_asr_request() {
        let (base_url, server) = fake_server(vec![
            response("200 OK", "audio/wav", b"fake wav bytes"),
            response(
                "200 OK",
                "application/json",
                br#"{"text":"  recognized words  "}"#,
            ),
        ]);
        let mut config = voice_config(base_url.clone(), 64);
        config.voice.media_hosts.push("127.0.0.1".into());
        let attachment = Attachment {
            kind: "audio".into(),
            url: format!("{base_url}/recording.wav"),
            name: "recording.wav".into(),
            sticker: false,
        };

        let text = voice_client()
            .transcribe(&config, &attachment)
            .await
            .unwrap();

        assert_eq!(text, "recognized words");
        let requests = server.join().unwrap();
        assert_eq!(requests.len(), 2);
        assert_eq!(request_path(&requests[0]), "/recording.wav");
        assert_eq!(request_path(&requests[1]), "/v1/audio/transcriptions");
        assert!(has_header(
            &requests[1],
            "authorization",
            "Bearer voice-test-api-key"
        ));
        let content_type = requests[1]
            .head
            .lines()
            .find_map(|line| {
                let (name, value) = line.split_once(':')?;
                name.eq_ignore_ascii_case("content-type")
                    .then_some(value.trim())
            })
            .unwrap();
        assert!(content_type.starts_with("multipart/form-data; boundary="));
        assert!(contains_bytes(&requests[1].body, b"name=\"model\""));
        assert!(contains_bytes(&requests[1].body, b"test-asr"));
        assert!(contains_bytes(
            &requests[1].body,
            b"name=\"file\"; filename=\"recording.wav\""
        ));
        assert!(contains_bytes(
            &requests[1].body,
            b"Content-Type: audio/wav"
        ));
        assert!(contains_bytes(&requests[1].body, b"fake wav bytes"));
    }

    #[tokio::test]
    async fn transcribe_rejects_media_urls_outside_the_allowlist_and_non_loopback_http() {
        let client = voice_client();
        let config = voice_config("http://127.0.0.1:1".into(), 64);
        for url in [
            "https://untrusted.example/recording.wav",
            "http://untrusted.example/recording.wav",
            "http://127.0.0.1:1234/recording.wav",
        ] {
            let attachment = Attachment {
                kind: "audio".into(),
                url: url.into(),
                name: "recording.wav".into(),
                sticker: false,
            };
            let error = client.transcribe(&config, &attachment).await.unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("voice URL host is not in voice.media_hosts")
            );
        }
    }

    #[tokio::test]
    async fn transcribe_rejects_failed_asr_responses_and_empty_transcriptions() {
        for (status, body, expected) in [
            (
                "503 Service Unavailable",
                br#"{"error":"offline"}"#.as_slice(),
                "ASR returned 503",
            ),
            (
                "200 OK",
                br#"{"text":"  "}"#.as_slice(),
                "ASR returned empty text",
            ),
        ] {
            let (base_url, server) = fake_server(vec![
                response("200 OK", "audio/wav", b"fake wav bytes"),
                response(status, "application/json", body),
            ]);
            let mut config = voice_config(base_url.clone(), 64);
            config.voice.media_hosts.push("127.0.0.1".into());
            let attachment = Attachment {
                kind: "audio".into(),
                url: format!("{base_url}/recording.wav"),
                name: "recording.wav".into(),
                sticker: false,
            };

            let error = voice_client()
                .transcribe(&config, &attachment)
                .await
                .unwrap_err();
            assert!(error.to_string().contains(expected));
            assert_eq!(server.join().unwrap().len(), 2);
        }
    }

    #[tokio::test]
    async fn transcribe_rejects_oversized_downloads_before_sending_asr_request() {
        let (base_url, server) = fake_server(vec![response("200 OK", "audio/wav", b"12345")]);
        let mut config = voice_config(base_url.clone(), 4);
        config.voice.media_hosts.push("127.0.0.1".into());
        let attachment = Attachment {
            kind: "audio".into(),
            url: format!("{base_url}/recording.wav"),
            name: "recording.wav".into(),
            sticker: false,
        };

        let error = voice_client()
            .transcribe(&config, &attachment)
            .await
            .unwrap_err();

        assert!(
            error
                .to_string()
                .contains("voice audio exceeds voice.max_bytes")
        );
        assert_eq!(server.join().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn synthesize_sends_tts_request_and_returns_audio_bytes() {
        let (base_url, server) = fake_server(vec![response("200 OK", "audio/wav", b"fake wav")]);
        let config = voice_config(base_url, 64);

        let audio = voice_client()
            .synthesize(&config, "speak this reply")
            .await
            .unwrap();

        assert_eq!(audio, b"fake wav");
        let requests = server.join().unwrap();
        assert_eq!(requests.len(), 1);
        assert_eq!(request_path(&requests[0]), "/v1/audio/speech");
        assert!(has_header(
            &requests[0],
            "authorization",
            "Bearer voice-test-api-key"
        ));
        let body: Value = serde_json::from_slice(&requests[0].body).unwrap();
        assert_eq!(
            body,
            serde_json::json!({
                "model": "test-tts",
                "voice": "test-voice",
                "input": "speak this reply",
                "response_format": "wav"
            })
        );
    }

    #[tokio::test]
    async fn synthesize_rejects_failed_empty_and_oversized_audio_responses() {
        for (status, body, max_bytes, expected) in [
            (
                "502 Bad Gateway",
                b"upstream error".as_slice(),
                64,
                "TTS returned 502",
            ),
            ("200 OK", b"".as_slice(), 64, "TTS response is empty"),
            (
                "200 OK",
                b"12345".as_slice(),
                4,
                "voice audio exceeds voice.max_bytes",
            ),
        ] {
            let (base_url, server) = fake_server(vec![response(status, "audio/wav", body)]);
            let config = voice_config(base_url, max_bytes);
            let error = voice_client()
                .synthesize(&config, "reply")
                .await
                .unwrap_err();
            assert!(format!("{error:#}").contains(expected));
            assert_eq!(server.join().unwrap().len(), 1);
        }
    }
}
