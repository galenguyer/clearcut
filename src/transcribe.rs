use crate::Call;
use deadpool_postgres::Pool;
use reqwest::multipart::{Form, Part};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::sync::Arc;
use std::time::Duration;

/// Give up quickly when the transcription server is unreachable.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// Upper bound on a single transcription request, so a wedged server cannot
/// pin background tasks (and the call audio they hold) indefinitely.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(120);

pub struct TranscriptionClient {
    client: reqwest::Client,
    api_key: String,
    api_url: String,
}

#[allow(dead_code)]
#[derive(Debug, Deserialize, Default)]
struct TranscriptionResult {
    #[serde(default)]
    pub task: String,
    #[serde(default)]
    pub language: String,
    #[serde(default)]
    pub duration: f32,
    pub text: String,
    pub segments: Vec<TranscriptionSegment>,
}

#[allow(dead_code)]
#[derive(Debug, Deserialize, Default)]
struct TranscriptionSegment {
    pub id: i32,
    pub start: f32,
    pub end: f32,
    pub text: String,
    #[serde(default)]
    pub seek: f32,
    #[serde(default)]
    pub tokens: Vec<i32>,
    #[serde(default)]
    pub temperature: f32,
    #[serde(default)]
    pub avg_logprob: f32,
    #[serde(default)]
    pub compression_ratio: f32,
    #[serde(default)]
    pub no_speech_prob: f32,
    #[serde(default)]
    pub transient: bool,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Transcript {
    pub call_id: String,
    pub audio_file: String,
    pub text: String,
    pub parts: Vec<TranscriptPart>,
}
#[derive(Debug, Serialize, Deserialize, Clone)]
#[serde(rename_all = "camelCase")]
pub struct TranscriptPart {
    pub id: i32,
    pub text: String,
    pub start: f32,
    pub end: f32,
}

impl TranscriptionClient {
    pub fn new(api_key: &str, api_url: &str) -> Self {
        let client = reqwest::Client::builder()
            .connect_timeout(CONNECT_TIMEOUT)
            .timeout(REQUEST_TIMEOUT)
            .build()
            .expect("failed to build transcription HTTP client");

        Self {
            client,
            api_key: String::from(api_key),
            api_url: String::from(api_url),
        }
    }

    pub async fn transcribe(
        &self,
        call: &Call,
        prompt: Option<String>,
    ) -> anyhow::Result<Transcript> {
        let mut form = Form::new()
            .text("model", "whisper-1")
            .text("response_format", "verbose_json")
            .part(
                "file",
                Part::bytes(call.audio_data.to_vec())
                    .file_name(call.audio_file.clone())
                    .mime_str("audio/m4a")
                    .unwrap(),
            );
        if prompt.is_some() {
            form = form.text("prompt", prompt.unwrap());
        }

        let result = self
            .client
            .post(&self.api_url)
            .bearer_auth(&self.api_key)
            .multipart(form)
            .send()
            .await?
            .json::<TranscriptionResult>()
            .await?;

        Ok(Transcript {
            call_id: call.id.clone(),
            audio_file: call.audio_file.clone(),
            text: match result.text {
                text if text.is_empty() => "[no speech detected]".to_string(),
                text => text,
            },
            parts: result
                .segments
                .iter()
                .map(|segment| TranscriptPart {
                    id: segment.id,
                    text: segment.text.clone(),
                    start: segment.start,
                    end: segment.end,
                })
                .collect(),
        })
    }
}

impl Transcript {
    pub async fn save(&self, pool: &Arc<Pool>) -> anyhow::Result<()> {
        let postgres = pool.get().await?;

        let statement = postgres
            .prepare(
                r"
            INSERT INTO transcripts (call_id, audio_file, text, parts)
                VALUES ($1, $2, $3, $4)
                ON CONFLICT (audio_file) DO UPDATE
                    SET text = $3, parts = $4
            ",
            )
            .await?;
        postgres
            .execute(
                &statement,
                &[
                    &self.call_id.to_string(),
                    &self.audio_file,
                    &self.text,
                    &json!(self.parts),
                ],
            )
            .await?;

        Ok(())
    }
}
