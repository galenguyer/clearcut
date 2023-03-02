use super::Call;
use reqwest::multipart::{Form, Part};
use serde::{Deserialize, Serialize};

pub struct TranscriptionClient {
    client: reqwest::Client,
    api_key: String,
}

impl TranscriptionClient {
    pub fn new(api_key: &str) -> Self {
        Self {
            client: reqwest::Client::new(),
            api_key: String::from(api_key),
        }
    }

    pub async fn transcribe(&self, call: &Call) -> anyhow::Result<TranscriptionResult> {
        let form = Form::new()
            .text("model", "whisper-1")
            .text("response_format", "verbose_json")
            .part(
                "file",
                Part::bytes(call.audio_data.to_vec())
                    .file_name(call.audio_file.clone())
                    .mime_str("audio/m4a")
                    .unwrap(),
            );

        Ok(self
            .client
            .post("https://api.openai.com/v1/audio/transcriptions")
            .bearer_auth(&self.api_key)
            .multipart(form)
            .header("Content-Type", "multipart/form-data")
            .send()
            .await?
            .json::<TranscriptionResult>()
            .await?)

    }
}

#[derive(Debug, Serialize, Deserialize)]
pub struct TranscriptionResult {
    pub task: String,
    pub language: String,
    pub duration: f32,
    pub text: String,
    pub segments: Vec<TranscriptionSegment>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct TranscriptionSegment {
    pub id: i32,
    pub start: f32,
    pub end: f32,
    pub seek: f32,
    pub text: String,
    pub tokens: Vec<i32>,
    pub temperature: f32,
    pub avg_logprob: f32,
    pub compression_ratio: f32,
    pub no_speech_prob: f32,
    pub transient: bool,
}
