use super::snowflake::SnowflakeGenerator;
use super::Call;
use deadpool_postgres::Pool;
use reqwest::multipart::{Form, Part};
use rust_decimal::prelude::FromPrimitive;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::sync::{Arc, Mutex};

pub struct TranscriptionClient {
    client: reqwest::Client,
    api_key: String,
    snowflake_generator: Mutex<SnowflakeGenerator>,
}

#[allow(dead_code)]
#[derive(Debug, Deserialize)]
struct TranscriptionResult {
    pub task: String,
    pub language: String,
    pub duration: f32,
    pub text: String,
    pub segments: Vec<TranscriptionSegment>,
}

#[allow(dead_code)]
#[derive(Debug, Deserialize)]
struct TranscriptionSegment {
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

#[derive(Debug, Serialize, Deserialize)]
pub struct Transcript {
    pub id: u64,
    pub text: String,
    pub parts: Vec<TranscriptPart>,
}
#[derive(Debug, Serialize, Deserialize)]
pub struct TranscriptPart {
    pub id: i32,
    pub text: String,
    pub start: f32,
    pub end: f32,
}

impl TranscriptionClient {
    pub fn new(api_key: &str) -> Self {
        Self {
            client: reqwest::Client::new(),
            api_key: String::from(api_key),
            snowflake_generator: Mutex::new(SnowflakeGenerator::new(0, 0)),
        }
    }

    pub async fn transcribe(&self, call: &Call) -> anyhow::Result<Transcript> {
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

        let result = self
            .client
            .post("https://api.openai.com/v1/audio/transcriptions")
            .bearer_auth(&self.api_key)
            .multipart(form)
            .header("Content-Type", "multipart/form-data")
            .send()
            .await?
            .json::<TranscriptionResult>()
            .await?;

        Ok(Transcript {
            id: {
                let mut generator = self.snowflake_generator.lock().unwrap();
                dbg!(generator.generate())
            },
            text: result.text,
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
    pub async fn save(&self, pool: &Arc<Pool>) -> anyhow::Result<u64> {
        let postgres = pool.get().await?;

        let statement = postgres
            .prepare(
                r"
            INSERT INTO transcripts (id, text, parts)
                VALUES ($1, $2, $3)
                ON CONFLICT (id) DO UPDATE
                    SET text = $2, parts = $3
            ",
            )
            .await?;
        postgres.execute(
            &statement,
            &[
                &Decimal::from_u64(self.id).unwrap(),
                &self.text,
                &json!(self.parts),
            ],
        ).await?;

        Ok(self.id)
    }
}
