use axum::response::sse::{Sse, Event as SseEvent};
use axum::{response::IntoResponse, Extension};
use serde::Serialize;
use std::sync::Arc;
use tokio::sync::broadcast;
use clearcut::transcribe::TranscriptPart;

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum Event {
    Upload(UploadEvent),
    Transcript(TranscriptEvent),
}
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct UploadEvent {
    pub id: String,
    pub system_id: String,
    pub talkgroup: i32,
    pub start_time: i64,
    pub end_time: i64,
    pub audio_file: String,
}
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TranscriptEvent {
    pub call_id: String,
    pub system_id: String,
    pub talkgroup: i32,
    pub text: String,
    pub parts: Vec<TranscriptPart>,
}

pub async fn stream(
    Extension(event_tx): Extension<Arc<broadcast::Sender<Event>>>,
) -> impl IntoResponse {
    struct Guard {}

    impl Drop for Guard {
        fn drop(&mut self) {
            log::info!("stream closed");
        }
    }

    let stream = async_stream::stream! {
        let _guard = Guard {};
        let mut rx = event_tx.subscribe();
        while let Ok(event) = rx.recv().await {
            match event {
                Event::Upload(_) => yield SseEvent::default().json_data(event),
                Event::Transcript(_) => yield SseEvent::default().json_data(event),
            }
        }
    };

    Sse::new(stream)
}
