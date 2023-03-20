use axum::extract::Query;
use axum::response::sse::{Event as SseEvent, Sse};
use axum::{response::IntoResponse, Extension};
use clearcut::transcribe::TranscriptPart;
use clearcut::extractors::ClientIp;
use serde::Serialize;
use std::collections::HashMap;
use std::net::IpAddr;
use std::sync::Arc;
use tokio::sync::broadcast;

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

trait EventExt {
    fn should_send(&self, system: &Option<String>, talkgroup: &Option<i32>) -> bool;
}
impl EventExt for UploadEvent {
    fn should_send(&self, system: &Option<String>, talkgroup: &Option<i32>) -> bool {
        if let Some(system) = system {
            if &self.system_id != system {
                return false;
            }
        }
        if let Some(talkgroup) = talkgroup {
            if self.talkgroup != *talkgroup {
                return false;
            }
        }
        true
    }
}
impl EventExt for TranscriptEvent {
    fn should_send(&self, system: &Option<String>, talkgroup: &Option<i32>) -> bool {
        if let Some(system) = system {
            if &self.system_id != system {
                return false;
            }
        }
        if let Some(talkgroup) = talkgroup {
            if self.talkgroup != *talkgroup {
                return false;
            }
        }
        true
    }
}

pub async fn stream(
    Query(params): Query<HashMap<String, String>>,
    Extension(event_tx): Extension<Arc<broadcast::Sender<Event>>>,
    ClientIp(client_ip): ClientIp,
) -> impl IntoResponse {
    struct Guard {
        client_ip: Option<IpAddr>
    }

    impl Drop for Guard {
        fn drop(&mut self) {
            log::info!("stream closed: {:?}", self.client_ip.unwrap());
        }
    }

    let system = params.get("system").map(|s| s.to_string());
    let talkgroup = params.get("talkgroup").map(|s| s.parse::<i32>().unwrap());

    let stream = async_stream::stream! {
        let _guard = Guard {
            client_ip
        };
        let mut rx = event_tx.subscribe();
        while let Ok(event) = rx.recv().await {
            match &event {
                Event::Upload(e) => {
                    if e.should_send(&system, &talkgroup) {
                        yield SseEvent::default().json_data(event);
                    }
                },
                Event::Transcript(e) => {
                    if e.should_send(&system, &talkgroup) {
                        yield SseEvent::default().json_data(event)
                    }
                },
            }
        }
    };

    log::info!("stream opened: {:?}", client_ip.unwrap());
    Sse::new(stream)
}
