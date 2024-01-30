use axum::extract::Query;
use axum::response::sse::{Event as SseEvent, Sse};
use axum::{response::IntoResponse, Extension};
use clearcut::extractors::ClientIp;
use clearcut::transcribe::TranscriptPart;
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
    pub replaces_call_ids: Vec<String>,
}
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TranscriptEvent {
    pub call_id: String,
    pub audio_file: String,
    pub system_id: String,
    pub talkgroup: i32,
    pub talkgroup_name: String,
    pub text: String,
    pub parts: Vec<TranscriptPart>,
}

trait EventExt {
    fn should_send(&self, system: &Option<String>, talkgroups: &Option<Vec<i32>>) -> bool;
}
impl EventExt for UploadEvent {
    fn should_send(&self, system: &Option<String>, talkgroups: &Option<Vec<i32>>) -> bool {
        if let Some(system) = system {
            if &self.system_id != system {
                return false;
            }
        }
        if let Some(talkgroups) = talkgroups {
            if !talkgroups.contains(&self.talkgroup) {
                return false;
            }
        }
        true
    }
}
impl EventExt for TranscriptEvent {
    fn should_send(&self, system: &Option<String>, talkgroups: &Option<Vec<i32>>) -> bool {
        if let Some(system) = system {
            if &self.system_id != system {
                return false;
            }
        }
        if let Some(talkgroups) = talkgroups {
            if !talkgroups.contains(&self.talkgroup) {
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
        client_ip: Option<IpAddr>,
        system: String,
        talkgroups: String,
    }

    impl Drop for Guard {
        fn drop(&mut self) {
            tracing::debug!(
                ip = self.client_ip.unwrap().to_string(),
                system = self.system,
                talkgroup = self.talkgroups,
                "stream closed"
            );
        }
    }

    let system = params.get("system").map(|s| s.to_string());
    let talkgroup = params.get("talkgroup").map(|s| s.to_string());
    let talkgroups = talkgroup.map(|query| {
        query
            .split(',')
            .map(|part| part.parse::<i32>().unwrap())
            .collect::<Vec<_>>()
    });

    // TODO: look into ? syntax
    tracing::info!(
        ip = client_ip.unwrap().to_string(),
        system = match system.as_ref() {
            Some(system) => system.to_string(),
            None => String::from("null"),
        },
        talkgroups = match talkgroups.as_ref() {
            Some(talkgroups) => format!("{:?}", talkgroups),
            None => String::from("null"),
        },
        "stream opened"
    );

    let stream = async_stream::stream! {
        let _guard = Guard {
            client_ip,
            system: match system.as_ref() {
                Some(system) => system.to_string(),
                None => String::from("null"),
            },
            talkgroups: match talkgroups.as_ref() {
                Some(talkgroups) => format!("{:?}", talkgroups),
                None => String::from("null"),
            }
        };
        let mut rx = event_tx.subscribe();
        while let Ok(event) = rx.recv().await {
            match &event {
                Event::Upload(e) => {
                    if e.should_send(&system, &talkgroups) {
                        yield SseEvent::default().json_data(event);
                    }
                },
                Event::Transcript(e) => {
                    if e.should_send(&system, &talkgroups) {
                        yield SseEvent::default().json_data(event)
                    }
                },
            }
        }
    };

    Sse::new(stream)
}
