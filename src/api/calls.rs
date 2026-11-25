use crate::api::stream::Event;
use crate::api::stream::TranscriptEvent;
use axum::extract::Query;
use axum::response::IntoResponse;
use axum::response::Json;
use axum::Extension;
use clearcut::extractors::ClientIp;
use clearcut::transcribe::TranscriptionClient;
use clearcut::Talkgroup;
use aws_sdk_s3::Client as S3Client;
use deadpool_postgres::Pool;
use serde_json::json;
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::broadcast;

pub async fn list(
    Query(params): Query<HashMap<String, String>>,
    Extension(pool): Extension<Arc<Pool>>,
    ClientIp(client_ip): ClientIp,
) -> impl IntoResponse {
    let system = params.get("system");
    if system.is_none() {
        return Json(json!("No system provided"));
    }
    let talkgroup = params.get("talkgroup");
    if talkgroup.is_none() {
        return Json(json!("No talkgroup provided"));
    }
    let system = system.unwrap();
    let talkgroup = talkgroup.unwrap();
    let before_ts = params.get("before_ts").map(|s| s.parse::<i64>().unwrap());
    let after_ts = params.get("after_ts").map(|s| s.parse::<i64>().unwrap());

    tracing::debug!(
        ip = client_ip.unwrap().to_string(),
        system = system,
        talkgroup = talkgroup,
        "list calls"
    );

    let talkgroups = talkgroup
        .split(',')
        .map(|s| s.parse::<i32>().unwrap())
        .collect::<Vec<i32>>();
    let calls = clearcut::Call::list(system, &talkgroups, &before_ts, &after_ts, &pool).await;

    Json(json!(calls))
}

pub async fn transcribe(
    Query(params): Query<HashMap<String, String>>,
    Extension(pool): Extension<Arc<Pool>>,
    Extension(s3_client): Extension<Arc<S3Client>>,
    Extension(transcription_client): Extension<Option<Arc<TranscriptionClient>>>,
    Extension(event_tx): Extension<Arc<broadcast::Sender<Event>>>,
    ClientIp(client_ip): ClientIp,
) -> impl IntoResponse {
    let call_id = params.get("id");
    if call_id.is_none() {
        return Json(json!("No call id provided"));
    }
    let call_id = call_id.unwrap();

    tracing::debug!(
        ip = client_ip.unwrap().to_string(),
        id = call_id,
        "transcribe call"
    );

    let call = clearcut::Call::get(call_id, &pool).await;
    if call.is_none() {
        return Json(json!({"message": "call not found", "id": call_id}));
    }
    let mut call = call.unwrap();

    if call.transcript.is_some() {
        let transcript = call.transcript.unwrap();
        return Json(json!(TranscriptEvent {
            call_id: call.id.to_string(),
            system_id: call.system_id.clone(),
            talkgroup: call.talkgroup,
            text: transcript.text,
            parts: transcript.parts,
            audio_file: String::default(),
            talkgroup_name: String::default(),
        }));
    }

    let audio_data = call.download(&s3_client).await;
    if audio_data.is_err() {
        return Json(json!({"message": "error downloading audio", "id": call_id}));
    }
    call.audio_data = audio_data.unwrap();

    let talkgroup = Talkgroup::get(&call.system_id, call.talkgroup, &pool).await;
    let prompt = talkgroup.ok().and_then(|tg| tg.prompt);

    let transcription_client = match transcription_client {
        Some(client) => client,
        None => {
            tracing::warn!(id = call.id, "transcription client not configured");
            return Json(json!({"message": "transcription not configured", "id": call_id}));
        }
    };
    tracing::debug!(id = call.id, "starting transcription");

    match transcription_client.transcribe(&call, prompt).await {
        Ok(transcript) => {
            tracing::debug!(id = call.id, "transcribed call");
            if let Err(e) = transcript.save(&pool).await {
                tracing::error!(
                    id = call.id,
                    error = format!("{}", e),
                    "error saving transcript"
                );
                return Json(json!({"message": "error saving transcript", "id": call_id}));
            }
            tracing::info!(
                id = call.id,
                system = call.system_id,
                talkgroup = call.talkgroup,
                "transcribed call"
            );
            let event = TranscriptEvent {
                call_id: call.id.to_string(),
                audio_file: String::default(),
                system_id: call.system_id.clone(),
                talkgroup: call.talkgroup,
                talkgroup_name: String::default(),
                text: transcript.text.clone(),
                parts: transcript.parts.clone(),
            };
            match event_tx.send(Event::Transcript(event.clone())) {
                Ok(rcount) => {
                    tracing::debug!(
                        id = call.id,
                        recievers = rcount - 1,
                        "sent transcript event"
                    );
                    Json(json!(event))
                }
                Err(e) => {
                    tracing::error!(
                        id = call.id,
                        error = format!("{}", e),
                        "error sending transcript event"
                    );
                    Json(json!({"message": "error sending transcript event", "id": call_id}))
                }
            }
        }
        Err(e) => {
            tracing::error!(
                id = call.id,
                error = format!("{e}"),
                "error transcribing call"
            );
            Json(json!({"message": "error transcribing call", "id": call_id}))
        }
    }
}
