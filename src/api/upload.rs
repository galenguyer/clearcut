use crate::api::stream::*;
use crate::SnowflakeGenerator;
use axum::extract::Multipart;
use axum::response::IntoResponse;
use axum::Extension;
use clearcut::call::Frequency;
use clearcut::Talkgroup;
use clearcut::{extractors::ClientIp, transcribe::TranscriptionClient};
use deadpool_postgres::Pool;
use rusoto_s3::S3Client;
use serde_json::Value;
use std::sync::{Arc, Mutex};
use tokio::sync::broadcast;

use super::logs::LogEvent;

#[allow(clippy::too_many_arguments)]
pub async fn upload(
    Extension(pool): Extension<Arc<Pool>>,
    Extension(s3_client): Extension<Arc<S3Client>>,
    Extension(snowflake_generator): Extension<Arc<Mutex<SnowflakeGenerator>>>,
    Extension(transcription_client): Extension<Option<Arc<TranscriptionClient>>>,
    Extension(event_tx): Extension<Arc<broadcast::Sender<Event>>>,
    Extension(logs_tx): Extension<Arc<broadcast::Sender<LogEvent>>>,
    ClientIp(client_ip): ClientIp,
    mut multipart: Multipart,
) -> impl IntoResponse {
    let mut call = clearcut::Call {
        id: {
            let mut snowflake_generator = snowflake_generator.lock().unwrap();
            snowflake_generator.generate().to_string()
        },
        ..Default::default()
    };

    tracing::debug!(ip = client_ip.unwrap().to_string(), id = call.id, "upload");
    let mut historical = false;
    let mut api_key: Option<String> = None;

    while let Some(field) = multipart.next_field().await.unwrap() {
        let field_name = field.name().unwrap().to_string();
        let field_data = field.bytes().await.unwrap();

        match field_name.as_str() {
            "call" => call.audio_data = field_data,
            "api_key" => {
                let key = String::from_utf8(field_data.to_vec()).unwrap();
                api_key = Some(key.clone());
                let system = clearcut::System::from_api_key(&key, &pool).await.unwrap();
                call.system_id = system.id;
            }
            "talkgroup_num" => {
                call.talkgroup = String::from_utf8(field_data.to_vec())
                    .unwrap()
                    .parse::<i32>()
                    .unwrap();
            }
            "start_time" => {
                call.start_time = String::from_utf8(field_data.to_vec())
                    .unwrap()
                    .parse::<i64>()
                    .unwrap();
            }
            "stop_time" => {
                call.end_time = String::from_utf8(field_data.to_vec())
                    .unwrap()
                    .parse::<i64>()
                    .unwrap();
            }
            "emergency" => {
                let value = String::from_utf8(field_data.to_vec()).unwrap();
                if value != "0" && value != "1" {
                    tracing::error!(
                        ip = client_ip.unwrap().to_string(),
                        id = call.id,
                        "invalid emergency value {value}"
                    );
                }
                call.emergency = value == "1";
            }
            "freq" => {
                call.frequency = Some(
                    String::from_utf8(field_data.to_vec())
                        .unwrap()
                        .parse::<i64>()
                        .unwrap(),
                );
            }
            "source_list" => {
                call.source_list =
                    serde_json::from_str(&String::from_utf8(field_data.to_vec()).unwrap())
                        .unwrap_or_default();
            }
            "freq_list" => {
                call.frequency_list = match serde_json::from_str::<Value>(
                    &String::from_utf8(field_data.to_vec()).unwrap(),
                ) {
                    Ok(l) => l
                        .as_array()
                        .map(|v| {
                            v.iter()
                                .map(|v| Frequency {
                                    frequency: v.get("freq").unwrap().as_i64().unwrap(),
                                    time: v.get("time").unwrap().as_i64().unwrap(),
                                    position: v.get("pos").unwrap().as_f64().unwrap(),
                                    length: v.get("len").unwrap().as_f64().unwrap(),
                                    error_count: v
                                        .get("error_count")
                                        .unwrap()
                                        .as_str()
                                        .unwrap()
                                        .parse()
                                        .unwrap(),
                                    spike_count: v
                                        .get("spike_count")
                                        .unwrap()
                                        .as_str()
                                        .unwrap()
                                        .parse()
                                        .unwrap(),
                                })
                                .collect()
                        })
                        .unwrap_or_default(),
                    Err(e) => {
                        tracing::error!(
                            ip = client_ip.unwrap().to_string(),
                            id = call.id,
                            "invalid freq_list: {}",
                            e
                        );
                        vec![]
                    }
                }
            }
            "call_length" => {
                // Don't need this, we have start and end time
            }
            "historical" => {
                historical = true;
            }
            _ => {
                let value = match String::from_utf8(field_data.to_vec()) {
                    Ok(s) => s,
                    Err(_) => format!("{} bytes", field_data.len()),
                };
                tracing::debug!(
                    ip = client_ip.unwrap().to_string(),
                    id = call.id,
                    "unknown upload field {field_name} with value {value}",
                )
            }
        }
    }

    if call.system_id.is_empty() {
        tracing::error!(ip = client_ip.unwrap().to_string(), id = call.id, "missing api token");
        return "ERR";
    }
    if call.talkgroup == 0 {
        tracing::error!(ip = client_ip.unwrap().to_string(), id = call.id, "missing talkgroup");
        return "ERR";
    }
    if call.audio_data.is_empty() {
        tracing::error!(ip = client_ip.unwrap().to_string(), id = call.id, "missing audio data");
        return "ERR";
    }
    if call.start_time == 0 {
        tracing::error!(ip = client_ip.unwrap().to_string(), id = call.id, "missing start time");
        return "ERR";
    }
    if call.end_time == 0 {
        tracing::error!(ip = client_ip.unwrap().to_string(), id = call.id, "missing stop time");
        return "ERR";
    }

    call.audio_file = format!(
        "audio/{0}/{1}/{0}-{1}-{2}.m4a",
        call.system_id, call.talkgroup, call.start_time
    );

    let new = match call.save(&pool).await {
        Ok(new) => new,
        Err(e) => {
            tracing::error!(id = call.id, "error saving call");
            let _ = logs_tx.send(LogEvent {
                api_key: api_key.clone().unwrap_or_default(),
                text: format!(
                    "error saving call: {e} id={} talkgroup={}",
                    call.id, call.talkgroup
                ),
            });
            return "ERR";
        }
    };
    if new {
        let mut upload_failed = true;
        for retry in 1..=5 {
            match call.upload(&s3_client).await {
                Ok(_) => {
                    tracing::debug!(id = call.id, "uploaded call");
                    upload_failed = false;
                    break;
                }
                Err(e) => {
                    tracing::error!(id = call.id, "error uploading call: {e} (try {retry})");
                    let _ = logs_tx.send(LogEvent {
                        api_key: api_key.clone().unwrap_or_default(),
                        text: format!(
                            "error uploading call: {e} (try {retry}) id={} talkgroup={}",
                            call.id, call.talkgroup
                        ),
                    });
                }
            }
        }
        if upload_failed {
            tracing::error!(id = call.id, "failed to upload call");
            return "ERR";
        }
    } else {
        return "ALREADY RECEIVED";
    }

    let talkgroup = Talkgroup::get(&call.system_id, call.talkgroup, &pool).await;

    tracing::debug!(
        id = call.id,
        file = call.audio_file,
        system = call.system_id,
        talkgroup = call.talkgroup,
        "saved call"
    );

    if historical {
        tracing::debug!(id = call.id, "skipping processing for historical call");
        return "DONE WITH HISTORICAL CALL";
    }

    match event_tx.send(Event::Upload(UploadEvent {
        id: call.id.to_string(),
        system_id: call.system_id.clone(),
        talkgroup: call.talkgroup,
        start_time: call.start_time,
        end_time: call.end_time,
        audio_file: call.audio_file.clone(),
        replaces_call_ids: Vec::new(),
    })) {
        Ok(rcount) => {
            tracing::debug!(id = call.id, recievers = rcount - 1, "sent upload event");
        }
        Err(e) => tracing::error!(
            id = call.id,
            error = format!("{}", e),
            "error sending upload event"
        ),
    }

    tracing::info!(
        id = call.id,
        system = call.system_id,
        talkgroup = call.talkgroup,
        "processed call"
    );
    let _ = logs_tx.send(LogEvent {
        api_key: api_key.clone().unwrap_or_default(),
        text: format!(
            "processed call id={} talkgroup={}",
            call.id, call.talkgroup
        ),
    });

    if let Ok(talkgroup) = talkgroup {
        if !talkgroup.transcribe {
            return "PROCESSED CALL";
        }

        let transcription_client = match transcription_client {
            Some(c) => c,
            None => {
                tracing::warn!(id = call.id, "transcription client not configured");
                return "OK BUT TRANSCRIPTION NOT CONFIGURED";
            }
        };
        tracing::debug!(id = call.id, "starting transcription");

        match transcription_client
            .transcribe(&call, talkgroup.prompt)
            .await
        {
            Ok(transcript) => {
                tracing::debug!(id = call.id, "transcribed call");
                if let Err(e) = transcript.save(&pool).await {
                    tracing::error!(
                        id = call.id,
                        error = format!("{}", e),
                        "error saving transcript"
                    );
                    return "ERR SAVING TRANSCRIPT";
                }
                tracing::info!(
                    id = call.id,
                    system = call.system_id,
                    talkgroup = call.talkgroup,
                    "transcribed call"
                );
                let _ = logs_tx.send(LogEvent {
                    api_key: api_key.clone().unwrap_or_default(),
                    text: format!(
                        "transcribed call id={} talkgroup={}",
                        call.id, call.talkgroup
                    ),
                });
                match event_tx.send(Event::Transcript(TranscriptEvent {
                    call_id: call.id.to_string(),
                    audio_file: call.audio_file.clone(),
                    system_id: call.system_id.clone(),
                    talkgroup: call.talkgroup,
                    talkgroup_name: talkgroup.name,
                    text: transcript.text,
                    parts: transcript.parts,
                })) {
                    Ok(rcount) => {
                        tracing::debug!(
                            id = call.id,
                            recievers = rcount - 1,
                            "sent transcript event"
                        );
                    }
                    Err(e) => {
                        tracing::error!(
                            id = call.id,
                            error = format!("{}", e),
                            "error sending transcript event"
                        );
                    }
                }
            }
            Err(e) => {
                tracing::error!(
                    id = call.id,
                    error = format!("{e}"),
                    "error transcribing call"
                );
                let _ = logs_tx.send(LogEvent {
                    api_key: api_key.clone().unwrap_or_default(),
                    text: format!(
                        "error transcribing call: {e} id={} talkgroup={}",
                        call.id, call.talkgroup
                    ),
                });
            }
        }
    }
    "OK"
}
