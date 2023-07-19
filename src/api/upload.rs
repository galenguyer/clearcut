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

    tracing::debug!(ip = client_ip.unwrap().to_string(), "upload");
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
                    "unknown upload field {field_name} with value {value}",
                )
            }
        }
    }

    if call.system_id.is_empty() {
        tracing::error!(ip = client_ip.unwrap().to_string(), "missing api token");
        return "ERR";
    }
    if call.talkgroup == 0 {
        tracing::error!(ip = client_ip.unwrap().to_string(), "missing talkgroup");
        return "ERR";
    }
    if call.audio_data.is_empty() {
        tracing::error!(ip = client_ip.unwrap().to_string(), "missing audio data");
        return "ERR";
    }
    if call.start_time == 0 {
        tracing::error!(ip = client_ip.unwrap().to_string(), "missing start time");
        return "ERR";
    }
    if call.end_time == 0 {
        tracing::error!(ip = client_ip.unwrap().to_string(), "missing stop time");
        return "ERR";
    }

    call.audio_file = format!(
        "audio/{0}/{1}/{0}-{1}-{2}.m4a",
        call.system_id, call.talkgroup, call.start_time
    );

    let mut replaces_call_ids = Vec::new();
    let similar_calls = clearcut::call::find_similiar(&call, &pool).await;
    if !historical && !similar_calls.is_empty() {
        tracing::debug!(
            id = call.id,
            system = call.system_id,
            talkgroup = call.talkgroup,
            "found {count} similar calls",
            count = similar_calls.len()
        );
        for existing_call in similar_calls.iter() {
            if existing_call.start_time == call.start_time
                && existing_call.end_time == call.end_time
            {
                tracing::info!(
                    id = call.id,
                    system = call.system_id,
                    talkgroup = call.talkgroup,
                    "found identical call {existing_call_id}",
                    existing_call_id = existing_call.id
                );
                let _ = logs_tx.send(LogEvent {
                    api_key: api_key.clone().unwrap_or_default(),
                    text: format!(
                        "found identical call {} id={} talkgroup={}",
                        existing_call.id, call.id, call.talkgroup
                    ),
                });
                return "ALREADY UPLOADED";
            }
            if existing_call.start_time <= call.start_time
                && existing_call.end_time >= call.end_time
            {
                tracing::info!(
                    id = call.id,
                    system = call.system_id,
                    talkgroup = call.talkgroup,
                    "found call {existing_call_id} that contains this call",
                    existing_call_id = existing_call.id
                );
                let _ = logs_tx.send(LogEvent {
                    api_key: api_key.clone().unwrap_or_default(),
                    text: format!(
                        "found call {} that contains this call id={} talkgroup={}",
                        existing_call.id, call.id, call.talkgroup
                    ),
                });
                return "ALREADY UPLOADED";
            }
        }
        // TODO: this is very broken oops
        // if similar_calls
        //     .iter()
        //     .any(|ex_call| ex_call.start_time < call.start_time)
        //     && similar_calls
        //         .iter()
        //         .any(|ex_call| ex_call.end_time > call.end_time)
        // {
        //     tracing::info!(
        //         id = call.id,
        //         system = call.system_id,
        //         talkgroup = call.talkgroup,
        //         "found split calls that contains this call"
        //     );
        //     return "ALREADY UPLOADED";
        // }
        for existing_call in similar_calls {
            if existing_call.start_time >= call.start_time
                && existing_call.end_time <= call.end_time
            {
                tracing::info!(
                    id = call.id,
                    system = call.system_id,
                    talkgroup = call.talkgroup,
                    "deleting call {existing_call_id} that is contained by this call",
                    existing_call_id = existing_call.id
                );
                let _ = logs_tx.send(LogEvent {
                    api_key: api_key.clone().unwrap_or_default(),
                    text: format!(
                        "deleting call {} that is contained by this call id={} talkgroup={}",
                        existing_call.id, call.id, call.talkgroup
                    ),
                });
                replaces_call_ids.push(existing_call.id.clone());
                existing_call.delete(&pool).await.unwrap();
            }
        }
    }

    let new = match call.save(&pool).await {
        Ok(new) => new || !replaces_call_ids.is_empty(),
        Err(e) => {
            tracing::error!(error = format!("{e}"), "error saving call");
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
        for retry in 1..=5 {
            match call.upload(&s3_client).await {
                Ok(_) => {
                    tracing::debug!(id = call.id, "uploaded call");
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
    }

    let talkgroup = Talkgroup::get(&call.system_id, call.talkgroup, &pool).await;

    tracing::debug!(
        id = call.id,
        file = call.audio_file,
        system = call.system_id,
        talkgroup = call.talkgroup,
        "saved call"
    );

    if historical || !new {
        tracing::debug!(id = call.id, "skipping processing for historical call");
        return "OK";
    }

    match event_tx.send(Event::Upload(UploadEvent {
        id: call.id.to_string(),
        system_id: call.system_id.clone(),
        talkgroup: call.talkgroup,
        start_time: call.start_time,
        end_time: call.end_time,
        audio_file: call.audio_file.clone(),
        replaces_call_ids,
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
            return "OK";
        }
        if transcription_client.is_none() {
            return "OK";
        }

        let transcription_client = transcription_client.unwrap();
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
                    return "ERR";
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
