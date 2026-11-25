use crate::api::dedup::DedupLocks;
use crate::api::stream::*;
use crate::SnowflakeGenerator;
use axum::extract::Multipart;
use axum::http::StatusCode;
use axum::Extension;
use chrono::Utc;
use clearcut::call::Frequency;
use clearcut::dedup::{DedupConfig, DedupMode, MatchRule, SkewConfig, SkewOutcome};
use clearcut::Talkgroup;
use clearcut::{extractors::ClientIp, transcribe::TranscriptionClient};
use aws_sdk_s3::Client as S3Client;
use deadpool_postgres::Pool;
use serde_json::Value;
use std::sync::{Arc, Mutex};
use tokio::sync::broadcast;

#[allow(clippy::too_many_arguments)]
pub async fn upload(
    Extension(pool): Extension<Arc<Pool>>,
    Extension(s3_client): Extension<Arc<S3Client>>,
    Extension(snowflake_generator): Extension<Arc<Mutex<SnowflakeGenerator>>>,
    Extension(transcription_client): Extension<Option<Arc<TranscriptionClient>>>,
    Extension(event_tx): Extension<Arc<broadcast::Sender<Event>>>,
    Extension(dedup_config): Extension<Arc<DedupConfig>>,
    Extension(skew_config): Extension<Arc<SkewConfig>>,
    Extension(dedup_locks): Extension<Arc<DedupLocks>>,
    ClientIp(client_ip): ClientIp,
    mut multipart: Multipart,
) -> Result<&'static str, (StatusCode, &'static str)> {
    let received_at = Utc::now();
    let mut call = clearcut::Call {
        id: {
            let mut snowflake_generator = snowflake_generator.lock().unwrap();
            snowflake_generator.generate().to_string()
        },
        ..Default::default()
    };

    tracing::debug!(ip = client_ip.unwrap().to_string(), id = call.id, "upload");
    let mut historical = false;

    while let Some(field) = multipart.next_field().await.unwrap() {
        let field_name = field.name().unwrap().to_string();
        let field_data = field.bytes().await.unwrap();

        match field_name.as_str() {
            "call" => call.audio_data = field_data,
            "api_key" => {
                let key = String::from_utf8(field_data.to_vec()).unwrap();
                let system = clearcut::System::from_api_key(&key, client_ip, &pool)
                    .await
                    .unwrap();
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
        tracing::error!(
            ip = client_ip.unwrap().to_string(),
            id = call.id,
            "missing api token"
        );
        return Ok("ERR");
    }
    if call.talkgroup == 0 {
        tracing::error!(
            ip = client_ip.unwrap().to_string(),
            id = call.id,
            "missing talkgroup"
        );
        return Ok("ERR");
    }
    if call.audio_data.is_empty() {
        tracing::error!(
            ip = client_ip.unwrap().to_string(),
            id = call.id,
            "missing audio data"
        );
        return Ok("ERR");
    }
    if call.start_time == 0 {
        tracing::error!(
            ip = client_ip.unwrap().to_string(),
            id = call.id,
            "missing start time"
        );
        return Ok("ERR");
    }
    if call.end_time == 0 {
        tracing::error!(
            ip = client_ip.unwrap().to_string(),
            id = call.id,
            "missing stop time"
        );
        return Ok("ERR");
    }
    if call.end_time < call.start_time {
        tracing::error!(
            ip = client_ip.unwrap().to_string(),
            id = call.id,
            "invalid call duration"
        );
        return Ok("ERR");
    }

    call.audio_file = format!(
        "audio/{0}/{1}/{0}-{1}-{2}.m4a",
        call.system_id, call.talkgroup, call.start_time
    );

    // Serialize dedup lookup and insert for this talkgroup in-process.
    let dedup_guard = dedup_locks.lock(&call.system_id, call.talkgroup).await;

    let dedup_match = match call.find_dedup_match(&pool, &dedup_config).await {
        Ok(dedup_match) => dedup_match,
        Err(e) => {
            tracing::error!(
                id = call.id,
                error = format!("{e}"),
                "error finding dedup match"
            );
            drop(dedup_guard);
            return Ok("ERR");
        }
    };

    if let Some(matched) = &dedup_match {
        tracing::info!(
            id = call.id,
            system = call.system_id,
            talkgroup = call.talkgroup,
            canonical_id = matched.canonical_id,
            canonical_start_time = matched.canonical_start_time,
            dt_secs = matched.details.start_delta_secs,
            common_rids = matched.details.common_rids,
            containment = matched.details.containment,
            timing_delta_ms = ?matched.details.timing_delta_ms,
            overlap_ratio = matched.details.overlap_ratio,
            rule = ?matched.details.rule,
            mode = ?dedup_config.mode,
            "dedup candidate"
        );
    }

    let exact_match = dedup_match
        .as_ref()
        .map(|matched| matched.details.rule == MatchRule::Exact)
        .unwrap_or(false);
    let suppress =
        exact_match || (dedup_match.is_some() && dedup_config.mode == DedupMode::Enforce);

    if suppress {
        tracing::info!(
            id = call.id,
            system = call.system_id,
            talkgroup = call.talkgroup,
            canonical_id = dedup_match
                .as_ref()
                .map(|matched| matched.canonical_id.as_str()),
            "duplicate call suppressed"
        );
        drop(dedup_guard);
        return Ok("ALREADY RECEIVED");
    }

    if dedup_match.is_some() && dedup_config.mode == DedupMode::Logging {
        tracing::info!(
            id = call.id,
            system = call.system_id,
            talkgroup = call.talkgroup,
            canonical_id = dedup_match
                .as_ref()
                .map(|matched| matched.canonical_id.as_str()),
            "would deduplicate call (logging only)"
        );
    }

    let lag_secs = received_at.timestamp() - call.end_time;
    let skew_outcome = skew_config.evaluate(received_at.timestamp(), call.end_time, historical);
    tracing::info!(
        id = call.id,
        system = call.system_id,
        talkgroup = call.talkgroup,
        lag_secs,
        historical,
        mode = ?skew_config.mode,
        outcome = ?skew_outcome,
        "upload skew check"
    );

    if skew_outcome == SkewOutcome::Reject {
        tracing::warn!(id = call.id, lag_secs, "rejecting upload for high skew");
        drop(dedup_guard);
        return Err((StatusCode::UNPROCESSABLE_ENTITY, "ERR SKEW"));
    }
    if skew_outcome == SkewOutcome::WouldReject {
        tracing::warn!(
            id = call.id,
            lag_secs,
            "upload skew would reject (logging only)"
        );
    }

    let inserted = match call.insert_if_absent(&pool, received_at).await {
        Ok(inserted) => inserted,
        Err(e) => {
            tracing::error!(id = call.id, error = format!("{e}"), "error saving call");
            drop(dedup_guard);
            return Ok("ERR");
        }
    };
    drop(dedup_guard);

    if !inserted {
        tracing::info!(
            id = call.id,
            system = call.system_id,
            talkgroup = call.talkgroup,
            "exact duplicate detected on insert"
        );
        return Ok("ALREADY RECEIVED");
    }

    let mut upload_failed = true;
    for retry in 1..=15 {
        match call.upload(&s3_client).await {
            Ok(_) => {
                tracing::debug!(id = call.id, "uploaded call");
                upload_failed = false;
                break;
            }
            Err(_e) => {
                tracing::debug!(id = call.id, "error uploading call (try {retry})");
            }
        }
    }
    if upload_failed {
        tracing::error!(id = call.id, "failed to upload call");
        return Ok("ERR");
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
        return Ok("DONE WITH HISTORICAL CALL");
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

    if let Ok(talkgroup) = talkgroup {
        if !talkgroup.transcribe {
            return Ok("PROCESSED CALL");
        }

        let transcription_client = match transcription_client {
            Some(c) => c,
            None => {
                tracing::warn!(id = call.id, "transcription client not configured");
                return Ok("OK BUT TRANSCRIPTION NOT CONFIGURED");
            }
        };

        tracing::debug!(id = call.id, "queueing transcription");
        tokio::spawn(run_transcription(
            transcription_client,
            call,
            talkgroup,
            pool,
            event_tx,
        ));
        return Ok("PROCESSED CALL");
    }

    Ok("OK")
}

/// Transcribes a saved call and publishes the result.
///
/// Runs detached from the upload request so a slow or unreachable
/// transcription server cannot delay (or fail) the upload response.
async fn run_transcription(
    transcription_client: Arc<TranscriptionClient>,
    call: clearcut::Call,
    talkgroup: Talkgroup,
    pool: Arc<Pool>,
    event_tx: Arc<broadcast::Sender<Event>>,
) {
    let call_id = call.id.clone();

    let transcript = match transcription_client
        .transcribe(&call, talkgroup.prompt)
        .await
    {
        Ok(transcript) => transcript,
        Err(e) => {
            tracing::error!(
                id = call_id,
                error = format!("{e}"),
                "error transcribing call"
            );
            return;
        }
    };
    tracing::debug!(id = call_id, "transcribed call");

    if let Err(e) = transcript.save(&pool).await {
        tracing::error!(
            id = call_id,
            error = format!("{}", e),
            "error saving transcript"
        );
        return;
    }

    tracing::info!(
        id = call_id,
        system = call.system_id,
        talkgroup = call.talkgroup,
        "transcribed call"
    );

    match event_tx.send(Event::Transcript(TranscriptEvent {
        call_id: call.id,
        audio_file: call.audio_file,
        system_id: call.system_id,
        talkgroup: call.talkgroup,
        talkgroup_name: talkgroup.name,
        text: transcript.text,
        parts: transcript.parts,
    })) {
        Ok(rcount) => {
            tracing::debug!(
                id = call_id,
                recievers = rcount - 1,
                "sent transcript event"
            );
        }
        Err(e) => {
            tracing::error!(
                id = call_id,
                error = format!("{}", e),
                "error sending transcript event"
            );
        }
    }
}
