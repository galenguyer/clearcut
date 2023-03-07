use crate::api::stream::*;
use crate::SnowflakeGenerator;
use axum::extract::Multipart;
use axum::response::IntoResponse;
use axum::Extension;
use clearcut::transcribe::TranscriptionClient;
use clearcut::Talkgroup;
use deadpool_postgres::Pool;
use rusoto_s3::S3Client;
use std::sync::{Arc, Mutex};
use tokio::sync::broadcast;

pub async fn upload(
    Extension(pool): Extension<Arc<Pool>>,
    Extension(s3_client): Extension<Arc<S3Client>>,
    Extension(snowflake_generator): Extension<Arc<Mutex<SnowflakeGenerator>>>,
    Extension(transcription_client): Extension<Option<Arc<TranscriptionClient>>>,
    Extension(event_tx): Extension<Arc<broadcast::Sender<Event>>>,
    mut multipart: Multipart,
) -> impl IntoResponse {
    let mut call = clearcut::Call {
        id: {
            let mut snowflake_generator = snowflake_generator.lock().unwrap();
            snowflake_generator.generate()
        },
        ..Default::default()
    };

    let mut system = None;
    while let Some(field) = multipart.next_field().await.unwrap() {
        let field_name = field.name().unwrap().to_string();
        let field_data = field.bytes().await.unwrap();

        match field_name.as_str() {
            "call" => call.audio_data = field_data,
            "api_key" => {
                let key = String::from_utf8(field_data.to_vec()).unwrap();
                system = Some(clearcut::System::from_api_key(&key, &pool).await.unwrap());
                call.system_id = system.clone().unwrap().id;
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
            _ => log::debug!("Unknown field: {}", field_name),
        }
    }

    call.audio_file = format!(
        "audio/{0}/{1}/{0}-{1}-{2}.m4a",
        call.system_id, call.talkgroup, call.start_time
    );

    if let Err(e) = call.save(&pool).await {
        log::error!("Error saving call: {}", e);
        return "ERR";
    }
    if let Err(e) = call.upload(&s3_client).await {
        log::error!("Error uploading call: {}", e);
        return "ERR";
    }

    let talkgroup = Talkgroup::get(&call.system_id, call.talkgroup, &pool).await;

    let tg_name = talkgroup
        .as_ref()
        .map(|tg| tg.name.clone())
        .unwrap_or_else(|_| String::from("Unknown"));
    log::info!(
        "Saved call: {} ({}: {})",
        call.audio_file,
        system.as_ref().unwrap().name,
        tg_name
    );
    if let Err(e) = event_tx.send(Event::Upload(UploadEvent {
        id: call.id.to_string(),
        system_id: call.system_id.clone(),
        talkgroup: call.talkgroup,
        start_time: call.start_time,
        end_time: call.end_time,
        audio_file: call.audio_file.clone(),
    })) {
        log::error!("Error sending upload event: {}", e);
    }

    if let Ok(talkgroup) = talkgroup {
        if !talkgroup.transcribe {
            return "OK";
        }
        if transcription_client.is_none() {
            log::debug!(
                "Call {} has transcription enabled, but no transcription client is configured",
                call.audio_file
            );
            return "OK";
        }

        let transcription_client = transcription_client.unwrap();
        log::debug!("Call {} has transcription enabled", call.audio_file);

        match transcription_client
            .transcribe(&call, talkgroup.prompt)
            .await
        {
            Ok(transcript) => {
                if let Err(e) = transcript.save(&pool).await {
                    log::error!("Error saving transcript: {}", e);
                    return "ERR";
                }
                if let Err(e) = event_tx.send(Event::Transcript(TranscriptEvent {
                    call_id: call.id.to_string(),
                    system_id: call.system_id,
                    talkgroup: call.talkgroup,
                    text: transcript.text,
                    parts: transcript.parts,
                })) {
                    log::error!("Error sending transcript event: {}", e);
                }
                log::info!("Transcribed call: {}", call.audio_file);
            }
            Err(e) => {
                log::error!("Error transcribing call: {e}");
            }
        }
    }
    "OK"
}
