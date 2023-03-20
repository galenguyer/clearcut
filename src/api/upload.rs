use crate::api::stream::*;
use crate::SnowflakeGenerator;
use axum::extract::Multipart;
use axum::response::IntoResponse;
use axum::Extension;
use clearcut::Talkgroup;
use clearcut::{extractors::ClientIp, transcribe::TranscriptionClient};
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
    ClientIp(client_ip): ClientIp,
    mut multipart: Multipart,
) -> impl IntoResponse {
    let mut call = clearcut::Call {
        id: {
            let mut snowflake_generator = snowflake_generator.lock().unwrap();
            snowflake_generator.generate()
        },
        ..Default::default()
    };

    log::debug!("upload: ip={}", client_ip.unwrap());

    while let Some(field) = multipart.next_field().await.unwrap() {
        let field_name = field.name().unwrap().to_string();
        let field_data = field.bytes().await.unwrap();

        match field_name.as_str() {
            "call" => call.audio_data = field_data,
            "api_key" => {
                let key = String::from_utf8(field_data.to_vec()).unwrap();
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
            _ => log::debug!(
                "unknown upload field: ip={} name={}",
                client_ip.unwrap(),
                field_name
            ),
        }
    }

    call.audio_file = format!(
        "audio/{0}/{1}/{0}-{1}-{2}.m4a",
        call.system_id, call.talkgroup, call.start_time
    );

    if let Err(e) = call.save(&pool).await {
        log::error!("error saving call: msg={}", e);
        return "ERR";
    }
    if let Err(e) = call.upload(&s3_client).await {
        log::error!("error uploading call: msg={}", e);
        return "ERR";
    }

    let talkgroup = Talkgroup::get(&call.system_id, call.talkgroup, &pool).await;

    log::debug!(
        "saved call: id={} file={} system={} talkgroup={}",
        call.id,
        call.audio_file,
        call.system_id,
        call.talkgroup
    );
    match event_tx.send(Event::Upload(UploadEvent {
        id: call.id.to_string(),
        system_id: call.system_id.clone(),
        talkgroup: call.talkgroup,
        start_time: call.start_time,
        end_time: call.end_time,
        audio_file: call.audio_file.clone(),
    })) {
        Ok(rcount) => {
            log::debug!("sent upload event: id={} receivers={}", call.id, rcount - 1)
        }
        Err(e) => log::error!("error sending upload event: id={} msg={}", call.id, e),
    }

    if let Ok(talkgroup) = talkgroup {
        if !talkgroup.transcribe {
            log::info!("processed call: id={} system={} talkgroup={}", call.id, call.system_id, call.talkgroup);
            return "OK";
        }
        if transcription_client.is_none() {
            log::info!("processed call: id={} system={} talkgroup={}", call.id, call.system_id, call.talkgroup);
            return "OK";
        }

        let transcription_client = transcription_client.unwrap();
        log::debug!("starting transcription: id={}", call.id);

        match transcription_client
            .transcribe(&call, talkgroup.prompt)
            .await
        {
            Ok(transcript) => {
                log::debug!("transcribed call: id={}", call.id);
                if let Err(e) = transcript.save(&pool).await {
                    log::error!("error saving transcript: id={} msg={}", call.id, e);
                    return "ERR";
                }
                match event_tx.send(Event::Transcript(TranscriptEvent {
                    call_id: call.id.to_string(),
                    system_id: call.system_id.clone(),
                    talkgroup: call.talkgroup,
                    text: transcript.text,
                    parts: transcript.parts,
                })) {
                    Ok(rcount) => {
                        log::debug!(
                            "sent transcript event: id={} receivers={}",
                            call.id,
                            rcount - 1
                        )
                    }
                    Err(e) => {
                        log::error!("error sending transcript event: id={} msg={}", call.id, e)
                    }
                }
            }
            Err(e) => {
                log::error!("error transcribing call: id={} msg={e}", call.id);
            }
        }
    }
    log::info!("processed call: id={} system={} talkgroup={}", call.id, call.system_id, call.talkgroup);
    "OK"
}
