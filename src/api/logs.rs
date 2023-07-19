use axum::extract::Query;
use axum::response::sse::{Event as SseEvent, Sse};
use axum::{response::IntoResponse, Extension};
use clearcut::extractors::ClientIp;
use serde::Serialize;
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::broadcast;

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct LogEvent {
    #[serde(skip)]
    pub api_key: String,
    pub text: String,
}

pub async fn live(
    Query(params): Query<HashMap<String, String>>,
    Extension(logs_tx): Extension<Arc<broadcast::Sender<LogEvent>>>,
    ClientIp(_client_ip): ClientIp,
) -> impl IntoResponse {
    // struct Guard {
    //     client_ip: Option<IpAddr>,
    //     api_key: String,
    // }

    // impl Drop for Guard {
    //     fn drop(&mut self) {
    //         tracing::debug!(
    //             ip = self.client_ip.unwrap().to_string(),
    //             "logs stream closed"
    //         );
    //     }
    // }

    let api_key = params.get("api_key").map(|s| s.to_string());
    if api_key.is_none() {
        return (axum::http::StatusCode::UNAUTHORIZED, "missing api_key").into_response();
    }
    let api_key = api_key.unwrap();

    let stream = async_stream::stream! {
        // let _guard = Guard {
        //     client_ip,
        //     api_key: api_key.clone(),
        // };
        let mut rx = logs_tx.subscribe();
        while let Ok(event) = rx.recv().await {
            if event.api_key == api_key {
                yield SseEvent::default().json_data(event);
            }
        }
    };

    Sse::new(stream).into_response()
}
