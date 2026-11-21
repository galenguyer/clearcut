use std::collections::HashMap;
use std::sync::Arc;

use axum::Extension;
use axum::extract::Query;
use axum::http::StatusCode;
use axum::response::Response;
use axum::{response::IntoResponse, Json};
use chrono::DateTime;
use clearcut::extractors::ClientIp;
use clearcut::radio::RadioEvent;
use deadpool_postgres::Pool;
use serde_json::json;

pub async fn post_event(
    Query(params): Query<HashMap<String, String>>,
    Extension(pool): Extension<Arc<Pool>>,
    ClientIp(client_ip): ClientIp,
) -> Response {
    let api_key: String = match params.get("api_key") {
        Some(key) => key.to_owned(),
        None => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({"message":"missing authorization"}))
            ).into_response();
        }
    };
    let radio_id: i32 = match params.get("radio_id") {
        Some(id) => match id.parse() {
            Ok(parsed) => parsed,
            Err(_e) => {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(json!({"message":"unable to parse radio_id"}))
                ).into_response();
            }
        },
        None => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({"message":"missing radio_id"}))
            ).into_response();
        }
    };
    let event_type: String = match params.get("event") {
        Some(e) => e.to_owned(),
        None => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({"message":"missing event"}))
            ).into_response();
        }
    };
    let talkgroup: Option<i32> = params.get("talkgroup").and_then(|tg| tg.parse().ok());
    let system = match clearcut::System::from_api_key(&api_key, client_ip, &pool).await {
        Ok(sys) => sys,
        Err(_e) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({"message":"missing event"}))
            ).into_response();
        }
    };

    let event = RadioEvent {
        system: system.id,
        radio_id,
        event_type,
        talkgroup,
        timestamp: DateTime::default() // gets thrown out anyways
    };

    if let Err(e) = event.save(&pool).await {
        tracing::error!("error saving radio_event: {e}");
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({"message":"error saving radio_event"}))
        ).into_response();
    }

    tracing::trace!("saved radio event: {event:?}");
    (StatusCode::OK, Json(json!({"message": "ok"}))).into_response()
}
