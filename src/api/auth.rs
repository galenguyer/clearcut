use axum::extract::Multipart;
use axum::response::IntoResponse;
use axum::Extension;
use clearcut::extractors::ClientIp;
use deadpool_postgres::Pool;
use std::sync::Arc;

#[allow(clippy::too_many_arguments)]
pub async fn authorize(
    Extension(pool): Extension<Arc<Pool>>,
    ClientIp(client_ip): ClientIp,
    mut multipart: Multipart,
) -> impl IntoResponse {
    tracing::debug!(ip = client_ip.unwrap().to_string(), "authorize");

    while let Some(field) = multipart.next_field().await.unwrap() {
        let field_name = field.name().unwrap().to_string();
        let field_data = field.bytes().await.unwrap();

        match field_name.as_str() {
            "api_key" => {
                let key = String::from_utf8(field_data.to_vec()).unwrap();
                match clearcut::System::from_api_key(&key, client_ip, &pool).await {
                    Ok(system) => {
                        return (axum::http::StatusCode::OK, system.name);
                    }, 
                    Err(_) => {
                        return (axum::http::StatusCode::FORBIDDEN, String::from("Invalid API key"));
                    }
                }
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

    (axum::http::StatusCode::INTERNAL_SERVER_ERROR, String::from("No API key provided"))
}