use axum::{response::IntoResponse, Extension};
use deadpool_postgres::Pool;
use std::sync::Arc;

pub async fn list(Extension(pool): Extension<Arc<Pool>>) -> impl IntoResponse {
    let systems = clearcut::System::list(&pool).await.unwrap();
    axum::response::Json(systems)
}
