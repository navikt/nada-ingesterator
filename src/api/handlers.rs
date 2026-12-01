use crate::api::ReplicationSetupRequest;
use axum::Json;
use axum::http::StatusCode;

pub async fn setup_replication(Json(request): Json<ReplicationSetupRequest>) -> StatusCode {
    StatusCode::CREATED
}
