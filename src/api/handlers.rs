use crate::api::{ApiServerState, ReplicationSetupRequest, make_secret};
use axum::Json;
use axum::extract::State;
use axum::http::StatusCode;

pub async fn setup_replication(
    State(state): State<ApiServerState>,
    Json(request): Json<ReplicationSetupRequest>,
) -> StatusCode {
    let secret = make_secret(&request);

    state
        .kubernetes_client
        .save_to_kubernetes_dyn(&secret)
        .await
        .unwrap();

    StatusCode::CREATED
}
