use crate::api::{ApiServerState, ReplicationSetupRequest};
use axum::Json;
use axum::extract::State;
use axum::http::StatusCode;
use tracing::log::info;

pub async fn setup_replication(
    State(state): State<ApiServerState>,
    Json(request): Json<ReplicationSetupRequest>,
) -> StatusCode {
    let ingest = request.make_ingest(&state.namespace);
    let secret = request.make_secret(&state.namespace);

    // TODO: validate auth token from headers and extract user's e-mail address

    // TODO: check user's team membership
    // let team_slugs = state
    //     .nais_api_client
    //     .get_teams_by_email(email)
    //     .await
    //     .unwrap();
    //
    // debug!("User is member of teams: {:?}", team_slugs);

    info!(
        "Storing Postgres credentials for {}.{}.{}...",
        request.cluster, request.namespace, request.postgres_name
    );

    state
        .kubernetes_client
        .save_to_kubernetes_dyn(&secret)
        .await
        .unwrap();

    info!(
        "Creating Ingest configuration for {}.{}.{}...",
        request.cluster, request.namespace, request.postgres_name
    );

    state
        .kubernetes_client
        .save_to_kubernetes_dyn(&ingest)
        .await
        .unwrap();

    StatusCode::CREATED
}
