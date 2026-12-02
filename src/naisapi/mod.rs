use graphql_client::{GraphQLQuery, Response};
use std::fmt::Display;
use tracing::log::error;

pub type Slug = String;

#[derive(GraphQLQuery)]
#[graphql(
    schema_path = "graphql/schema.graphqls",
    query_path = "graphql/queries.graphql"
)]
struct GetTeamsByEmail;

#[derive(Clone)]
pub struct NaisApiClient {
    bearer: String,
    client: reqwest::Client,
}

#[derive(Debug)]
pub enum Error {
    Request(reqwest::Error),
    Response(reqwest::Error),
    GraphQL,
}

impl NaisApiClient {
    const ENDPOINT: &'static str = "https://console.nav.cloud.nais.io/graphql";

    pub fn new(api_token: impl Display) -> Self {
        Self {
            bearer: format!("Bearer {api_token}"),
            client: reqwest::Client::new(),
        }
    }

    pub async fn get_teams_by_email(&self, email: impl Display) -> Result<Vec<Slug>, Error> {
        use get_teams_by_email::{ResponseData, Variables};

        let query = GetTeamsByEmail::build_query(Variables {
            email: email.to_string(),
        });

        let response = self
            .client
            .post(Self::ENDPOINT)
            .header("authorization", &self.bearer)
            .json(&query)
            .send()
            .await
            .map_err(Error::Request)?;

        let response_body: Response<ResponseData> =
            response.json().await.map_err(Error::Response)?;

        if let Some(data) = response_body.data {
            return Ok(data
                .user
                .teams
                .nodes
                .into_iter()
                .map(|x| x.team.slug)
                .collect());
        }

        if let Some(errors) = response_body.errors {
            error!(
                "Nais API returned {} errors when querying {email}",
                errors.len()
            );
            for error in errors {
                error!("Nais API: {error}");
            }
        }

        Err(Error::GraphQL)
    }
}
