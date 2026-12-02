use crate::api::ApiServerState;
use crate::api::router::application_router;
use crate::crd::ingesterator::Ingest;
use crate::generator::debezium::{DebeziumOpts, ReplicationConfig};
use crate::kubernetes::KubernetesClient;
use crate::naisapi::NaisApiClient;
use clap::{Parser, Subcommand};
use futures::{StreamExt, TryStreamExt};
use kube::runtime::{WatchStreamExt, watcher};
use kube::{Api, CustomResourceExt};
use sqlx::postgres::PgConnectOptions;
use tracing::log::{error, info};

mod api;
mod crd;
#[allow(unused)]
mod generator;
mod id;
mod kubernetes;
#[allow(unused)]
mod naisapi;

#[derive(Parser)]
struct Args {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Parser)]
struct RunArgs {
    /// Nais API service account token.
    #[arg(long, env)]
    nais_api_token: String,
    /// Destination namespace where all resources are written to.
    #[arg(long, env = "INGESTERATOR_NAMESPACE")]
    namespace: String,
}

#[derive(Subcommand)]
enum Commands {
    /// Print CustomResourceDefinition YAML for the `Ingest` resource to standard output.
    Crd,
    /// Run the Ingesterator Kubernetes operator.
    Run(RunArgs),
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt::init();

    let args = Args::parse();

    match args.command {
        Commands::Crd => generate_crd()?,
        Commands::Run(args) => run(args).await?,
    }

    Ok(())
}

fn generate_crd() -> Result<(), serde_yaml::Error> {
    let crd = Ingest::crd();
    let stdout = std::io::stdout().lock();
    serde_yaml::to_writer(stdout, &crd)?;
    Ok(())
}

async fn run(args: RunArgs) -> Result<(), Box<dyn std::error::Error>> {
    info!("Ingesterator {}", env!("CARGO_PKG_VERSION"));

    info!("Connecting to Kubernetes...");
    let client = KubernetesClient::new().await?;
    let ingests: Api<Ingest> = Api::all(client.client());

    info!("Subscribing on changes to Ingest resources...");
    let wc = watcher::Config::default();
    let mut astream = watcher(ingests, wc).applied_objects().boxed();

    let state = ApiServerState {
        kubernetes_client: client.clone(),
        nais_api_client: NaisApiClient::new(args.nais_api_token),
        namespace: args.namespace,
    };

    let router = application_router(state);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:3300").await?;
    info!("HTTP API listening on {}", listener.local_addr()?);
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });

    info!("Successfully initialized.");

    while let Some(ingest_resource) = astream.try_next().await? {
        // TODO: call to Nais API to get the following:
        // - Database IP address
        // - Username and password
        // - TLS parameters
        // - IP address of the Postgres server

        let replication_config = ReplicationConfig {
            username: "debezium_username".to_string(),
            password: "debezium_password".to_string(),
            database: ingest_resource.spec.postgres_name.clone(),
            schema: "public".to_string(),
            tables: vec![],
        };

        let postgres_options = PgConnectOptions::new_without_pgpass().database("app");

        let opts = DebeziumOpts {
            ingest: &ingest_resource,
            postgres_options,
            replication_config,
        };

        let resources = opts.into();

        match client.save_all_to_kubernetes(&resources).await {
            Ok(_) => info!(
                "Created Debezium resource {}.{}",
                &resources.debezium_server.metadata.namespace.unwrap(),
                &resources.debezium_server.metadata.name.unwrap(),
            ),
            Err(err) => error!(
                "Create Debezium resource from Ingest {}.{}: {}",
                ingest_resource.metadata.namespace.unwrap(),
                ingest_resource.metadata.name.unwrap(),
                err.to_string(),
            ),
        };
    }

    Ok(())
}
