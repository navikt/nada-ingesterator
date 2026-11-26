use crate::crd::debezium::{
    DebeziumServer, DebeziumServerRuntime, DebeziumServerRuntimeEnvironment,
    DebeziumServerRuntimeEnvironmentFrom, DebeziumServerRuntimeEnvironmentFromSecretRef,
    DebeziumServerSink, DebeziumServerSource, DebeziumServerSpec,
};
use crate::crd::ingesterator::Ingest;
use crate::crd::kafka::{KafkaTopic, KafkaTopicAuthSecretRef, KafkaTopicSpec};
use k8s_openapi::api::core::v1::Secret;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::ObjectMeta;
use kube::Resource;
use kube::runtime::reflector::Lookup;
use sqlx::postgres::PgConnectOptions;
use std::collections::BTreeMap;

pub struct DebeziumOpts<'a> {
    pub ingest: &'a Ingest,
    pub postgres_options: PgConnectOptions,
    pub replication_config: ReplicationConfig,
}

pub struct ReplicationConfig {
    pub username: String,
    pub password: String,
    pub database: String,
    pub schema: String,
    pub tables: Vec<String>,
}

pub struct GeneratedResources {
    pub debezium_server: DebeziumServer,
    pub kafka_topic: KafkaTopic,
    pub secret: Secret,
}

impl<'a> From<DebeziumOpts<'a>> for GeneratedResources {
    fn from(value: DebeziumOpts<'a>) -> Self {
        let name = value.ingest.name().map(|x| x.to_string());
        let namespace = value.ingest.namespace().map(|x| x.to_string());

        let metadata = ObjectMeta {
            name: name.clone(),
            namespace: namespace.clone(),
            ..Default::default()
        };

        let source_config = value.make_source_config();

        let source = DebeziumServerSource {
            class: Some("io.debezium.connector.postgresql.PostgresConnector".into()),
            config: Some(source_config),
            offset: None,
            schema_history: None,
        };

        let sink_config = value.make_sink_config();

        let sink = DebeziumServerSink {
            config: Some(sink_config),
            r#type: Some("kafka".into()),
        };

        let secret = value.make_secret();

        let secret_ref = DebeziumServerRuntimeEnvironmentFromSecretRef {
            name: Some(secret.name().unwrap().to_string()),
            optional: None,
        };

        let secret_from = DebeziumServerRuntimeEnvironmentFrom {
            config_map_ref: None,
            prefix: None,
            secret_ref: Some(secret_ref),
        };

        let runtime = DebeziumServerRuntime {
            environment: Some(DebeziumServerRuntimeEnvironment {
                from: Some(vec![secret_from]),
                vars: None,
            }),
            api: None,
            jmx: None,
            metrics: None,
            service_account: None,
            storage: None,
            templates: None,
        };

        let spec = DebeziumServerSpec {
            sink: Some(sink),
            source: Some(source),
            runtime: Some(runtime),
            format: None,
            image: None,
            predicates: None,
            quarkus: None,
            transforms: None,
            version: None,
        };

        let debezium_server = DebeziumServer {
            metadata,
            spec,
            status: None,
        };

        let kafka_topic = KafkaTopic {
            metadata: ObjectMeta {
                name: name.clone(),
                namespace,
                ..Default::default()
            },
            spec: KafkaTopicSpec {
                // auth_secret_ref: Some(KafkaTopicAuthSecretRef{
                //     key: "aiven-operator-api-token".to_string(),
                //     name: "aiven-operator.aiven-operator-api-token".to_string(),
                // }),
                auth_secret_ref: None,
                config: None,
                partitions: 1,
                project: "dataplattform-prod".to_string(),
                replication: 2,
                service_name: "my-kafka".to_string(),
                tags: None,
                termination_protection: None,
                topic_name: None,
            },
            status: None,
        };

        GeneratedResources {
            debezium_server,
            kafka_topic,
            secret,
        }
    }
}

impl<'a> DebeziumOpts<'a> {
    /// Create a secret that can be mounted into a Debezium server pod.
    ///
    /// The secret contains a single value which encodes credentials to
    /// the Postgres server as a Java properties file.
    ///
    /// `credentials.properties`:
    ///
    ///     username = foo
    ///     password = bar
    fn make_secret(&self) -> Secret {
        let mut variables = BTreeMap::new();

        variables.insert(
            "INGEST_DB_USERNAME".into(),
            self.replication_config.username.clone(),
        );
        variables.insert(
            "INGEST_DB_PASSWORD".into(),
            self.replication_config.password.clone(),
        );

        Secret {
            metadata: ObjectMeta {
                name: self.ingest.metadata.name.as_ref().cloned(),
                namespace: self.ingest.metadata.namespace.as_ref().cloned(),
                ..Default::default()
            },
            string_data: Some(variables),
            ..Default::default()
        }
    }

    /// Upstream doc: https://debezium.io/documentation/reference/3.7/operations/debezium-operator.html#debezium-operator-schema-reference-sink-config
    fn make_sink_config(&self) -> BTreeMap<String, serde_json::Value> {
        let mut config = BTreeMap::new();

        macro_rules! prop {
            ($key:expr, $value:expr $(,)?) => {{
                config.insert($key.into(), $value.into());
            }};
        }

        prop!("bootstrap.servers", "kafka:9092");

        config
    }

    fn make_source_config(&self) -> BTreeMap<String, serde_json::Value> {
        let mut config = BTreeMap::new();

        macro_rules! prop {
            ($key:expr, $value:expr $(,)?) => {{
                config.insert($key.into(), $value.into());
            }};
        }

        prop!("plugin.name", "pgoutput");

        // The default `all_tables` needs superuser
        prop!("publication.autocreate.mode", "disabled");

        // Sane default?
        prop!("heartbeat.interval.ms", 10_000);

        // Database options. Maybe all of these should be in the secret?
        // database.ssl*: ?
        prop!("database.dbname", self.replication_config.database.as_str());
        prop!("database.host", self.postgres_options.get_host());
        prop!("database.port", self.postgres_options.get_port());
        prop!("database.username", "${INGEST_DB_USERNAME}");
        prop!("database.password", "${INGEST_DB_PASSWORD}");

        // Whitelist tables that should be replicated.
        // Should match what we set up in replication bootstrap.
        prop!(
            "table.include.list",
            self.replication_config.tables.as_slice()
        );

        // Insert data into heartbeat table
        // lsn.flush.mode: ? # er preview men vi kunne muligens slippe heartbeat
        prop!(
            "heartbeat.action.query",
            "UPDATE debezium.heartbeat SET timestamp = NOW();"
        );

        // slot.name: TBD # matcher det vi setter opp ved bootstrap
        // slot.failover: ? # noe greier her med pg <= 16
        // publication.name: TBD # må matche bootstrap
        // topic.prefix: ? # kansje, men må aldri endre en man har satt
        // [schema|table|column].[include|exclude].list: []
        // message.key.columns: ? # muligens ved composite keys
        // read.only: # må muligens se på den avhengig av rettigheter vi får

        config
    }
}
