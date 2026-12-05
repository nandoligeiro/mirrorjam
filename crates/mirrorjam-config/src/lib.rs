//! Strict, offline configuration validation. No credential resolution or network I/O.

use serde::Deserialize;
use std::collections::BTreeSet;
use std::fmt;

pub const MAX_CONFIG_BYTES: usize = 256 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConfigError {
    Size,
    Syntax,
    Version,
    InvalidCluster,
    InvalidFlow,
    Duplicate,
    Cycle,
}

impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Size => "configuration exceeds size limit",
            Self::Syntax => "invalid YAML or unsupported configuration field",
            Self::Version => "unsupported API version",
            Self::InvalidCluster => "invalid cluster or authentication configuration",
            Self::InvalidFlow => "invalid replication flow",
            Self::Duplicate => "duplicate name, endpoint or destination",
            Self::Cycle => "known replication cycle",
        })
    }
}

impl std::error::Error for ConfigError {}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Document {
    api_version: String,
    clusters: Vec<Cluster>,
    flows: Vec<Flow>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Cluster {
    name: String,
    bootstrap_servers: Vec<String>,
    security: Security,
}

#[derive(Deserialize)]
#[serde(tag = "protocol", rename_all = "kebab-case", deny_unknown_fields)]
enum Security {
    Plaintext,
    Tls {
        #[serde(rename = "caFile")]
        ca_file: String,
    },
    SaslScramSha256 {
        #[serde(rename = "caFile")]
        ca_file: String,
        #[serde(rename = "usernameEnv")]
        username_env: String,
        #[serde(rename = "passwordEnv")]
        password_env: String,
    },
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Flow {
    name: String,
    source: Endpoint,
    target: Endpoint,
    consumer_group: String,
    offset_reset: OffsetReset,
}

#[derive(Deserialize, Clone, PartialEq, Eq, PartialOrd, Ord)]
#[serde(deny_unknown_fields)]
struct Endpoint {
    cluster: String,
    topic: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
enum OffsetReset {
    Earliest,
    Latest,
}

pub struct ValidatedConfig(Document);

impl ValidatedConfig {
    pub fn cluster_count(&self) -> usize {
        self.0.clusters.len()
    }

    pub fn flow_count(&self) -> usize {
        self.0.flows.len()
    }
}

fn identifier(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 249
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
        && value != "."
        && value != ".."
}

fn env_name(value: &str) -> bool {
    let mut bytes = value.bytes();
    bytes
        .next()
        .is_some_and(|b| b.is_ascii_uppercase() || b == b'_')
        && bytes.all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'_')
}

fn valid_address(value: &str) -> bool {
    let Some((host, port)) = value.rsplit_once(':') else {
        return false;
    };
    !host.is_empty()
        && host
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b':' | b'[' | b']'))
        && port.parse::<u16>().is_ok_and(|p| p > 0)
}

fn path_ref(value: &str) -> bool {
    !value.is_empty() && !value.chars().any(char::is_control)
}

fn valid_security(security: &Security) -> bool {
    match security {
        Security::Plaintext => true,
        Security::Tls { ca_file } => path_ref(ca_file),
        Security::SaslScramSha256 {
            ca_file,
            username_env,
            password_env,
        } => {
            path_ref(ca_file)
                && env_name(username_env)
                && env_name(password_env)
                && username_env != password_env
        }
    }
}

pub fn parse(input: &[u8]) -> Result<ValidatedConfig, ConfigError> {
    if input.len() > MAX_CONFIG_BYTES {
        return Err(ConfigError::Size);
    }
    // Do not return parser errors: they can contain user-supplied secret values.
    let doc: Document = yaml_serde::from_slice(input).map_err(|_| ConfigError::Syntax)?;
    if doc.api_version != "mirrorjam.io/v1alpha1" {
        return Err(ConfigError::Version);
    }
    if doc.clusters.len() < 2
        || doc.clusters.len() > 64
        || doc.flows.is_empty()
        || doc.flows.len() > 256
    {
        return Err(ConfigError::InvalidFlow);
    }

    let mut names = BTreeSet::new();
    let mut addresses = BTreeSet::new();
    for cluster in &doc.clusters {
        if !identifier(&cluster.name)
            || cluster.bootstrap_servers.is_empty()
            || !cluster.bootstrap_servers.iter().all(|s| valid_address(s))
            || !valid_security(&cluster.security)
        {
            return Err(ConfigError::InvalidCluster);
        }
        if !names.insert(cluster.name.as_str()) {
            return Err(ConfigError::Duplicate);
        }
        for address in &cluster.bootstrap_servers {
            if !addresses.insert(address.to_ascii_lowercase()) {
                return Err(ConfigError::Duplicate);
            }
        }
    }

    let mut flow_names = BTreeSet::new();
    let mut destinations = BTreeSet::new();
    let mut groups = BTreeSet::new();
    for flow in &doc.flows {
        if !identifier(&flow.name)
            || !identifier(&flow.consumer_group)
            || !identifier(&flow.source.topic)
            || !identifier(&flow.target.topic)
            || !names.contains(flow.source.cluster.as_str())
            || !names.contains(flow.target.cluster.as_str())
            || flow.source.cluster == flow.target.cluster
        {
            return Err(ConfigError::InvalidFlow);
        }
        if !flow_names.insert(flow.name.as_str())
            || !destinations.insert(&flow.target)
            || !groups.insert((&flow.source.cluster, &flow.consumer_group))
        {
            return Err(ConfigError::Duplicate);
        }
        // Both supported reset modes are explicit; runtime semantics are a later gate.
        match flow.offset_reset {
            OffsetReset::Earliest | OffsetReset::Latest => {}
        }
    }

    // Traverse each known topic edge. Unique destinations bound the graph size.
    for flow in &doc.flows {
        let mut seen = BTreeSet::new();
        let mut pending = vec![&flow.source];
        while let Some(node) = pending.pop() {
            if !seen.insert(node) {
                continue;
            }
            for edge in doc.flows.iter().filter(|edge| &edge.source == node) {
                if edge.target == flow.source {
                    return Err(ConfigError::Cycle);
                }
                pending.push(&edge.target);
            }
        }
    }

    Ok(ValidatedConfig(doc))
}
