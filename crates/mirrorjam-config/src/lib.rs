//! Strict, offline configuration validation. No credential resolution or network I/O.

use serde::Deserialize;
use std::collections::BTreeSet;
use std::fmt;
use std::net::SocketAddr;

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
    expected_cluster_id: Option<String>,
    allowed_endpoints: Option<Vec<String>>,
    dns_pins: Option<Vec<DnsPin>>,
    security: Security,
}

/// Administrator-approved exact addresses, never learned from live DNS.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DnsPin {
    pub endpoint: String,
    pub addresses: Vec<SocketAddr>,
}

/// Security references only; never contains resolved credentials.
#[derive(Deserialize)]
#[serde(tag = "protocol", rename_all = "kebab-case", deny_unknown_fields)]
pub enum Security {
    Plaintext,
    Tls {
        #[serde(rename = "caFile")]
        ca_file: String,
    },
    Mtls {
        #[serde(rename = "caFile")]
        ca_file: String,
        #[serde(rename = "certificateFile")]
        certificate_file: String,
        #[serde(rename = "keyFile")]
        key_file: String,
    },
    SaslScramSha512 {
        #[serde(rename = "caFile")]
        ca_file: String,
        #[serde(rename = "usernameEnv")]
        username_env: Option<String>,
        #[serde(rename = "passwordEnv")]
        password_env: Option<String>,
        #[serde(rename = "usernameFile")]
        username_file: Option<String>,
        #[serde(rename = "passwordFile")]
        password_file: Option<String>,
    },
    SaslPlainTls {
        #[serde(rename = "caFile")]
        ca_file: String,
        #[serde(rename = "usernameEnv")]
        username_env: Option<String>,
        #[serde(rename = "passwordEnv")]
        password_env: Option<String>,
        #[serde(rename = "usernameFile")]
        username_file: Option<String>,
        #[serde(rename = "passwordFile")]
        password_file: Option<String>,
    },
    SaslScramSha256 {
        #[serde(rename = "caFile")]
        ca_file: String,
        #[serde(rename = "usernameEnv")]
        username_env: Option<String>,
        #[serde(rename = "passwordEnv")]
        password_env: Option<String>,
        #[serde(rename = "usernameFile")]
        username_file: Option<String>,
        #[serde(rename = "passwordFile")]
        password_file: Option<String>,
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

/// Borrowed connection policy from a validated v1alpha2 document.
pub struct SecureConnection<'a> {
    pub name: &'a str,
    pub bootstrap_servers: &'a [String],
    pub expected_cluster_id: &'a str,
    pub allowed_endpoints: Option<&'a [String]>,
    pub dns_pins: Option<&'a [DnsPin]>,
    pub security: &'a Security,
}

/// Single authenticated flow projection; durable offsets must already exist.
pub struct SecureFlow<'a> {
    pub source: SecureConnection<'a>,
    pub target: SecureConnection<'a>,
    pub source_topic: &'a str,
    pub target_topic: &'a str,
    pub consumer_group: &'a str,
}

/// Restricted projection for the disposable local runtime.
pub struct LocalFlow<'a> {
    pub source_brokers: String,
    pub target_brokers: String,
    pub source_topic: &'a str,
    pub target_topic: &'a str,
    pub consumer_group: &'a str,
    pub earliest: bool,
}

fn local_plaintext(cluster: &Cluster) -> bool {
    matches!(cluster.security, Security::Plaintext)
        && cluster.bootstrap_servers.iter().all(|address| {
            address
                .rsplit_once(':')
                .is_some_and(|(host, _)| host == "127.0.0.1")
        })
}

impl ValidatedConfig {
    /// Offline policy projection, not a connected or authenticated client.
    pub fn secure_connections(&self) -> Result<Vec<SecureConnection<'_>>, ConfigError> {
        if self.0.api_version != "mirrorjam.io/v1alpha2" {
            return Err(ConfigError::Version);
        }
        self.0
            .clusters
            .iter()
            .map(|cluster| {
                Ok(SecureConnection {
                    name: &cluster.name,
                    bootstrap_servers: &cluster.bootstrap_servers,
                    expected_cluster_id: cluster
                        .expected_cluster_id
                        .as_deref()
                        .ok_or(ConfigError::InvalidCluster)?,
                    allowed_endpoints: cluster.allowed_endpoints.as_deref(),
                    dns_pins: cluster.dns_pins.as_deref(),
                    security: &cluster.security,
                })
            })
            .collect()
    }

    pub fn experimental_secure_flow(&self) -> Result<SecureFlow<'_>, ConfigError> {
        let [flow] = self.0.flows.as_slice() else {
            return Err(ConfigError::InvalidFlow);
        };
        let [first, second]: [SecureConnection<'_>; 2] = self
            .secure_connections()?
            .try_into()
            .map_err(|_| ConfigError::InvalidFlow)?;
        let (source, target) = if first.name == flow.source.cluster {
            (first, second)
        } else {
            (second, first)
        };
        if source.name != flow.source.cluster
            || target.name != flow.target.cluster
            || source.allowed_endpoints.is_none()
            || target.allowed_endpoints.is_none()
            || source.dns_pins.is_none()
            || target.dns_pins.is_none()
        {
            return Err(ConfigError::InvalidCluster);
        }
        Ok(SecureFlow {
            source,
            target,
            source_topic: &flow.source.topic,
            target_topic: &flow.target.topic,
            consumer_group: &flow.consumer_group,
        })
    }

    pub fn experimental_local_flow(&self) -> Result<LocalFlow<'_>, &'static str> {
        let [flow] = self.0.flows.as_slice() else {
            return Err("Experimental runtime requires exactly one flow.");
        };
        if self.0.clusters.len() != 2 {
            return Err("Experimental runtime requires exactly two clusters.");
        }
        let source = self
            .0
            .clusters
            .iter()
            .find(|cluster| cluster.name == flow.source.cluster)
            .ok_or("Missing source cluster.")?;
        let target = self
            .0
            .clusters
            .iter()
            .find(|cluster| cluster.name == flow.target.cluster)
            .ok_or("Missing target cluster.")?;
        if !local_plaintext(source) || !local_plaintext(target) {
            return Err("Experimental runtime requires plaintext IPv4 loopback brokers.");
        }
        Ok(LocalFlow {
            source_brokers: source.bootstrap_servers.join(","),
            target_brokers: target.bootstrap_servers.join(","),
            source_topic: &flow.source.topic,
            target_topic: &flow.target.topic,
            consumer_group: &flow.consumer_group,
            earliest: matches!(flow.offset_reset, OffsetReset::Earliest),
        })
    }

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
    !value.trim().is_empty() && !value.chars().any(char::is_control)
}

fn absolute_path_ref(value: &str) -> bool {
    path_ref(value) && std::path::Path::new(value).is_absolute()
}

fn valid_security(security: &Security, secure: bool) -> bool {
    match security {
        Security::Plaintext => true,
        Security::Tls { ca_file } => path_ref(ca_file),
        Security::Mtls {
            ca_file,
            certificate_file,
            key_file,
        } => {
            path_ref(ca_file)
                && path_ref(certificate_file)
                && path_ref(key_file)
                && certificate_file != key_file
        }
        Security::SaslScramSha256 {
            ca_file,
            username_env,
            password_env,
            username_file,
            password_file,
        }
        | Security::SaslScramSha512 {
            ca_file,
            username_env,
            password_env,
            username_file,
            password_file,
        }
        | Security::SaslPlainTls {
            ca_file,
            username_env,
            password_env,
            username_file,
            password_file,
        } => {
            path_ref(ca_file)
                && match (username_env, password_env, username_file, password_file) {
                    (Some(user), Some(password), None, None) => {
                        env_name(user) && env_name(password) && user != password
                    }
                    (None, None, Some(user), Some(password)) => {
                        secure
                            && absolute_path_ref(user)
                            && absolute_path_ref(password)
                            && user != password
                    }
                    _ => false,
                }
        }
    }
}

pub fn parse(input: &[u8]) -> Result<ValidatedConfig, ConfigError> {
    if input.len() > MAX_CONFIG_BYTES {
        return Err(ConfigError::Size);
    }
    // Do not return parser errors: they can contain user-supplied secret values.
    let doc: Document = yaml_serde::from_slice(input).map_err(|_| ConfigError::Syntax)?;
    let secure = match doc.api_version.as_str() {
        "mirrorjam.io/v1alpha1" => false,
        "mirrorjam.io/v1alpha2" => true,
        _ => return Err(ConfigError::Version),
    };
    if doc.clusters.len() < 2
        || doc.clusters.len() > 64
        || doc.flows.is_empty()
        || doc.flows.len() > 256
    {
        return Err(ConfigError::InvalidFlow);
    }

    let mut names = BTreeSet::new();
    let mut addresses = BTreeSet::new();
    let mut cluster_ids = BTreeSet::new();
    for cluster in &doc.clusters {
        if !identifier(&cluster.name)
            || cluster.bootstrap_servers.is_empty()
            || !cluster.bootstrap_servers.iter().all(|s| valid_address(s))
            || !valid_security(&cluster.security, secure)
        {
            return Err(ConfigError::InvalidCluster);
        }
        if let Some(allowed) = &cluster.allowed_endpoints {
            if !secure
                || allowed.is_empty()
                || allowed.len() > 256
                || !allowed.iter().all(|address| valid_address(address))
                || !cluster.bootstrap_servers.iter().all(|address| {
                    allowed
                        .iter()
                        .any(|endpoint| endpoint.eq_ignore_ascii_case(address))
                })
            {
                return Err(ConfigError::InvalidCluster);
            }
            let mut unique = BTreeSet::new();
            for endpoint in allowed {
                if !unique.insert(endpoint.to_ascii_lowercase()) {
                    return Err(ConfigError::Duplicate);
                }
            }
        }
        if let Some(pins) = &cluster.dns_pins {
            let allowed = cluster
                .allowed_endpoints
                .as_ref()
                .ok_or(ConfigError::InvalidCluster)?;
            if !secure || pins.len() != allowed.len() {
                return Err(ConfigError::InvalidCluster);
            }
            let mut seen = BTreeSet::new();
            for pin in pins {
                let (_, port) = pin
                    .endpoint
                    .rsplit_once(':')
                    .ok_or(ConfigError::InvalidCluster)?;
                let port = port
                    .parse::<u16>()
                    .map_err(|_| ConfigError::InvalidCluster)?;
                if !allowed
                    .iter()
                    .any(|endpoint| endpoint.eq_ignore_ascii_case(&pin.endpoint))
                    || !seen.insert(pin.endpoint.to_ascii_lowercase())
                    || pin.addresses.is_empty()
                    || pin.addresses.len() > 256
                    || pin.addresses.iter().any(|address| address.port() != port)
                    || pin.addresses.iter().collect::<BTreeSet<_>>().len() != pin.addresses.len()
                {
                    return Err(ConfigError::InvalidCluster);
                }
            }
        }
        if secure {
            let id = cluster
                .expected_cluster_id
                .as_deref()
                .ok_or(ConfigError::InvalidCluster)?;
            if !identifier(id) || matches!(cluster.security, Security::Plaintext) {
                return Err(ConfigError::InvalidCluster);
            }
            if !cluster_ids.insert(id) {
                return Err(ConfigError::Duplicate);
            }
        } else if cluster.expected_cluster_id.is_some()
            || !matches!(
                cluster.security,
                Security::Plaintext | Security::Tls { .. } | Security::SaslScramSha256 { .. }
            )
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
