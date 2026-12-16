use super::{DnsPins, TlsConnection};
use mirrorjam_engine::PortError;
use rdkafka::client::Client;
use rdkafka::{ClientConfig, ClientContext};

const MAX_CREDENTIAL_BYTES: usize = 4096;

#[derive(Clone, Copy)]
pub enum SaslMechanism {
    ScramSha256,
    ScramSha512,
    Plain,
}

/// References, not resolved credentials. No Debug or serialization.
#[derive(Clone, Copy)]
pub enum Authentication<'a> {
    Tls,
    Mtls {
        certificate_file: &'a str,
        key_file: &'a str,
    },
    Sasl {
        mechanism: SaslMechanism,
        username_env: &'a str,
        password_env: &'a str,
    },
    SaslFiles {
        mechanism: SaslMechanism,
        username_file: &'a str,
        password_file: &'a str,
    },
}

/// Experimental secure client policy. No plaintext or native overrides.
pub struct SecureClient<'a> {
    tls: TlsConnection<'a>,
    authentication: Authentication<'a>,
    allowed_endpoints: Option<&'a [String]>,
    dns_pins: Option<&'a DnsPins>,
}

impl<'a> SecureClient<'a> {
    pub fn new(tls: TlsConnection<'a>, authentication: Authentication<'a>) -> Self {
        Self {
            tls,
            authentication,
            allowed_endpoints: None,
            dns_pins: None,
        }
    }

    /// Startup metadata check only; external egress enforcement is required.
    pub fn with_allowed_endpoints(mut self, endpoints: &'a [String]) -> Self {
        self.allowed_endpoints = Some(endpoints);
        self
    }

    pub fn with_dns_pins(mut self, pins: &'a DnsPins) -> Self {
        self.dns_pins = Some(pins);
        self
    }

    pub(crate) fn tls(connection: &TlsConnection<'a>) -> Self {
        Self::new(
            TlsConnection {
                brokers: connection.brokers,
                ca_file: connection.ca_file,
                expected_cluster_id: connection.expected_cluster_id,
            },
            Authentication::Tls,
        )
    }

    pub(crate) fn brokers(&self) -> &str {
        self.tls.brokers
    }

    /// The authenticated group experiment requires a complete explicit trust policy.
    pub(crate) fn require_group_policy(&self) -> Result<(), PortError> {
        let endpoints = self.allowed_endpoints.ok_or(PortError::Rejected)?;
        let pins = self.dns_pins.ok_or(PortError::Rejected)?;
        if endpoints.is_empty() || !pins.covers(endpoints) {
            return Err(PortError::Rejected);
        }
        Ok(())
    }

    pub(crate) fn cluster_id(&self) -> &str {
        self.tls.expected_cluster_id
    }

    pub(crate) fn verify<C: ClientContext>(&self, client: &Client<C>) -> Result<(), PortError> {
        self.verify_dns()?;
        self.tls.verify(client)?;
        if let Some(allowed) = self.allowed_endpoints {
            let metadata = client
                .fetch_metadata(None, std::time::Duration::from_secs(15))
                .map_err(|_| PortError::Unavailable)?;
            if metadata.brokers().is_empty()
                || metadata
                    .brokers()
                    .iter()
                    .any(|broker| !endpoint_allowed(allowed, broker.host(), broker.port()))
            {
                return Err(PortError::Rejected);
            }
        }
        Ok(())
    }

    fn verify_dns(&self) -> Result<(), PortError> {
        if let Some(pins) = self.dns_pins {
            let endpoints = self.allowed_endpoints.ok_or(PortError::Rejected)?;
            if !pins.covers(endpoints) {
                return Err(PortError::Rejected);
            }
            pins.verify()?;
        }
        Ok(())
    }

    pub(crate) fn apply(&self, config: &mut ClientConfig) -> Result<(), PortError> {
        self.apply_with(config, |name| std::env::var(name).ok())
    }

    fn apply_with(
        &self,
        config: &mut ClientConfig,
        resolve: impl Fn(&str) -> Option<String>,
    ) -> Result<(), PortError> {
        if let Some(allowed) = self.allowed_endpoints {
            if allowed.is_empty()
                || !self.tls.brokers.split(',').all(|address| {
                    allowed
                        .iter()
                        .any(|item| item.eq_ignore_ascii_case(address))
                })
            {
                return Err(PortError::Rejected);
            }
        }
        self.verify_dns()?;
        self.tls.apply(config);
        config.set("log_level", "0");
        match &self.authentication {
            Authentication::Tls => {}
            Authentication::Mtls {
                certificate_file,
                key_file,
            } => {
                if certificate_file.trim().is_empty()
                    || key_file.trim().is_empty()
                    || certificate_file == key_file
                {
                    return Err(PortError::Rejected);
                }
                config
                    .set("ssl.certificate.location", *certificate_file)
                    .set("ssl.key.location", *key_file);
            }
            Authentication::Sasl {
                mechanism,
                username_env,
                password_env,
            } => {
                if !valid_env_name(username_env)
                    || !valid_env_name(password_env)
                    || username_env == password_env
                {
                    return Err(PortError::Rejected);
                }
                let username = credential(resolve(username_env))?;
                let password = credential(resolve(password_env))?;
                apply_sasl(config, *mechanism, username, password);
            }
            Authentication::SaslFiles {
                mechanism,
                username_file,
                password_file,
            } => {
                if username_file == password_file {
                    return Err(PortError::Rejected);
                }
                let username = read_secret(username_file)?;
                let password = read_secret(password_file)?;
                apply_sasl(config, *mechanism, username, password);
            }
        }
        Ok(())
    }
}

fn apply_sasl(
    config: &mut ClientConfig,
    mechanism: SaslMechanism,
    username: String,
    password: String,
) {
    let mechanism = match mechanism {
        SaslMechanism::ScramSha256 => "SCRAM-SHA-256",
        SaslMechanism::ScramSha512 => "SCRAM-SHA-512",
        SaslMechanism::Plain => "PLAIN",
    };
    config
        .set("security.protocol", "sasl_ssl")
        .set("sasl.mechanisms", mechanism)
        .set("sasl.username", username)
        .set("sasl.password", password);
}

// Trusted, administrator-controlled mounted paths only. Kubernetes symlinks
// are supported; this is not a sandbox against concurrent hostile path swaps.
#[cfg(unix)]
fn read_secret(path: &str) -> Result<String, PortError> {
    use std::io::Read;
    use std::os::unix::fs::PermissionsExt;
    let path = std::path::Path::new(path);
    if !path.is_absolute() {
        return Err(PortError::Rejected);
    }
    let allowed = |metadata: &std::fs::Metadata| {
        metadata.is_file()
            && metadata.len() <= MAX_CREDENTIAL_BYTES as u64
            && metadata.permissions().mode() & 0o137 == 0
    };
    let metadata = std::fs::metadata(path).map_err(|_| PortError::Rejected)?;
    if !allowed(&metadata) {
        return Err(PortError::Rejected);
    }
    let file = std::fs::File::open(path).map_err(|_| PortError::Rejected)?;
    if !allowed(&file.metadata().map_err(|_| PortError::Rejected)?) {
        return Err(PortError::Rejected);
    }
    let mut value = String::new();
    file.take((MAX_CREDENTIAL_BYTES + 1) as u64)
        .read_to_string(&mut value)
        .map_err(|_| PortError::Rejected)?;
    credential(Some(value))
}

#[cfg(not(unix))]
fn read_secret(_path: &str) -> Result<String, PortError> {
    Err(PortError::Rejected)
}

fn endpoint_allowed(allowed: &[String], host: &str, port: i32) -> bool {
    let address = if host.contains(':') && !host.starts_with('[') {
        format!("[{host}]:{port}")
    } else {
        format!("{host}:{port}")
    };
    allowed
        .iter()
        .any(|item| item.eq_ignore_ascii_case(&address))
}

fn valid_env_name(name: &str) -> bool {
    let mut bytes = name.bytes();
    bytes
        .next()
        .is_some_and(|b| b.is_ascii_uppercase() || b == b'_')
        && bytes.all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'_')
}

fn credential(value: Option<String>) -> Result<String, PortError> {
    value
        .filter(|value| {
            !value.trim().is_empty() && value.len() <= MAX_CREDENTIAL_BYTES && !value.contains('\0')
        })
        .ok_or(PortError::Rejected)
}

/// Immutable non-secret policy captured at native client creation.
pub(crate) struct BoundTrust {
    cluster_id: String,
    endpoints: Option<Vec<String>>,
    pins: Option<DnsPins>,
}

impl SecureClient<'_> {
    pub(crate) fn bound_trust(&self) -> BoundTrust {
        BoundTrust {
            cluster_id: self.tls.expected_cluster_id.into(),
            endpoints: self.allowed_endpoints.map(<[String]>::to_vec),
            pins: self.dns_pins.cloned(),
        }
    }
}

impl BoundTrust {
    pub(crate) fn verify<C: ClientContext>(&self, client: &Client<C>) -> Result<(), PortError> {
        let policy = SecureClient {
            tls: TlsConnection {
                brokers: "",
                ca_file: "",
                expected_cluster_id: &self.cluster_id,
            },
            authentication: Authentication::Tls,
            allowed_endpoints: self.endpoints.as_deref(),
            dns_pins: self.pins.as_ref(),
        };
        policy.verify(client)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn policy(mechanism: SaslMechanism) -> SecureClient<'static> {
        SecureClient::new(
            TlsConnection {
                brokers: "127.0.0.1:9093",
                ca_file: "/fixture/ca.pem",
                expected_cluster_id: "test-id",
            },
            Authentication::Sasl {
                mechanism,
                username_env: "TEST_USER",
                password_env: "TEST_PASSWORD",
            },
        )
    }

    #[test]
    fn endpoint_policy_matches_exact_host_and_port() {
        let allowed = vec!["broker.example:9093".into(), "[::1]:9093".into()];
        assert!(endpoint_allowed(&allowed, "BROKER.example", 9093));
        assert!(endpoint_allowed(&allowed, "::1", 9093));
        assert!(!endpoint_allowed(&allowed, "broker.example", 9092));
        assert!(!endpoint_allowed(&allowed, "other.example", 9093));
        assert!(!endpoint_allowed(&[], "broker.example", 9093));
        let client = policy(SaslMechanism::Plain).with_allowed_endpoints(&allowed);
        let mut config = ClientConfig::new();
        assert_eq!(
            client.apply_with(&mut config, |_| Some("synthetic".into())),
            Err(PortError::Rejected)
        );
        assert!(config.get("sasl.password").is_none());
    }

    #[test]
    fn sasl_modes_require_tls_and_hostname_verification() {
        for (mode, expected) in [
            (SaslMechanism::ScramSha256, "SCRAM-SHA-256"),
            (SaslMechanism::ScramSha512, "SCRAM-SHA-512"),
            (SaslMechanism::Plain, "PLAIN"),
        ] {
            let mut config = ClientConfig::new();
            let result = policy(mode).apply_with(&mut config, |_| Some("synthetic".into()));
            assert!(result.is_ok());
            assert_eq!(config.get("security.protocol"), Some("sasl_ssl"));
            assert_eq!(config.get("sasl.mechanisms"), Some(expected));
            assert_eq!(
                config.get("ssl.endpoint.identification.algorithm"),
                Some("https")
            );
            assert_eq!(
                config.get("enable.ssl.certificate.verification"),
                Some("true")
            );
        }
    }

    #[cfg(unix)]
    #[test]
    fn mounted_credentials_are_bounded_and_reloaded() {
        use std::os::unix::fs::PermissionsExt;
        let dir = std::env::temp_dir().join(format!("mirrorjam-secret-{}", std::process::id()));
        std::fs::create_dir(&dir).unwrap();
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700)).unwrap();
        let path = dir.join("credential");
        std::fs::write(&path, "first").unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        let reference = path.to_str().unwrap();
        assert_eq!(read_secret(reference).unwrap(), "first");
        std::fs::write(&path, "second").unwrap();
        assert_eq!(read_secret(reference).unwrap(), "second");
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).unwrap();
        assert_eq!(read_secret(reference), Err(PortError::Rejected));
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        std::fs::write(&path, "x".repeat(MAX_CREDENTIAL_BYTES + 1)).unwrap();
        assert_eq!(read_secret(reference), Err(PortError::Rejected));
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn missing_empty_oversized_or_nul_credentials_are_rejected() {
        for value in [
            None,
            Some(String::new()),
            Some(" ".into()),
            Some("a\0b".into()),
            Some("x".repeat(MAX_CREDENTIAL_BYTES + 1)),
        ] {
            let mut config = ClientConfig::new();
            let result = policy(SaslMechanism::Plain).apply_with(&mut config, |_| value.clone());
            assert_eq!(result, Err(PortError::Rejected));
            assert!(config.get("sasl.password").is_none());
        }
    }
}
