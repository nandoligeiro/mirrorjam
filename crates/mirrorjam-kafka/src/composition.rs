use crate::group::GroupRuntime;
use crate::{Authentication, DnsPins, SaslMechanism, SecureClient, TlsConnection};
use mirrorjam_config::{SecureConnection, SecureFlow, Security};
use mirrorjam_engine::PortError;

/// Owns the joined bootstrap list; borrows only validated policy references.
/// No credential resolution or network activity during composition.
pub struct ConfiguredClient<'a> {
    brokers: String,
    expected_cluster_id: &'a str,
    ca_file: &'a str,
    authentication: Authentication<'a>,
    allowed_endpoints: Option<&'a [String]>,
    dns_pins: Option<DnsPins>,
}

impl<'a> ConfiguredClient<'a> {
    pub fn from_policy(policy: &SecureConnection<'a>) -> Result<Self, PortError> {
        let (ca_file, authentication) = match policy.security {
            Security::Plaintext => return Err(PortError::Rejected),
            Security::Tls { ca_file } => (ca_file.as_str(), Authentication::Tls),
            Security::Mtls {
                ca_file,
                certificate_file,
                key_file,
            } => (
                ca_file.as_str(),
                Authentication::Mtls {
                    certificate_file,
                    key_file,
                },
            ),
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
                let mechanism = match policy.security {
                    Security::SaslScramSha256 { .. } => SaslMechanism::ScramSha256,
                    Security::SaslScramSha512 { .. } => SaslMechanism::ScramSha512,
                    _ => SaslMechanism::Plain,
                };
                let authentication = match (
                    username_env.as_deref(),
                    password_env.as_deref(),
                    username_file.as_deref(),
                    password_file.as_deref(),
                ) {
                    (Some(username_env), Some(password_env), None, None) => Authentication::Sasl {
                        mechanism,
                        username_env,
                        password_env,
                    },
                    (None, None, Some(username_file), Some(password_file)) => {
                        Authentication::SaslFiles {
                            mechanism,
                            username_file,
                            password_file,
                        }
                    }
                    _ => return Err(PortError::Rejected),
                };
                (ca_file.as_str(), authentication)
            }
        };
        Ok(Self {
            brokers: policy.bootstrap_servers.join(","),
            expected_cluster_id: policy.expected_cluster_id,
            ca_file,
            authentication,
            allowed_endpoints: policy.allowed_endpoints,
            dns_pins: policy
                .dns_pins
                .map(|pins| {
                    DnsPins::new(
                        pins.iter()
                            .map(|pin| (pin.endpoint.clone(), pin.addresses.clone()))
                            .collect(),
                    )
                })
                .transpose()?,
        })
    }

    /// Construct a fresh client policy. Each native client creation resolves
    /// credential references again; existing native clients are unchanged.
    pub fn client(&self) -> SecureClient<'_> {
        let client = SecureClient::new(
            TlsConnection {
                brokers: &self.brokers,
                ca_file: self.ca_file,
                expected_cluster_id: self.expected_cluster_id,
            },
            self.authentication,
        );
        let client = match self.allowed_endpoints {
            Some(endpoints) => client.with_allowed_endpoints(endpoints),
            None => client,
        };
        match &self.dns_pins {
            Some(pins) => client.with_dns_pins(pins),
            None => client,
        }
    }
}

/// Compose both policies offline before opening either native client.
/// External socket-level egress enforcement and initialized offsets are required.
pub fn configured_group(flow: &SecureFlow<'_>) -> Result<GroupRuntime, PortError> {
    let source = ConfiguredClient::from_policy(&flow.source)?;
    let target = ConfiguredClient::from_policy(&flow.target)?;
    let source = source.client();
    let target = target.client();
    source.require_group_policy()?;
    target.require_group_policy()?;
    GroupRuntime::secure_experimental(
        &source,
        &target,
        flow.consumer_group,
        flow.source_topic,
        flow.target_topic,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn composes_complete_group_policy_without_network() {
        let yaml = include_str!("../../../examples/secure-policy.yaml");
        let yaml = yaml
            .replace(
                "    expectedClusterId: Mk",
                "    dnsPins: [{endpoint: 'source.example.invalid:9093', addresses: ['192.0.2.1:9093']}]\n    expectedClusterId: Mk",
            )
            .replace(
                "    expectedClusterId: ND",
                "    dnsPins: [{endpoint: 'target.example.invalid:9093', addresses: ['192.0.2.2:9093']}]\n    expectedClusterId: ND",
            );
        let config = mirrorjam_config::parse(yaml.as_bytes()).unwrap();
        let flow = config.experimental_secure_flow().unwrap();
        for policy in [&flow.source, &flow.target] {
            let composed = ConfiguredClient::from_policy(policy).unwrap();
            assert!(composed.client().require_group_policy().is_ok());
        }
        let missing = include_str!("../../../examples/secure-policy.yaml");
        let config = mirrorjam_config::parse(missing.as_bytes()).unwrap();
        assert!(config.experimental_secure_flow().is_err());
    }

    #[test]
    fn composes_yaml_without_loading_files_or_environment() {
        let yaml = include_str!("../../../examples/secure-policy.yaml");
        let config = mirrorjam_config::parse(yaml.as_bytes()).unwrap();
        let policies = config.secure_connections().unwrap();
        for policy in &policies {
            let composed = ConfiguredClient::from_policy(policy).unwrap();
            assert_eq!(
                composed.client().brokers(),
                policy.bootstrap_servers.join(",")
            );
        }
    }
}
