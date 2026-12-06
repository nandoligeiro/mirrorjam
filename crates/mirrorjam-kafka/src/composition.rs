use crate::{Authentication, SaslMechanism, SecureClient, TlsConnection};
use mirrorjam_config::{SecureConnection, Security};
use mirrorjam_engine::PortError;

/// Owns the joined bootstrap list; borrows only validated policy references.
/// No credential resolution or network activity during composition.
pub struct ConfiguredClient<'a> {
    brokers: String,
    expected_cluster_id: &'a str,
    ca_file: &'a str,
    authentication: Authentication<'a>,
    allowed_endpoints: Option<&'a [String]>,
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
        match self.allowed_endpoints {
            Some(endpoints) => client.with_allowed_endpoints(endpoints),
            None => client,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
