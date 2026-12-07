//! Explicit admission checks; not a socket-level security boundary.
use mirrorjam_engine::PortError;
use std::collections::{BTreeMap, BTreeSet};
use std::net::{SocketAddr, ToSocketAddrs};

/// Administrator-provided exact DNS answer sets, keyed by endpoint.
#[derive(Clone)]
pub struct DnsPins {
    endpoints: BTreeMap<String, BTreeSet<SocketAddr>>,
}

impl DnsPins {
    pub fn new(entries: Vec<(String, Vec<SocketAddr>)>) -> Result<Self, PortError> {
        if entries.is_empty() || entries.len() > 256 {
            return Err(PortError::Rejected);
        }
        let mut endpoints = BTreeMap::new();
        for (endpoint, addresses) in entries {
            let (host, port) = endpoint.rsplit_once(':').ok_or(PortError::Rejected)?;
            let port = port.parse::<u16>().map_err(|_| PortError::Rejected)?;
            if host.is_empty()
                || port == 0
                || addresses.is_empty()
                || addresses.len() > 256
                || addresses.iter().any(|address| address.port() != port)
                || endpoints
                    .insert(
                        endpoint.to_ascii_lowercase(),
                        addresses.into_iter().collect(),
                    )
                    .is_some()
            {
                return Err(PortError::Rejected);
            }
        }
        Ok(Self { endpoints })
    }

    /// Call only at explicit admission boundaries. System DNS can block.
    pub fn verify(&self) -> Result<(), PortError> {
        self.verify_with(|endpoint| {
            endpoint
                .to_socket_addrs()
                .map_err(|_| PortError::Unavailable)
                .map(|answers| answers.take(257).collect())
        })
    }

    pub fn verify_with(
        &self,
        resolve: impl Fn(&str) -> Result<Vec<SocketAddr>, PortError>,
    ) -> Result<(), PortError> {
        for (endpoint, expected) in &self.endpoints {
            let answers = resolve(endpoint)?;
            if answers.len() > 256 || answers.into_iter().collect::<BTreeSet<_>>() != *expected {
                return Err(PortError::Rejected);
            }
        }
        Ok(())
    }

    pub(crate) fn covers(&self, endpoints: &[String]) -> bool {
        self.endpoints.len() == endpoints.len()
            && endpoints
                .iter()
                .all(|endpoint| self.endpoints.contains_key(&endpoint.to_ascii_lowercase()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_changed_empty_mixed_and_unavailable_answers() {
        let original = "127.0.0.1:9093".parse().unwrap();
        let other = "127.0.0.2:9093".parse().unwrap();
        let pins = DnsPins::new(vec![("broker.example:9093".into(), vec![original])]).unwrap();
        assert!(pins.verify_with(|_| Ok(vec![original])).is_ok());
        for answers in [vec![], vec![other], vec![original, other]] {
            assert_eq!(
                pins.verify_with(|_| Ok(answers.clone())),
                Err(PortError::Rejected)
            );
        }
        assert_eq!(
            pins.verify_with(|_| Err(PortError::Unavailable)),
            Err(PortError::Unavailable)
        );
    }

    #[test]
    fn supports_ipv6_and_rejects_port_mismatch() {
        let address = "[::1]:9093".parse().unwrap();
        let pins = DnsPins::new(vec![("[::1]:9093".into(), vec![address])]).unwrap();
        assert!(pins.verify().is_ok());
        assert!(DnsPins::new(vec![("[::1]:9094".into(), vec![address])]).is_err());
    }
}

#[derive(Default)]
pub(crate) struct SessionTrust {
    rejected: bool,
}

impl SessionTrust {
    pub(crate) fn check(
        &mut self,
        verify: impl FnOnce() -> Result<(), PortError>,
    ) -> Result<(), PortError> {
        if self.rejected {
            return Err(PortError::Rejected);
        }
        let result = verify();
        if result.is_err() {
            self.rejected = true;
        }
        result
    }
}

#[cfg(test)]
mod session_tests {
    use super::*;

    #[test]
    fn failure_is_sticky_even_when_policy_recovers() {
        let mut session = SessionTrust::default();
        assert!(session.check(|| Ok(())).is_ok());
        assert_eq!(
            session.check(|| Err(PortError::Unavailable)),
            Err(PortError::Unavailable)
        );
        assert_eq!(
            session.check(|| panic!("rejected session must not revalidate")),
            Err(PortError::Rejected)
        );
        assert!(SessionTrust::default().check(|| Ok(())).is_ok());
    }
}
