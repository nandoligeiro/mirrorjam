use mirrorjam_config::{ConfigError, Security, parse};

const SECURE: &str = include_str!("../../../examples/secure-policy.yaml");
const LEGACY: &str = include_str!("../../../examples/mirrorjam.yaml");

#[test]
fn independent_secure_connections_are_only_offline_policy() -> Result<(), ConfigError> {
    let config = parse(SECURE.as_bytes())?;
    let connections = config.secure_connections()?;
    assert_eq!(connections.len(), 2);
    assert_eq!(connections[0].name, "source");
    assert_eq!(connections[1].name, "target");
    assert_ne!(
        connections[0].expected_cluster_id,
        connections[1].expected_cluster_id
    );
    assert!(matches!(connections[0].security, Security::Mtls { .. }));
    assert!(matches!(
        connections[1].security,
        Security::SaslScramSha512 { .. }
    ));
    assert!(config.experimental_local_flow().is_err());
    let legacy = parse(LEGACY.as_bytes())?;
    assert_eq!(
        legacy.secure_connections().err(),
        Some(ConfigError::Version)
    );
    Ok(())
}

#[test]
fn accepts_only_explicit_encrypted_protocols() {
    for protocol in ["sasl-scram-sha256", "sasl-scram-sha512", "sasl-plain-tls"] {
        let input = SECURE.replace("sasl-scram-sha512", protocol);
        assert!(parse(input.as_bytes()).is_ok());
    }
    let input = SECURE.replace("sasl-scram-sha512", "sasl-plaintext");
    assert_eq!(parse(input.as_bytes()).err(), Some(ConfigError::Syntax));
    let input = SECURE.replace(
        "protocol: mtls\n      caFile: /etc/mirrorjam/source/ca.pem\n      certificateFile: /etc/mirrorjam/source/client.pem\n      keyFile: /etc/mirrorjam/source/client.key",
        "protocol: plaintext",
    );
    assert_eq!(
        parse(input.as_bytes()).err(),
        Some(ConfigError::InvalidCluster)
    );
    let input = SECURE.replace(
        "protocol: mtls\n      caFile: /etc/mirrorjam/source/ca.pem\n      certificateFile: /etc/mirrorjam/source/client.pem\n      keyFile: /etc/mirrorjam/source/client.key",
        "protocol: tls\n      caFile: /etc/mirrorjam/source/ca.pem",
    );
    assert!(parse(input.as_bytes()).is_ok());
}

#[test]
fn rejects_missing_duplicate_or_invalid_expected_identity() {
    let input = SECURE.replace("    expectedClusterId: MkU3OEVBNTcwNTJENDM2Qk\n", "");
    assert_eq!(
        parse(input.as_bytes()).err(),
        Some(ConfigError::InvalidCluster)
    );
    let input = SECURE.replace("NDU3OEVBNTcwNTJENDM2Qk", "MkU3OEVBNTcwNTJENDM2Qk");
    assert_eq!(parse(input.as_bytes()).err(), Some(ConfigError::Duplicate));
    let input = SECURE.replace("NDU3OEVBNTcwNTJENDM2Qk", "invalid id");
    assert_eq!(
        parse(input.as_bytes()).err(),
        Some(ConfigError::InvalidCluster)
    );
}

#[test]
fn rejects_inline_credentials_and_tls_bypass_without_echo() {
    for input in [
        SECURE.replace("passwordEnv:", "password:"),
        SECURE.replace(
            "protocol: mtls",
            "protocol: mtls\n      verifyHostname: false",
        ),
        SECURE.replace(
            "protocol: mtls",
            "protocol: mtls\n      nativeOptions: {ssl.endpoint.identification.algorithm: none}",
        ),
        SECURE.replace("      keyFile: /etc/mirrorjam/source/client.key\n", ""),
    ] {
        assert_eq!(parse(input.as_bytes()).err(), Some(ConfigError::Syntax));
    }
    let input = SECURE.replace("TARGET_KAFKA_PASSWORD", "canary-secret!");
    let error = parse(input.as_bytes()).err();
    assert_eq!(error, Some(ConfigError::InvalidCluster));
    assert!(!format!("{error:?}").contains("canary-secret!"));
    let input = SECURE.replace("TARGET_KAFKA_PASSWORD", "TARGET_KAFKA_USERNAME");
    assert_eq!(
        parse(input.as_bytes()).err(),
        Some(ConfigError::InvalidCluster)
    );
    let input = SECURE.replace("/etc/mirrorjam/source/client.key", "''");
    assert_eq!(
        parse(input.as_bytes()).err(),
        Some(ConfigError::InvalidCluster)
    );
}

#[test]
fn rejects_secure_policy_fields_in_legacy_version() {
    let input = SECURE.replace("v1alpha2", "v1alpha1");
    assert_eq!(
        parse(input.as_bytes()).err(),
        Some(ConfigError::InvalidCluster)
    );
}

#[test]
fn endpoint_policy_requires_bootstrap_membership_and_unique_entries() {
    let input = SECURE.replace(
        "allowedEndpoints: [\"source.example.invalid:9093\"]",
        "allowedEndpoints: [source.example.invalid:9093]",
    );
    let config = parse(input.as_bytes()).unwrap();
    let policies = config.secure_connections().unwrap();
    assert_eq!(
        policies[0].allowed_endpoints.unwrap(),
        &["source.example.invalid:9093"]
    );
    for endpoints in [
        "[]",
        "[other.example.invalid:9093]",
        "[source.example.invalid:9093, '*:9093']",
    ] {
        let invalid = input.replace(
            "allowedEndpoints: [source.example.invalid:9093]",
            &format!("allowedEndpoints: {endpoints}"),
        );
        assert_eq!(
            parse(invalid.as_bytes()).err(),
            Some(ConfigError::InvalidCluster)
        );
    }
    let duplicate = input.replace(
        "allowedEndpoints: [source.example.invalid:9093]",
        "allowedEndpoints: [source.example.invalid:9093, SOURCE.example.invalid:9093]",
    );
    assert_eq!(
        parse(duplicate.as_bytes()).err(),
        Some(ConfigError::Duplicate)
    );
}
