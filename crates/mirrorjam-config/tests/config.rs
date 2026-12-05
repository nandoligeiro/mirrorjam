use mirrorjam_config::{ConfigError, MAX_CONFIG_BYTES, parse};

const VALID: &str = include_str!("../../../examples/mirrorjam.yaml");

#[test]
fn accepts_example_without_resolving_secrets() {
    let result = parse(VALID.as_bytes());
    assert!(result.is_ok());
    if let Ok(config) = result {
        assert_eq!(config.cluster_count(), 2);
        assert_eq!(config.flow_count(), 1);
    }
}

#[test]
fn rejects_unknown_fields_and_redacts_parser_errors() {
    let input = VALID.replace("passwordEnv:", "password:");
    assert_eq!(parse(input.as_bytes()).err(), Some(ConfigError::Syntax));
    let input = VALID.replace("TARGET_KAFKA_PASSWORD", "inline-secret!");
    assert_eq!(
        parse(input.as_bytes()).err(),
        Some(ConfigError::InvalidCluster)
    );
}

#[test]
fn rejects_wrong_version_and_missing_cluster() {
    let input = VALID.replace("v1alpha1", "v2");
    assert_eq!(parse(input.as_bytes()).err(), Some(ConfigError::Version));
    let input = VALID.replace("cluster: target", "cluster: missing");
    assert_eq!(
        parse(input.as_bytes()).err(),
        Some(ConfigError::InvalidFlow)
    );
}

#[test]
fn rejects_duplicate_field_and_oversize_input() {
    let input = VALID.replace(
        "apiVersion:",
        "apiVersion: mirrorjam.io/v1alpha1\napiVersion:",
    );
    assert_eq!(parse(input.as_bytes()).err(), Some(ConfigError::Syntax));
    assert_eq!(
        parse(&vec![b' '; MAX_CONFIG_BYTES + 1]).err(),
        Some(ConfigError::Size)
    );
}

#[test]
fn rejects_known_cycle() {
    let input = format!(
        "{VALID}  - name: reverse\n    source:\n      cluster: target\n      topic: orders-replica\n    target:\n      cluster: source\n      topic: orders\n    consumerGroup: reverse-group\n    offsetReset: latest\n"
    );
    assert_eq!(parse(input.as_bytes()).err(), Some(ConfigError::Cycle));
}

#[test]
fn rejects_duplicate_bootstrap_address() {
    let input = VALID.replace("target-kafka:9093", "SOURCE-KAFKA:9092");
    assert_eq!(parse(input.as_bytes()).err(), Some(ConfigError::Duplicate));
}
