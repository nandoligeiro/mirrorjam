use mirrorjam_core::Partition;
use mirrorjam_engine::{Engine, RecordSource, Step};
use mirrorjam_kafka::{
    Authentication, KafkaSink, SaslMechanism, SecureClient, TlsConnection, secure_source,
};
use std::time::{Duration, Instant};

const SOURCE_ID: &str = "MkU3OEVBNTcwNTJENDM2Qk";
const TARGET_ID: &str = "NDU3OEVBNTcwNTJENDM2Qk";

fn source<'a>(ca: &'a str, cert: &'a str, key: &'a str) -> SecureClient<'a> {
    SecureClient::new(
        TlsConnection {
            brokers: "127.0.0.1:39094",
            ca_file: ca,
            expected_cluster_id: SOURCE_ID,
        },
        Authentication::Mtls {
            certificate_file: cert,
            key_file: key,
        },
    )
}

fn target<'a>(
    ca: &'a str,
    mechanism: SaslMechanism,
    password_env: &'static str,
) -> SecureClient<'a> {
    SecureClient::new(
        TlsConnection {
            brokers: "127.0.0.1:49094",
            ca_file: ca,
            expected_cluster_id: TARGET_ID,
        },
        Authentication::Sasl {
            mechanism,
            username_env: "MIRRORJAM_AUTH_USER",
            password_env,
        },
    )
}

#[test]
#[ignore = "requires disposable authenticated Kafka brokers"]
fn mixed_authentication_replication() {
    let ca = std::env::var("MIRRORJAM_AUTH_CA").unwrap();
    let cert = std::env::var("MIRRORJAM_AUTH_CERT").unwrap();
    let key = std::env::var("MIRRORJAM_AUTH_KEY").unwrap();
    let wrong_cert = std::env::var("MIRRORJAM_AUTH_WRONG_CERT").unwrap();
    let wrong_key = std::env::var("MIRRORJAM_AUTH_WRONG_KEY").unwrap();
    let source = source(&ca, &cert, &key);
    let partition = Partition::new(0).unwrap();
    let no_client_cert = TlsConnection {
        brokers: "127.0.0.1:39094",
        ca_file: &ca,
        expected_cluster_id: SOURCE_ID,
    };
    assert!(KafkaSink::tls(&no_client_cert, "auth.input").is_err());
    let untrusted = SecureClient::new(
        no_client_cert,
        Authentication::Mtls {
            certificate_file: &wrong_cert,
            key_file: &wrong_key,
        },
    );
    assert!(secure_source(&untrusted, "auth-negative", "auth.input", partition, true).is_err());

    for (index, mechanism) in [
        SaslMechanism::ScramSha256,
        SaslMechanism::ScramSha512,
        SaslMechanism::Plain,
    ]
    .into_iter()
    .enumerate()
    {
        let output = format!("auth.output.{index}");
        let group = format!("auth-replication-{index}");
        let denied = target(&ca, mechanism, "MIRRORJAM_AUTH_WRONG_PASSWORD");
        assert!(KafkaSink::secure(&denied, &output).is_err());
        let missing = target(&ca, mechanism, "MIRRORJAM_AUTH_UNSET_PASSWORD");
        assert!(KafkaSink::secure(&missing, &output).is_err());
        let authenticated = target(&ca, mechanism, "MIRRORJAM_AUTH_PASSWORD");
        assert!(KafkaSink::secure(&authenticated, "auth.denied").is_err());

        let (input, checkpoint, start) =
            secure_source(&source, &group, "auth.input", partition, true).unwrap();
        assert_eq!(start.get(), 0);
        let sink = KafkaSink::secure(&authenticated, &output).unwrap();
        let mut engine = Engine::new(input, sink, checkpoint, partition, start);
        let deadline = Instant::now() + Duration::from_secs(45);
        loop {
            assert!(Instant::now() < deadline);
            if let Step::Committed { next_offset } = engine.step().unwrap() {
                assert_eq!(next_offset, 1);
                break;
            }
        }
        drop(engine);
        let (_, _, position) =
            secure_source(&source, &group, "auth.input", partition, true).unwrap();
        assert_eq!(position.get(), 1);

        let (mut verifier, _, _) =
            secure_source(&authenticated, "auth-verifier", &output, partition, true).unwrap();
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            assert!(Instant::now() < deadline);
            if let Some(record) = verifier.next_record().unwrap() {
                assert_eq!(record.partition, partition);
                assert_eq!(record.payload.as_deref(), Some(&b"auth-fixture"[..]));
                break;
            }
        }
    }
}

#[test]
#[ignore = "requires disposable authenticated Kafka brokers"]
fn mounted_credentials_resume_after_rotation() {
    let ca = std::env::var("MIRRORJAM_AUTH_CA").unwrap();
    let cert = std::env::var("MIRRORJAM_AUTH_CERT").unwrap();
    let key = std::env::var("MIRRORJAM_AUTH_KEY").unwrap();
    let user_file = std::env::var("MIRRORJAM_AUTH_ROTATION_USER_FILE").unwrap();
    let password_file = std::env::var("MIRRORJAM_AUTH_ROTATION_PASSWORD_FILE").unwrap();
    let phase = std::env::var("MIRRORJAM_AUTH_ROTATION_PHASE").unwrap();
    let partition = Partition::new(0).unwrap();
    let source_endpoints = vec!["127.0.0.1:39094".into()];
    let target_endpoints = vec!["127.0.0.1:49094".into()];
    let source = source(&ca, &cert, &key).with_allowed_endpoints(&source_endpoints);
    let target = SecureClient::new(
        TlsConnection {
            brokers: "127.0.0.1:49094",
            ca_file: &ca,
            expected_cluster_id: TARGET_ID,
        },
        Authentication::SaslFiles {
            mechanism: SaslMechanism::ScramSha512,
            username_file: &user_file,
            password_file: &password_file,
        },
    )
    .with_allowed_endpoints(&target_endpoints);
    let group = "auth-replication-rotation";
    let topic = "auth.output.rotation";
    let (input, checkpoint, start) =
        secure_source(&source, group, "auth.input", partition, true).unwrap();
    if phase == "stale" {
        assert_eq!(start.get(), 1);
        assert!(KafkaSink::secure(&target, topic).is_err());
        return;
    }
    let expected = match phase.as_str() {
        "initial" => 0,
        "renewed" => 1,
        _ => panic!("invalid fixture phase"),
    };
    assert_eq!(start.get(), expected);
    let sink = KafkaSink::secure(&target, topic).unwrap();
    let mut engine = Engine::new(input, sink, checkpoint, partition, start);
    let deadline = Instant::now() + Duration::from_secs(45);
    loop {
        assert!(Instant::now() < deadline);
        if let Step::Committed { next_offset } = engine.step().unwrap() {
            assert_eq!(next_offset, expected + 1);
            break;
        }
    }
    drop(engine);
    let (_, _, position) = secure_source(&source, group, "auth.input", partition, true).unwrap();
    assert_eq!(position.get(), expected + 1);
}

#[test]
#[ignore = "requires disposable authenticated Kafka brokers"]
fn advertised_endpoint_rejected() {
    let ca = std::env::var("MIRRORJAM_AUTH_CA").unwrap();
    let allowed = vec!["127.0.0.1:49095".into()];
    let client = SecureClient::new(
        TlsConnection {
            brokers: "127.0.0.1:49095",
            ca_file: &ca,
            expected_cluster_id: TARGET_ID,
        },
        Authentication::Sasl {
            mechanism: SaslMechanism::Plain,
            username_env: "MIRRORJAM_AUTH_USER",
            password_env: "MIRRORJAM_AUTH_PASSWORD",
        },
    );
    // Positive control: the alias is reachable with the same credentials.
    assert!(KafkaSink::secure(&client, "auth.output.0").is_ok());
    let restricted = client.with_allowed_endpoints(&allowed);
    assert!(matches!(
        KafkaSink::secure(&restricted, "auth.output.0"),
        Err(mirrorjam_engine::PortError::Rejected)
    ));
}

#[test]
#[ignore = "requires isolated native Kafka egress fixture"]
fn native_egress_delivery() {
    use mirrorjam_core::RecordOffset;
    use mirrorjam_engine::{Record, RecordSink};

    let ca = std::env::var("MIRRORJAM_AUTH_CA").unwrap();
    let username_file = std::env::var("MIRRORJAM_AUTH_ROTATION_USER_FILE").unwrap();
    let password_file = std::env::var("MIRRORJAM_AUTH_ROTATION_PASSWORD_FILE").unwrap();
    let phase = std::env::var("MIRRORJAM_EGRESS_PHASE").unwrap();
    let allowed = vec!["127.0.0.1:49095".into(), "127.0.0.1:49094".into()];
    let client = SecureClient::new(
        TlsConnection {
            brokers: "127.0.0.1:49095",
            ca_file: &ca,
            expected_cluster_id: TARGET_ID,
        },
        Authentication::SaslFiles {
            mechanism: SaslMechanism::ScramSha512,
            username_file: &username_file,
            password_file: &password_file,
        },
    )
    .with_allowed_endpoints(&allowed);
    let pins = mirrorjam_kafka::DnsPins::new(
        allowed
            .iter()
            .map(|endpoint| (endpoint.clone(), vec![endpoint.parse().unwrap()]))
            .collect(),
    )
    .unwrap();
    let client = client.with_dns_pins(&pins);
    let record = Record {
        partition: Partition::new(0).unwrap(),
        offset: RecordOffset::new(0).unwrap(),
        key: None,
        payload: Some(b"native-egress-fixture".to_vec()),
        headers: Vec::new(),
        timestamp_ms: None,
    };
    if phase == "live" {
        let work = std::path::PathBuf::from(std::env::var("MIRRORJAM_EGRESS_WORK").unwrap());
        let mut sink = KafkaSink::secure(&client, "auth.output.egress").unwrap();
        sink.revalidate().unwrap();
        sink.deliver(&record).unwrap();
        std::fs::write(work.join("live.ready"), "").unwrap();
        let deadline = Instant::now() + Duration::from_secs(30);
        while !work.join("live.deny").exists() {
            assert!(Instant::now() < deadline);
            std::thread::sleep(Duration::from_millis(50));
        }
        assert!(sink.deliver(&record).is_err());
        std::fs::write(work.join("live.failed"), "").unwrap();
        let deadline = Instant::now() + Duration::from_secs(30);
        while !work.join("live.restore").exists() {
            assert!(Instant::now() < deadline);
            std::thread::sleep(Duration::from_millis(50));
        }
        sink.revalidate().unwrap();
        sink.deliver(&record).unwrap();
        return;
    }
    let result =
        KafkaSink::secure(&client, "auth.output.egress").and_then(|mut sink| sink.deliver(&record));
    match phase.as_str() {
        "allowed" | "restored" => assert!(result.is_ok()),
        "denied" => assert!(result.is_err()),
        _ => panic!("invalid fixture phase"),
    }
}

#[test]
#[ignore = "requires disposable authenticated Kafka brokers and initialized group offsets"]
fn authenticated_subscribed_group() {
    use mirrorjam_kafka::DnsPins;
    use mirrorjam_kafka::group::GroupRuntime;

    let ca = std::env::var("MIRRORJAM_AUTH_CA").unwrap();
    let cert = std::env::var("MIRRORJAM_AUTH_CERT").unwrap();
    let key = std::env::var("MIRRORJAM_AUTH_KEY").unwrap();
    let source_endpoints = vec!["127.0.0.1:39094".into()];
    let target_endpoints = vec!["127.0.0.1:49094".into()];
    let source_pins = DnsPins::new(vec![(
        "127.0.0.1:39094".into(),
        vec!["127.0.0.1:39094".parse().unwrap()],
    )])
    .unwrap();
    let target_pins = DnsPins::new(vec![(
        "127.0.0.1:49094".into(),
        vec!["127.0.0.1:49094".parse().unwrap()],
    )])
    .unwrap();
    let source = source(&ca, &cert, &key).with_allowed_endpoints(&source_endpoints);
    let target = target(&ca, SaslMechanism::Plain, "MIRRORJAM_AUTH_PASSWORD")
        .with_allowed_endpoints(&target_endpoints)
        .with_dns_pins(&target_pins);
    let group = "auth-replication-subscribed";
    let output = "auth.output.subscribed";
    assert!(
        GroupRuntime::secure_experimental(&source, &target, group, "auth.input", output).is_err()
    );
    let source = source.with_dns_pins(&source_pins);
    let wrong_target = SecureClient::new(
        TlsConnection {
            brokers: "127.0.0.1:49094",
            ca_file: &ca,
            expected_cluster_id: "wrong-cluster",
        },
        Authentication::Sasl {
            mechanism: SaslMechanism::Plain,
            username_env: "MIRRORJAM_AUTH_USER",
            password_env: "MIRRORJAM_AUTH_PASSWORD",
        },
    )
    .with_allowed_endpoints(&target_endpoints)
    .with_dns_pins(&target_pins);
    assert!(
        GroupRuntime::secure_experimental(&source, &wrong_target, group, "auth.input", output)
            .is_err()
    );
    let mut runtime =
        GroupRuntime::secure_experimental(&source, &target, group, "auth.input", output).unwrap();
    let deadline = Instant::now() + Duration::from_secs(60);
    while !runtime.step().unwrap() {
        assert!(Instant::now() < deadline);
    }
    runtime.revalidate().unwrap();
    assert_eq!(runtime.stats().delivered, 1);
    assert_eq!(runtime.stats().checkpointed, 1);
    assert_eq!(runtime.lag(Partition::new(0).unwrap()).unwrap(), Some(0));
    drop(runtime);
    let (mut verifier, _, _) = secure_source(
        &target,
        "auth-verifier",
        output,
        Partition::new(0).unwrap(),
        true,
    )
    .unwrap();
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        assert!(Instant::now() < deadline);
        if let Some(record) = verifier.next_record().unwrap() {
            assert_eq!(record.offset.get(), 0);
            assert_eq!(record.payload.as_deref(), Some(&b"auth-fixture"[..]));
            break;
        }
    }
}
