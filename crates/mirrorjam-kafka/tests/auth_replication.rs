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
