use mirrorjam_core::{Partition, RecordOffset};
use mirrorjam_engine::{Engine, Record, RecordSink, RecordSource, Step};
use mirrorjam_kafka::{KafkaSink, TlsConnection, tls_source};
use std::time::{Duration, Instant};

const SOURCE_ID: &str = "MkU3OEVBNTcwNTJENDM2Qk";
const TARGET_ID: &str = "NDU3OEVBNTcwNTJENDM2Qk";

#[test]
#[ignore = "requires disposable TLS brokers"]
fn tls_replication_and_negative_identity_checks() {
    let ca = std::env::var("MIRRORJAM_TEST_CA").unwrap();
    let wrong_ca = std::env::var("MIRRORJAM_TEST_WRONG_CA").unwrap();
    let source = TlsConnection {
        brokers: "127.0.0.1:39094",
        ca_file: &ca,
        expected_cluster_id: SOURCE_ID,
    };
    let target = TlsConnection {
        brokers: "127.0.0.1:49094",
        ca_file: &ca,
        expected_cluster_id: TARGET_ID,
    };
    let wrong_identity = TlsConnection {
        expected_cluster_id: SOURCE_ID,
        ..target
    };
    assert!(KafkaSink::tls(&wrong_identity, "tls.output").is_err());
    let wrong_trust = TlsConnection {
        ca_file: &wrong_ca,
        ..source
    };
    assert!(KafkaSink::tls(&wrong_trust, "tls.input").is_err());
    let wrong_hostname = TlsConnection {
        brokers: "localhost:39094",
        ..source
    };
    assert!(KafkaSink::tls(&wrong_hostname, "tls.input").is_err());

    let partition = Partition::new(0).unwrap();
    let mut seed = KafkaSink::tls(&source, "tls.input").unwrap();
    seed.deliver(&Record {
        partition,
        offset: RecordOffset::new(0).unwrap(),
        key: Some(vec![0, 255]),
        payload: Some(vec![128, 0]),
        headers: vec![],
        timestamp_ms: None,
    })
    .unwrap();
    let (input, checkpoint, start) =
        tls_source(&source, "tls-replication", "tls.input", partition, true).unwrap();
    assert_eq!(start.get(), 0);
    let sink = KafkaSink::tls(&target, "tls.output").unwrap();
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
    let (_, _, checkpoint) =
        tls_source(&source, "tls-replication", "tls.input", partition, true).unwrap();
    assert_eq!(checkpoint.get(), 1);
    let (mut verifier, _, _) =
        tls_source(&target, "tls-verifier", "tls.output", partition, true).unwrap();
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        assert!(Instant::now() < deadline);
        if let Some(record) = verifier.next_record().unwrap() {
            assert_eq!(record.partition, partition);
            assert_eq!(record.key, Some(vec![0, 255]));
            assert_eq!(record.payload, Some(vec![128, 0]));
            break;
        }
    }
}
