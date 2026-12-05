use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::producer::{FutureProducer, FutureRecord};
use rdkafka::{ClientConfig, Message};
use std::error::Error;
use std::time::Duration;

const TOPIC: &str = "security.input";

fn config(ca: &str, password: &str) -> ClientConfig {
    let mut c = ClientConfig::new();
    c.set("bootstrap.servers", "127.0.0.1:39094")
        .set("broker.address.family", "v4")
        .set("security.protocol", "SASL_SSL")
        .set("sasl.mechanism", "SCRAM-SHA-256")
        .set("sasl.username", "mirrorjam-test")
        .set("sasl.password", password)
        .set("ssl.ca.location", ca)
        .set("enable.ssl.certificate.verification", "true")
        .set("ssl.endpoint.identification.algorithm", "https")
        .set("message.timeout.ms", "8000")
        .set("socket.timeout.ms", "5000")
        .set("log_level", "0");
    c
}

async fn send(p: &FutureProducer) -> bool {
    p.send(
        FutureRecord::to(TOPIC)
            .partition(0)
            .key("synthetic")
            .payload("security-smoke"),
        Duration::from_secs(2),
    )
    .await
    .is_ok()
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let password = std::env::var("MIRRORJAM_TEST_PASSWORD")?;
    let ca = std::env::var("MIRRORJAM_TEST_CA")?;
    let wrong_ca = std::env::var("MIRRORJAM_TEST_WRONG_CA")?;
    let p: FutureProducer = config(&ca, &password).create()?;
    assert!(send(&p).await, "trusted TLS/SCRAM publication failed");
    let wrong_password = format!("{password}-invalid");
    let invalid: FutureProducer = config(&ca, &wrong_password).create()?;
    assert!(!send(&invalid).await, "invalid password was accepted");
    drop(invalid);
    let untrusted: FutureProducer = config(&wrong_ca, &password).create()?;
    assert!(!send(&untrusted).await, "untrusted CA was accepted");
    drop(untrusted);
    assert!(
        send(&p).await,
        "positive control after negative tests failed"
    );

    let c: StreamConsumer = config(&ca, &password)
        .set("group.id", "security-verifier")
        .set("enable.auto.commit", "false")
        .set("enable.auto.offset.store", "false")
        .set("auto.offset.reset", "earliest")
        .create()?;
    c.subscribe(&[TOPIC])?;
    let (_, high) = c.fetch_watermarks(TOPIC, 0, Duration::from_secs(15))?;
    assert_eq!(high, 2, "unexpected accepted publication count");
    for offset in 0..2 {
        let record = tokio::time::timeout(Duration::from_secs(30), c.recv()).await??;
        assert_eq!(record.offset(), offset);
        assert_eq!(record.key(), Some(&b"synthetic"[..]));
        assert_eq!(record.payload(), Some(&b"security-smoke"[..]));
    }
    println!("SECURITY_VERIFIED: TLS/SCRAM accepted=2 negative_publications=0");
    Ok(())
}
