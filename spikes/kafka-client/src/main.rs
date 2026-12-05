use rdkafka::consumer::{CommitMode, Consumer, StreamConsumer};
use rdkafka::message::{Header, Headers, OwnedHeaders};
use rdkafka::producer::{FutureProducer, FutureRecord};
use rdkafka::{ClientConfig, Message};
use std::error::Error;
use std::time::Duration;

const SOURCE: &str = "localhost:19092";
const TARGET: &str = "localhost:29092";
const INPUT: &str = "spike.input";
const OUTPUT: &str = "spike.output";

fn producer(broker: &str) -> Result<FutureProducer, rdkafka::error::KafkaError> {
    ClientConfig::new()
        .set("bootstrap.servers", broker)
        .set("acks", "all")
        .set("enable.idempotence", "true")
        .set("message.timeout.ms", "10000")
        .create()
}

fn consumer(broker: &str, group: &str) -> Result<StreamConsumer, rdkafka::error::KafkaError> {
    ClientConfig::new()
        .set("bootstrap.servers", broker)
        .set("group.id", group)
        .set("enable.auto.commit", "false")
        .set("enable.auto.offset.store", "false")
        .set("auto.offset.reset", "earliest")
        .set("isolation.level", "read_committed")
        .create()
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let source_producer = producer(SOURCE)?;
    let target_producer = producer(TARGET)?;
    let source = consumer(SOURCE, "spike-source")?;
    let target = consumer(TARGET, "spike-verifier")?;
    source.subscribe(&[INPUT])?;
    target.subscribe(&[OUTPUT])?;

    let key = [0_u8, 255];
    let payload = [0_u8, 128, 255];
    let headers = OwnedHeaders::new()
        .insert(Header {
            key: "x",
            value: Some(&b"first"[..]),
        })
        .insert(Header {
            key: "x",
            value: None::<&[u8]>,
        });

    source_producer
        .send(
            FutureRecord::to(INPUT)
                .partition(0)
                .key(&key[..])
                .payload(&payload[..])
                .headers(headers),
            Duration::from_secs(5),
        )
        .await
        .map_err(|(error, _)| error)?;

    let record = tokio::time::timeout(Duration::from_secs(30), source.recv()).await??;
    let mut copied = OwnedHeaders::new();
    if let Some(headers) = record.headers() {
        for header in headers.iter() {
            copied = copied.insert(header);
        }
    }
    let mut outgoing = FutureRecord::<[u8], [u8]>::to(OUTPUT)
        .partition(record.partition())
        .headers(copied);
    if let Some(key) = record.key() {
        outgoing = outgoing.key(key);
    }
    if let Some(payload) = record.payload() {
        outgoing = outgoing.payload(payload);
    }
    if let Some(timestamp) = record.timestamp().to_millis() {
        outgoing = outgoing.timestamp(timestamp);
    }
    target_producer
        .send(outgoing, Duration::from_secs(5))
        .await
        .map_err(|(error, _)| error)?;
    source.commit_message(&record, CommitMode::Sync)?;

    let received = tokio::time::timeout(Duration::from_secs(30), target.recv()).await??;
    assert_eq!(received.key(), Some(&key[..]));
    assert_eq!(received.payload(), Some(&payload[..]));
    assert_eq!(received.partition(), 0);
    assert_eq!(received.timestamp(), record.timestamp());
    let headers = received.headers().ok_or("missing headers")?;
    assert_eq!(headers.count(), 2);
    assert_eq!(headers.get(0).key, "x");
    assert_eq!(headers.get(0).value, Some(&b"first"[..]));
    assert_eq!(headers.get(1).key, "x");
    assert_eq!(headers.get(1).value, None);
    println!("Synthetic binary record replicated and source commit succeeded");
    Ok(())
}
