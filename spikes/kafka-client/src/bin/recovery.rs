use rdkafka::consumer::{CommitMode, Consumer, StreamConsumer};
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::message::BorrowedMessage;
use rdkafka::producer::{FutureProducer, FutureRecord};
use rdkafka::{ClientConfig, Message, Offset, TopicPartitionList};
use std::collections::BTreeMap;
use std::error::Error;
use std::io::Write;
use std::time::Duration;

const SOURCE: &str = "127.0.0.1:19092";
const TARGET: &str = "127.0.0.1:29092";
const INPUT: &str = "recovery.input";
const OUTPUT: &str = "recovery.output";
const GROUP: &str = "recovery-worker";
const COUNT: i64 = 8;

fn producer(broker: &str) -> Result<FutureProducer, KafkaError> {
    ClientConfig::new()
        .set("bootstrap.servers", broker)
        .set("broker.address.family", "v4")
        .set("acks", "all")
        .set("enable.idempotence", "true")
        .set("message.timeout.ms", "10000")
        .create()
}

fn consumer(broker: &str, group: &str) -> Result<StreamConsumer, KafkaError> {
    ClientConfig::new()
        .set("bootstrap.servers", broker)
        .set("broker.address.family", "v4")
        .set("group.id", group)
        .set("enable.auto.commit", "false")
        .set("enable.auto.offset.store", "false")
        .set("auto.offset.reset", "earliest")
        .set("isolation.level", "read_committed")
        .create()
}

async fn receive(consumer: &StreamConsumer) -> Result<BorrowedMessage<'_>, Box<dyn Error>> {
    let result = tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            match consumer.recv().await {
                Ok(record) => return Ok(record),
                Err(KafkaError::MessageConsumption(
                    RDKafkaErrorCode::BrokerTransportFailure | RDKafkaErrorCode::AllBrokersDown,
                )) => {
                    tokio::time::sleep(Duration::from_millis(250)).await;
                }
                Err(error) => return Err(error),
            }
        }
    })
    .await??;
    Ok(result)
}

fn checkpoint(c: &StreamConsumer) -> Result<Offset, Box<dyn Error>> {
    let mut partitions = TopicPartitionList::new();
    partitions.add_partition(INPUT, 0);
    let committed = c.committed_offsets(partitions, Duration::from_secs(15))?;
    Ok(committed
        .find_partition(INPUT, 0)
        .ok_or("checkpoint partition missing")?
        .offset())
}

async fn publish(p: &FutureProducer, topic: &str, id: i64) -> Result<(), KafkaError> {
    let bytes = id.to_be_bytes();
    p.send(
        FutureRecord::to(topic)
            .partition(0)
            .key(&bytes[..])
            .payload(&bytes[..]),
        Duration::from_secs(5),
    )
    .await
    .map(|_| ())
    .map_err(|(error, _)| error)
}

fn id(record: &BorrowedMessage<'_>) -> Result<i64, Box<dyn Error>> {
    let payload = record.payload().ok_or("missing synthetic payload")?;
    let bytes: [u8; 8] = payload.try_into()?;
    if record.key() != Some(payload) || record.partition() != 0 {
        return Err("synthetic record key or partition mismatch".into());
    }
    Ok(i64::from_be_bytes(bytes))
}

async fn seed() -> Result<(), Box<dyn Error>> {
    let p = producer(SOURCE)?;
    for n in 0..COUNT {
        publish(&p, INPUT, n).await?;
    }
    Ok(())
}

async fn worker(mode: &str) -> Result<(), Box<dyn Error>> {
    let c = consumer(SOURCE, GROUP)?;
    let p = producer(TARGET)?;
    c.subscribe(&[INPUT])?;
    let initial = if mode == "resume" { 1 } else { 0 };
    for expected in initial..COUNT {
        let record = receive(&c).await?;
        assert_eq!(id(&record)?, expected);
        assert_eq!(record.offset(), expected);
        if mode == "outage" {
            let before = checkpoint(&c)?;
            assert_eq!(before, Offset::Invalid);
            // Failure must originate from the producer; no source commit is attempted.
            match publish(&p, OUTPUT, expected).await {
                Err(KafkaError::MessageProduction(RDKafkaErrorCode::MessageTimedOut)) => {}
                Err(error) => return Err(format!("unexpected producer error: {error}").into()),
                Ok(()) => return Err("target unexpectedly accepted a record during outage".into()),
            }
            assert_eq!(checkpoint(&c)?, before);
            println!("OUTAGE_NO_COMMIT");
            return Ok(());
        }
        publish(&p, OUTPUT, expected).await?;
        if mode == "crash" && expected == 1 {
            assert_eq!(checkpoint(&c)?, Offset::Offset(1));
            println!("ACK_BEFORE_COMMIT");
            std::io::stdout().flush()?;
            // The shell harness sends SIGKILL to this process, not a graceful exit.
            std::future::pending::<()>().await;
        }
        c.commit_message(&record, CommitMode::Sync)?;
        assert_eq!(checkpoint(&c)?, Offset::Offset(expected + 1));
    }
    Ok(())
}

async fn verify() -> Result<(), Box<dyn Error>> {
    let c = consumer(TARGET, "recovery-verifier")?;
    let (_, high) = c.fetch_watermarks(OUTPUT, 0, Duration::from_secs(15))?;
    assert_eq!(high, COUNT + 1, "unexpected target record count");
    let mut assignment = TopicPartitionList::new();
    assignment.add_partition_offset(OUTPUT, 0, Offset::Beginning)?;
    c.assign(&assignment)?;
    let mut counts = BTreeMap::new();
    let mut sequence = Vec::new();
    for expected_offset in 0..high {
        let record = receive(&c).await?;
        assert_eq!(record.offset(), expected_offset);
        let n = id(&record)?;
        *counts.entry(n).or_insert(0) += 1;
        sequence.push(n);
    }
    let expected: Vec<i64> = std::iter::once(0)
        .chain(std::iter::once(1))
        .chain(1..COUNT)
        .collect();
    assert_eq!(sequence, expected);
    for n in 0..COUNT {
        assert_eq!(counts.get(&n), Some(&(if n == 1 { 2 } else { 1 })));
    }
    assert_eq!(counts.len(), COUNT as usize);
    let source = consumer(SOURCE, GROUP)?;
    assert_eq!(checkpoint(&source)?, Offset::Offset(COUNT));
    println!("RECOVERY_VERIFIED: missing=0 duplicates=1 checkpoint={COUNT}");
    Ok(())
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    match std::env::args().nth(1).as_deref() {
        Some("seed") => seed().await,
        Some("outage") => worker("outage").await,
        Some("crash") => worker("crash").await,
        Some("resume") => worker("resume").await,
        Some("verify") => verify().await,
        _ => Err("expected seed, outage, crash, resume or verify".into()),
    }
}
