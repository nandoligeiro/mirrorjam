use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::{ClientConfig, TopicPartitionList};
use std::collections::BTreeSet;
use std::error::Error;
use std::time::Duration;
use tokio::time::{Instant, sleep};

const SOURCE: &str = "127.0.0.1:19092";
const TOPIC: &str = "rebalance.input";

fn consumer() -> Result<StreamConsumer, rdkafka::error::KafkaError> {
    ClientConfig::new()
        .set("bootstrap.servers", SOURCE)
        .set("broker.address.family", "v4")
        .set("group.id", "rebalance-spike")
        .set("partition.assignment.strategy", "range")
        .set("enable.auto.commit", "false")
        .set("enable.auto.offset.store", "false")
        .set("auto.offset.reset", "earliest")
        .set("session.timeout.ms", "10000")
        .create()
}

fn partitions(list: &TopicPartitionList) -> BTreeSet<i32> {
    list.elements()
        .iter()
        .filter(|element| element.topic() == TOPIC)
        .map(|element| element.partition())
        .collect()
}

async fn wait_for(
    a: &StreamConsumer,
    b: Option<&StreamConsumer>,
) -> Result<(), Box<dyn Error>> {
    let deadline = Instant::now() + Duration::from_secs(90);
    let expected: BTreeSet<i32> = (0..4).collect();
    loop {
        let first = partitions(&a.assignment()?);
        let ready = if let Some(other) = b {
            let second = partitions(&other.assignment()?);
            first.len() == 2
                && second.len() == 2
                && first.is_disjoint(&second)
                && first.union(&second).copied().collect::<BTreeSet<_>>() == expected
        } else {
            first == expected
        };
        if ready {
            println!("Assignment verified: {first:?}");
            return Ok(());
        }
        if Instant::now() >= deadline {
            return Err(format!("assignment deadline exceeded: {first:?}").into());
        }
        // Poll both clients without blocking either member or consuming real data.
        let _ = tokio::time::timeout(Duration::from_millis(100), a.recv()).await;
        if let Some(other) = b {
            let _ = tokio::time::timeout(Duration::from_millis(100), other.recv()).await;
        }
        sleep(Duration::from_millis(100)).await;
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let a = consumer()?;
    a.subscribe(&[TOPIC])?;
    wait_for(&a, None).await?;
    let b = consumer()?;
    b.subscribe(&[TOPIC])?;
    wait_for(&a, Some(&b)).await?;
    b.unsubscribe();
    drop(b);
    wait_for(&a, None).await?;
    println!("REBALANCE_VERIFIED: 4 -> 2+2 -> 4");
    Ok(())
}
