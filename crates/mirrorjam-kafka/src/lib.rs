//! Experimental, manually assigned single-partition adapters.
//! Not safe for competing instances of the same source group.

use mirrorjam_core::{Partition, RecordOffset};
use mirrorjam_engine::{CheckpointStore, Header, PortError, Record, RecordSink, RecordSource};
use rdkafka::consumer::{BaseConsumer, CommitMode, Consumer};
use rdkafka::message::{Header as KafkaHeader, Headers, OwnedHeaders};
use rdkafka::producer::{FutureProducer, FutureRecord, Producer};
use rdkafka::{ClientConfig, Message, Offset, TopicPartitionList};
use std::rc::Rc;
use std::time::Duration;
use tokio::runtime::{Builder, Runtime};

pub struct KafkaSource {
    consumer: Rc<BaseConsumer>,
    topic: String,
    partition: Partition,
}

pub struct KafkaCheckpoint {
    consumer: Rc<BaseConsumer>,
    topic: String,
    partition: Partition,
    next_minimum: i64,
}

pub struct KafkaSink {
    producer: FutureProducer,
    runtime: Runtime,
    topic: String,
}

fn consumer_config(brokers: &str, group: &str) -> ClientConfig {
    let mut config = ClientConfig::new();
    config
        .set("bootstrap.servers", brokers)
        .set("group.id", group)
        .set("allow.auto.create.topics", "false")
        .set("enable.auto.commit", "false")
        .set("enable.auto.offset.store", "false")
        .set("auto.offset.reset", "error")
        .set("isolation.level", "read_committed");
    config
}

/// Resolve only an existing partition; never reset a committed position outside
/// the retained range. Caller must still ensure exclusive group ownership.
pub fn resolve_start(
    brokers: &str,
    group: &str,
    topic: &str,
    partition: Partition,
    earliest: bool,
) -> Result<RecordOffset, PortError> {
    let consumer: BaseConsumer = consumer_config(brokers, group)
        .create()
        .map_err(|_| PortError::Rejected)?;
    let timeout = Duration::from_secs(15);
    let metadata = consumer
        .fetch_metadata(Some(topic), timeout)
        .map_err(|_| PortError::Unavailable)?;
    if !metadata.topics().iter().any(|entry| {
        entry.name() == topic
            && entry.error().is_none()
            && entry.partitions().len() == 1
            && entry.partitions()[0].id() == partition.get()
    }) {
        return Err(PortError::Rejected);
    }
    let (low, high) = consumer
        .fetch_watermarks(topic, partition.get(), timeout)
        .map_err(|_| PortError::Unavailable)?;
    let mut query = TopicPartitionList::new();
    query.add_partition(topic, partition.get());
    let offsets = consumer
        .committed_offsets(query, timeout)
        .map_err(|_| PortError::Unavailable)?;
    let committed = offsets
        .find_partition(topic, partition.get())
        .ok_or(PortError::Rejected)?;
    let position = match committed.offset() {
        Offset::Offset(value) => value,
        Offset::Invalid if earliest => low,
        Offset::Invalid => high,
        _ => return Err(PortError::Rejected),
    };
    if position < low || position > high {
        return Err(PortError::Rejected);
    }
    RecordOffset::new(position).map_err(|_| PortError::Rejected)
}

/// Experimental only: caller supplies verified explicit starting position and
/// ensures exclusive ownership. This does not join a consumer group or fence
/// other writers. No reset or automatic recovery is performed.
pub fn assigned_source(
    brokers: &str,
    group: &str,
    topic: &str,
    partition: Partition,
    start: RecordOffset,
) -> Result<(KafkaSource, KafkaCheckpoint), PortError> {
    let consumer: BaseConsumer = consumer_config(brokers, group)
        .create()
        .map_err(|_| PortError::Rejected)?;
    let mut assignment = TopicPartitionList::new();
    assignment
        .add_partition_offset(topic, partition.get(), Offset::Offset(start.get()))
        .map_err(|_| PortError::Rejected)?;
    consumer
        .assign(&assignment)
        .map_err(|_| PortError::Rejected)?;
    let consumer = Rc::new(consumer);
    Ok((
        KafkaSource {
            consumer: Rc::clone(&consumer),
            topic: topic.into(),
            partition,
        },
        KafkaCheckpoint {
            consumer,
            topic: topic.into(),
            partition,
            next_minimum: start.get(),
        },
    ))
}

impl RecordSource for KafkaSource {
    fn next_record(&mut self) -> Result<Option<Record>, PortError> {
        let Some(result) = self.consumer.poll(Duration::from_millis(250)) else {
            return Ok(None);
        };
        let message = result.map_err(|_| PortError::Unavailable)?;
        if message.topic() != self.topic || message.partition() != self.partition.get() {
            return Err(PortError::Rejected);
        }
        let offset = RecordOffset::new(message.offset()).map_err(|_| PortError::Rejected)?;
        let headers = message
            .headers()
            .map(|headers| {
                headers
                    .iter()
                    .map(|header| Header {
                        name: header.key.to_owned(),
                        value: header.value.map(<[u8]>::to_vec),
                    })
                    .collect()
            })
            .unwrap_or_default();
        Ok(Some(Record {
            partition: self.partition,
            offset,
            key: message.key().map(<[u8]>::to_vec),
            payload: message.payload().map(<[u8]>::to_vec),
            headers,
            timestamp_ms: message.timestamp().to_millis(),
        }))
    }
}

impl KafkaSink {
    pub fn verify_single_partition(&self) -> Result<(), PortError> {
        let metadata = self
            .producer
            .client()
            .fetch_metadata(Some(&self.topic), Duration::from_secs(15))
            .map_err(|_| PortError::Unavailable)?;
        if metadata.topics().iter().any(|entry| {
            entry.name() == self.topic
                && entry.error().is_none()
                && entry.partitions().len() == 1
                && entry.partitions()[0].id() == 0
        }) {
            Ok(())
        } else {
            Err(PortError::Rejected)
        }
    }

    /// Standalone blocking adapter; must not run inside an async executor.
    /// Plaintext test environments only in this slice.
    pub fn new(brokers: &str, topic: &str) -> Result<Self, PortError> {
        let producer = ClientConfig::new()
            .set("bootstrap.servers", brokers)
            .set("allow.auto.create.topics", "false")
            .set("acks", "all")
            .set("enable.idempotence", "true")
            .set("message.timeout.ms", "10000")
            .create()
            .map_err(|_| PortError::Rejected)?;
        let runtime = Builder::new_current_thread()
            .enable_time()
            .build()
            .map_err(|_| PortError::Unavailable)?;
        Ok(Self {
            producer,
            runtime,
            topic: topic.into(),
        })
    }
}

impl RecordSink for KafkaSink {
    fn deliver(&mut self, record: &Record) -> Result<(), PortError> {
        let mut headers = OwnedHeaders::new();
        for header in &record.headers {
            headers = headers.insert(KafkaHeader {
                key: &header.name,
                value: header.value.as_deref(),
            });
        }
        let mut outgoing = FutureRecord::<[u8], [u8]>::to(&self.topic)
            .partition(record.partition.get())
            .headers(headers);
        if let Some(key) = &record.key {
            outgoing = outgoing.key(key.as_slice());
        }
        if let Some(payload) = &record.payload {
            outgoing = outgoing.payload(payload.as_slice());
        }
        if let Some(timestamp) = record.timestamp_ms {
            outgoing = outgoing.timestamp(timestamp);
        }
        self.runtime
            .block_on(self.producer.send(outgoing, Duration::from_secs(5)))
            .map_err(|_| PortError::Ambiguous)?;
        Ok(())
    }
}

impl CheckpointStore for KafkaCheckpoint {
    fn commit(&mut self, partition: Partition, next_offset: i64) -> Result<(), PortError> {
        if partition != self.partition || next_offset <= self.next_minimum {
            return Err(PortError::Rejected);
        }
        let mut offsets = TopicPartitionList::new();
        offsets
            .add_partition_offset(&self.topic, partition.get(), Offset::Offset(next_offset))
            .map_err(|_| PortError::Rejected)?;
        self.consumer
            .commit(&offsets, CommitMode::Sync)
            .map_err(|_| PortError::Ambiguous)?;
        self.next_minimum = next_offset;
        Ok(())
    }
}
