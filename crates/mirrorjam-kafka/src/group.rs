//! Experimental group poll owner, restricted to disposable loopback brokers.
use crate::{KafkaSink, consumer_config};
use mirrorjam_core::{Partition, RecordOffset};
use mirrorjam_engine::ownership::Ownership;
use mirrorjam_engine::resilience::{Budget, durable_lag, record_bytes};
use mirrorjam_engine::{Header, PortError, Record, RecordSink};
use rdkafka::consumer::{BaseConsumer, CommitMode, Consumer, ConsumerContext, Rebalance};
use rdkafka::message::Headers;
use rdkafka::producer::Producer;
use rdkafka::{ClientContext, Message, Offset, TopicPartitionList};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

#[derive(Default)]
struct Context {
    revision: AtomicU64,
}

impl ClientContext for Context {}

impl ConsumerContext for Context {
    fn pre_rebalance(&self, _consumer: &BaseConsumer<Self>, _rebalance: &Rebalance<'_>) {
        self.revision.fetch_add(1, Ordering::SeqCst);
    }
}

/// One synchronous poll owner, one record globally in flight in this slice.
/// No remote runtime or parallel worker dispatch.
pub struct GroupRuntime {
    consumer: BaseConsumer<Context>,
    sink: KafkaSink,
    topic: String,
    ownership: Ownership,
    revision: Option<u64>,
    halted: bool,
    budget: Budget,
}

impl GroupRuntime {
    pub fn local(
        source: &str,
        target: &str,
        group: &str,
        input: &str,
        output: &str,
    ) -> Result<Self, PortError> {
        if source == target || !loopback(source) || !loopback(target) {
            return Err(PortError::Rejected);
        }
        let mut config = consumer_config(source, group);
        config
            .set("partition.assignment.strategy", "range")
            .set("max.poll.interval.ms", "300000")
            .set("queued.max.messages.kbytes", "16384")
            .set("queued.min.messages", "1")
            .set("fetch.max.bytes", "8388608")
            .set("max.partition.fetch.bytes", "4194304");
        let consumer: BaseConsumer<Context> = config
            .create_with_context(Context::default())
            .map_err(|_| PortError::Rejected)?;
        // The caller must initialize all source partition checkpoints explicitly.
        // No automatic reset when offsets are missing or expired.
        let sink = KafkaSink::new(target, output)?;
        let input_count = partition_count(consumer.client(), input)?;
        let output_count = partition_count(sink.producer.client(), output)?;
        if input_count != output_count {
            return Err(PortError::Rejected);
        }
        consumer
            .subscribe(&[input])
            .map_err(|_| PortError::Rejected)?;
        Ok(Self {
            consumer,
            sink,
            topic: input.into(),
            ownership: Ownership::default(),
            revision: None,
            halted: false,
            budget: Budget::new(4 * 1024 * 1024, 1)?,
        })
    }

    /// Current native assignment size, for bounded fixture coordination.
    pub fn assigned_partitions(&self) -> Result<usize, PortError> {
        self.consumer
            .assignment()
            .map(|assignment| assignment.count())
            .map_err(|_| PortError::Unavailable)
    }

    /// Read-only offset-distance sample. Not a count of eligible records.
    /// Missing or invalid checkpoints are unknown, never zero.
    pub fn lag(&self, partition: Partition) -> Result<Option<u64>, PortError> {
        let timeout = Duration::from_secs(5);
        let mut query = TopicPartitionList::new();
        query.add_partition(&self.topic, partition.get());
        let offsets = self
            .consumer
            .committed_offsets(query, timeout)
            .map_err(|_| PortError::Unavailable)?;
        let committed = offsets
            .find_partition(&self.topic, partition.get())
            .ok_or(PortError::Rejected)?;
        let position = match committed.offset() {
            Offset::Offset(value) => Some(value),
            _ => None,
        };
        let (low, high) = self
            .consumer
            .fetch_watermarks(&self.topic, partition.get(), timeout)
            .map_err(|_| PortError::Unavailable)?;
        Ok(durable_lag(low, high, position))
    }

    pub fn step(&mut self) -> Result<bool, PortError> {
        if self.halted {
            return Err(PortError::Rejected);
        }
        let result = self.replicate();
        if result.is_err() {
            self.halted = true;
            self.ownership.revoke();
        }
        result
    }

    fn replicate(&mut self) -> Result<bool, PortError> {
        let message = self.consumer.poll(Duration::from_millis(250));
        let revision = self.consumer.context().revision.load(Ordering::SeqCst);
        if self.revision != Some(revision) {
            self.ownership.revoke();
            let assignment = self
                .consumer
                .assignment()
                .map_err(|_| PortError::Unavailable)?;
            let positions = self.resolve(&assignment)?;
            self.ownership.assign(&positions)?;
            self.revision = Some(revision);
        }
        let Some(message) = message else {
            return Ok(false);
        };
        let message = message.map_err(|_| PortError::Unavailable)?;
        if message.topic() != self.topic {
            return Err(PortError::Rejected);
        }
        let partition = Partition::new(message.partition()).map_err(|_| PortError::Rejected)?;
        let offset = RecordOffset::new(message.offset()).map_err(|_| PortError::Rejected)?;
        let bytes = record_bytes(
            message.key().map_or(0, <[u8]>::len),
            message.payload().map_or(0, <[u8]>::len),
            message.headers().into_iter().flat_map(|headers| {
                headers
                    .iter()
                    .map(|header| (header.key.len(), header.value.map_or(0, <[u8]>::len)))
            }),
        )?;
        let _lease = self.budget.admit(bytes)?;
        let ticket = self.ownership.admit(partition, offset)?;
        let record = Record {
            partition,
            offset,
            key: message.key().map(<[u8]>::to_vec),
            payload: message.payload().map(<[u8]>::to_vec),
            headers: message
                .headers()
                .map(|headers| {
                    headers
                        .iter()
                        .map(|header| Header {
                            name: header.key.into(),
                            value: header.value.map(<[u8]>::to_vec),
                        })
                        .collect()
                })
                .unwrap_or_default(),
            timestamp_ms: message.timestamp().to_millis(),
        };
        drop(message);
        self.sink.deliver(&record)?;
        if self.consumer.assignment_lost()
            || self.consumer.context().revision.load(Ordering::SeqCst) != revision
        {
            return Err(PortError::Rejected);
        }
        self.ownership.delivered(ticket)?;
        self.ownership.commit(ticket, |partition, next| {
            let mut offsets = TopicPartitionList::new();
            offsets
                .add_partition_offset(&self.topic, partition.get(), Offset::Offset(next))
                .map_err(|_| PortError::Rejected)?;
            self.consumer
                .commit(&offsets, CommitMode::Sync)
                .map_err(|_| PortError::Ambiguous)
        })?;
        Ok(true)
    }

    fn resolve(
        &self,
        assignment: &TopicPartitionList,
    ) -> Result<Vec<(Partition, RecordOffset)>, PortError> {
        if assignment.count() > 256 {
            return Err(PortError::Rejected);
        }
        if assignment.count() == 0 {
            return Ok(Vec::new());
        }
        let timeout = Duration::from_secs(5);
        let offsets = self
            .consumer
            .committed_offsets(assignment.clone(), timeout)
            .map_err(|_| PortError::Unavailable)?;
        let mut positions = Vec::new();
        for entry in assignment.elements() {
            if entry.topic() != self.topic {
                return Err(PortError::Rejected);
            }
            let partition = Partition::new(entry.partition()).map_err(|_| PortError::Rejected)?;
            let committed = offsets
                .find_partition(&self.topic, partition.get())
                .ok_or(PortError::Rejected)?;
            let Offset::Offset(offset) = committed.offset() else {
                return Err(PortError::Rejected);
            };
            let (low, high) = self
                .consumer
                .fetch_watermarks(&self.topic, partition.get(), timeout)
                .map_err(|_| PortError::Unavailable)?;
            if offset < low || offset > high {
                return Err(PortError::Rejected);
            }
            positions.push((
                partition,
                RecordOffset::new(offset).map_err(|_| PortError::Rejected)?,
            ));
        }
        Ok(positions)
    }
}

fn loopback(endpoint: &str) -> bool {
    endpoint
        .parse::<std::net::SocketAddrV4>()
        .is_ok_and(|address| *address.ip() == std::net::Ipv4Addr::LOCALHOST && address.port() != 0)
}

fn partition_count<C: ClientContext>(
    client: &rdkafka::client::Client<C>,
    topic: &str,
) -> Result<usize, PortError> {
    let metadata = client
        .fetch_metadata(Some(topic), Duration::from_secs(5))
        .map_err(|_| PortError::Unavailable)?;
    let entry = metadata
        .topics()
        .iter()
        .find(|entry| entry.name() == topic && entry.error().is_none())
        .ok_or(PortError::Rejected)?;
    let count = entry.partitions().len();
    if count == 0 || count > 256 {
        return Err(PortError::Rejected);
    }
    Ok(count)
}
