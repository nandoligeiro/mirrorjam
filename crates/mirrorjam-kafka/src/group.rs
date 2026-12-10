//! Experimental group poll owner, restricted to disposable loopback brokers.
use crate::{KafkaSink, consumer_config};
use mirrorjam_core::{Partition, RecordOffset};
use mirrorjam_engine::ownership::Ownership;
use mirrorjam_engine::resilience::{Budget, Operation, durable_lag, record_bytes, retry_delay};
use mirrorjam_engine::{Header, PortError, Record, RecordSink};
use rdkafka::consumer::{BaseConsumer, CommitMode, Consumer, ConsumerContext, Rebalance};
use rdkafka::message::Headers;
use rdkafka::producer::Producer;
use rdkafka::{ClientContext, Message, Offset, TopicPartitionList};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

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
    stats: GroupStats,
}

/// Process-local, bounded-cardinality counters; no identifiers or payloads.
#[derive(Default, Clone, Copy)]
pub struct GroupStats {
    pub admitted: u64,
    pub rejected: u64,
    pub delivered: u64,
    pub checkpointed: u64,
    pub confirmation_micros: u64,
    pub admitted_bytes: u64,
}

impl GroupStats {
    pub fn metrics(self) -> String {
        format!(
            concat!(
                "# TYPE mirrorjam_group_admitted_total counter\nmirrorjam_group_admitted_total {}\n",
                "# TYPE mirrorjam_group_rejected_total counter\nmirrorjam_group_rejected_total {}\n",
                "# TYPE mirrorjam_group_delivered_total counter\nmirrorjam_group_delivered_total {}\n",
                "# TYPE mirrorjam_group_checkpointed_total counter\nmirrorjam_group_checkpointed_total {}\n",
                "# TYPE mirrorjam_group_confirmation_microseconds_total counter\nmirrorjam_group_confirmation_microseconds_total {}\n",
                "# TYPE mirrorjam_group_admitted_bytes_total counter\nmirrorjam_group_admitted_bytes_total {}\n"
            ),
            self.admitted,
            self.rejected,
            self.delivered,
            self.checkpointed,
            self.confirmation_micros,
            self.admitted_bytes
        )
    }
}

impl GroupRuntime {
    pub fn stats(&self) -> GroupStats {
        self.stats
    }

    /// Fixture-specific admission ceiling, with native queues unchanged.
    /// Must be set before polling; not a process RSS guarantee.
    pub fn with_record_limit(mut self, bytes: usize) -> Result<Self, PortError> {
        self.budget = Budget::new(bytes, 1)?;
        Ok(self)
    }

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
        let input_count = retry_read(|| partition_count(consumer.client(), input))?;
        let output_count = retry_read(|| partition_count(sink.producer.client(), output))?;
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
            stats: GroupStats::default(),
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
        let _lease = match self.budget.admit(bytes) {
            Ok(lease) => lease,
            Err(error) => {
                self.stats.rejected = self.stats.rejected.saturating_add(1);
                return Err(error);
            }
        };
        let ticket = self.ownership.admit(partition, offset)?;
        self.stats.admitted = self.stats.admitted.saturating_add(1);
        self.stats.admitted_bytes = self.stats.admitted_bytes.saturating_add(bytes as u64);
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
        let started = Instant::now();
        self.sink.deliver(&record)?;
        self.stats.delivered = self.stats.delivered.saturating_add(1);
        let elapsed = u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX);
        self.stats.confirmation_micros = self.stats.confirmation_micros.saturating_add(elapsed);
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
        self.stats.checkpointed = self.stats.checkpointed.saturating_add(1);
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

// Startup metadata only: no message admitted, no offset written.
// Never used for delivery or checkpoint operations.
fn retry_read<T>(mut read: impl FnMut() -> Result<T, PortError>) -> Result<T, PortError> {
    let mut attempt = 0;
    loop {
        match read() {
            Ok(value) => return Ok(value),
            Err(error) => {
                let entropy = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map_or(0, |value| u64::from(value.subsec_nanos()));
                let Some(delay) = retry_delay(Operation::ReadOnly, error, attempt, entropy) else {
                    return Err(error);
                };
                std::thread::sleep(delay);
                attempt += 1;
            }
        }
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
