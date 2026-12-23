//! Experimental group poll owner for isolated integration fixtures.
use crate::authentication::BoundTrust;
use crate::{KafkaSink, SecureClient, consumer_config};
use mirrorjam_core::{Partition, RecordOffset};
use mirrorjam_engine::ownership::Ownership;
use mirrorjam_engine::resilience::{Budget, Operation, durable_lag, record_bytes, retry_delay};
use mirrorjam_engine::{Header, PortError, Record, RecordSink};
use rdkafka::consumer::{BaseConsumer, CommitMode, Consumer, ConsumerContext, Rebalance};
use rdkafka::error::KafkaResult;
use rdkafka::message::{BorrowedMessage, Headers, OwnedMessage};
use rdkafka::producer::Producer;
use rdkafka::{ClientConfig, ClientContext, Message, Offset, TopicPartitionList};
use std::collections::VecDeque;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

#[derive(Default)]
struct CommitObservation {
    expected: Option<(String, i32, i64)>,
    result: Option<bool>,
}

impl CommitObservation {
    fn observe(&mut self, result: KafkaResult<()>, offsets: &TopicPartitionList) {
        if let Some((topic, partition, next)) = &self.expected {
            let matched = offsets.count() == 1
                && offsets
                    .find_partition(topic, *partition)
                    .is_some_and(|entry| {
                        entry.offset() == Offset::Offset(*next) && entry.error().is_ok()
                    });
            self.result = Some(result.is_ok() && matched);
        }
    }
}

#[derive(Default)]
struct Context {
    revision: AtomicU64,
    commit: Mutex<CommitObservation>,
}

impl ClientContext for Context {}

impl ConsumerContext for Context {
    fn commit_callback(&self, result: KafkaResult<()>, offsets: &TopicPartitionList) {
        if let Ok(mut observation) = self.commit.lock() {
            observation.observe(result, offsets);
        }
    }

    fn pre_rebalance(&self, _consumer: &BaseConsumer<Self>, _rebalance: &Rebalance<'_>) {
        self.revision.fetch_add(1, Ordering::SeqCst);
    }
}

// Polling for a commit callback can also return data. Keep that data in a
// bounded FIFO, never deliver it until the previous checkpoint is confirmed.
// Pause only at the high watermark; reserve headroom for already queued data.
const PENDING_MAX_RECORDS: usize = 64;
const PENDING_MAX_BYTES: usize = 8 * 1024 * 1024;

#[derive(Default)]
struct PendingRecords {
    records: VecDeque<(OwnedMessage, usize)>,
    bytes: usize,
    paused: bool,
}

impl PendingRecords {
    fn push(&mut self, message: &BorrowedMessage<'_>) -> Result<(), PortError> {
        self.stage(message_bytes(message)?, || message.detach())
    }

    fn stage(
        &mut self,
        bytes: usize,
        detach: impl FnOnce() -> OwnedMessage,
    ) -> Result<(), PortError> {
        let total = self.bytes.checked_add(bytes).ok_or(PortError::Ambiguous)?;
        if self.records.len() >= PENDING_MAX_RECORDS || total > PENDING_MAX_BYTES {
            return Err(PortError::Ambiguous);
        }
        self.records.push_back((detach(), bytes));
        self.bytes = total;
        Ok(())
    }

    fn pop(&mut self) -> Option<OwnedMessage> {
        self.records.pop_front().map(|(message, bytes)| {
            self.bytes -= bytes;
            message
        })
    }

    fn high_watermark(&self) -> bool {
        self.records.len() >= PENDING_MAX_RECORDS / 2 || self.bytes >= PENDING_MAX_BYTES / 2
    }

    fn low_watermark(&self) -> bool {
        self.records.len() <= PENDING_MAX_RECORDS / 4 && self.bytes <= PENDING_MAX_BYTES / 4
    }
}

fn message_bytes(message: &impl Message) -> Result<usize, PortError> {
    record_bytes(
        message.key().map_or(0, <[u8]>::len),
        message.payload().map_or(0, <[u8]>::len),
        message.headers().into_iter().flat_map(|headers| {
            headers
                .iter()
                .map(|header| (header.key.len(), header.value.map_or(0, <[u8]>::len)))
        }),
    )
}

/// One synchronous poll owner, one record globally in flight in this slice.
/// No production remote runtime or parallel worker dispatch.
pub struct GroupRuntime {
    consumer: BaseConsumer<Context>,
    sink: KafkaSink,
    source_trust: Option<BoundTrust>,
    topic: String,
    ownership: Ownership,
    revision: Option<u64>,
    halted: bool,
    budget: Budget,
    pending: PendingRecords,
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
        let consumer = group_consumer(consumer_config(source, group))?;
        let sink = KafkaSink::new(target, output)?;
        Self::assemble(consumer, sink, None, input, output)
    }

    /// Authenticated integration adapter only. External socket-level egress
    /// enforcement is an operator prerequisite, not provided by this method.
    /// Both groups require explicitly initialized durable source offsets.
    pub fn secure_experimental(
        source: &SecureClient<'_>,
        target: &SecureClient<'_>,
        group: &str,
        input: &str,
        output: &str,
    ) -> Result<Self, PortError> {
        source.require_group_policy()?;
        target.require_group_policy()?;
        if source.cluster_id() == target.cluster_id() {
            return Err(PortError::Rejected);
        }
        let mut config = consumer_config(source.brokers(), group);
        source.apply(&mut config)?;
        let consumer = group_consumer(config)?;
        source.verify(consumer.client())?;
        let sink = KafkaSink::from_config(target.brokers(), output, Some(target))?;
        Self::assemble(consumer, sink, Some(source.bound_trust()), input, output)
    }

    fn assemble(
        consumer: BaseConsumer<Context>,
        sink: KafkaSink,
        source_trust: Option<BoundTrust>,
        input: &str,
        output: &str,
    ) -> Result<Self, PortError> {
        // Missing or expired durable positions never cause an automatic reset.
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
            source_trust,
            topic: input.into(),
            ownership: Ownership::default(),
            revision: None,
            halted: false,
            budget: Budget::new(4 * 1024 * 1024, 1)?,
            pending: PendingRecords::default(),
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
            self.pending = PendingRecords::default();
        }
        result
    }

    /// Explicit same-client trust check. A failed check halts the entire flow.
    pub fn revalidate(&mut self) -> Result<(), PortError> {
        if self.halted {
            return Err(PortError::Rejected);
        }
        let result = self
            .source_trust
            .as_ref()
            .ok_or(PortError::Rejected)
            .and_then(|trust| trust.verify(self.consumer.client()))
            .and_then(|()| self.sink.revalidate());
        if result.is_err() {
            self.halted = true;
            self.ownership.revoke();
        }
        result
    }

    fn replicate(&mut self) -> Result<bool, PortError> {
        if self.source_trust.is_some() {
            self.revalidate()?;
        }
        let message = if let Some(message) = self.pending.pop() {
            // The previous commit poll serviced group events. Never deliver
            // buffered data if that assignment has since been lost.
            if self.consumer.assignment_lost()
                || self.revision != Some(self.consumer.context().revision.load(Ordering::SeqCst))
            {
                return Err(PortError::Rejected);
            }
            Some(Ok(message))
        } else {
            self.consumer
                .poll(Duration::from_millis(250))
                .map(|result| result.map(|message| message.detach()))
        };
        let revision = self.consumer.context().revision.load(Ordering::SeqCst);
        if self.pending.paused && self.pending.low_watermark() {
            let assignment = self
                .consumer
                .assignment()
                .map_err(|_| PortError::Rejected)?;
            if self.consumer.assignment_lost() || self.revision != Some(revision) {
                return Err(PortError::Rejected);
            }
            self.consumer
                .resume(&assignment)
                .map_err(|_| PortError::Rejected)?;
            self.pending.paused = false;
        }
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
        let bytes = message_bytes(&message)?;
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
        if let Some(trust) = &self.source_trust {
            trust.verify(self.consumer.client())?;
        }
        if self.consumer.assignment_lost()
            || self.consumer.context().revision.load(Ordering::SeqCst) != revision
        {
            return Err(PortError::Rejected);
        }
        self.ownership.delivered(ticket)?;
        self.ownership.commit(ticket, |partition, next| {
            bounded_commit(
                &self.consumer,
                &self.topic,
                partition,
                next,
                revision,
                &mut self.pending,
            )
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
        let deadline = Instant::now() + Duration::from_secs(30);
        let offsets = self
            .consumer
            .committed_offsets(assignment.clone(), remaining(deadline)?)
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
                .fetch_watermarks(&self.topic, partition.get(), remaining(deadline)?)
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

// One outstanding commit; after ambiguity the caller permanently halts this owner.
// Poll for the callback without pausing/resuming each record. Any data returned
// is retained in the bounded FIFO; overflow halts rather than losing records.
fn bounded_commit(
    consumer: &BaseConsumer<Context>,
    topic: &str,
    partition: Partition,
    next: i64,
    revision: u64,
    pending: &mut PendingRecords,
) -> Result<(), PortError> {
    let deadline = Instant::now() + Duration::from_secs(10);
    let current = || {
        !consumer.assignment_lost()
            && consumer.context().revision.load(Ordering::SeqCst) == revision
    };
    let assignment = consumer.assignment().map_err(|_| PortError::Ambiguous)?;
    if !current()
        || assignment.count() > 256
        || assignment.find_partition(topic, partition.get()).is_none()
    {
        return Err(PortError::Ambiguous);
    }
    let mut offsets = TopicPartitionList::new();
    offsets
        .add_partition_offset(topic, partition.get(), Offset::Offset(next))
        .map_err(|_| PortError::Rejected)?;
    let state = &consumer.context().commit;
    {
        let mut observation = state.lock().map_err(|_| PortError::Ambiguous)?;
        *observation = CommitObservation {
            expected: Some((topic.into(), partition.get(), next)),
            result: None,
        };
    }
    let result = (|| {
        if !current() {
            return Err(PortError::Ambiguous);
        }
        consumer
            .commit(&offsets, CommitMode::Async)
            .map_err(|_| PortError::Ambiguous)?;
        loop {
            if !current() || Instant::now() >= deadline {
                return Err(PortError::Ambiguous);
            }
            if let Some(message) = consumer.poll(Duration::from_millis(10)) {
                let message = message.map_err(|_| PortError::Ambiguous)?;
                if message.topic() != topic
                    || message.offset() < 0
                    || assignment
                        .find_partition(topic, message.partition())
                        .is_none()
                    || (message.partition() == partition.get() && message.offset() < next)
                {
                    return Err(PortError::Ambiguous);
                }
                pending.push(&message).map_err(|_| PortError::Ambiguous)?;
                if !pending.paused && pending.high_watermark() {
                    consumer
                        .pause(&assignment)
                        .map_err(|_| PortError::Ambiguous)?;
                    pending.paused = true;
                }
            }
            if !current() || Instant::now() >= deadline {
                return Err(PortError::Ambiguous);
            }
            match state.lock().map_err(|_| PortError::Ambiguous)?.result {
                Some(true) => break,
                Some(false) => return Err(PortError::Ambiguous),
                None => {}
            }
        }
        if !current() || Instant::now() >= deadline {
            return Err(PortError::Ambiguous);
        }
        Ok(())
    })();
    *state.lock().map_err(|_| PortError::Ambiguous)? = CommitObservation::default();
    result
}

fn group_consumer(mut config: ClientConfig) -> Result<BaseConsumer<Context>, PortError> {
    config
        .set("partition.assignment.strategy", "range")
        .set("max.poll.interval.ms", "300000")
        .set("queued.max.messages.kbytes", "16384")
        .set("queued.min.messages", "1")
        .set("fetch.max.bytes", "8388608")
        .set("max.partition.fetch.bytes", "4194304");
    config
        .create_with_context(Context::default())
        .map_err(|_| PortError::Rejected)
}

fn remaining(deadline: Instant) -> Result<Duration, PortError> {
    deadline
        .checked_duration_since(Instant::now())
        .filter(|duration| !duration.is_zero())
        .map(|duration| duration.min(Duration::from_secs(5)))
        .ok_or(PortError::Unavailable)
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

#[cfg(test)]
mod tests {
    use super::*;
    use rdkafka::message::Timestamp;

    fn message(offset: i64) -> OwnedMessage {
        OwnedMessage::new(
            Some(vec![1]),
            None,
            "test".into(),
            Timestamp::NotAvailable,
            0,
            offset,
            None,
        )
    }

    #[test]
    fn pending_records_preserve_fifo_and_watermarks() {
        let mut pending = PendingRecords::default();
        for offset in 0..PENDING_MAX_RECORDS {
            pending.stage(1, || message(offset as i64)).unwrap();
        }
        assert!(pending.high_watermark());
        assert!(
            pending
                .stage(1, || panic!("must not copy overflow"))
                .is_err()
        );
        for offset in 0..PENDING_MAX_RECORDS {
            assert_eq!(pending.pop().unwrap().offset(), offset as i64);
        }
        assert!(pending.low_watermark());
        assert_eq!(pending.bytes, 0);
        assert!(pending.pop().is_none());
    }

    #[test]
    fn pending_records_reject_byte_overflow_before_copying() {
        let mut pending = PendingRecords::default();
        pending.stage(PENDING_MAX_BYTES, || message(0)).unwrap();
        assert!(pending.high_watermark());
        assert!(
            pending
                .stage(1, || panic!("must not copy overflow"))
                .is_err()
        );
        assert_eq!(pending.pop().unwrap().offset(), 0);
        assert!(pending.low_watermark());
        assert_eq!(pending.bytes, 0);
    }
}
