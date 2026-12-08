//! Sequential replication orchestration without broker or runtime dependencies.

pub mod lifecycle;
pub mod ownership;
pub mod resilience;

use mirrorjam_core::{Partition, RecordOffset};
use std::fmt;

pub struct Header {
    pub name: String,
    pub value: Option<Vec<u8>>,
}

/// Owned message data. None and an empty byte vector have distinct meanings.
pub struct Record {
    pub partition: Partition,
    pub offset: RecordOffset,
    pub key: Option<Vec<u8>>,
    pub payload: Option<Vec<u8>>,
    pub headers: Vec<Header>,
    pub timestamp_ms: Option<i64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PortError {
    Unavailable,
    Rejected,
    Ambiguous,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EngineError {
    Source(PortError),
    Delivery(PortError),
    Checkpoint(PortError),
    WrongPartition,
    NonMonotonicOffset,
    Halted,
}

impl fmt::Display for EngineError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Source(_) => "source read failed",
            Self::Delivery(_) => "target delivery not confirmed",
            Self::Checkpoint(_) => "source checkpoint not confirmed",
            Self::WrongPartition => "unexpected source partition",
            Self::NonMonotonicOffset => "nonmonotonic source offset",
            Self::Halted => "session halted; recover from durable checkpoint",
        })
    }
}

impl std::error::Error for EngineError {}

/// Bound to one source topic and one assigned partition.
/// None means no record available for this step, not permanent completion.
pub trait RecordSource {
    fn next_record(&mut self) -> Result<Option<Record>, PortError>;
}

/// Bound to the mapped target topic. Ok means confirmed broker delivery,
/// never mere admission to a producer queue.
pub trait RecordSink {
    fn deliver(&mut self, record: &Record) -> Result<(), PortError>;
}

/// Bound to the source consumer group and topic.
/// Implementations must confirm durable progress and reject stale ownership.
/// The interface alone does not establish distributed fencing.
pub trait CheckpointStore {
    fn commit(&mut self, partition: Partition, next_offset: i64) -> Result<(), PortError>;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Step {
    Idle,
    Committed { next_offset: i64 },
}

/// One sequential partition session. Any error permanently halts the session.
/// No buffered records, automatic retry, rebalance, or async runtime here.
pub struct Engine<S, T, C> {
    source: S,
    sink: T,
    checkpoints: C,
    partition: Partition,
    next_minimum: i64,
    halted: bool,
}

impl<S: RecordSource, T: RecordSink, C: CheckpointStore> Engine<S, T, C> {
    pub fn new(
        source: S,
        sink: T,
        checkpoints: C,
        partition: Partition,
        start: RecordOffset,
    ) -> Self {
        Self {
            source,
            sink,
            checkpoints,
            partition,
            next_minimum: start.get(),
            halted: false,
        }
    }

    pub fn step(&mut self) -> Result<Step, EngineError> {
        if self.halted {
            return Err(EngineError::Halted);
        }
        let result = self.replicate_one();
        if result.is_err() {
            self.halted = true;
        }
        result
    }

    fn replicate_one(&mut self) -> Result<Step, EngineError> {
        let Some(record) = self.source.next_record().map_err(EngineError::Source)? else {
            return Ok(Step::Idle);
        };
        if record.partition != self.partition {
            return Err(EngineError::WrongPartition);
        }
        if record.offset.get() < self.next_minimum {
            return Err(EngineError::NonMonotonicOffset);
        }

        self.sink.deliver(&record).map_err(EngineError::Delivery)?;
        let next_offset = record.offset.next_position();
        self.checkpoints
            .commit(record.partition, next_offset)
            .map_err(EngineError::Checkpoint)?;
        self.next_minimum = next_offset;
        Ok(Step::Committed { next_offset })
    }

    /// Recover adapter ownership after stopping the session.
    pub fn into_parts(self) -> (S, T, C) {
        (self.source, self.sink, self.checkpoints)
    }
}
