use mirrorjam_core::{Partition, RecordOffset};
use mirrorjam_engine::{
    CheckpointStore, Engine, EngineError, Header, PortError, Record, RecordSink, RecordSource, Step,
};
use std::cell::RefCell;
use std::collections::VecDeque;
use std::rc::Rc;

type Events = Rc<RefCell<Vec<&'static str>>>;

struct Source {
    records: VecDeque<Record>,
    events: Events,
    fail: bool,
}

impl RecordSource for Source {
    fn next_record(&mut self) -> Result<Option<Record>, PortError> {
        self.events.borrow_mut().push("read");
        if self.fail {
            return Err(PortError::Unavailable);
        }
        Ok(self.records.pop_front())
    }
}

struct Sink {
    events: Events,
    fail: bool,
}

impl RecordSink for Sink {
    fn deliver(&mut self, record: &Record) -> Result<(), PortError> {
        self.events.borrow_mut().push("deliver");
        assert_eq!(record.key, Some(vec![0, 255]));
        assert_eq!(record.payload, None);
        assert_eq!(record.timestamp_ms, Some(123));
        assert_eq!(record.headers.len(), 2);
        assert_eq!(record.headers[0].name, record.headers[1].name);
        assert_eq!(record.headers[0].value, None);
        assert_eq!(record.headers[1].value, Some(vec![]));
        if self.fail {
            return Err(PortError::Ambiguous);
        }
        self.events.borrow_mut().push("ack");
        Ok(())
    }
}

struct Checkpoints {
    events: Events,
    positions: Vec<i64>,
    fail: bool,
}

impl CheckpointStore for Checkpoints {
    fn commit(&mut self, _partition: Partition, next_offset: i64) -> Result<(), PortError> {
        self.events.borrow_mut().push("commit");
        if self.fail {
            return Err(PortError::Ambiguous);
        }
        self.positions.push(next_offset);
        Ok(())
    }
}

fn record(partition: i32, offset: i64) -> Record {
    Record {
        partition: Partition::new(partition).unwrap(),
        offset: RecordOffset::new(offset).unwrap(),
        key: Some(vec![0, 255]),
        payload: None,
        headers: vec![
            Header {
                name: "duplicate".into(),
                value: None,
            },
            Header {
                name: "duplicate".into(),
                value: Some(vec![]),
            },
        ],
        timestamp_ms: Some(123),
    }
}

fn setup(records: Vec<Record>, events: &Events) -> Engine<Source, Sink, Checkpoints> {
    Engine::new(
        Source {
            records: records.into(),
            events: events.clone(),
            fail: false,
        },
        Sink {
            events: events.clone(),
            fail: false,
        },
        Checkpoints {
            events: events.clone(),
            positions: vec![],
            fail: false,
        },
        Partition::new(0).unwrap(),
        RecordOffset::new(0).unwrap(),
    )
}

#[test]
fn delivery_precedes_commit_and_offset_gaps_are_valid() {
    let events = Events::default();
    let mut engine = setup(vec![record(0, 3), record(0, 7)], &events);
    assert_eq!(engine.step(), Ok(Step::Committed { next_offset: 4 }));
    assert_eq!(engine.step(), Ok(Step::Committed { next_offset: 8 }));
    assert_eq!(engine.step(), Ok(Step::Idle));
    let (_, _, checkpoints) = engine.into_parts();
    assert_eq!(checkpoints.positions, vec![4, 8]);
    assert_eq!(
        *events.borrow(),
        vec![
            "read", "deliver", "ack", "commit", "read", "deliver", "ack", "commit", "read"
        ]
    );
}

#[test]
fn ambiguous_delivery_never_commits_and_halts_session() {
    let events = Events::default();
    let (source, mut sink, checkpoints) =
        setup(vec![record(0, 0), record(0, 1)], &events).into_parts();
    sink.fail = true;
    let mut engine = Engine::new(
        source,
        sink,
        checkpoints,
        Partition::new(0).unwrap(),
        RecordOffset::new(0).unwrap(),
    );
    assert_eq!(
        engine.step(),
        Err(EngineError::Delivery(PortError::Ambiguous))
    );
    assert_eq!(engine.step(), Err(EngineError::Halted));
    let (_, _, checkpoints) = engine.into_parts();
    assert!(checkpoints.positions.is_empty());
    assert_eq!(*events.borrow(), vec!["read", "deliver"]);
}

#[test]
fn ambiguous_commit_halts_after_ack_without_reading_next_record() {
    let events = Events::default();
    let (source, sink, mut checkpoints) =
        setup(vec![record(0, 0), record(0, 1)], &events).into_parts();
    checkpoints.fail = true;
    let mut engine = Engine::new(
        source,
        sink,
        checkpoints,
        Partition::new(0).unwrap(),
        RecordOffset::new(0).unwrap(),
    );
    assert_eq!(
        engine.step(),
        Err(EngineError::Checkpoint(PortError::Ambiguous))
    );
    assert_eq!(engine.step(), Err(EngineError::Halted));
    assert_eq!(*events.borrow(), vec!["read", "deliver", "ack", "commit"]);
}

#[test]
fn unexpected_partition_never_delivers() {
    let events = Events::default();
    let mut engine = setup(vec![record(1, 0)], &events);
    assert_eq!(engine.step(), Err(EngineError::WrongPartition));
    assert_eq!(*events.borrow(), vec!["read"]);
}

#[test]
fn duplicate_offset_never_delivers_twice_in_same_session() {
    let events = Events::default();
    let mut engine = setup(vec![record(0, 3), record(0, 3)], &events);
    assert_eq!(engine.step(), Ok(Step::Committed { next_offset: 4 }));
    assert_eq!(engine.step(), Err(EngineError::NonMonotonicOffset));
    assert_eq!(
        *events.borrow(),
        vec!["read", "deliver", "ack", "commit", "read"]
    );
}

#[test]
fn source_error_halts_without_delivery_or_commit() {
    let events = Events::default();
    let (mut source, sink, checkpoints) = setup(vec![], &events).into_parts();
    source.fail = true;
    let mut engine = Engine::new(
        source,
        sink,
        checkpoints,
        Partition::new(0).unwrap(),
        RecordOffset::new(0).unwrap(),
    );
    assert_eq!(
        engine.step(),
        Err(EngineError::Source(PortError::Unavailable))
    );
    assert_eq!(engine.step(), Err(EngineError::Halted));
    assert_eq!(*events.borrow(), vec!["read"]);
}
