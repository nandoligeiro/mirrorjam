use mirrorjam_core::{Partition, RecordOffset};
use mirrorjam_engine::{Engine, Header, Record, RecordSink, RecordSource, Step};
use mirrorjam_kafka::{KafkaSink, assigned_source};
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::{ClientConfig, Offset, TopicPartitionList};
use std::time::{Duration, Instant};

const SOURCE: &str = "127.0.0.1:19092";
const TARGET: &str = "127.0.0.1:29092";
const INPUT: &str = "mirrorjam.input";
const OUTPUT: &str = "mirrorjam.output";
const GROUP: &str = "mirrorjam-e2e";

fn record(partition: Partition, offset: i64, payload: Option<Vec<u8>>) -> Record {
    Record {
        partition,
        offset: RecordOffset::new(offset).unwrap(),
        key: Some(vec![0, 255]),
        payload,
        headers: vec![
            Header {
                name: "x".into(),
                value: Some(vec![]),
            },
            Header {
                name: "x".into(),
                value: None,
            },
        ],
        timestamp_ms: Some(1_700_000_000_000 + offset),
    }
}

fn checkpoint(partition: Partition) -> Offset {
    let consumer: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", SOURCE)
        .set("group.id", GROUP)
        .set("enable.auto.commit", "false")
        .create()
        .unwrap();
    let mut query = TopicPartitionList::new();
    query.add_partition(INPUT, partition.get());
    let offsets = consumer
        .committed_offsets(query, Duration::from_secs(15))
        .unwrap();
    offsets
        .find_partition(INPUT, partition.get())
        .unwrap()
        .offset()
}

fn replicate(start: i64, count: i64, partition: Partition) {
    let start = RecordOffset::new(start).unwrap();
    let (source, checkpoints) = assigned_source(SOURCE, GROUP, INPUT, partition, start).unwrap();
    let sink = KafkaSink::new(TARGET, OUTPUT).unwrap();
    let mut engine = Engine::new(source, sink, checkpoints, partition, start);
    let deadline = Instant::now() + Duration::from_secs(45);
    let mut replicated = 0;
    while replicated < count && Instant::now() < deadline {
        match engine.step().unwrap() {
            Step::Idle => {}
            Step::Committed { next_offset } => {
                replicated += 1;
                assert_eq!(next_offset, start.get() + replicated);
            }
        }
    }
    assert_eq!(replicated, count);
}

#[test]
#[ignore = "requires fresh disposable two-broker fixture"]
fn replicates_binary_empty_and_tombstone_records_and_resumes() {
    let partition = Partition::new(0).unwrap();
    let mut seed = KafkaSink::new(SOURCE, INPUT).unwrap();
    let payloads = [Some(vec![0, 128, 255]), Some(vec![]), None];
    for (i, payload) in payloads.iter().enumerate() {
        seed.deliver(&record(partition, i as i64, payload.clone()))
            .unwrap();
    }

    replicate(0, 1, partition);
    assert_eq!(checkpoint(partition), Offset::Offset(1));
    replicate(1, 2, partition);
    assert_eq!(checkpoint(partition), Offset::Offset(3));

    let (mut verifier, _) = assigned_source(
        TARGET,
        "mirrorjam-verifier",
        OUTPUT,
        partition,
        RecordOffset::new(0).unwrap(),
    )
    .unwrap();
    let deadline = Instant::now() + Duration::from_secs(45);
    let mut received = 0;
    while received < payloads.len() && Instant::now() < deadline {
        if let Some(message) = verifier.next_record().unwrap() {
            assert_eq!(message.partition, partition);
            assert_eq!(message.offset.get(), received as i64);
            assert_eq!(message.key, Some(vec![0, 255]));
            assert_eq!(message.payload, payloads[received]);
            assert_eq!(
                message.timestamp_ms,
                Some(1_700_000_000_000 + received as i64)
            );
            assert_eq!(message.headers.len(), 2);
            assert_eq!(message.headers[0].name, "x");
            assert_eq!(message.headers[0].value, Some(vec![]));
            assert_eq!(message.headers[1].name, "x");
            assert_eq!(message.headers[1].value, None);
            received += 1;
        }
    }
    assert_eq!(received, payloads.len());
    let admin: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", TARGET)
        .set("group.id", "mirrorjam-watermark")
        .create()
        .unwrap();
    let (_, high) = admin
        .fetch_watermarks(OUTPUT, partition.get(), Duration::from_secs(15))
        .unwrap();
    assert_eq!(high, 3);
}

#[test]
#[ignore = "requires disposable local Kafka brokers"]
fn supervised_idle_poll_stops_cooperatively() {
    use std::sync::mpsc;
    use std::thread;

    let (ready_tx, ready_rx) = mpsc::channel();
    let (stop_tx, stop_rx) = mpsc::channel();
    let (done_tx, done_rx) = mpsc::channel();
    let worker = thread::spawn(move || {
        let partition = Partition::new(0).unwrap();
        let start = mirrorjam_kafka::resolve_start(
            SOURCE,
            "mirrorjam-idle-poll",
            "mirrorjam.idle",
            partition,
            true,
        )
        .unwrap();
        let (mut source, checkpoint) = assigned_source(
            SOURCE,
            "mirrorjam-idle-poll",
            "mirrorjam.idle",
            partition,
            start,
        )
        .unwrap();
        assert!(source.next_record().unwrap().is_none());
        ready_tx.send(()).unwrap();
        loop {
            match stop_rx.try_recv() {
                Ok(()) | Err(mpsc::TryRecvError::Disconnected) => break,
                Err(mpsc::TryRecvError::Empty) => {}
            }
            assert!(source.next_record().unwrap().is_none());
        }
        drop(source);
        drop(checkpoint);
        done_tx.send(()).unwrap();
    });
    ready_rx.recv_timeout(Duration::from_secs(45)).unwrap();
    let started = Instant::now();
    stop_tx.send(()).unwrap();
    done_rx.recv_timeout(Duration::from_secs(5)).unwrap();
    worker.join().unwrap();
    assert!(started.elapsed() < Duration::from_secs(5));
}
