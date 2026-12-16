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

#[test]
#[ignore = "requires fresh disposable two-broker group fixture"]
fn subscribed_group_scales_and_preserves_partition_ids() {
    use mirrorjam_kafka::group::GroupRuntime;
    use rdkafka::consumer::CommitMode;
    use std::collections::BTreeSet;

    const IN: &str = "mirrorjam.group.input";
    const OUT: &str = "mirrorjam.group.output";
    const G: &str = "mirrorjam-group-e2e";
    let admin: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", SOURCE)
        .set("group.id", G)
        .set("enable.auto.commit", "false")
        .create()
        .unwrap();
    let mut initial = TopicPartitionList::new();
    for part in 0..4 {
        initial
            .add_partition_offset(IN, part, Offset::Offset(0))
            .unwrap();
    }
    admin.commit(&initial, CommitMode::Sync).unwrap();
    let mut seed = KafkaSink::new(SOURCE, IN).unwrap();
    let checkpoint = |expected: i64| {
        let offsets = admin
            .committed_offsets(initial.clone(), Duration::from_secs(5))
            .unwrap();
        (0..4).all(|part| {
            offsets.find_partition(IN, part).unwrap().offset() == Offset::Offset(expected)
        })
    };
    let mut first = GroupRuntime::local(SOURCE, TARGET, G, IN, OUT).unwrap();
    let mut second = None;
    for stage in 0..3 {
        if stage == 1 {
            second = Some(GroupRuntime::local(SOURCE, TARGET, G, IN, OUT).unwrap());
        } else if stage == 2 {
            drop(second.take());
        }
        let deadline = Instant::now() + Duration::from_secs(90);
        loop {
            assert!(Instant::now() < deadline, "assignment did not converge");
            first.step().unwrap();
            if let Some(member) = second.as_mut() {
                member.step().unwrap();
                if first.assigned_partitions().unwrap() == 2
                    && member.assigned_partitions().unwrap() == 2
                {
                    break;
                }
            } else if first.assigned_partitions().unwrap() == 4 {
                break;
            }
        }
        for part in 0..4 {
            let payload = format!("{part}:{stage}").into_bytes();
            seed.deliver(&record(Partition::new(part).unwrap(), stage, Some(payload)))
                .unwrap();
        }
        let deadline = Instant::now() + Duration::from_secs(90);
        while !checkpoint(stage + 1) {
            assert!(
                Instant::now() < deadline,
                "durable checkpoint did not converge"
            );
            first.step().unwrap();
            if let Some(member) = second.as_mut() {
                member.step().unwrap();
            }
        }
    }
    drop(first);
    let verifier: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", TARGET)
        .set("group.id", "mirrorjam-group-verifier")
        .set("enable.auto.commit", "false")
        .set("enable.auto.offset.store", "false")
        .create()
        .unwrap();
    let mut seen = BTreeSet::new();
    for part in 0..4 {
        let (low, high) = verifier
            .fetch_watermarks(OUT, part, Duration::from_secs(5))
            .unwrap();
        assert_eq!((low, high), (0, 3), "partition {part} bounds");
        let (mut reader, _) = assigned_source(
            TARGET,
            "mirrorjam-group-verifier",
            OUT,
            Partition::new(part).unwrap(),
            RecordOffset::new(0).unwrap(),
        )
        .unwrap();
        let deadline = Instant::now() + Duration::from_secs(45);
        let mut received = 0;
        while received < 3 {
            assert!(
                Instant::now() < deadline,
                "partition {part}: received {received}/3; seen {seen:?}"
            );
            if let Some(message) = reader.next_record().unwrap() {
                assert_eq!(message.partition.get(), part);
                assert_eq!(message.offset.get(), received);
                let expected = format!("{part}:{received}").into_bytes();
                assert_eq!(message.payload, Some(expected));
                assert!(seen.insert((part, received)));
                received += 1;
            }
        }
    }
    assert_eq!(seen.len(), 12);
    assert!(checkpoint(3));
}

#[test]
#[ignore = "requires disposable brokers and separate flow topics"]
fn oversized_flow_halts_without_blocking_healthy_flow() {
    use mirrorjam_engine::PortError;
    use mirrorjam_kafka::group::GroupRuntime;
    use rdkafka::consumer::CommitMode;

    let partition = Partition::new(0).unwrap();
    let mut flows = Vec::new();
    for (input, output, group) in [
        (
            "mirrorjam.large.input",
            "mirrorjam.large.output",
            "mirrorjam-large-e2e",
        ),
        (
            "mirrorjam.healthy.input",
            "mirrorjam.healthy.output",
            "mirrorjam-healthy-e2e",
        ),
    ] {
        let admin: BaseConsumer = ClientConfig::new()
            .set("bootstrap.servers", SOURCE)
            .set("group.id", group)
            .set("enable.auto.commit", "false")
            .create()
            .unwrap();
        let mut offsets = TopicPartitionList::new();
        offsets
            .add_partition_offset(input, 0, Offset::Offset(0))
            .unwrap();
        admin.commit(&offsets, CommitMode::Sync).unwrap();
        let runtime = GroupRuntime::local(SOURCE, TARGET, group, input, output)
            .unwrap()
            .with_record_limit(64)
            .unwrap();
        flows.push((runtime, admin, offsets));
    }
    let mut large = KafkaSink::new(SOURCE, "mirrorjam.large.input").unwrap();
    large
        .deliver(&record(partition, 0, Some(vec![7; 128])))
        .unwrap();
    let mut healthy = KafkaSink::new(SOURCE, "mirrorjam.healthy.input").unwrap();
    healthy
        .deliver(&record(partition, 0, Some(b"healthy-first".to_vec())))
        .unwrap();

    let deadline = Instant::now() + Duration::from_secs(90);
    let mut rejected = false;
    let mut committed = false;
    while !rejected || !committed {
        assert!(Instant::now() < deadline);
        if !rejected {
            match flows[0].0.step() {
                Ok(false) => {}
                Err(PortError::Rejected) => rejected = true,
                other => panic!("unexpected failing-flow outcome: {other:?}"),
            }
        }
        if !committed {
            committed = flows[1].0.step().unwrap();
        }
    }
    assert_eq!(flows[0].0.step(), Err(PortError::Rejected));
    healthy
        .deliver(&record(partition, 1, Some(b"healthy-second".to_vec())))
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(45);
    while !flows[1].0.step().unwrap() {
        assert!(Instant::now() < deadline);
    }
    assert_eq!(flows[0].0.stats().rejected, 1);
    assert_eq!(flows[0].0.stats().delivered, 0);
    assert_eq!(flows[0].0.stats().checkpointed, 0);
    assert_eq!(flows[1].0.stats().delivered, 2);
    assert_eq!(flows[1].0.stats().checkpointed, 2);
    assert_eq!(flows[0].0.lag(partition).unwrap(), Some(1));
    assert_eq!(flows[1].0.lag(partition).unwrap(), Some(0));
    for ((_, admin, offsets), (topic, expected)) in flows
        .iter()
        .zip([("mirrorjam.large.input", 0), ("mirrorjam.healthy.input", 2)])
    {
        let durable = admin
            .committed_offsets(offsets.clone(), Duration::from_secs(5))
            .unwrap();
        assert_eq!(
            durable.find_partition(topic, 0).unwrap().offset(),
            Offset::Offset(expected)
        );
    }
    let verifier: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", TARGET)
        .set("group.id", "mirrorjam-isolation-verifier")
        .set("enable.auto.commit", "false")
        .create()
        .unwrap();
    for (topic, expected) in [
        ("mirrorjam.large.output", 0),
        ("mirrorjam.healthy.output", 2),
    ] {
        let (_, high) = verifier
            .fetch_watermarks(topic, 0, Duration::from_secs(5))
            .unwrap();
        assert_eq!(high, expected);
    }
}

#[test]
#[ignore = "requires disposable brokers and a dedicated fencing flow"]
fn expired_member_cannot_regress_recovered_checkpoint() {
    use mirrorjam_kafka::group::GroupRuntime;
    use rdkafka::Message;
    use rdkafka::consumer::CommitMode;
    use std::process::Command;

    const IN: &str = "mirrorjam.fence.input";
    const OUT: &str = "mirrorjam.fence.output";
    const G: &str = "mirrorjam-fence-e2e";
    let partition = Partition::new(0).unwrap();
    let admin: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", SOURCE)
        .set("group.id", G)
        .set("enable.auto.commit", "false")
        .create()
        .unwrap();
    let offsets = |position| {
        let mut list = TopicPartitionList::new();
        list.add_partition_offset(IN, 0, Offset::Offset(position))
            .unwrap();
        list
    };
    let durable = || {
        admin
            .committed_offsets(offsets(0), Duration::from_secs(5))
            .unwrap()
            .find_partition(IN, 0)
            .unwrap()
            .offset()
    };
    admin.commit(&offsets(0), CommitMode::Sync).unwrap();
    let mut seed = KafkaSink::new(SOURCE, IN).unwrap();
    for (offset, payload) in [(0, b"first".as_slice()), (1, b"second".as_slice())] {
        seed.deliver(&record(partition, offset, Some(payload.to_vec())))
            .unwrap();
    }

    let stale: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", SOURCE)
        .set("group.id", G)
        .set("enable.auto.commit", "false")
        .set("enable.auto.offset.store", "false")
        .set("auto.offset.reset", "error")
        .set("max.poll.interval.ms", "6000")
        .set("session.timeout.ms", "6000")
        .set("socket.timeout.ms", "5000")
        .create()
        .unwrap();
    // The expired native consumer can block indefinitely during destruction.
    // This fixture runs in a dedicated, externally bounded test process.
    // Retain its native resources until process exit, including on assertion failure.
    let stale = std::mem::ManuallyDrop::new(stale);
    stale.subscribe(&[IN]).unwrap();
    let deadline = Instant::now() + Duration::from_secs(45);
    loop {
        assert!(Instant::now() < deadline);
        if let Some(message) = stale.poll(Duration::from_millis(250)) {
            let message = message.unwrap();
            assert_eq!(message.offset(), 0);
            assert_eq!(message.payload(), Some(b"first".as_slice()));
            break;
        }
    }
    let groups = admin
        .fetch_group_list(Some(G), Duration::from_secs(3))
        .unwrap();
    let members = groups.groups()[0].members();
    assert_eq!(members.len(), 1);
    let member = members[0].id().to_owned();
    let oracle = |mode: &str, generation: &str| {
        let output = Command::new("timeout")
            .args(["10", "python3"])
            .arg(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/../../scripts/fence-offset-commit.py"
            ))
            .args([mode, G, &member, IN, generation])
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "broker oracle: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8(output.stdout).unwrap().trim().to_owned()
    };
    let generation = oracle("capture", "");
    eprintln!("FENCE: live generation verified");
    // Simulate a confirmed delivery followed by a stalled poll owner.
    let mut sink = KafkaSink::new(TARGET, OUT).unwrap();
    sink.deliver(&record(partition, 0, Some(b"first".to_vec())))
        .unwrap();
    assert_eq!(durable(), Offset::Offset(0));
    eprintln!("FENCE: delivery confirmed, checkpoint unchanged");

    // Do not poll the old consumer. The replacement must recover both records.
    let mut replacement = GroupRuntime::local(SOURCE, TARGET, G, IN, OUT).unwrap();
    let deadline = Instant::now() + Duration::from_secs(90);
    while replacement.stats().checkpointed < 2 {
        assert!(Instant::now() < deadline);
        replacement.step().unwrap();
    }
    assert_eq!(durable(), Offset::Offset(2));
    eprintln!("FENCE: replacement checkpoint verified");
    let rejection = oracle("reject", &generation);
    eprintln!("FENCE: {rejection}");
    assert_eq!(durable(), Offset::Offset(2));
    drop(replacement);
    eprintln!("FENCE: replacement closed; expired client retained until process exit");

    let (mut reader, _) = assigned_source(
        TARGET,
        "mirrorjam-fence-verifier",
        OUT,
        partition,
        RecordOffset::new(0).unwrap(),
    )
    .unwrap();
    let deadline = Instant::now() + Duration::from_secs(45);
    for expected in [
        b"first".as_slice(),
        b"first".as_slice(),
        b"second".as_slice(),
    ] {
        loop {
            assert!(Instant::now() < deadline);
            if let Some(message) = reader.next_record().unwrap() {
                assert_eq!(message.payload.as_deref(), Some(expected));
                break;
            }
        }
    }
    let (_, high) = admin
        .fetch_watermarks(IN, 0, Duration::from_secs(5))
        .unwrap();
    assert_eq!(high, 2);
    let verifier: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", TARGET)
        .set("group.id", "mirrorjam-fence-watermark")
        .create()
        .unwrap();
    assert_eq!(
        verifier
            .fetch_watermarks(OUT, 0, Duration::from_secs(5))
            .unwrap(),
        (0, 3)
    );
}
