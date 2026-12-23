use mirrorjam_core::{Partition, RecordOffset};
use mirrorjam_engine::{Record, RecordSink, RecordSource};
use mirrorjam_kafka::group::GroupRuntime;
use mirrorjam_kafka::{KafkaSink, assigned_source};
use rdkafka::consumer::{BaseConsumer, CommitMode, Consumer};
use rdkafka::{ClientConfig, Offset, TopicPartitionList};
use std::time::{Duration, Instant};

const SOURCE: &str = "127.0.0.1:19092";
const TARGET: &str = "127.0.0.1:29092";
const INPUT: &str = "mirrorjam.perf.input";
const OUTPUT: &str = "mirrorjam.perf.output";
const GROUP: &str = "mirrorjam-perf";
const COUNT: i64 = 2000;

fn payload(id: i64) -> Vec<u8> {
    let mut value = vec![42; 1024];
    value[..8].copy_from_slice(&id.to_be_bytes());
    value
}

fn rss_kib() -> u64 {
    std::fs::read_to_string("/proc/self/status")
        .unwrap()
        .lines()
        .find_map(|line| line.strip_prefix("VmRSS:"))
        .unwrap()
        .split_whitespace()
        .next()
        .unwrap()
        .parse()
        .unwrap()
}

#[test]
#[ignore = "requires fresh Linux two-broker performance fixture"]
fn bounded_backlog_and_restart() {
    let partition = Partition::new(0).unwrap();
    let admin: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", SOURCE)
        .set("group.id", GROUP)
        .set("enable.auto.commit", "false")
        .create()
        .unwrap();
    let mut offsets = TopicPartitionList::new();
    offsets
        .add_partition_offset(INPUT, 0, Offset::Offset(0))
        .unwrap();
    admin.commit(&offsets, CommitMode::Sync).unwrap();
    let mut seed = KafkaSink::new(SOURCE, INPUT).unwrap();
    for id in 0..COUNT {
        seed.deliver(&Record {
            partition,
            offset: RecordOffset::new(id).unwrap(),
            key: None,
            payload: Some(payload(id)),
            headers: Vec::new(),
            timestamp_ms: None,
        })
        .unwrap();
    }
    drop(seed);
    let mut samples = Vec::with_capacity(COUNT as usize);
    let mut sampled_peak = rss_kib();
    let started = Instant::now();
    for stage in 1..=2 {
        let mut runtime = GroupRuntime::local(SOURCE, TARGET, GROUP, INPUT, OUTPUT).unwrap();
        let deadline = Instant::now() + Duration::from_secs(180);
        while runtime.stats().checkpointed < (COUNT / 2) as u64 {
            assert!(
                Instant::now() < deadline,
                "backlog did not drain: stage={stage} delivered={} checkpointed={}",
                runtime.stats().delivered,
                runtime.stats().checkpointed
            );
            let before = Instant::now();
            if runtime.step().unwrap() {
                samples.push(before.elapsed().as_micros());
            }
            if runtime.stats().checkpointed % 50 == 0 {
                sampled_peak = sampled_peak.max(rss_kib());
            }
        }
        assert_eq!(runtime.stats().rejected, 0);
        drop(runtime);
        let durable = admin
            .committed_offsets(offsets.clone(), Duration::from_secs(5))
            .unwrap();
        assert_eq!(
            durable.find_partition(INPUT, 0).unwrap().offset(),
            Offset::Offset(stage * COUNT / 2)
        );
    }
    let elapsed = started.elapsed().as_secs_f64();
    let verifier: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", TARGET)
        .set("group.id", "mirrorjam-perf-watermark")
        .create()
        .unwrap();
    assert_eq!(
        verifier
            .fetch_watermarks(OUTPUT, 0, Duration::from_secs(5))
            .unwrap(),
        (0, COUNT)
    );
    let (mut reader, _) = assigned_source(
        TARGET,
        "mirrorjam-perf-verifier",
        OUTPUT,
        partition,
        RecordOffset::new(0).unwrap(),
    )
    .unwrap();
    let deadline = Instant::now() + Duration::from_secs(90);
    for id in 0..COUNT {
        loop {
            assert!(Instant::now() < deadline);
            if let Some(record) = reader.next_record().unwrap() {
                assert_eq!(record.offset.get(), id);
                assert_eq!(record.payload, Some(payload(id)));
                break;
            }
        }
    }
    assert_eq!(samples.len(), COUNT as usize);
    samples.sort_unstable();
    let percentile = |p: usize| samples[(samples.len() - 1) * p / 100];
    println!(
        "PERF records={COUNT} payload_bytes=1024 records_per_second={:.2} step_p50_us={} step_p95_us={} step_p99_us={} sampled_rss_peak_kib={sampled_peak}",
        COUNT as f64 / elapsed,
        percentile(50),
        percentile(95),
        percentile(99)
    );
}
