use mirrorjam_config::ValidatedConfig;
use mirrorjam_core::Partition;
use mirrorjam_engine::{Engine, Step};
use mirrorjam_kafka::{KafkaSink, assigned_source, resolve_start};
use std::time::{Duration, Instant};

pub fn run(config: &ValidatedConfig, count: u32) -> Result<(), String> {
    if !(1..=1000).contains(&count) {
        return Err("Record limit must be between 1 and 1000.".into());
    }
    let flow = config.experimental_local_flow()?;
    let partition = Partition::new(0).map_err(|_| "Invalid partition.")?;
    let start = resolve_start(
        &flow.source_brokers,
        flow.consumer_group,
        flow.source_topic,
        partition,
        flow.earliest,
    )
    .map_err(|_| "Cannot resolve source checkpoint or partition.")?;
    let (source, checkpoint) = assigned_source(
        &flow.source_brokers,
        flow.consumer_group,
        flow.source_topic,
        partition,
        start,
    )
    .map_err(|_| "Cannot initialize source.")?;
    let sink = KafkaSink::new(&flow.target_brokers, flow.target_topic)
        .map_err(|_| "Cannot initialize target.")?;
    sink.verify_single_partition()
        .map_err(|_| "Target must have exactly one partition.")?;
    let mut engine = Engine::new(source, sink, checkpoint, partition, start);
    let deadline = Instant::now() + Duration::from_secs(60);
    let mut completed = 0;
    while completed < count && Instant::now() < deadline {
        if let Step::Committed { .. } = engine.step().map_err(|error| error.to_string())? {
            completed += 1;
        }
    }
    if completed != count {
        return Err("Record limit not reached before deadline.".into());
    }
    Ok(())
}
