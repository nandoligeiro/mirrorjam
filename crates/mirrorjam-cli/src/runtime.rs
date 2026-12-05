use mirrorjam_config::ValidatedConfig;
use mirrorjam_core::Partition;
use mirrorjam_engine::{Engine, Step};
use mirrorjam_kafka::{KafkaSink, assigned_source, resolve_start};
use mirrorjam_observability::{Management, Phase, Telemetry};
use std::time::{Duration, Instant};

pub fn run(config: &ValidatedConfig, count: u32, port: Option<u16>) -> Result<(), String> {
    if !(1..=1000).contains(&count) {
        return Err("Record limit must be between 1 and 1000.".into());
    }
    let flow = config.experimental_local_flow()?;
    let telemetry = Telemetry::default();
    let _management = if let Some(port) = port {
        let management = Management::start(port, telemetry.clone())
            .map_err(|_| "Cannot start management listener.")?;
        eprintln!("event=management_started address={}", management.address());
        Some(management)
    } else {
        None
    };
    eprintln!("event=runtime_starting");
    let result = replicate(&flow, count, &telemetry);
    let phase = if result.is_ok() {
        eprintln!("event=runtime_completed");
        Phase::Completed
    } else {
        eprintln!("event=runtime_failed");
        Phase::Failed
    };
    telemetry.set_phase(phase);
    eprintln!("event=runtime_metrics\n{}", telemetry.metrics());
    result
}

fn replicate(
    flow: &mirrorjam_config::LocalFlow<'_>,
    count: u32,
    telemetry: &Telemetry,
) -> Result<(), String> {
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
    telemetry.set_phase(Phase::Running);
    eprintln!("event=runtime_ready");
    let deadline = Instant::now() + Duration::from_secs(60);
    let mut completed = 0;
    while completed < count && Instant::now() < deadline {
        let result = engine.step();
        telemetry.observe(&result);
        if let Step::Committed { .. } = result.map_err(|error| error.to_string())? {
            completed += 1;
        }
    }
    if completed != count {
        return Err("Record limit not reached before deadline.".into());
    }
    Ok(())
}
