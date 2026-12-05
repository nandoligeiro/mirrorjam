use mirrorjam_engine::{EngineError, PortError, Step};
use mirrorjam_observability::{Phase, Telemetry};

#[test]
fn delivery_and_checkpoint_are_distinct() {
    let telemetry = Telemetry::default();
    assert!(!telemetry.ready());
    telemetry.set_phase(Phase::Running);
    assert!(telemetry.ready());
    telemetry.observe(&Ok(Step::Idle));
    telemetry.observe(&Ok(Step::Committed { next_offset: 1 }));
    telemetry.observe(&Err(EngineError::Checkpoint(PortError::Ambiguous)));
    assert!(!telemetry.ready());
    let metrics = telemetry.metrics();
    assert!(metrics.contains("mirrorjam_records_consumed_total 2\n"));
    assert!(metrics.contains("mirrorjam_records_replicated_total 2\n"));
    assert!(metrics.contains("mirrorjam_records_checkpointed_total 1\n"));
    assert!(metrics.contains("mirrorjam_checkpoint_failures_total 1\n"));
    assert!(metrics.contains("mirrorjam_ready 0\n"));
}

#[test]
fn failed_delivery_does_not_count_as_success() {
    let telemetry = Telemetry::default();
    telemetry.observe(&Err(EngineError::Delivery(PortError::Ambiguous)));
    let metrics = telemetry.metrics();
    assert!(metrics.contains("mirrorjam_records_consumed_total 1\n"));
    assert!(metrics.contains("mirrorjam_records_replicated_total 0\n"));
    assert!(metrics.contains("mirrorjam_records_checkpointed_total 0\n"));
    assert!(metrics.contains("mirrorjam_delivery_failures_total 1\n"));
}
