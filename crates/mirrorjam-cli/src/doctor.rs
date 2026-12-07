use mirrorjam_config::ValidatedConfig;
use mirrorjam_core::Partition;
use mirrorjam_kafka::{inspect_local_target, resolve_start};

pub fn inspect(config: &ValidatedConfig) -> Result<(), String> {
    let flow = config.experimental_local_flow()?;
    let partition = Partition::new(0).map_err(|_| "Invalid partition.")?;
    resolve_start(
        &flow.source_brokers,
        flow.consumer_group,
        flow.source_topic,
        partition,
        flow.earliest,
    )
    .map_err(|_| "Source metadata or checkpoint range check failed.")?;
    inspect_local_target(&flow.target_brokers, flow.target_topic)
        .map_err(|_| "Target metadata check failed.")?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn remote_policy_rejected_without_network() {
        let yaml = include_bytes!("../../../examples/secure-policy.yaml");
        let config = mirrorjam_config::parse(yaml).unwrap();
        assert!(inspect(&config).is_err());
    }
}
