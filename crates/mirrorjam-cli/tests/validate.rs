use std::process::Command;

#[test]
fn validates_example_offline() -> Result<(), Box<dyn std::error::Error>> {
    let path = concat!(env!("CARGO_MANIFEST_DIR"), "/../../examples/mirrorjam.yaml");
    let output = Command::new(env!("CARGO_BIN_EXE_mirrorjam"))
        .args(["validate", path])
        .output()?;
    assert!(output.status.success());
    assert!(String::from_utf8(output.stdout)?.contains("2 cluster(s), 1 flow(s)"));
    Ok(())
}

#[test]
fn missing_config_is_rejected_without_echoing_path() -> Result<(), Box<dyn std::error::Error>> {
    let output = Command::new(env!("CARGO_BIN_EXE_mirrorjam"))
        .args(["validate", "/nonexistent/synthetic-secret-value.yaml"])
        .output()?;
    assert_eq!(output.status.code(), Some(2));
    assert!(!String::from_utf8(output.stderr)?.contains("synthetic-secret-value"));
    Ok(())
}
