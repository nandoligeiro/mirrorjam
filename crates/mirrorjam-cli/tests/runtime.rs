use std::process::Command;

#[test]
fn refuses_run_without_explicit_experimental_flag() -> Result<(), Box<dyn std::error::Error>> {
    let output = Command::new(env!("CARGO_BIN_EXE_mirrorjam"))
        .args(["run", "--config", "unused.yaml"])
        .output()?;
    assert_eq!(output.status.code(), Some(2));
    Ok(())
}

#[test]
fn refuses_unsupported_security_before_network_io() -> Result<(), Box<dyn std::error::Error>> {
    let path = concat!(env!("CARGO_MANIFEST_DIR"), "/../../examples/mirrorjam.yaml");
    let output = Command::new(env!("CARGO_BIN_EXE_mirrorjam"))
        .args([
            "run",
            "--config",
            path,
            "--experimental-local",
            "--max-records",
            "1",
        ])
        .output()?;
    assert_eq!(output.status.code(), Some(2));
    assert!(String::from_utf8(output.stderr)?.contains("plaintext IPv4 loopback"));
    Ok(())
}

#[test]
fn refuses_zero_record_limit() -> Result<(), Box<dyn std::error::Error>> {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../examples/local-experimental.yaml"
    );
    let output = Command::new(env!("CARGO_BIN_EXE_mirrorjam"))
        .args([
            "run",
            "--config",
            path,
            "--experimental-local",
            "--max-records",
            "0",
        ])
        .output()?;
    assert_eq!(output.status.code(), Some(2));
    assert!(String::from_utf8(output.stderr)?.contains("between 1 and 1000"));
    Ok(())
}
