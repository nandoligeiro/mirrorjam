use std::process::Command;

#[test]
fn version_reports_experimental_status() -> Result<(), Box<dyn std::error::Error>> {
    let output = Command::new(env!("CARGO_BIN_EXE_mirrorjam"))
        .arg("--version")
        .output()?;
    assert!(output.status.success());
    assert!(String::from_utf8(output.stdout)?.contains("(experimental)"));
    Ok(())
}

#[test]
fn unsupported_arguments_fail_without_echoing_secrets() -> Result<(), Box<dyn std::error::Error>> {
    let output = Command::new(env!("CARGO_BIN_EXE_mirrorjam"))
        .args(["run", "synthetic-secret-value"])
        .output()?;
    assert_eq!(output.status.code(), Some(2));
    assert!(!String::from_utf8(output.stderr)?.contains("synthetic-secret-value"));
    Ok(())
}
