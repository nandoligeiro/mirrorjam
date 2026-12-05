use mirrorjam_observability::{Management, Phase, Telemetry};
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::time::Duration;

fn get(address: SocketAddr, path: &str) -> std::io::Result<String> {
    let mut stream = TcpStream::connect_timeout(&address, Duration::from_secs(5))?;
    stream.set_read_timeout(Some(Duration::from_secs(5)))?;
    stream.set_write_timeout(Some(Duration::from_secs(5)))?;
    write!(
        stream,
        "GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"
    )?;
    let mut response = String::new();
    stream.read_to_string(&mut response)?;
    Ok(response)
}

#[test]
fn management_reports_lifecycle_and_metrics() -> std::io::Result<()> {
    let telemetry = Telemetry::default();
    let management = Management::start(0, telemetry.clone())?;
    let address = management.address();
    assert!(address.ip().is_loopback());
    assert!(get(address, "/healthz")?.starts_with("HTTP/1.1 200"));
    assert!(get(address, "/readyz")?.starts_with("HTTP/1.1 503"));
    telemetry.set_phase(Phase::Running);
    assert!(get(address, "/readyz")?.starts_with("HTTP/1.1 200"));
    let metrics = get(address, "/metrics")?;
    assert!(metrics.starts_with("HTTP/1.1 200"));
    assert!(metrics.contains("mirrorjam_records_checkpointed_total 0"));
    assert!(metrics.contains("mirrorjam_ready 1"));
    telemetry.set_phase(Phase::Completed);
    assert!(get(address, "/readyz")?.starts_with("HTTP/1.1 503"));
    drop(management);
    assert!(TcpStream::connect_timeout(&address, Duration::from_secs(1)).is_err());
    Ok(())
}
