mod doctor;
mod runtime;
#[cfg(unix)]
mod signals;

use mirrorjam_config::{MAX_CONFIG_BYTES, ValidatedConfig, parse};
use std::ffi::OsString;
use std::fs::File;
use std::io::Read;
use std::process::ExitCode;

const HELP: &str = "MirrorJam (experimental)\nUsage: mirrorjam [help|version|validate <file>|doctor --config FILE]\nLocal experimental run: mirrorjam run --config FILE --experimental-local --max-records N [--management-port PORT]\nContinuous local experiment: mirrorjam run --config FILE --experimental-local --continuous (stop on stdin input or EOF; append --signals [--management-port PORT] for native Unix signals)\nSecure experimental worker (Unix): mirrorjam run --config FILE --experimental-secure --continuous --signals --ack-external-egress";

fn load(path: &OsString) -> Result<ValidatedConfig, String> {
    let Ok(file) = File::open(path) else {
        return Err("Cannot open configuration file.".into());
    };
    let mut input = Vec::new();
    if file
        .take(MAX_CONFIG_BYTES as u64 + 1)
        .read_to_end(&mut input)
        .is_err()
    {
        return Err("Cannot read configuration file.".into());
    }
    parse(&input).map_err(|error| error.to_string())
}

fn validate(path: &OsString) -> (ExitCode, String) {
    match load(path) {
        Ok(config) => (
            ExitCode::SUCCESS,
            format!(
                "Valid configuration: {} cluster(s), {} flow(s). Offline validation only.",
                config.cluster_count(),
                config.flow_count()
            ),
        ),
        Err(error) => (ExitCode::from(2), error),
    }
}

fn execute(args: &[OsString]) -> (ExitCode, String) {
    match args {
        [] => (ExitCode::SUCCESS, HELP.into()),
        [arg] if arg == "help" || arg == "--help" || arg == "-h" => {
            (ExitCode::SUCCESS, HELP.into())
        }
        [arg] if arg == "version" || arg == "--version" || arg == "-V" => (
            ExitCode::SUCCESS,
            format!("mirrorjam {} (experimental)", env!("CARGO_PKG_VERSION")),
        ),
        [arg, path] if arg == "validate" => validate(path),
        [command, flag, path] if command == "doctor" && flag == "--config" => {
            match load(path).and_then(|config| doctor::inspect(&config)) {
                Ok(()) => (
                    ExitCode::SUCCESS,
                    "Local diagnostic passed: source checkpoint range and target metadata. No writes or group assignment; write authorization and ownership not verified.".into(),
                ),
                Err(error) => (ExitCode::from(2), error),
            }
        }
        [command, flag, path, secure, mode, signals, egress]
            if command == "run"
                && flag == "--config"
                && secure == "--experimental-secure"
                && mode == "--continuous"
                && signals == "--signals"
                && egress == "--ack-external-egress" =>
        {
            match load(path).and_then(|config| run_secure_signals(&config)) {
                Ok(()) => (
                    ExitCode::SUCCESS,
                    "Secure experimental runtime stopped.".into(),
                ),
                Err(error) => (ExitCode::from(2), error),
            }
        }
        [command, flag, path, local, mode, signals, management, port]
            if command == "run"
                && flag == "--config"
                && local == "--experimental-local"
                && mode == "--continuous"
                && signals == "--signals"
                && management == "--management-port" =>
        {
            let result = port
                .to_str()
                .and_then(|value| value.parse::<u16>().ok())
                .ok_or_else(|| "Invalid management port.".to_owned())
                .and_then(|port| load(path).and_then(|config| run_signals(&config, Some(port))));
            match result {
                Ok(()) => (ExitCode::SUCCESS, "Local runtime stopped.".into()),
                Err(error) => (ExitCode::from(2), error),
            }
        }
        [command, flag, path, local, mode, signals]
            if command == "run"
                && flag == "--config"
                && local == "--experimental-local"
                && mode == "--continuous"
                && signals == "--signals" =>
        {
            match load(path).and_then(|config| run_signals(&config, None)) {
                Ok(()) => (ExitCode::SUCCESS, "Local runtime stopped.".into()),
                Err(error) => (ExitCode::from(2), error),
            }
        }
        [command, flag, path, local, mode]
            if command == "run"
                && flag == "--config"
                && local == "--experimental-local"
                && mode == "--continuous" =>
        {
            match load(path).and_then(|config| {
                config.experimental_local_flow()?;
                let (send, receive) = std::sync::mpsc::sync_channel(1);
                std::thread::Builder::new()
                    .name("mirrorjam-stdin-stop".into())
                    .spawn(move || {
                        let mut byte = [0_u8; 1];
                        let _ = std::io::stdin().read(&mut byte);
                        let _ = send.send(());
                    })
                    .map_err(|_| "Cannot initialize stop control.")?;
                runtime::continuous(&config, &receive, None)
            }) {
                Ok(()) => (ExitCode::SUCCESS, "Local runtime stopped.".into()),
                Err(error) => (ExitCode::from(2), error),
            }
        }
        [command, flag, path, local, limit, count]
            if command == "run"
                && flag == "--config"
                && local == "--experimental-local"
                && limit == "--max-records" =>
        {
            let result = count
                .to_str()
                .and_then(|value| value.parse::<u32>().ok())
                .ok_or_else(|| "Invalid record limit.".to_owned())
                .and_then(|count| load(path).and_then(|config| runtime::run(&config, count, None)));
            match result {
                Ok(()) => (ExitCode::SUCCESS, "Requested records committed.".into()),
                Err(error) => (ExitCode::from(2), error),
            }
        }
        [command, flag, path, local, limit, count, management, port]
            if command == "run"
                && flag == "--config"
                && local == "--experimental-local"
                && limit == "--max-records"
                && management == "--management-port" =>
        {
            let result = count
                .to_str()
                .and_then(|value| value.parse::<u32>().ok())
                .zip(port.to_str().and_then(|value| value.parse::<u16>().ok()))
                .ok_or_else(|| "Invalid record limit or management port.".to_owned())
                .and_then(|(count, port)| {
                    load(path).and_then(|config| runtime::run(&config, count, Some(port)))
                });
            match result {
                Ok(()) => (ExitCode::SUCCESS, "Requested records committed.".into()),
                Err(error) => (ExitCode::from(2), error),
            }
        }
        _ => (
            ExitCode::from(2),
            "Unsupported command or arguments. Use mirrorjam --help.".into(),
        ),
    }
}

#[cfg(unix)]
fn run_secure_signals(config: &ValidatedConfig) -> Result<(), String> {
    config
        .experimental_secure_flow()
        .map_err(|error| error.to_string())?;
    let supervisor = signals::Supervisor::start()?;
    runtime::secure_continuous(config, supervisor.receiver())
}

#[cfg(not(unix))]
fn run_secure_signals(_config: &ValidatedConfig) -> Result<(), String> {
    Err("Secure experimental runtime requires Unix.".into())
}

#[cfg(unix)]
fn run_signals(config: &ValidatedConfig, port: Option<u16>) -> Result<(), String> {
    config.experimental_local_flow()?;
    let supervisor = signals::Supervisor::start()?;
    runtime::continuous(config, supervisor.receiver(), port)
}

#[cfg(not(unix))]
fn run_signals(_config: &ValidatedConfig, _port: Option<u16>) -> Result<(), String> {
    Err("Native signal mode requires Unix.".into())
}

fn main() -> ExitCode {
    let args: Vec<_> = std::env::args_os().skip(1).collect();
    let (status, message) = execute(&args);
    if status == ExitCode::SUCCESS {
        println!("{message}");
    } else {
        eprintln!("{message}");
    }
    status
}
