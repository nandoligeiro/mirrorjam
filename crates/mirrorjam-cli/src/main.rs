use mirrorjam_config::{MAX_CONFIG_BYTES, parse};
use std::ffi::OsString;
use std::fs::File;
use std::io::Read;
use std::process::ExitCode;

const HELP: &str = "MirrorJam (experimental)\nUsage: mirrorjam [help|version|validate <file>]\nReplication commands are not implemented yet.";

fn validate(path: &OsString) -> (ExitCode, String) {
    let Ok(file) = File::open(path) else {
        return (ExitCode::from(2), "Cannot open configuration file.".into());
    };
    let mut input = Vec::new();
    if file
        .take(MAX_CONFIG_BYTES as u64 + 1)
        .read_to_end(&mut input)
        .is_err()
    {
        return (ExitCode::from(2), "Cannot read configuration file.".into());
    }
    match parse(&input) {
        Ok(config) => (
            ExitCode::SUCCESS,
            format!(
                "Valid configuration: {} cluster(s), {} flow(s). Offline validation only.",
                config.cluster_count(),
                config.flow_count()
            ),
        ),
        Err(error) => (ExitCode::from(2), error.to_string()),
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
        _ => (
            ExitCode::from(2),
            "Unsupported command or arguments. Use mirrorjam --help.".into(),
        ),
    }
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
