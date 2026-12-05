use std::ffi::OsString;
use std::process::ExitCode;

const HELP: &str = "MirrorJam (experimental)\nUsage: mirrorjam [help|version]\nReplication commands are not implemented yet.";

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
