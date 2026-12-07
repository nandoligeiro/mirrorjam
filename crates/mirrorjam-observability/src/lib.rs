//! Experimental process-local telemetry and loopback management listener.

use axum::Router;
use axum::extract::State;
use axum::http::{StatusCode, header};
use axum::routing::get;
use mirrorjam_engine::{EngineError, Step};
use std::fmt::Write;
use std::io;
use std::net::{Ipv4Addr, SocketAddr, TcpListener};
use std::sync::{Arc, Mutex, MutexGuard};
use std::thread::{self, JoinHandle};
use tokio::sync::oneshot;

#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub enum Phase {
    #[default]
    Starting,
    Running,
    Draining,
    Completed,
    Failed,
}

#[derive(Default)]
struct Counters {
    phase: Phase,
    consumed: u64,
    delivered: u64,
    committed: u64,
    source_failures: u64,
    delivery_failures: u64,
    checkpoint_failures: u64,
    invariant_failures: u64,
}

#[derive(Clone, Default)]
pub struct Telemetry(Arc<Mutex<Counters>>);

impl Telemetry {
    fn counters(&self) -> MutexGuard<'_, Counters> {
        self.0.lock().unwrap_or_else(|error| error.into_inner())
    }

    pub fn set_phase(&self, phase: Phase) {
        self.counters().phase = phase;
    }

    pub fn ready(&self) -> bool {
        self.counters().phase == Phase::Running
    }

    /// Counts confirmed events, not inferred success for ambiguous operations.
    pub fn observe(&self, result: &Result<Step, EngineError>) {
        let mut c = self.counters();
        match result {
            Ok(Step::Idle) => {}
            Ok(Step::Committed { .. }) => {
                c.consumed += 1;
                c.delivered += 1;
                c.committed += 1;
            }
            Err(error) => {
                c.phase = Phase::Failed;
                match error {
                    EngineError::Source(_) => c.source_failures += 1,
                    EngineError::Delivery(_) => {
                        c.consumed += 1;
                        c.delivery_failures += 1;
                    }
                    EngineError::Checkpoint(_) => {
                        c.consumed += 1;
                        c.delivered += 1;
                        c.checkpoint_failures += 1;
                    }
                    EngineError::WrongPartition | EngineError::NonMonotonicOffset => {
                        c.consumed += 1;
                        c.invariant_failures += 1;
                    }
                    EngineError::Halted => {}
                }
            }
        }
    }

    pub fn metrics(&self) -> String {
        let c = self.counters();
        let mut output = String::new();
        for (name, help, value) in [
            (
                "records_consumed",
                "Records returned by the source port.",
                c.consumed,
            ),
            (
                "records_replicated",
                "Confirmed target deliveries.",
                c.delivered,
            ),
            (
                "records_checkpointed",
                "Confirmed source checkpoints.",
                c.committed,
            ),
            ("source_failures", "Source errors.", c.source_failures),
            (
                "delivery_failures",
                "Unconfirmed target deliveries.",
                c.delivery_failures,
            ),
            (
                "checkpoint_failures",
                "Unconfirmed source commits.",
                c.checkpoint_failures,
            ),
            (
                "invariant_failures",
                "Rejected engine records.",
                c.invariant_failures,
            ),
        ] {
            let _ = writeln!(
                output,
                "# HELP mirrorjam_{name}_total {help}\n# TYPE mirrorjam_{name}_total counter\nmirrorjam_{name}_total {value}"
            );
        }
        let _ = writeln!(
            output,
            "# HELP mirrorjam_ready Runtime has initialized and not halted.\n# TYPE mirrorjam_ready gauge\nmirrorjam_ready {}",
            u8::from(c.phase == Phase::Running)
        );
        output
    }
}

async fn health() -> StatusCode {
    StatusCode::OK
}

async fn readiness(State(telemetry): State<Telemetry>) -> StatusCode {
    if telemetry.ready() {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    }
}

async fn metrics(
    State(telemetry): State<Telemetry>,
) -> ([(header::HeaderName, &'static str); 1], String) {
    (
        [(
            header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )],
        telemetry.metrics(),
    )
}

/// Management runs on a separate thread so synchronous broker calls cannot
/// prevent HTTP responses. Listener is always loopback; no control endpoints.
pub struct Management {
    address: SocketAddr,
    stop: Option<oneshot::Sender<()>>,
    worker: Option<JoinHandle<()>>,
}

impl Management {
    pub fn start(port: u16, telemetry: Telemetry) -> io::Result<Self> {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, port))?;
        listener.set_nonblocking(true)?;
        let address = listener.local_addr()?;
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        let (stop, stopped) = oneshot::channel();
        let worker = thread::Builder::new()
            .name("mirrorjam-management".into())
            .spawn(move || {
                runtime.block_on(async move {
                    let Ok(listener) = tokio::net::TcpListener::from_std(listener) else {
                        eprintln!("event=management_failed");
                        return;
                    };
                    let app = Router::new()
                        .route("/healthz", get(health))
                        .route("/readyz", get(readiness))
                        .route("/metrics", get(metrics))
                        .with_state(telemetry);
                    // Drop the server future on stop; no unbounded HTTP drain.
                    tokio::select! {
                        _ = async { let _ = axum::serve(listener, app).await; } => {}
                        _ = stopped => {}
                    }
                });
            })?;
        Ok(Self {
            address,
            stop: Some(stop),
            worker: Some(worker),
        })
    }

    pub fn address(&self) -> SocketAddr {
        self.address
    }
}

impl Drop for Management {
    fn drop(&mut self) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}
