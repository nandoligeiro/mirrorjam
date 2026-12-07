//! Unix signal supervision for the experimental continuous runtime.
use std::sync::mpsc::{Receiver, sync_channel};
use std::thread::JoinHandle;

pub struct Supervisor {
    stop: Receiver<()>,
    finished: Option<tokio::sync::oneshot::Sender<()>>,
    worker: Option<JoinHandle<()>>,
}

impl Supervisor {
    pub fn start() -> Result<Self, String> {
        Self::with_grace(std::time::Duration::from_secs(20))
    }

    fn with_grace(grace: std::time::Duration) -> Result<Self, String> {
        let (stop_tx, stop) = sync_channel(1);
        let (ready_tx, ready) = sync_channel(1);
        let (finished, mut done) = tokio::sync::oneshot::channel();
        let worker = std::thread::Builder::new()
            .name("mirrorjam-signals".into())
            .spawn(move || {
                let Ok(runtime) = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                else {
                    let _ = ready_tx.send(false);
                    return;
                };
                runtime.block_on(async move {
                    use tokio::signal::unix::{SignalKind, signal};
                    let (Ok(mut term), Ok(mut interrupt)) = (
                        signal(SignalKind::terminate()),
                        signal(SignalKind::interrupt()),
                    ) else {
                        let _ = ready_tx.send(false);
                        return;
                    };
                    if ready_tx.send(true).is_err() {
                        return;
                    }
                    tokio::select! {
                        _ = &mut done => return,
                        _ = term.recv() => {},
                        _ = interrupt.recv() => {},
                    }
                    let _ = stop_tx.try_send(());
                    tokio::select! {
                        _ = &mut done => {},
                        _ = tokio::time::sleep(grace) => {
                            // No successful shutdown claim: the durable checkpoint
                            // is the sole recovery boundary after forced exit.
                            std::process::exit(124);
                        }
                    }
                });
            })
            .map_err(|_| "Cannot start signal supervisor.")?;
        if ready.recv() != Ok(true) {
            let _ = worker.join();
            return Err("Cannot register Unix signal handlers.".into());
        }
        Ok(Self {
            stop,
            finished: Some(finished),
            worker: Some(worker),
        })
    }

    pub fn receiver(&self) -> &Receiver<()> {
        &self.stop
    }
}

impl Drop for Supervisor {
    fn drop(&mut self) {
        if let Some(finished) = self.finished.take() {
            let _ = finished.send(());
        }
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    #[ignore = "subprocess fixture; sends real Unix signals"]
    fn deadline_child() {
        let _supervisor = Supervisor::with_grace(std::time::Duration::from_millis(500)).unwrap();
        println!("NATIVE_DEADLINE_READY");
        std::thread::sleep(std::time::Duration::from_secs(60));
        panic!("shutdown deadline failed");
    }

    #[test]
    fn supervisor_registers_and_disarms_without_signal() {
        let supervisor = Supervisor::start().unwrap();
        assert_eq!(
            supervisor.receiver().try_recv(),
            Err(std::sync::mpsc::TryRecvError::Empty)
        );
        drop(supervisor);
    }
}
