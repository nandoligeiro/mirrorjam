//! Pure lifecycle transitions; no native I/O or signal handling.

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Lifecycle {
    Starting,
    Running,
    Draining,
    Stopped,
    Failed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Event {
    Ready,
    StopRequested,
    Drained,
    Failure,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InvalidTransition;

impl Lifecycle {
    pub fn transition(self, event: Event) -> Result<Self, InvalidTransition> {
        use Event::*;
        match (self, event) {
            (Self::Starting, Ready) => Ok(Self::Running),
            (Self::Starting | Self::Running, StopRequested) => Ok(Self::Draining),
            (Self::Draining, StopRequested) => Ok(Self::Draining),
            (Self::Draining, Drained) => Ok(Self::Stopped),
            (Self::Starting | Self::Running | Self::Draining, Failure) => Ok(Self::Failed),
            _ => Err(InvalidTransition),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cooperative_stop_is_idempotent_and_terminal() {
        let running = Lifecycle::Starting.transition(Event::Ready).unwrap();
        let draining = running.transition(Event::StopRequested).unwrap();
        assert_eq!(draining.transition(Event::StopRequested), Ok(draining));
        let stopped = draining.transition(Event::Drained).unwrap();
        assert_eq!(stopped, Lifecycle::Stopped);
        for event in [
            Event::Ready,
            Event::StopRequested,
            Event::Drained,
            Event::Failure,
        ] {
            assert_eq!(stopped.transition(event), Err(InvalidTransition));
        }
    }

    #[test]
    fn failure_is_terminal_and_drain_requires_stop_request() {
        assert_eq!(
            Lifecycle::Running.transition(Event::Drained),
            Err(InvalidTransition)
        );
        for state in [Lifecycle::Starting, Lifecycle::Running, Lifecycle::Draining] {
            assert_eq!(state.transition(Event::Failure), Ok(Lifecycle::Failed));
        }
        assert_eq!(
            Lifecycle::Failed.transition(Event::Ready),
            Err(InvalidTransition)
        );
    }
}
