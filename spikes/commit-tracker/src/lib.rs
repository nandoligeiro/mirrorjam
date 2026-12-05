#![forbid(unsafe_code)]

pub mod budget;

use std::collections::VecDeque;

#[derive(Debug, PartialEq, Eq)]
pub enum Error {
    StaleEpoch,
    InvalidOffset,
    OutOfOrder,
    Capacity,
    UnknownOffset,
    InvalidEpoch,
}

#[derive(Debug)]
pub struct Tracker {
    epoch: u64,
    active: bool,
    capacity: usize,
    last_seen: Option<i64>,
    safe: Option<i64>,
    pending: VecDeque<(i64, bool)>,
}

impl Tracker {
    pub fn new(epoch: u64, capacity: usize) -> Self {
        Self {
            epoch,
            active: true,
            capacity,
            last_seen: None,
            safe: None,
            pending: VecDeque::new(),
        }
    }

    fn check_epoch(&self, epoch: u64) -> Result<(), Error> {
        if !self.active || epoch != self.epoch {
            return Err(Error::StaleEpoch);
        }
        Ok(())
    }

    pub fn admit(&mut self, epoch: u64, offset: i64) -> Result<(), Error> {
        self.check_epoch(epoch)?;
        if offset < 0 || offset == i64::MAX {
            return Err(Error::InvalidOffset);
        }
        if self.last_seen.is_some_and(|last| offset <= last) {
            return Err(Error::OutOfOrder);
        }
        if self.pending.len() >= self.capacity {
            return Err(Error::Capacity);
        }
        self.pending.push_back((offset, false));
        self.last_seen = Some(offset);
        Ok(())
    }

    pub fn acknowledge(&mut self, epoch: u64, offset: i64) -> Result<Option<i64>, Error> {
        self.check_epoch(epoch)?;
        if let Some(entry) = self.pending.iter_mut().find(|entry| entry.0 == offset) {
            entry.1 = true;
        } else {
            return Err(Error::UnknownOffset);
        }
        let mut advanced = None;
        while let Some(&(offset, true)) = self.pending.front() {
            self.pending.pop_front();
            self.safe = Some(offset + 1);
            advanced = self.safe;
        }
        Ok(advanced)
    }

    pub fn safe_candidate(&self, epoch: u64) -> Result<Option<i64>, Error> {
        self.check_epoch(epoch)?;
        Ok(self.safe)
    }

    pub fn revoke(&mut self) {
        self.active = false;
        self.pending.clear();
        self.safe = None;
    }

    pub fn assign(&mut self, epoch: u64) -> Result<(), Error> {
        if self.active || epoch <= self.epoch {
            return Err(Error::InvalidEpoch);
        }
        *self = Self::new(epoch, self.capacity);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn gap_and_out_of_order_ack() {
        let mut t = Tracker::new(1, 3);
        assert_eq!(t.admit(1, 10), Ok(()));
        assert_eq!(t.admit(1, 14), Ok(()));
        assert_eq!(t.admit(1, 20), Ok(()));
        assert_eq!(t.acknowledge(1, 20), Ok(None));
        assert_eq!(t.acknowledge(1, 10), Ok(Some(11)));
        assert_eq!(t.acknowledge(1, 14), Ok(Some(21)));
        assert_eq!(t.safe_candidate(1), Ok(Some(21)));
    }

    #[test]
    fn stale_epoch_cannot_advance_new_assignment() {
        let mut t = Tracker::new(1, 2);
        assert_eq!(t.admit(1, 10), Ok(()));
        t.revoke();
        assert_eq!(t.safe_candidate(1), Err(Error::StaleEpoch));
        assert_eq!(t.assign(2), Ok(()));
        assert_eq!(t.admit(2, 10), Ok(()));
        assert_eq!(t.acknowledge(1, 10), Err(Error::StaleEpoch));
        assert_eq!(t.safe_candidate(2), Ok(None));
        assert_eq!(t.acknowledge(2, 10), Ok(Some(11)));
    }

    #[test]
    fn capacity_and_invalid_input_fail_closed() {
        let mut t = Tracker::new(1, 1);
        assert_eq!(t.admit(1, -1), Err(Error::InvalidOffset));
        assert_eq!(t.admit(1, i64::MAX), Err(Error::InvalidOffset));
        assert_eq!(t.admit(1, 3), Ok(()));
        assert_eq!(t.admit(1, 3), Err(Error::OutOfOrder));
        assert_eq!(t.admit(1, 4), Err(Error::Capacity));
        assert_eq!(t.acknowledge(1, 4), Err(Error::UnknownOffset));
        assert_eq!(t.safe_candidate(1), Ok(None));
        assert_eq!(t.acknowledge(1, 3), Ok(Some(4)));
        assert_eq!(t.admit(1, 4), Ok(()));
    }

    #[test]
    fn crash_before_commit_allows_replay() {
        let mut before = Tracker::new(1, 1);
        assert_eq!(before.admit(1, 7), Ok(()));
        assert_eq!(before.acknowledge(1, 7), Ok(Some(8)));
        // No broker commit occurred. Restart from durable source position.
        let mut after = Tracker::new(2, 1);
        assert_eq!(after.admit(2, 7), Ok(()));
        assert_eq!(after.safe_candidate(2), Ok(None));
        assert_eq!(after.acknowledge(2, 7), Ok(Some(8)));
    }
}
