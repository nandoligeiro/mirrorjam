//! Local assignment epochs and confirmed-prefix coordination.
//! Broker generation fencing must be provided independently by the adapter.

use crate::PortError;
use mirrorjam_core::{Partition, RecordOffset};
use std::collections::BTreeMap;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Ticket {
    epoch: u64,
    partition: Partition,
    offset: RecordOffset,
}

impl Ticket {
    pub fn partition(self) -> Partition {
        self.partition
    }

    pub fn offset(self) -> RecordOffset {
        self.offset
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Pending {
    Delivery(Ticket),
    Commit(Ticket),
}

struct Lane {
    next: i64,
    pending: Option<Pending>,
}

/// One coordinator per poll owner. A new assignment invalidates every old ticket.
/// An ambiguous commit or failed delivery requires a fresh durable assignment.
#[derive(Default)]
pub struct Ownership {
    epoch: u64,
    lanes: BTreeMap<i32, Lane>,
    halted: bool,
}

impl Ownership {
    pub fn revoke(&mut self) {
        self.lanes.clear();
        self.halted = true;
    }

    pub fn assign(&mut self, positions: &[(Partition, RecordOffset)]) -> Result<(), PortError> {
        self.revoke();
        let epoch = self.epoch.checked_add(1).ok_or(PortError::Rejected)?;
        let mut lanes = BTreeMap::new();
        for &(partition, offset) in positions {
            if lanes
                .insert(
                    partition.get(),
                    Lane {
                        next: offset.get(),
                        pending: None,
                    },
                )
                .is_some()
            {
                return Err(PortError::Rejected);
            }
        }
        self.epoch = epoch;
        self.lanes = lanes;
        self.halted = false;
        Ok(())
    }

    pub fn admit(
        &mut self,
        partition: Partition,
        offset: RecordOffset,
    ) -> Result<Ticket, PortError> {
        if self.halted {
            return Err(PortError::Rejected);
        }
        let lane = self
            .lanes
            .get_mut(&partition.get())
            .ok_or(PortError::Rejected)?;
        if lane.pending.is_some() || offset.get() < lane.next {
            return Err(PortError::Rejected);
        }
        let ticket = Ticket {
            epoch: self.epoch,
            partition,
            offset,
        };
        lane.pending = Some(Pending::Delivery(ticket));
        Ok(ticket)
    }

    fn lane(&mut self, ticket: Ticket) -> Result<&mut Lane, PortError> {
        if self.halted || ticket.epoch != self.epoch {
            return Err(PortError::Rejected);
        }
        self.lanes
            .get_mut(&ticket.partition.get())
            .ok_or(PortError::Rejected)
    }

    /// Call only after confirmed target delivery. Returns the candidate checkpoint.
    pub fn delivered(&mut self, ticket: Ticket) -> Result<i64, PortError> {
        let lane = self.lane(ticket)?;
        if lane.pending != Some(Pending::Delivery(ticket)) {
            return Err(PortError::Rejected);
        }
        lane.pending = Some(Pending::Commit(ticket));
        Ok(ticket.offset.next_position())
    }

    /// Commit closure must use the current broker group generation and return
    /// success only after broker acknowledgement. No local retry after ambiguity.
    pub fn commit(
        &mut self,
        ticket: Ticket,
        write: impl FnOnce(Partition, i64) -> Result<(), PortError>,
    ) -> Result<(), PortError> {
        let lane = self.lane(ticket)?;
        if lane.pending != Some(Pending::Commit(ticket)) {
            return Err(PortError::Rejected);
        }
        let next = ticket.offset.next_position();
        if let Err(error) = write(ticket.partition, next) {
            self.revoke();
            return Err(error);
        }
        lane.next = next;
        lane.pending = None;
        Ok(())
    }

    pub fn delivery_failed(&mut self, ticket: Ticket) -> Result<(), PortError> {
        if self.lane(ticket)?.pending != Some(Pending::Delivery(ticket)) {
            return Err(PortError::Rejected);
        }
        self.revoke();
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn p(value: i32) -> Partition {
        Partition::new(value).unwrap()
    }

    fn o(value: i64) -> RecordOffset {
        RecordOffset::new(value).unwrap()
    }

    #[test]
    fn independent_lanes_allow_gaps_but_not_overlap_or_unconfirmed_commit() {
        let mut owner = Ownership::default();
        owner.assign(&[(p(0), o(1)), (p(1), o(4))]).unwrap();
        let a = owner.admit(p(0), o(3)).unwrap();
        let b = owner.admit(p(1), o(4)).unwrap();
        assert!(owner.admit(p(0), o(4)).is_err());
        assert!(owner.commit(a, |_, _| panic!("unconfirmed")).is_err());
        assert_eq!(owner.delivered(b), Ok(5));
        owner
            .commit(b, |part, next| {
                assert_eq!((part, next), (p(1), 5));
                Ok(())
            })
            .unwrap();
        assert_eq!(owner.delivered(a), Ok(4));
        owner.commit(a, |_, _| Ok(())).unwrap();
        assert!(owner.admit(p(0), o(3)).is_err());
        assert!(owner.admit(p(0), o(7)).is_ok());
    }

    #[test]
    fn revoke_and_reassign_fence_old_tickets_even_at_same_offset() {
        let mut owner = Ownership::default();
        owner.assign(&[(p(0), o(0))]).unwrap();
        let old = owner.admit(p(0), o(0)).unwrap();
        owner.delivered(old).unwrap();
        owner.revoke();
        owner.assign(&[(p(0), o(0))]).unwrap();
        let new = owner.admit(p(0), o(0)).unwrap();
        assert_ne!(old, new);
        assert!(owner.commit(old, |_, _| panic!("stale")).is_err());
        assert!(owner.delivered(old).is_err());
        assert!(owner.delivered(new).is_ok());
    }

    #[test]
    fn ambiguous_commit_halts_all_lanes_until_durable_recovery() {
        let mut owner = Ownership::default();
        owner.assign(&[(p(0), o(0)), (p(1), o(0))]).unwrap();
        let ticket = owner.admit(p(0), o(0)).unwrap();
        owner.delivered(ticket).unwrap();
        assert_eq!(
            owner.commit(ticket, |_, _| Err(PortError::Ambiguous)),
            Err(PortError::Ambiguous)
        );
        assert!(owner.admit(p(1), o(0)).is_err());
        owner.assign(&[(p(0), o(1))]).unwrap();
        assert!(owner.admit(p(0), o(0)).is_err());
        assert!(owner.admit(p(0), o(1)).is_ok());
    }

    #[test]
    fn duplicate_assignment_and_delivery_failure_fail_closed() {
        let mut owner = Ownership::default();
        assert!(owner.assign(&[(p(0), o(0)), (p(0), o(1))]).is_err());
        assert!(owner.admit(p(0), o(0)).is_err());
        owner.assign(&[(p(0), o(0))]).unwrap();
        let ticket = owner.admit(p(0), o(0)).unwrap();
        owner.delivery_failed(ticket).unwrap();
        assert!(owner.delivered(ticket).is_err());
    }
}
