//! Broker-independent resource and recovery policies.
use crate::PortError;
use std::time::Duration;

#[derive(Clone, Copy)]
pub struct Budget {
    max_bytes: usize,
    max_records: usize,
    bytes: usize,
    records: usize,
}

impl Budget {
    pub fn new(max_bytes: usize, max_records: usize) -> Result<Self, PortError> {
        if max_bytes == 0 || max_records == 0 {
            return Err(PortError::Rejected);
        }
        Ok(Self {
            max_bytes,
            max_records,
            bytes: 0,
            records: 0,
        })
    }

    pub fn admit(&mut self, bytes: usize) -> Result<Lease<'_>, PortError> {
        let next = self.bytes.checked_add(bytes).ok_or(PortError::Rejected)?;
        if bytes > self.max_bytes {
            return Err(PortError::Rejected);
        }
        if next > self.max_bytes || self.records >= self.max_records {
            return Err(PortError::Unavailable);
        }
        self.bytes = next;
        self.records += 1;
        Ok(Lease {
            budget: self,
            bytes,
        })
    }
}

/// Scoped admission for the synchronous owner. Not a cross-thread queue.
pub struct Lease<'a> {
    budget: &'a mut Budget,
    bytes: usize,
}

impl Drop for Lease<'_> {
    fn drop(&mut self) {
        self.budget.bytes -= self.bytes;
        self.budget.records -= 1;
    }
}

/// Include payload/key and all header names and values, without copying.
pub fn record_bytes(
    key: usize,
    value: usize,
    headers: impl IntoIterator<Item = (usize, usize)>,
) -> Result<usize, PortError> {
    let mut total = key.checked_add(value).ok_or(PortError::Rejected)?;
    for (name, value) in headers {
        total = total
            .checked_add(name)
            .and_then(|n| n.checked_add(value))
            .ok_or(PortError::Rejected)?;
    }
    Ok(total)
}

/// Only explicitly read-only/pre-admission failures may be retried in place.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Operation {
    ReadOnly,
    BeforeAdmission,
    Delivery,
    Commit,
}

pub fn retry_delay(
    operation: Operation,
    error: PortError,
    attempt: u32,
    entropy: u64,
) -> Option<Duration> {
    if !matches!(operation, Operation::ReadOnly | Operation::BeforeAdmission)
        || error != PortError::Unavailable
        || attempt >= 5
    {
        return None;
    }
    let ceiling = 100_u64 << attempt;
    Some(Duration::from_millis(ceiling / 2 + entropy % (ceiling / 2 + 1)))
}

/// Offset distance, not a count of eligible records.
pub fn durable_lag(low: i64, high: i64, committed: Option<i64>) -> Option<u64> {
    let position = committed?;
    if low < 0 || high < low || position < low || position > high {
        return None;
    }
    u64::try_from(high - position).ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn budget_rejects_oversize_and_releases_on_drop() {
        let mut budget = Budget::new(10, 1).unwrap();
        assert!(matches!(budget.admit(11), Err(PortError::Rejected)));
        drop(budget.admit(10).unwrap());
        assert!(budget.admit(10).is_ok());
        assert_eq!(record_bytes(2, 3, [(1, 4)]), Ok(10));
        assert_eq!(
            record_bytes(usize::MAX, 1, []),
            Err(PortError::Rejected)
        );
    }

    #[test]
    fn retry_is_bounded_and_never_replays_uncertain_writes() {
        for operation in [Operation::Delivery, Operation::Commit] {
            assert!(retry_delay(operation, PortError::Unavailable, 0, 0).is_none());
        }
        assert!(retry_delay(Operation::ReadOnly, PortError::Ambiguous, 0, 0).is_none());
        assert!(retry_delay(Operation::ReadOnly, PortError::Unavailable, 5, 0).is_none());
        assert_eq!(
            retry_delay(Operation::ReadOnly, PortError::Unavailable, 0, 0),
            Some(Duration::from_millis(50))
        );
    }

    #[test]
    fn lag_is_unknown_for_missing_or_expired_positions() {
        assert_eq!(durable_lag(2, 10, Some(4)), Some(6));
        assert_eq!(durable_lag(2, 10, Some(10)), Some(0));
        assert_eq!(durable_lag(2, 10, Some(1)), None);
        assert_eq!(durable_lag(2, 10, None), None);
        assert_eq!(durable_lag(2, 10, Some(11)), None);
    }
}
