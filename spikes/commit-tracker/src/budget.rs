//! Experimental application-level accounting; excludes native client buffers.

use std::collections::BTreeMap;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limit {
    pub records: usize,
    pub bytes: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
    Full,
    Unknown,
}

pub struct Budget {
    global: Limit,
    partition: Limit,
    used: Limit,
    lanes: BTreeMap<i32, Limit>,
    admitted: BTreeMap<(i32, i64), usize>,
}

impl Budget {
    pub fn new(global: Limit, partition: Limit) -> Self {
        Self {
            global,
            partition,
            used: Limit {
                records: 0,
                bytes: 0,
            },
            lanes: BTreeMap::new(),
            admitted: BTreeMap::new(),
        }
    }

    pub fn used(&self) -> Limit {
        self.used
    }

    pub fn admit(&mut self, partition: i32, offset: i64, bytes: usize) -> Result<(), Error> {
        let lane = self.lanes.get(&partition).copied().unwrap_or(Limit {
            records: 0,
            bytes: 0,
        });
        if self.admitted.contains_key(&(partition, offset))
            || self.used.records >= self.global.records
            || lane.records >= self.partition.records
            || bytes > self.global.bytes.saturating_sub(self.used.bytes)
            || bytes > self.partition.bytes.saturating_sub(lane.bytes)
        {
            return Err(Error::Full);
        }
        self.admitted.insert((partition, offset), bytes);
        self.used.records += 1;
        self.used.bytes += bytes;
        self.lanes.insert(
            partition,
            Limit {
                records: lane.records + 1,
                bytes: lane.bytes + bytes,
            },
        );
        Ok(())
    }

    pub fn release(&mut self, partition: i32, offset: i64) -> Result<(), Error> {
        let bytes = self
            .admitted
            .remove(&(partition, offset))
            .ok_or(Error::Unknown)?;
        let lane = self.lanes.get_mut(&partition).ok_or(Error::Unknown)?;
        lane.records -= 1;
        lane.bytes -= bytes;
        self.used.records -= 1;
        self.used.bytes -= bytes;
        if lane.records == 0 {
            self.lanes.remove(&partition);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn limits(records: usize, bytes: usize) -> Limit {
        Limit { records, bytes }
    }

    #[test]
    fn global_and_partition_limits_are_atomic() {
        let mut b = Budget::new(limits(3, 10), limits(2, 6));
        assert_eq!(b.admit(0, 0, 4), Ok(()));
        assert_eq!(b.admit(0, 1, 3), Err(Error::Full));
        assert_eq!(b.admit(1, 0, 6), Ok(()));
        assert_eq!(b.admit(2, 0, 1), Err(Error::Full));
        assert_eq!(b.used(), limits(2, 10));
        assert_eq!(b.release(0, 0), Ok(()));
        assert_eq!(b.admit(2, 0, 4), Ok(()));
        assert_eq!(b.used(), limits(2, 10));
    }

    #[test]
    fn duplicate_and_unknown_release_do_not_change_accounting() {
        let mut b = Budget::new(limits(2, 10), limits(1, 10));
        assert_eq!(b.admit(0, 0, 0), Ok(()));
        assert_eq!(b.admit(0, 0, 0), Err(Error::Full));
        assert_eq!(b.admit(0, 1, 0), Err(Error::Full));
        assert_eq!(b.release(0, 1), Err(Error::Unknown));
        assert_eq!(b.used(), limits(1, 0));
        assert_eq!(b.release(0, 0), Ok(()));
        assert_eq!(b.release(0, 0), Err(Error::Unknown));
        assert_eq!(b.used(), limits(0, 0));
    }

    #[test]
    fn zero_byte_records_still_consume_record_budget() {
        let mut b = Budget::new(limits(1, 0), limits(1, 0));
        assert_eq!(b.admit(0, 0, 0), Ok(()));
        assert_eq!(b.admit(1, 0, 0), Err(Error::Full));
    }
}
