//! Infrastructure-independent replication domain values.

use std::error::Error;
use std::fmt;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Partition(i32);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InvalidPartition;

impl fmt::Display for InvalidPartition {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("partition must be nonnegative")
    }
}

impl Error for InvalidPartition {}

impl Partition {
    pub fn new(value: i32) -> Result<Self, InvalidPartition> {
        if value < 0 {
            return Err(InvalidPartition);
        }
        Ok(Self(value))
    }

    pub fn get(self) -> i32 {
        self.0
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RecordOffset(i64);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InvalidOffset;

impl fmt::Display for InvalidOffset {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("record offset must be nonnegative and allow a next offset")
    }
}

impl Error for InvalidOffset {}

impl RecordOffset {
    pub fn new(value: i64) -> Result<Self, InvalidOffset> {
        if value < 0 || value == i64::MAX {
            return Err(InvalidOffset);
        }
        Ok(Self(value))
    }

    pub fn get(self) -> i64 {
        self.0
    }

    /// Arithmetic only: this is not authorization to commit.
    pub fn next_position(self) -> i64 {
        self.0 + 1
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn partition_rejects_negative_values() {
        assert_eq!(Partition::new(-1), Err(InvalidPartition));
        assert_eq!(Partition::new(0).map(Partition::get), Ok(0));
    }

    #[test]
    fn offsets_require_representable_next_position() {
        assert_eq!(RecordOffset::new(-1), Err(InvalidOffset));
        assert_eq!(RecordOffset::new(i64::MAX), Err(InvalidOffset));
        assert_eq!(
            RecordOffset::new(i64::MAX - 1).map(RecordOffset::next_position),
            Ok(i64::MAX)
        );
        assert_eq!(RecordOffset::new(7).map(RecordOffset::get), Ok(7));
    }
}
