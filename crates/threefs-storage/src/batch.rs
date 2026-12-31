//! Normalize overlapping and adjacent reads without expanding gaps, then
//! scatter the response into the original order. The request budget applies
//! before merging so duplicates cannot defeat admission accounting.

use threefs_core::{ChunkId, ChunkVer, Result, StatusCode, ThreeFsError};

use crate::wire::ReadPart;
use crate::{Content, MAX_KEY, MAX_VALUE, Versioned};

/// Maximum number of ranges, including duplicates, in one read batch.
pub const MAX_BATCH_READS: usize = 128;

/// One logical byte range. The length must be positive. A read may cross EOF.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadRange {
    pub id: ChunkId,
    pub offset: u32,
    pub len: u32,
}

fn invalid(message: &'static str) -> ThreeFsError {
    ThreeFsError::new(StatusCode::InvalidArgument, message)
}

/// Check all keys, offsets and lengths before opening a store or queuing work.
/// Requested lengths, including repeated ranges, may total at most [`MAX_VALUE`].
pub fn validate(ranges: &[ReadRange]) -> Result<()> {
    if !(1..=MAX_BATCH_READS).contains(&ranges.len()) {
        return Err(invalid("invalid read batch size"));
    }
    let mut remaining = MAX_VALUE;
    for range in ranges {
        if !(1..=MAX_KEY).contains(&range.id.as_bytes().len())
            || range.offset as usize > MAX_VALUE
            || !(1..=remaining).contains(&(range.len as usize))
        {
            return Err(invalid("invalid read range or byte budget exceeded"));
        }
        remaining -= range.len as usize;
    }
    Ok(())
}

pub(crate) struct Plan<'a> {
    input: &'a [ReadRange],
    pub ranges: Vec<ReadRange>,
    // One index per input, including duplicate requests.
    slots: Vec<usize>,
}

impl<'a> Plan<'a> {
    pub fn new(input: &'a [ReadRange]) -> Result<Self> {
        validate(input)?;
        let mut order: Vec<_> = (0..input.len()).collect();
        order.sort_unstable_by_key(|&i| (&input[i].id, input[i].offset));

        let mut slots = vec![0; input.len()];
        let mut ranges: Vec<ReadRange> = Vec::with_capacity(input.len());
        for i in order {
            let item = &input[i];
            // Both offset and length have already been bounded by MAX_VALUE.
            if let Some(last) = ranges.last_mut()
                && last.id == item.id
                && item.offset <= last.offset + last.len
            {
                last.len = last.len.max(item.offset + item.len - last.offset);
            } else {
                ranges.push(item.clone());
            }
            slots[i] = ranges.len() - 1;
        }
        Ok(Self {
            input,
            ranges,
            slots,
        })
    }

    /// Expand by slicing the immutable reply. A short read of a merged span
    /// may leave some requested subranges completely beyond EOF. A descriptor
    /// is not subject to ranges and always returned whole.
    pub fn scatter<T>(
        &self,
        parts: &[ReadPart],
        finish: impl Fn(Versioned) -> Result<T>,
    ) -> Result<Vec<T>> {
        self.input
            .iter()
            .zip(&self.slots)
            .map(|(item, &slot)| {
                let (version, content) = match parts.get(slot) {
                    Some(ReadPart::Clean { version, data }) => {
                        let content = data.as_ref().map_or(Content::Absent, |value| {
                            let offset = (item.offset - self.ranges[slot].offset) as usize;
                            Content::Data(value.slice(
                                offset.min(value.len())
                                    ..(offset + item.len as usize).min(value.len()),
                            ))
                        });
                        (version.unwrap_or(ChunkVer(0)), content)
                    }
                    Some(ReadPart::Sealed {
                        version,
                        descriptor,
                    }) => (*version, Content::Sealed(descriptor.clone())),
                    _ => return Err(invalid("unresolved range response")),
                };
                finish(Versioned { version, content })
            })
            .collect()
    }
}

// The codec bounds the frame. Here the exact query supplies additional
// constraints, including a single visibility decision for each sorted key.
pub(crate) fn check_reply(ranges: &[ReadRange], parts: &[ReadPart]) -> Result<()> {
    if parts.len() != ranges.len() {
        return Err(invalid("wrong number of read results"));
    }
    let mut end = false;
    for (i, (range, part)) in ranges.iter().zip(parts).enumerate() {
        if i == 0 || ranges[i - 1].id != range.id {
            end = false;
        } else {
            let consistent = match (&parts[i - 1], part) {
                (ReadPart::Dirty(a), ReadPart::Dirty(b)) => a == b,
                (
                    ReadPart::Clean {
                        version: a,
                        data: x,
                    },
                    ReadPart::Clean {
                        version: b,
                        data: y,
                    },
                ) => a == b && x.is_some() == y.is_some(),
                (ReadPart::Sealed { .. }, ReadPart::Sealed { .. }) => &parts[i - 1] == part,
                _ => false,
            };
            if !consistent {
                return Err(invalid("inconsistent range results for one key"));
            }
        }
        if let ReadPart::Clean {
            data: Some(bytes), ..
        } = part
        {
            if bytes.len() > range.len as usize
                || bytes.len() > MAX_VALUE - range.offset as usize
                || (end && !bytes.is_empty())
            {
                return Err(invalid("range response exceeds request or end of value"));
            }
            end |= bytes.len() < range.len as usize;
        }
    }
    Ok(())
}

/// Replace only the redirected entries. A tombstone carries a version and
/// must satisfy the same floor as a live value. Absence has no version.
pub(crate) fn resolve(parts: &mut [ReadPart], tail: Vec<ReadPart>) -> Result<()> {
    let mut answers = tail.into_iter();
    for part in parts {
        if let ReadPart::Dirty(floor) = part {
            let (answer, version) = match answers.next() {
                Some(answer @ ReadPart::Clean { version, .. }) => (answer, version),
                Some(answer @ ReadPart::Sealed { version, .. }) => (answer, Some(version)),
                _ => {
                    return Err(ThreeFsError::new(
                        StatusCode::TransactionConflict,
                        "expected clean range from tail",
                    ));
                }
            };
            if version < *floor {
                return Err(ThreeFsError::new(
                    StatusCode::ChecksumMismatch,
                    "tail range regressed below committed version",
                ));
            }
            *part = answer;
        }
    }
    if answers.next().is_some() {
        return Err(invalid("unexpected tail ranges"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    fn range(id: u8, offset: u32, len: u32) -> ReadRange {
        ReadRange {
            id: ChunkId::new([id]),
            offset,
            len,
        }
    }
    fn live(version: u32, data: impl Into<Bytes>) -> ReadPart {
        ReadPart::Clean {
            version: Some(ChunkVer(version)),
            data: Some(data.into()),
        }
    }
    #[test]
    fn exact_union_and_original_order_match_a_per_byte_model() -> Result<()> {
        let mut state = 0x959d_128a_u32;
        let mut draw = || {
            state ^= state << 13;
            state ^= state >> 17;
            state ^= state << 5;
            state
        };
        for n in 1..=MAX_BATCH_READS {
            let input: Vec<_> = (0..n)
                .map(|_| range((draw() % 4) as u8, draw() % 80, 1 + draw() % 16))
                .collect();
            let plan = Plan::new(&input)?;
            let mut covered = [[false; 96]; 4];
            let reference = |r: &ReadRange| {
                let key = r.id.as_bytes()[0];
                let length = 57 + u32::from(key);
                (r.offset..(r.offset + r.len).min(length))
                    .map(|p| p as u8 + key)
                    .collect::<Vec<_>>()
            };

            for item in &input {
                let by_key = &mut covered[item.id.as_bytes()[0] as usize];
                by_key[item.offset as usize..(item.offset + item.len) as usize].fill(true);
            }
            let mut parts = Vec::new();
            for item in &plan.ranges {
                let by_key = &mut covered[item.id.as_bytes()[0] as usize];
                for byte in &mut by_key[item.offset as usize..(item.offset + item.len) as usize] {
                    assert!(std::mem::take(byte), "gap fetched or byte fetched twice");
                }
                parts.push(live(2, reference(item)));
            }
            assert!(covered.iter().flatten().all(|&bit| !bit));
            for w in plan.ranges.windows(2) {
                assert!(
                    w[0].id < w[1].id
                        || (w[0].id == w[1].id && w[0].offset + w[0].len < w[1].offset)
                );
            }
            check_reply(&plan.ranges, &parts)?;
            let results = plan.scatter(&parts, Versioned::into_data)?;
            assert_eq!(results.len(), n);
            for (item, value) in input.iter().zip(results) {
                assert_eq!(value.unwrap().as_ref(), reference(item));
            }
        }
        Ok(())
    }
    #[test]
    fn inconsistent_or_impossible_results_fail_the_entire_query() {
        let requests = [range(1, 0, 2), range(1, 5, 2)];
        let first = live(2, "ab");
        let second = live(2, "cd");
        let dirty = ReadPart::Dirty(Some(ChunkVer(2)));
        let removed = ReadPart::Clean {
            version: Some(ChunkVer(2)),
            data: None,
        };

        for reply in [
            vec![first.clone()],
            vec![first.clone(), second.clone(), second.clone()],
            vec![first.clone(), live(3, "cd")],
            vec![first.clone(), removed],
            vec![first.clone(), dirty.clone()],
            vec![dirty, ReadPart::Dirty(None)],
            vec![first, live(2, "cde")],
            vec![live(2, "a"), second],
        ] {
            assert_eq!(
                check_reply(&requests, &reply).unwrap_err().code(),
                StatusCode::InvalidArgument
            );
        }
        let boundary = [range(1, MAX_VALUE as u32, 1)];
        assert!(check_reply(&boundary, &[live(1, "x")]).is_err());
        assert!(check_reply(&boundary, &[live(1, "")]).is_ok());
    }
    #[test]
    fn redirects_preserve_clean_data_and_cannot_regress_on_deletion() -> Result<()> {
        let clean = live(5, "v");
        let dirty = ReadPart::Dirty(Some(ChunkVer(3)));
        let deleted = |version| ReadPart::Clean {
            version,
            data: None,
        };
        let prior = vec![clean.clone(), dirty.clone(), ReadPart::Dirty(None)];
        for bad in [deleted(None), deleted(Some(ChunkVer(2))), live(1, "old")] {
            assert_eq!(
                resolve(&mut prior.clone(), vec![bad, live(1, "x")])
                    .unwrap_err()
                    .code(),
                StatusCode::ChecksumMismatch
            );
        }
        assert_eq!(
            resolve(&mut prior.clone(), vec![dirty]).unwrap_err().code(),
            StatusCode::TransactionConflict
        );
        let mut resolved = prior;
        resolve(
            &mut resolved,
            vec![deleted(Some(ChunkVer(4))), deleted(None)],
        )?;
        assert_eq!(resolved, [clean, deleted(Some(ChunkVer(4))), deleted(None)]);
        Ok(())
    }
}
