//! One number for everything that processes of a cluster say to each other.
//!
//! Both sides of a connection tell each other their number when they connect.
//! Each change of a message, a method or the meaning of either gets the next
//! number, and a line here. `docs/COMPATIBILITY.md` has the rules.
//!
//! | Number | Added |
//! |-------:|-------|
//! | 1 | All messages that had no number yet |
//! | 2 | `RegisterTarget::complete`. Patches of chunks between storage servers (private methods 117 to 119) |
//! | 3 | How a storage server compares a returning target with its own (private methods 96 and 97). Such a target takes patches |

/// What this build speaks.
pub const CURRENT: u8 = 3;

/// The lowest number of a peer that this build works with. Raising it ends
/// rolling upgrades from builds below, so do it at least one release later than
/// the number that made the old way unnecessary.
pub const OLDEST: u8 = 1;

/// The newest format of metadata that this build stores or passes on in a log.
/// Neither a backup of an older build nor the program before an upgrade could
/// read more. So a build first learns to read a format, and only a later
/// release raises this number.
pub const STORED: u8 = 1;

const _: () = assert!(OLDEST <= CURRENT && STORED <= CURRENT);
