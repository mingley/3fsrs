//! Agreement among the managers. See `core` for the protocol.

mod core;
mod disk;
mod message;

pub use self::core::{Change, Core, MAX_MEMBERS, Outgoing, Sent, Stored, Timing, Writes};
pub use disk::{Disk, FileDisk, Identity};
pub use message::{Entry, Envelope, Member, Membership, Payload, Reply, Request, Snapshot};
