//! Reads of immutable extents that bypass the page cache unless it already
//! holds them. `docs/COLD_READ_EXPERIMENT.md` has the reasons and measurements.
//!
//! This is an accelerator, never the only way to read. Every failure, from a
//! kernel that forbids io_uring to an oversized value, is an error on which the
//! caller falls back to an ordinary positioned read. Contents are not verified
//! here.

#[cfg(all(target_os = "linux", feature = "io-uring"))]
mod arena;
#[cfg(all(target_os = "linux", feature = "io-uring"))]
mod cache;
#[cfg(all(target_os = "linux", feature = "io-uring"))]
mod reader;
#[cfg(all(target_os = "linux", feature = "io-uring"))]
mod ring;
#[cfg(all(test, target_os = "linux", feature = "io-uring"))]
mod tests;

#[cfg(all(target_os = "linux", feature = "io-uring"))]
pub use reader::{Buffer, ExtentReader, MAX_READ, Pin, open_direct};
