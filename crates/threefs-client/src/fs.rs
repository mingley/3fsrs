//! Native filesystem client. File data is available through [`FileData`].
//! The namespace and open files need a metadata service and come next.

mod data;

pub use data::{ChainTables, FileData, ReadOutcome};
