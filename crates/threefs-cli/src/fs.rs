//! Native filesystem client command.

use std::io::Write;

use threefs_core::{Result, ThreeFsError};

/// The client itself works on any [`threefs_client::FileStore`]. A command
/// has nothing to connect to until storage serves one over the network.
pub fn run(_args: &[String], _out: &mut impl Write) -> Result<()> {
    Err(ThreeFsError::unimplemented(
        "fs: storage chains are not reachable from a separate process yet",
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use threefs_core::StatusCode;

    #[test]
    fn unimplemented_command_fails_explicitly() {
        let mut out = Vec::new();
        let err = run(&[], &mut out).unwrap_err();
        assert_eq!(err.code(), StatusCode::Unimplemented);
        assert!(out.is_empty());
    }
}
