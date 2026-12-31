//! Erasure-coding worker command.

use std::io::Write;

use threefs_core::{Result, ThreeFsError};

pub fn run(_args: &[String], _out: &mut impl Write) -> Result<()> {
    // The worker exists as `threefs_ec::EcWorker` and runs in the process that
    // coordinates the chains. A daemon needs these operations over the network.
    Err(ThreeFsError::unimplemented("ec-worker daemon"))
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
