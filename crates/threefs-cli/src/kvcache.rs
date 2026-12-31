//! KVCache client command.

use std::io::Write;

use threefs_core::{Result, ThreeFsError};

pub fn run(_args: &[String], _out: &mut impl Write) -> Result<()> {
    // The client library needs a chain backend before it can run here.
    Err(ThreeFsError::unimplemented("threefs kvcache"))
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
