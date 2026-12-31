//! FUSE mount command.

use std::io::Write;

use threefs_core::Result;

pub fn run(_args: &[String], _out: &mut impl Write) -> Result<()> {
    Err(threefs_core::ThreeFsError::unimplemented("threefs fuse"))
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
