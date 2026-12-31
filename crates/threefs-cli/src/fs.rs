//! Native filesystem client command.

use std::io::Write;

use threefs_core::Result;

pub fn run(_args: &[String], _out: &mut impl Write) -> Result<()> {
    threefs_client::FsClient::connect("local").map(|_| ())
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
