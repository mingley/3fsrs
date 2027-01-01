//! The first bytes on a connection: both sides say what they speak.
//!
//! | Bytes | Field |
//! |------:|-------|
//! | 4 | Magic `3FHI`, or `3FOK` from the server |
//! | 1 | [Protocol number](threefs_proto::protocol) |
//! | 1 | Lowest number that the sender works with |
//! | 2 | Length of what follows. Later builds may use it for hints |
//!
//! The client speaks first. The server answers with another magic, because a caller
//! does not always reach a server: if nobody listens on a port any more, the system
//! may give it to another caller. Two callers that try each other's port at the same
//! moment get connected, and so does one that tries its own. Without the difference
//! they would take requests for replies.
//!
//! On a secured connection this is part of what the
//! handshake protects, also if plain frames follow. What a peer may do never
//! depends on its number.

use threefs_core::{Result, StatusCode, ThreeFsError};
use threefs_proto::protocol::{CURRENT, OLDEST};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use crate::auth::refused;

const CLIENT: &[u8; 4] = b"3FHI";
const SERVER: &[u8; 4] = b"3FOK";
/// How a TLS server answers somebody who speaks plainly.
const TLS_ALERT: [u8; 2] = [21, 3];

fn denied(message: impl Into<String>) -> ThreeFsError {
    ThreeFsError::new(StatusCode::PermissionDenied, message)
}

async fn say(stream: &mut (impl AsyncWrite + Unpin), magic: &[u8; 4], number: u8) -> Result<()> {
    let [a, b, c, d] = *magic;
    let hello = [a, b, c, d, number, OLDEST.min(number), 0, 0];
    stream.write_all(&hello).await.map_err(refused)?;
    stream.flush().await.map_err(refused)
}

/// The peer's own number and the lowest one that it accepts.
async fn hear(stream: &mut (impl AsyncRead + Unpin), magic: &[u8; 4]) -> Result<(u8, u8)> {
    // Before the rest, which a stranger may not send.
    let mut start = [0; 4];
    stream.read_exact(&mut start).await.map_err(refused)?;
    if start.starts_with(&TLS_ALERT) {
        return Err(denied(
            "the peer only accepts connections with a certificate",
        ));
    }
    if start == *CLIENT && start != *magic {
        return Err(ThreeFsError::new(
            StatusCode::Unavailable,
            "reached another client, as no server listens there",
        ));
    }
    if start != *magic {
        return Err(denied(
            "the peer expects a certificate to be used, is older than protocol numbers, \
             or is something else",
        ));
    }
    let [number, oldest, high, low] = {
        let mut rest = [0; 4];
        stream.read_exact(&mut rest).await.map_err(refused)?;
        rest
    };
    let mut hints = (&mut *stream).take(u16::from_be_bytes([high, low]).into());
    tokio::io::copy(&mut hints, &mut tokio::io::sink())
        .await
        .map_err(refused)?;
    Ok((number, oldest))
}

/// The number that both speak.
fn agree(own: u8, (number, oldest): (u8, u8)) -> Result<u8> {
    if number < OLDEST {
        return Err(denied(format!(
            "the peer speaks protocol {number}, this build needs at least {OLDEST}"
        )));
    }
    if own < oldest {
        return Err(denied(format!(
            "this build speaks protocol {own}, the peer needs at least {oldest}"
        )));
    }
    Ok(number.min(own))
}

pub(crate) async fn call(
    stream: &mut (impl AsyncRead + AsyncWrite + Unpin),
    own: u8,
) -> Result<u8> {
    say(stream, CLIENT, own).await?;
    agree(own, hear(stream, SERVER).await?)
}

/// Also answers a client of an unsupported build, which can then say why it
/// does not get any further.
pub(crate) async fn answer(
    stream: &mut (impl AsyncRead + AsyncWrite + Unpin),
    own: u8,
) -> Result<u8> {
    let peer = hear(stream, CLIENT).await?;
    say(stream, SERVER, own).await?;
    agree(own, peer)
}

pub(crate) fn check(number: u8) -> u8 {
    assert!((OLDEST..=CURRENT).contains(&number), "unknown protocol");
    number
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn both_sides_agree_or_say_why_not() -> Result<()> {
        let (mut client, mut server) = tokio::io::duplex(64);
        let (one, two) = tokio::join!(call(&mut client, 2), answer(&mut server, 1));
        assert_eq!((one?, two?), (1, 1));

        // The bytes of every build begin like this.
        let mut raw = tokio::io::duplex(64);
        say(&mut raw.0, CLIENT, 2).await?;
        let mut hello = [0; 8];
        raw.1.read_exact(&mut hello).await?;
        assert_eq!(&hello, b"3FHI\x02\x01\x00\x00");

        // A later build, which also has something to add.
        raw.0.write_all(b"3FHI\x09\x02\x00\x03abcnext").await?;
        assert_eq!(hear(&mut raw.1, CLIENT).await?, (9, 2));
        raw.1.read_exact(&mut hello[..4]).await?;
        assert_eq!(&hello[..4], b"next");
        assert_eq!(agree(2, (9, 2))?, 2);
        for (own, peer) in [(1, (9, 2)), (2, (0, 0))] {
            let error = agree(own, peer).unwrap_err();
            assert_eq!(error.code(), StatusCode::PermissionDenied);
        }
        for wrong in [b"\x15\x03\x03\x00", b"\x16\x03\x01\x00", b"\0\0\0\x3c"] {
            raw.0.write_all(wrong).await?;
            assert!(hear(&mut raw.1, CLIENT).await.is_err());
        }
        Ok(())
    }

    #[tokio::test]
    async fn callers_that_reach_no_server_notice() {
        let (mut one, mut two) = tokio::io::duplex(64);
        let both = tokio::join!(call(&mut one, 2), call(&mut two, 2));
        for result in [both.0, both.1] {
            assert_eq!(result.unwrap_err().code(), StatusCode::Unavailable);
        }
    }
}
