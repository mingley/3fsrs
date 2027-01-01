//! Proof that an administrative request comes from someone who knows the
//! cluster's admin secret. The secret never crosses the network, and a
//! recorded request cannot be used again. This neither encrypts anything nor
//! protects traffic between managers and nodes. Certificates do both, see
//! [`threefs_net::Security`], and the secret is then a second factor.

use std::collections::BTreeMap;
use std::fmt;
use std::io::Read;
use std::path::Path;
use std::sync::Mutex;

use bytes::Bytes;
use hmac::{Hmac, Mac};
use sha2::Sha256;
use threefs_core::{Result, StatusCode, ThreeFsError};
use threefs_proto::services::{
    Authorized, ChangeManager, ImportState, Mutate, RpcRequest, SetConfig, TagClients,
};

const NONCE_BYTES: usize = 32;
const MIN_SECRET_BYTES: usize = 16;
const MAX_SECRET_BYTES: u64 = 4096;
/// A nonce is used at once, so only a short time and few of them are needed.
const NONCE_MICROS: u64 = 30_000_000;
const MAX_NONCES: usize = 4096;

/// Methods that change the cluster on behalf of an operator.
pub(crate) const fn is_admin(method: u16) -> bool {
    matches!(
        method,
        Mutate::METHOD_ID
            | ChangeManager::METHOD_ID
            | SetConfig::METHOD_ID
            | ImportState::METHOD_ID
            | TagClients::METHOD_ID
    )
}

#[derive(Clone)]
pub struct AdminSecret(Hmac<Sha256>);

impl fmt::Debug for AdminSecret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("AdminSecret")
    }
}

fn denied(message: &str) -> ThreeFsError {
    ThreeFsError::new(StatusCode::PermissionDenied, message)
}

impl AdminSecret {
    pub fn new(secret: &[u8]) -> Result<Self> {
        if secret.len() < MIN_SECRET_BYTES {
            return Err(ThreeFsError::new(
                StatusCode::InvalidArgument,
                "the admin secret needs at least 16 bytes",
            ));
        }
        let mac = Hmac::new_from_slice(secret)
            .map_err(|_| ThreeFsError::new(StatusCode::Internal, "invalid HMAC key"))?;
        Ok(Self(mac))
    }

    /// Read a file that other users cannot access. White space around the
    /// secret does not count.
    pub fn read(path: &Path) -> Result<Self> {
        use std::os::unix::fs::PermissionsExt;
        let file = std::fs::File::open(path)?;
        if file.metadata()?.permissions().mode() & 0o007 != 0 {
            return Err(denied("every user can access the admin secret file"));
        }
        let mut secret = Vec::new();
        file.take(MAX_SECRET_BYTES).read_to_end(&mut secret)?;
        Self::new(secret.trim_ascii())
    }

    fn mac(&self, nonce: &[u8], method: u16, cluster: u64, body: &[u8]) -> Hmac<Sha256> {
        let mut mac = self.0.clone();
        // All but the body have a fixed length.
        mac.update(nonce);
        mac.update(&method.to_be_bytes());
        mac.update(&cluster.to_be_bytes());
        mac.update(body);
        mac
    }

    pub(crate) fn authorize(
        &self,
        cluster: u64,
        nonce: Bytes,
        method: u16,
        body: Bytes,
    ) -> Result<Authorized> {
        if nonce.len() != NONCE_BYTES {
            return Err(denied("invalid challenge"));
        }
        let mac = self.mac(&nonce, method, cluster, &body);
        Ok(Authorized {
            cluster,
            nonce,
            method,
            body,
            proof: Bytes::copy_from_slice(&mac.finalize().into_bytes()),
        })
    }
}

/// The nonces that one manager issued.
#[derive(Default)]
pub(crate) struct Challenges(Mutex<BTreeMap<Bytes, u64>>);

impl Challenges {
    pub(crate) fn issue(&self, now: u64) -> Result<Bytes> {
        let mut nonce = [0; NONCE_BYTES];
        std::fs::File::open("/dev/urandom")?.read_exact(&mut nonce)?;
        let nonce = Bytes::copy_from_slice(&nonce);
        let mut open = self.0.lock().unwrap();
        open.retain(|_, until| now < *until);
        if open.len() >= MAX_NONCES {
            return Err(ThreeFsError::new(
                StatusCode::Unavailable,
                "too many open challenges",
            ));
        }
        open.insert(nonce.clone(), now + NONCE_MICROS);
        Ok(nonce)
    }

    pub(crate) fn verify(&self, secret: &AdminSecret, ask: &Authorized, now: u64) -> Result<()> {
        let until = self.0.lock().unwrap().remove(&ask.nonce);
        if until.is_none_or(|until| now >= until) {
            return Err(denied("unknown or used challenge"));
        }
        secret
            .mac(&ask.nonce, ask.method, ask.cluster, &ask.body)
            .verify_slice(&ask.proof)
            .map_err(|_| denied("wrong admin secret"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_proof_works_once_and_only_for_its_request() -> Result<()> {
        let secret = AdminSecret::new(b"0123456789abcdef")?;
        let challenges = Challenges::default();
        let ask = |nonce| secret.authorize(7, nonce, 36, Bytes::from_static(b"body"));
        let good = ask(challenges.issue(0)?)?;
        challenges.verify(&secret, &good, 1)?;
        assert!(challenges.verify(&secret, &good, 1).is_err());
        let changes: [fn(&mut Authorized); 4] = [
            |ask| ask.body = Bytes::from_static(b"Body"),
            |ask| ask.method = 35,
            |ask| ask.cluster = 8,
            |ask| ask.proof = ask.proof.slice(..31),
        ];
        for change in changes {
            let mut bad = ask(challenges.issue(0)?)?;
            change(&mut bad);
            assert!(challenges.verify(&secret, &bad, 1).is_err());
        }
        let late = ask(challenges.issue(0)?)?;
        assert!(challenges.verify(&secret, &late, NONCE_MICROS).is_err());
        let other = AdminSecret::new(b"0123456789abcdeF")?;
        let forged = other.authorize(7, challenges.issue(0)?, 36, Bytes::new())?;
        assert!(challenges.verify(&secret, &forged, 1).is_err());
        assert!(AdminSecret::new(b"short").is_err());
        Ok(())
    }
}
