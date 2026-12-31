//! Issues and revokes the certificates of one cluster.

use std::fs::{self, DirBuilder, OpenOptions};
use std::io::{ErrorKind, Write};
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

use graviola::hashing::{Hash, Sha256};
use graviola::signing::eddsa::Ed25519SigningKey;
use rcgen::{
    BasicConstraints, CertificateParams, CertificateRevocationListParams, DistinguishedName,
    DnType, ExtendedKeyUsagePurpose, IsCa, Issuer, KeyIdMethod, KeyUsagePurpose, PublicKeyData,
    RevokedCertParams, SerialNumber, SignatureAlgorithm, SigningKey, date_time_ymd,
};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivatePkcs8KeyDer};
use threefs_core::{Result, StatusCode, ThreeFsError};

use super::{CA_FILE, CERTIFICATE_FILE, CRL_FILE, Identity, KEY_FILE, invalid};

const DAY: Duration = Duration::from_secs(24 * 60 * 60);
const AUTHORITY_DAYS: u32 = 3650;
/// Machines may start with a clock that is somewhat behind.
const CLOCK_SKEW: Duration = Duration::from_secs(60 * 60);
const REVOKED_FILE: &str = "revoked";

struct Key {
    private: Ed25519SigningKey,
    public: [u8; 32],
}

fn failed(error: impl std::fmt::Display) -> ThreeFsError {
    ThreeFsError::new(StatusCode::Internal, format!("certificate error: {error}"))
}

fn crypto(error: graviola::Error) -> ThreeFsError {
    failed(format!("{error:?}"))
}

impl Key {
    fn new(private: Ed25519SigningKey) -> Self {
        let public = private.public_key().as_bytes();
        Self { private, public }
    }

    fn generate() -> Result<Self> {
        Ed25519SigningKey::generate().map(Self::new).map_err(crypto)
    }

    fn read(path: &Path) -> Result<Self> {
        let pem = super::read_private(path)?;
        let der = PrivatePkcs8KeyDer::from_pem_slice(&pem).map_err(failed)?;
        let key = Ed25519SigningKey::from_pkcs8_der(der.secret_pkcs8_der());
        key.map(Self::new).map_err(crypto)
    }

    fn pem(&self) -> Result<String> {
        let mut buffer = [0; 128];
        let der = self.private.to_pkcs8_der(&mut buffer).map_err(crypto)?;
        Ok(pem::encode(&pem::Pem::new("PRIVATE KEY", der)))
    }

    fn id(&self) -> Vec<u8> {
        Sha256::hash(&self.public).as_ref()[..20].to_vec()
    }
}

impl PublicKeyData for Key {
    fn der_bytes(&self) -> &[u8] {
        &self.public
    }

    fn algorithm(&self) -> &'static SignatureAlgorithm {
        &rcgen::PKCS_ED25519
    }
}

impl SigningKey for Key {
    fn sign(&self, message: &[u8]) -> std::result::Result<Vec<u8>, rcgen::Error> {
        Ok(self.private.sign(message).to_vec())
    }
}

fn since_epoch() -> Result<Duration> {
    SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .map_err(failed)
}

fn serial() -> Result<SerialNumber> {
    let mut bytes = [0; 16];
    graviola::random::fill(&mut bytes).map_err(crypto)?;
    // Positive, and without leading zeros.
    bytes[0] = bytes[0] & 0x7f | 0x40;
    Ok(SerialNumber::from_slice(&bytes))
}

fn params(name: String, key: &Key, days: u32) -> Result<CertificateParams> {
    let now = since_epoch()?;
    let epoch = date_time_ymd(1970, 1, 1);
    let mut subject = DistinguishedName::new();
    subject.push(DnType::CommonName, name);
    let mut params = CertificateParams::default();
    params.serial_number = Some(serial()?);
    params.distinguished_name = subject;
    params.not_before = epoch + now.saturating_sub(CLOCK_SKEW);
    params.not_after = epoch + now + DAY * days;
    params.key_identifier_method = KeyIdMethod::PreSpecified(key.id());
    Ok(params)
}

/// Replace a file at once, so that a reader never sees half of it.
fn replace(path: &Path, content: &[u8], mode: u32) -> Result<()> {
    let temporary = path.with_extension("new");
    match fs::remove_file(&temporary) {
        Err(error) if error.kind() != ErrorKind::NotFound => return Err(error.into()),
        _ => {}
    }
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(mode)
        .open(&temporary)?;
    file.write_all(content)?;
    file.sync_all()?;
    Ok(fs::rename(&temporary, path)?)
}

fn directory(path: &Path) -> Result<()> {
    Ok(DirBuilder::new().recursive(true).mode(0o700).create(path)?)
}

/// The private key that everything else derives its trust from. Keep its
/// directory away from the machines of the cluster, for example offline. Only
/// `ca.pem` and `crl.pem` in it are public.
pub struct CertificateAuthority {
    dir: PathBuf,
    issuer: Issuer<'static, Key>,
    key_id: KeyIdMethod,
}

impl CertificateAuthority {
    fn new(dir: &Path, key: Key) -> Result<(Self, CertificateParams)> {
        // The name holds the key ID, so that two authorities stay distinct
        // while a cluster moves from one to the other.
        let name = format!("3fsrs cluster authority {}", hex(&key.id()[..8]));
        let mut params = params(name, &key, AUTHORITY_DAYS)?;
        params.is_ca = IsCa::Ca(BasicConstraints::Constrained(0));
        params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
        let authority = Self {
            dir: dir.to_owned(),
            key_id: KeyIdMethod::PreSpecified(key.id()),
            issuer: Issuer::new(params.clone(), key),
        };
        Ok((authority, params))
    }

    /// Create the authority of a new cluster. Never replaces an existing one.
    pub fn create(dir: &Path) -> Result<Self> {
        directory(dir)?;
        let path = dir.join(KEY_FILE);
        if path.try_exists()? {
            return Err(ThreeFsError::new(
                StatusCode::AlreadyExists,
                format!("{} already exists", path.display()),
            ));
        }
        let key = Key::generate()?;
        let pem = key.pem()?;
        let (authority, params) = Self::new(dir, key)?;
        let certificate = params.self_signed(authority.issuer.key()).map_err(failed)?;
        replace(&dir.join(CA_FILE), certificate.pem().as_bytes(), 0o644)?;
        replace(&path, pem.as_bytes(), 0o600)?;
        authority.publish(&[])?;
        Ok(authority)
    }

    pub fn open(dir: &Path) -> Result<Self> {
        let key = Key::read(&dir.join(KEY_FILE))?;
        Ok(Self::new(dir, key)?.0)
    }

    /// Write a directory that [`super::Security::open`] accepts, with a new
    /// key and certificate. Repeat this with the same identity to renew.
    pub fn issue(&self, identity: Identity, days: u32, out: &Path) -> Result<()> {
        if !(1..=AUTHORITY_DAYS).contains(&days) {
            return Err(invalid("a certificate lasts 1 to 3650 days"));
        }
        directory(out)?;
        let path = out.join(CERTIFICATE_FILE);
        if path.try_exists()? {
            let old = CertificateDer::from_pem_file(&path).map_err(failed)?;
            let old = super::identify(&old)?;
            if old != identity {
                return Err(invalid(format!("{} belongs to {old}", out.display())));
            }
        }
        let key = Key::generate()?;
        let mut params = params(identity.to_string(), &key, days)?;
        params.subject_alt_names = identity
            .names()
            .into_iter()
            .map(|name| Ok(rcgen::SanType::DnsName(name.try_into().map_err(failed)?)))
            .collect::<Result<_>>()?;
        params.is_ca = IsCa::ExplicitNoCa;
        params.use_authority_key_identifier_extension = true;
        params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
        params.extended_key_usages = vec![
            ExtendedKeyUsagePurpose::ServerAuth,
            ExtendedKeyUsagePurpose::ClientAuth,
        ];
        let certificate = params.signed_by(&key, &self.issuer).map_err(failed)?;
        replace(
            &out.join(CA_FILE),
            &fs::read(self.dir.join(CA_FILE))?,
            0o644,
        )?;
        replace(
            &out.join(CRL_FILE),
            &fs::read(self.dir.join(CRL_FILE))?,
            0o644,
        )?;
        // A process that reads in between finds a key that does not match and
        // tries again later.
        replace(&out.join(KEY_FILE), key.pem()?.as_bytes(), 0o600)?;
        replace(&path, certificate.pem().as_bytes(), 0o644)
    }

    /// Add a certificate to `crl.pem` of the authority. This takes effect on
    /// each machine when it gets a copy of that file.
    pub fn revoke(&self, certificate: &Path) -> Result<Identity> {
        let der = CertificateDer::from_pem_file(certificate).map_err(failed)?;
        let identity = super::identify(&der)?;
        let certificate = webpki::EndEntityCert::try_from(&der).map_err(failed)?;
        if certificate.issuer() != self.certificate_subject()? {
            return Err(invalid("another authority issued this certificate"));
        }
        let serial = hex(certificate.serial());
        let path = self.dir.join(REVOKED_FILE);
        let mut list = match fs::read_to_string(&path) {
            Err(error) if error.kind() == ErrorKind::NotFound => String::new(),
            list => list?,
        };
        if !list.lines().any(|line| line == serial) {
            list += &serial;
            list.push('\n');
        }
        let serials = list.lines().map(unhex).collect::<Result<Vec<_>>>()?;
        replace(&path, list.as_bytes(), 0o600)?;
        self.publish(&serials)?;
        Ok(identity)
    }

    fn certificate_subject(&self) -> Result<Vec<u8>> {
        let der = CertificateDer::from_pem_file(self.dir.join(CA_FILE)).map_err(failed)?;
        let certificate = webpki::EndEntityCert::try_from(&der).map_err(failed)?;
        Ok(certificate.subject().to_vec())
    }

    fn publish(&self, serials: &[Vec<u8>]) -> Result<()> {
        let now = since_epoch()?;
        let this_update = date_time_ymd(1970, 1, 1) + now;
        let revoked_certs = serials.iter().map(|serial| RevokedCertParams {
            serial_number: SerialNumber::from_slice(serial),
            revocation_time: this_update,
            reason_code: None,
            invalidity_date: None,
        });
        let list = CertificateRevocationListParams {
            this_update,
            // Nothing enforces this. A machine that misses an update would
            // otherwise stop working.
            next_update: this_update + DAY * AUTHORITY_DAYS,
            crl_number: SerialNumber::from(now.as_secs()),
            issuing_distribution_point: None,
            revoked_certs: revoked_certs.collect(),
            key_identifier_method: self.key_id.clone(),
        };
        let list = list.signed_by(&self.issuer).map_err(failed)?;
        let pem = list.pem().map_err(failed)?;
        replace(&self.dir.join(CRL_FILE), pem.as_bytes(), 0o644)
    }
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn unhex(text: &str) -> Result<Vec<u8>> {
    if text.is_empty() || !text.len().is_multiple_of(2) || !text.is_ascii() {
        return Err(invalid("damaged list of revoked certificates"));
    }
    (0..text.len())
        .step_by(2)
        .map(|at| u8::from_str_radix(&text[at..at + 2], 16))
        .collect::<std::result::Result<_, _>>()
        .map_err(|_| invalid("damaged list of revoked certificates"))
}
