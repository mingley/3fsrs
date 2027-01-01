//! `threefs auth` issues the certificates of a cluster. The other commands
//! find theirs through [`security`].

use std::env;
use std::io::Write;
use std::net::SocketAddr;
use std::path::Path;

use threefs_core::{NodeId, Result, StatusCode, ThreeFsError};
use threefs_net::{CertificateAuthority, Identity, Protection, Role, Security};

const DIRECTORY: &str = "THREEFS_CERTIFICATE_DIR";
const PROTECTION: &str = "THREEFS_PROTECTION";
const DEFAULT_DAYS: u32 = 365;

const USAGE: &str = "\
Usage: threefs auth create AUTHORITY
       threefs auth issue AUTHORITY ROLE ID DIR [DAYS]
       threefs auth revoke AUTHORITY CERTIFICATE
       threefs auth show DIR

Certificates let the processes of a cluster recognize each other, limit what
each may do, and encrypt their traffic. Every process of a cluster needs one, or
none of them.

Create makes the authority of one cluster in a new directory AUTHORITY. Whoever
has its key.pem can enter the cluster in any role, so keep it off the servers.

Issue writes a certificate and its key to DIR, valid for DAYS (default 365).
ROLE is manager, storage, meta, worker, client, admin or monitor, which can only
read metrics. ID is the number that the process has in its own command. For a
client, admin or monitor it is any number, best a different one for each machine
or person. Copy DIR to the machine over a safe
channel, and keep its key.pem private.

To renew, issue into the same DIR again and copy its files. Running processes
notice that within 30 seconds, without a restart. An expired certificate stops
its process from taking part, so renew in time. Show prints whose DIR it is.

Revoke adds a certificate to AUTHORITY/crl.pem. Copy that file into the
directory of every process. Connections of the revoked certificate then end
within 30 seconds.

Every other command that uses the network takes its certificate from here:

    THREEFS_CERTIFICATE_DIR=DIR
    THREEFS_PROTECTION=encrypted    the default
    THREEFS_PROTECTION=handshake    check certificates, then send plain data

Handshake is faster, but only safe where nobody else can read or send packets.
All processes of a cluster need the same setting. Without a certificate a
process believes everyone on the network.";

fn invalid(message: impl Into<String>) -> ThreeFsError {
    ThreeFsError::new(StatusCode::InvalidArgument, message)
}

fn number(value: &str, what: &str) -> Result<u32> {
    value
        .parse()
        .map_err(|_| invalid(format!("{what} must be a number")))
}

fn protection(value: Option<&str>) -> Result<Protection> {
    match value {
        None | Some("encrypted") => Ok(Protection::Encrypted),
        Some("handshake") => Ok(Protection::Handshake),
        Some(_) => Err(invalid(format!(
            "{PROTECTION} must be encrypted or handshake"
        ))),
    }
}

/// The certificate that the environment names, if any.
pub(crate) fn security() -> Result<Security> {
    let level = env::var_os(PROTECTION);
    let level = level.as_ref().map(|value| value.to_string_lossy());
    let level = protection(level.as_deref())?;
    match env::var_os(DIRECTORY) {
        Some(dir) => Security::open(Path::new(&dir), level),
        // A setting that does nothing would look like protection.
        None if env::var_os(PROTECTION).is_some() => {
            Err(invalid(format!("{PROTECTION} needs {DIRECTORY}")))
        }
        None => Ok(Security::trusted_network()),
    }
}

/// Like [`security`], for a server. Says so if it believes a whole network.
pub(crate) fn server_security(addr: SocketAddr) -> Result<Security> {
    let security = security()?;
    if security.identity().is_none() && !addr.ip().is_loopback() {
        eprintln!(
            "warning: whoever reaches {addr} can read and change everything, see threefs auth --help"
        );
    }
    Ok(security)
}

pub fn run(args: &[String], out: &mut impl Write) -> Result<()> {
    let args: Vec<_> = args.iter().map(String::as_str).collect();
    match args[..] {
        ["help" | "-h" | "--help"] => writeln!(out, "{USAGE}")?,
        ["create", authority] => {
            CertificateAuthority::create(Path::new(authority))?;
            writeln!(out, "created {authority}, keep its key.pem off the servers")?;
        }
        ["issue", authority, role, id, dir] => issue(authority, role, id, dir, DEFAULT_DAYS, out)?,
        ["issue", authority, role, id, dir, days] => {
            issue(authority, role, id, dir, number(days, "DAYS")?, out)?;
        }
        ["revoke", authority, certificate] => {
            let authority_dir = Path::new(authority);
            let authority = CertificateAuthority::open(authority_dir)?;
            let identity = authority.revoke(Path::new(certificate))?;
            let list = authority_dir.join("crl.pem");
            writeln!(
                out,
                "revoked a certificate of {identity}, now copy {} to every process",
                list.display()
            )?;
        }
        ["show", dir] => {
            let security = Security::open(Path::new(dir), Protection::default())?;
            let identity = security
                .identity()
                .ok_or_else(|| invalid("no certificate"))?;
            writeln!(out, "{identity}")?;
        }
        _ => return Err(invalid(USAGE)),
    }
    Ok(())
}

fn issue(
    authority: &str,
    role: &str,
    id: &str,
    dir: &str,
    days: u32,
    out: &mut impl Write,
) -> Result<()> {
    let identity = Identity {
        role: role.parse::<Role>()?,
        node: NodeId(number(id, "ID")?),
    };
    CertificateAuthority::open(Path::new(authority))?.issue(identity, days, Path::new(dir))?;
    writeln!(out, "{dir} belongs to {identity} for {days} days")?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn call(args: &[&str]) -> Result<String> {
        let args: Vec<_> = args.iter().map(|&arg| arg.to_owned()).collect();
        let mut out = Vec::new();
        run(&args, &mut out)?;
        Ok(String::from_utf8(out).unwrap())
    }

    #[test]
    fn certificates_are_issued_shown_and_revoked() -> Result<()> {
        let root = std::env::temp_dir().join(format!("threefs-auth-cli-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let path = |name: &str| root.join(name).to_str().unwrap().to_owned();
        let (ca, node) = (path("ca"), path("node"));
        call(&["create", &ca])?;
        call(&["issue", &ca, "storage", "7", &node, "30"])?;
        assert_eq!(call(&["show", &node])?, "storage 7\n");
        assert!(call(&["revoke", &ca, &format!("{node}/cert.pem")])?.contains("storage 7"));
        for bad in [
            &["create", &ca][..],
            &["issue", &ca, "root", "7", &node],
            &["issue", &ca, "storage", "x", &node],
            &["issue", &ca, "storage", "8", &node],
            &["issue", &ca, "storage", "7", &node, "0"],
            &["show", &ca],
            &["show"],
            &[],
        ] {
            assert!(call(bad).is_err(), "{bad:?}");
        }
        std::fs::remove_dir_all(&root)?;
        Ok(())
    }

    #[test]
    fn protection_is_never_lowered_by_a_typing_error() {
        assert_eq!(protection(None).unwrap(), Protection::Encrypted);
        assert_eq!(
            protection(Some("handshake")).unwrap(),
            Protection::Handshake
        );
        assert!(protection(Some("Encrypted")).is_err());
        assert!(protection(Some("")).is_err());
    }
}
