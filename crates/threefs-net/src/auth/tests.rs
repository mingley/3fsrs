use super::*;

fn identity(role: Role, node: u32) -> Identity {
    Identity {
        role,
        node: NodeId(node),
    }
}

#[test]
fn only_exact_names_give_an_identity() {
    for name in Role::NAMES {
        let id = identity(name.parse().unwrap(), 42);
        let [exact, any] = id.names();
        assert_eq!(Identity::parse(&exact), Some(id));
        assert_eq!(Identity::parse(&any), None);
    }
    for name in [
        "7.storage.threefs.internal.example.com",
        "7.storage.example.com",
        "7.root.threefs.internal",
        "07.storage.threefs.internal",
        "+7.storage.threefs.internal",
        "7.Storage.threefs.internal",
        "*.storage.threefs.internal",
        "8.7.storage.threefs.internal",
        "4294967296.storage.threefs.internal",
        "7.storagethreefs.internal",
        "",
    ] {
        assert_eq!(Identity::parse(name), None, "{name}");
    }
}

#[test]
fn certificates_expire_for_both_sides() -> Result<()> {
    let dir = std::env::temp_dir().join(format!("threefs-expiry-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    let authority = CertificateAuthority::create(&dir.join("ca"))?;
    let node = dir.join("node");
    authority.issue(identity(Role::Storage, 7), 1, &node)?;
    let provider = Arc::new(rustls_graviola::default_provider());
    let loaded = Credentials::load(&node, Protection::Encrypted, &provider)?;
    let chain = parse_all(&node.join(CERTIFICATE_FILE))?;
    let name = |role, node| ServerName::try_from(server_name(role, node)).unwrap();
    let now = UnixTime::now().as_secs();
    let at = |seconds| UnixTime::since_unix_epoch(Duration::from_secs(seconds));
    let right = name(Role::Storage, Some(NodeId(7)));
    for server in [None, Some(&right), Some(&name(Role::Storage, None))] {
        loaded.verify(&chain, server, at(now))?;
        for wrong in [now + 25 * 60 * 60, now - 2 * 60 * 60] {
            let error = loaded.verify(&chain, server, at(wrong)).unwrap_err();
            assert_eq!(error.code(), StatusCode::PermissionDenied);
        }
    }
    for wrong in [name(Role::Meta, None), name(Role::Storage, Some(NodeId(8)))] {
        assert!(loaded.verify(&chain, Some(&wrong), at(now)).is_err());
    }
    fs::remove_dir_all(&dir)?;
    Ok(())
}
