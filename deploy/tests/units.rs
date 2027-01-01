//! The units and the example configuration have to fit together.

use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};

fn root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).to_path_buf()
}

fn variables(name: &str) -> BTreeSet<String> {
    let text = fs::read_to_string(root().join("etc/threefs").join(name)).expect(name);
    let lines = text.lines().filter(|line| !line.starts_with('#'));
    let pairs = lines.filter_map(|line| line.split_once('='));
    pairs.map(|(key, _)| key.to_owned()).collect()
}

/// Names in `$NAME` and `${NAME}`.
fn used(command: &str) -> BTreeSet<String> {
    let parts = command.split('$').skip(1);
    let names = parts.map(|part| {
        let part = part.trim_start_matches('{');
        let end = part.find(|c: char| !c.is_ascii_uppercase() && c != '_');
        part[..end.unwrap_or(part.len())].to_owned()
    });
    names.collect()
}

#[test]
fn every_unit_finds_its_settings_in_the_examples() {
    let mut units = 0;
    let mut files = BTreeSet::new();
    for entry in fs::read_dir(root().join("systemd")).unwrap() {
        let path = entry.unwrap().path();
        let unit = fs::read_to_string(&path).unwrap();
        let mut known = BTreeSet::new();
        for line in unit.lines() {
            if let Some(file) = line.strip_prefix("EnvironmentFile=/etc/threefs/") {
                // The example for a template with any instance.
                let file = file.replace("gc-%i", "gc-files");
                known.extend(variables(&file));
                files.insert(file);
            }
        }
        // Without one, a process would believe everyone on the network.
        assert!(known.contains("THREEFS_CERTIFICATE_DIR"), "{path:?}");
        let command = unit.lines().find(|line| line.starts_with("ExecStart="));
        let missing: Vec<_> = used(command.unwrap()).difference(&known).cloned().collect();
        assert!(missing.is_empty(), "{path:?} lacks {missing:?}");
        units += 1;
    }
    assert_eq!(units, 7);
    for entry in fs::read_dir(root().join("etc/threefs")).unwrap() {
        let name = entry.unwrap().file_name().into_string().unwrap();
        assert!(files.contains(&name), "no unit reads {name}");
    }
}
