//! Compares messages with those in a file. Shared with other crates.

use std::collections::BTreeMap;
use std::fmt::Write;
use std::fs;

const ADD: &str = "THREEFS_RECORD_MESSAGES";

pub fn check(path: &str, messages: &BTreeMap<String, Vec<u8>>) {
    let text = fs::read_to_string(path).unwrap_or_default();
    let mut known: BTreeMap<&str, &str> = text
        .lines()
        .map(|line| line.rsplit_once(' ').expect("a name and bytes"))
        .collect();
    let mut added = text.clone();
    let (mut changed, mut new) = (Vec::new(), 0);
    for (name, bytes) in messages {
        let hex = bytes.iter().fold(String::new(), |mut hex, byte| {
            write!(hex, "{byte:02x}").unwrap();
            hex
        });
        match known.remove(name.as_str()) {
            Some(before) if before == hex => {}
            Some(before) => changed.push(format!("{name}\n  was {before}\n  now {hex}")),
            None => {
                writeln!(added, "{name} {hex}").unwrap();
                new += 1;
            }
        }
    }
    changed.extend(known.keys().map(|name| format!("{name}\n  is gone")));
    assert!(
        changed.is_empty(),
        "Other builds can no longer talk to this one, or it cannot read its stored data.\n\
         Undo the change and do it as docs/COMPATIBILITY.md describes: raise\n\
         protocol::CURRENT, and give the new field, variant or method that number.\n\
         Never edit recorded lines in {path}.\n{}",
        changed.join("\n")
    );
    if new == 0 {
        return;
    }
    assert!(
        std::env::var_os(ADD).is_some(),
        "{new} messages are not recorded in {path}. If they are new, raise\n\
         protocol::CURRENT for them, unless this was done since the last release, and run\n\
         this test once with {ADD}=1."
    );
    fs::write(path, added).unwrap();
}
