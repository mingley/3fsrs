//! A whole cluster under random faults. Everything that the file system
//! confirmed has to be there in the end, and everything has to work again.
//!
//! The ordinary test is short. `bench/faults.sh` runs for as long as you like.
#![cfg(all(target_os = "linux", feature = "fuse"))]

mod fault_site;
mod ports;

use std::str::FromStr;
use std::time::Duration;

use fault_site::load::Load;
use fault_site::{Setup, Site};

fn number<T: FromStr>(name: &str, default: T) -> T {
    std::env::var(name).map_or(default, |text| text.parse().ok().expect("a number"))
}

#[test]
fn nothing_confirmed_is_lost_while_everything_fails() {
    const WORKERS: usize = 6;
    let seed = number("THREEFS_FAULT_SEED", 1);
    let seconds = number("THREEFS_FAULT_SECONDS", 20);
    println!("seed {seed}, {seconds} seconds");
    let Some(mut site) = Site::start(&Setup::new("faults", seed)) else {
        return;
    };
    let mut load = Load::start(&site, seed, WORKERS);
    site.torment(Duration::from_secs(seconds));
    // With `THREEFS_FAULT_BUSY=1`, replicas have to catch up while the workers
    // go on. That is not in the ordinary test, because today a replica may
    // never catch up with keys that change all the time.
    if number("THREEFS_FAULT_BUSY", 0) == 1 {
        site.heal(Duration::from_secs(240));
    }
    site.relent();
    let done = load.finish(Duration::from_secs(120)).unwrap();
    site.heal(Duration::from_secs(240));
    println!("{} faults, {done}", site.faults);

    // Nothing may fail any more, and a new mount knows nothing from before.
    let mount = site.fresh_mount();
    println!("{}", load.check(&mount).unwrap());
    for server in 0..number("THREEFS_FAULT_REPLICAS", 0) {
        site.without_storage(server % site.storage_servers(), || {
            load.check(&mount).unwrap();
        });
    }
    drop(load);
    site.passed();
}
