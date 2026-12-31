//! Which chains take new chunks of large files as erasure-coded stripes.

use std::collections::HashMap;
use std::hash::{BuildHasher, Hasher, RandomState};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use threefs_core::ChainId;
use threefs_ec::Layout;
use threefs_ec::routing::{all_groups, serving};
use threefs_mgmtd::RoutingInfo;
use tokio::time::Instant;

/// How long to write replicas after an attempt at a stripe failed. The routing
/// usually shows by then which chain does not serve.
const PAUSE: Duration = Duration::from_secs(10);
/// The same after a chain of fragments was full, which lasts longer.
const FULL_PAUSE: Duration = Duration::from_secs(60);

/// The fragment chains of each replicated chain. Clones share them. Without
/// an entry, all chunks of a chain are replicated.
#[derive(Clone)]
pub struct StripeLayouts(Arc<Shared>);

struct Shared {
    places: Mutex<HashMap<ChainId, Place>>,
    /// Tells stripes apart that several clients make from one version.
    unique: AtomicU64,
}

struct Place {
    layout: Arc<Layout>,
    not_before: Option<Instant>,
}

impl Default for StripeLayouts {
    fn default() -> Self {
        // Keyed from the operating system's random numbers.
        let start = RandomState::new().build_hasher().finish();
        Self(Arc::new(Shared {
            places: Mutex::default(),
            unique: AtomicU64::new(start),
        }))
    }
}

impl StripeLayouts {
    /// Replace all layouts. A pause continues if its layout is still the same.
    pub fn set(&self, layouts: impl IntoIterator<Item = (ChainId, Arc<Layout>)>) {
        let mut places = self.0.places.lock().expect("stripe layout lock");
        let next = layouts.into_iter().map(|(chain, layout)| {
            let old = places.get(&chain).filter(|old| old.layout == layout);
            let not_before = old.and_then(|old| old.not_before);
            (chain, Place { layout, not_before })
        });
        *places = next.collect();
    }

    /// Take every mapping whose fragment chains all serve.
    pub(crate) fn follow(&self, routing: &RoutingInfo) {
        let (groups, _) = all_groups(routing);
        let ready = groups.into_iter().filter(|group| {
            let chains = &group.layout.chains;
            chains.iter().all(|&chain| serving(routing, chain))
        });
        self.set(ready.flat_map(|group| {
            let layout = Arc::new(group.layout);
            let sources = group.sources.into_iter();
            sources.map(move |chain| (chain, Arc::clone(&layout)))
        }));
    }

    pub(crate) fn get(&self, chain: ChainId) -> Option<Arc<Layout>> {
        let mut places = self.0.places.lock().expect("stripe layout lock");
        let place = places.get_mut(&chain)?;
        if place.not_before.is_some_and(|time| Instant::now() < time) {
            return None;
        }
        place.not_before = None;
        Some(Arc::clone(&place.layout))
    }

    pub(crate) fn pause(&self, chain: ChainId, full: bool) {
        let mut places = self.0.places.lock().expect("stripe layout lock");
        if let Some(place) = places.get_mut(&chain) {
            place.not_before = Some(Instant::now() + if full { FULL_PAUSE } else { PAUSE });
        }
    }

    pub(crate) fn unique(&self) -> u64 {
        self.0.unique.fetch_add(1, Ordering::Relaxed)
    }
}
