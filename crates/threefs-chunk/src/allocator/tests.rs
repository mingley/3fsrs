use super::*;
use crate::PAGE;

/// 4 KiB to 64 KiB in regions of 1 MiB.
fn config(regions: u32) -> EngineConfig {
    EngineConfig {
        max_chunk: 64 << 10,
        regions,
    }
}

fn code(result: Result<Lease>) -> StatusCode {
    result.unwrap_err().code()
}

#[test]
fn slots_fill_in_order_and_leave_the_last_region_to_the_reserve() {
    let allocator = Allocator::new(config(3));
    let mut slots = Vec::new();
    for region in 0..2 {
        for slot in 0..256 {
            let lease = allocator.allocate(PAGE).unwrap();
            let expected = Position {
                region,
                class: 0,
                slot,
            };
            assert_eq!(lease.position(), expected);
            slots.push(Some(lease));
        }
    }
    assert_eq!(code(allocator.allocate(1)), StatusCode::NoSpace);
    assert_eq!(allocator.space().free, 0);
    for index in [256, 255, 192, 191, 128, 127, 64, 63, 0] {
        slots[index] = None;
    }
    assert_eq!(allocator.space().free, 9 * 4096);
    // Both are nearly full, so the start of the file comes first.
    for index in [0, 63, 64, 127, 128, 191, 192, 255, 256] {
        let lease = allocator.allocate(1).unwrap();
        let at = lease.position();
        assert_eq!(at.region as usize * 256 + usize::from(at.slot), index);
        slots[index] = Some(lease);
    }

    let small = allocator.allocate_from_reserve(70).unwrap();
    assert_eq!(small.position().region, 2);
    assert_eq!(allocator.active_regions(), 3);
    // Nobody else gets at the holes next to it, not even if they fit exactly.
    for len in [70, RESERVE_LIMIT, 64 << 10] {
        assert_eq!(code(allocator.allocate(len)), StatusCode::NoSpace);
        assert_eq!(code(allocator.borrow(len, u32::MAX)), StatusCode::NoSpace);
    }
    let large = allocator.allocate_from_reserve(RESERVE_LIMIT).unwrap();
    assert_eq!(large.position().region, 2);
    assert!(allocator.allocate_from_reserve(RESERVE_LIMIT + 1).is_err());
    // Another free region takes over, and this one becomes an ordinary one.
    slots.truncate(256);
    assert!(allocator.allocate(PAGE).is_err());
    assert_eq!(
        allocator.allocate(RESERVE_LIMIT).unwrap().position().region,
        2
    );
    drop((slots, small, large));
    assert_eq!((allocator.active_regions(), allocator.used()), (0, 0));
    assert_eq!(allocator.space().free, allocator.space().capacity);
}

#[test]
fn recovery_rejects_every_overlap_and_restores_the_reserve() {
    let allocator = Allocator::new(config(u32::MAX));
    let at = |region, class, slot| Position {
        region,
        class,
        slot,
    };
    let high = at(u32::MAX - 1, 0, 255);
    let pin = allocator.reserve(high, PAGE).unwrap();
    // Slot 17 of 12 KiB shares no byte with slot 255 of 4 KiB, but a region has
    // one class only.
    for bad in [
        high,
        at(u32::MAX, 0, 0),
        at(3, 0, 256),
        at(3, 16, 0),
        at(3, 15, 16),
        at(u32::MAX - 1, 2, 17),
        at(u32::MAX - 1, 15, 15),
    ] {
        let error = allocator.reserve(bad, 1).unwrap_err();
        assert_eq!(error.code(), StatusCode::InvalidArgument, "{bad:?}");
    }
    assert_eq!(allocator.used(), 1);
    drop(pin);

    let allocator = Allocator::new(config(3));
    let mut pins = Vec::new();
    for (region, slots) in [(0, 60), (1, 20), (2, 40)] {
        for slot in 0..slots {
            pins.push(
                allocator
                    .reserve(at(region, 3, slot), RESERVE_LIMIT)
                    .unwrap(),
            );
        }
    }
    allocator.recovered(3);
    // Sixteen KiB slots in all of them. The emptiest one is held back.
    let ordinary = std::iter::from_fn(|| allocator.allocate(RESERVE_LIMIT).ok());
    let ordinary: Vec<_> = ordinary.collect();
    assert_eq!(ordinary.len(), 4 + 24);
    assert!(ordinary.iter().all(|lease| lease.position().region != 1));
    assert_eq!(
        allocator
            .allocate_from_reserve(1)
            .unwrap()
            .position()
            .region,
        1
    );
}

#[test]
fn a_victim_has_room_elsewhere_and_costs_least() {
    let allocator = Allocator::new(config(8));
    let at = |region, class, slot| Position {
        region,
        class,
        slot,
    };
    let fill = |region, class, count| -> Vec<_> {
        (0..count)
            .map(|slot| {
                allocator
                    .reserve(at(region, class, slot), config(8).slot_size(class))
                    .unwrap()
            })
            .collect()
    };
    let region =
        |level, spread, tried: &[u32]| allocator.victim(level, spread, tried).map(|v| v.region);
    // 60 KiB slots: 3 in one region and room for 5 in another.
    let _a = fill(0, 14, 3);
    let b = fill(1, 14, 12);
    // A single small chunk with no other region of its class.
    let _c = fill(2, 0, 1);
    allocator.recovered(3);
    assert_eq!(region(4, false, &[]), Some(0));
    assert_eq!(region(4, false, &[0]), None);
    assert_eq!(region(0, false, &[]), None);
    assert_eq!(region(4, true, &[0]), Some(2));
    // The next one of a class whose emptiest region did not work out.
    assert_eq!(region(8, false, &[0]), Some(1));
    let closed = allocator.close(0);
    assert_eq!(region(4, false, &[]), None);
    assert_eq!(allocator.borrow(60 << 10, 0).unwrap().position().region, 1);
    drop(closed);
    assert_eq!(region(4, false, &[]), Some(0));
    drop(b);
    assert_eq!(region(4, false, &[]), None);
}

/// Which bytes belong to whom, and nothing else.
#[derive(Default)]
struct Reference {
    extents: Vec<(u64, u64)>,
}

impl Reference {
    fn insert(&mut self, config: EngineConfig, at: Position) {
        let start = config.offset(at);
        let end = start + u64::from(config.slot_size(at.class));
        assert!(end <= u64::from(config.regions) * config.region_size());
        assert!(
            self.extents.iter().all(|&(s, e)| end <= s || e <= start),
            "overlap at {at:?}"
        );
        self.extents.push((start, end));
    }

    fn remove(&mut self, config: EngineConfig, at: Position) {
        let start = config.offset(at);
        let index = self.extents.iter().position(|&(s, _)| s == start);
        self.extents.swap_remove(index.unwrap());
    }

    fn regions(&self, config: EngineConfig) -> BTreeSet<u64> {
        let region = |&(s, _): &(u64, u64)| s / config.region_size();
        self.extents.iter().map(region).collect()
    }
}

/// Recompute everything that the allocator keeps up to date.
fn audit(allocator: &Allocator, reference: &Reference) {
    let state = allocator.state();
    let config = state.config;
    let regions = reference.regions(config);
    let active: BTreeSet<_> = state.active.keys().map(|&id| u64::from(id)).collect();
    assert_eq!(active, regions);
    assert_eq!(state.used, reference.extents.len());
    let bytes: u64 = reference.extents.iter().map(|(s, e)| e - s).sum();
    assert_eq!(state.used_bytes, bytes);
    for (number, class) in state.classes.iter().enumerate() {
        let open = state.active.iter().filter(|(id, region)| {
            usize::from(region.class) == number
                && region.holes() > 0
                && !region.closed
                && state.reserve != Some(**id)
        });
        let open: Vec<_> = open.collect();
        let listed: BTreeSet<_> = (open.iter())
            .map(|(id, region)| (region.level(), Reverse(**id)))
            .collect();
        assert_eq!(class.partial, listed, "class {number}");
        let holes: u64 = open.iter().map(|(_, r)| u64::from(r.holes())).sum();
        assert_eq!(class.holes, holes, "class {number}");
    }
    let free: BTreeSet<_> = state.clean.union(&state.stale).copied().collect();
    assert_eq!(free.len(), state.clean.len() + state.stale.len());
    for id in 0..config.regions {
        let known = u32::from(free.contains(&id)) + u32::from(id >= state.frontier);
        assert_eq!(known == 1, !state.active.contains_key(&id), "region {id}");
    }
    assert!(state.reserve.is_none() || state.free_regions() == 0);
}

#[test]
fn random_schedules_agree_with_a_list_of_byte_ranges() {
    let mut state = 7_u64;
    let mut below = |n: usize| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        (state >> 33) as usize % n
    };
    let mut seen = [0; 6];
    for round in 0..60 {
        let config = EngineConfig {
            max_chunk: [4, 16, 64, 100, 256][round % 5] << 10,
            regions: 2 + below(7) as u32,
        };
        let mut allocator = Allocator::new(config);
        let mut reference = Reference::default();
        let mut leases: Vec<Lease> = Vec::new();
        for step in 0..600 {
            // Alternate between filling up and draining.
            let grow = step / 150 % 2 == 0;
            let len = 1 + below(config.max_chunk as usize) as u32;
            let len = if below(2) == 0 { len } else { 1 + len / 16 };
            match below(10) {
                0..=5 if grow => {
                    let kind = below(4);
                    let claimed = match kind {
                        0 => allocator.allocate_from_reserve(len),
                        1 => allocator.borrow(len, len + len / 4),
                        _ => allocator.allocate(len),
                    };
                    let class = config.class_of(len);
                    match claimed {
                        Ok(lease) => {
                            let at = lease.position();
                            assert!(config.slot_size(at.class) >= len);
                            assert!(kind < 2 || at.class == class);
                            reference.insert(config, at);
                            leases.push(lease);
                        }
                        Err(error) => {
                            assert_eq!(error.code(), StatusCode::NoSpace);
                            let state = allocator.state();
                            assert!(state.partial(class).is_none());
                            assert!(kind == 1 || state.free_regions() <= 1);
                            seen[kind] += 1;
                        }
                    }
                }
                6 => {
                    // Move a region's slots away, as far as there is room.
                    if let Some(victim) = allocator.victim(8, below(2) == 0, &[]) {
                        let closed = allocator.close(victim.region);
                        let (from, keep) = (std::mem::take(&mut leases).into_iter())
                            .partition::<Vec<_>, _>(|l| l.position().region == victim.region);
                        leases = keep;
                        for old in from {
                            let size = config.slot_size(old.position().class);
                            let new = allocator.borrow(size, u32::MAX).expect("promised room");
                            assert_ne!(new.position().region, victim.region);
                            reference.insert(config, new.position());
                            reference.remove(config, old.position());
                            leases.push(new);
                        }
                        assert_eq!(allocator.used_in(victim.region), 0);
                        drop(closed);
                        seen[4] += 1;
                    }
                }
                7 => {
                    if let Some(region) = allocator.take_stale() {
                        assert!(!reference.regions(config).contains(&region.1.into()));
                    }
                }
                8 if below(20) == 0 => {
                    let held: Vec<_> = leases.iter().map(Lease::position).collect();
                    let next = Allocator::new(config);
                    leases = held
                        .iter()
                        .map(|at| next.reserve(*at, config.slot_size(at.class)).unwrap())
                        .collect();
                    for at in &held {
                        assert!(next.reserve(*at, 1).is_err());
                    }
                    let covered = held.iter().map(|at| at.region + 1).max().unwrap_or(0);
                    next.recovered(covered + below((config.regions - covered + 1) as usize) as u32);
                    allocator = next;
                    seen[5] += 1;
                }
                _ if !leases.is_empty() => {
                    let lease = leases.swap_remove(below(leases.len()));
                    reference.remove(config, lease.position());
                }
                _ => {}
            }
            audit(&allocator, &reference);
        }
        drop(leases);
        audit(&allocator, &Reference::default());
    }
    assert!(seen.iter().all(|&n| n > 10), "{seen:?}");
}

#[test]
fn concurrent_allocations_are_unique_across_clones() {
    let allocator = Allocator::new(config(9));
    let mut handles = Vec::new();
    for thread in 0..8 {
        let other = allocator.clone();
        handles.push(std::thread::spawn(move || {
            (0..64)
                .map(|n| other.allocate(((thread + n) % 4 + 1) * PAGE).unwrap())
                .collect::<Vec<_>>()
        }));
    }
    let leases: Vec<_> = handles
        .into_iter()
        .flat_map(|h| h.join().unwrap())
        .collect();
    let mut reference = Reference::default();
    for lease in &leases {
        reference.insert(config(9), lease.position());
    }
    audit(&allocator, &reference);
    drop(leases);
    assert_eq!(allocator.used(), 0);
}
