//! Factor identical wide precedent images into one zero-duration auxiliary.
//! Every producer reaches every original reader through the shared node.
//! A self-read keeps its original edge and affine witness.

use super::{Topology, TopologyError, add, finish, remaining, topology_impl};
use crate::engine::authority::{
    arc_emit::{Column, Hit},
    arc_sweep::{Probe, Slice, sweep_with_extra_outputs},
    plan_control::PlanControl,
    store::AuthorityError,
};
use formualizer_common::ExcelError;

const MIN_WIDTH: u32 = 8;
const MIN_READERS: usize = 4;
const MIN_WIDE_PROBES: usize = 64;

// Hash collisions can send extra indices to the comparison sort, but every
// index with an identical range hashes to the same bucket. A bucket below
// MIN_READERS cannot contain a group that needs sorting.
fn group_candidates(
    wide: &mut [usize],
    probes: &[Probe],
    available: Option<u64>,
    control: &mut PlanControl<impl FnMut(u64) -> Result<(), ExcelError>>,
) -> Result<(usize, u64), TopologyError> {
    use std::hash::BuildHasher;
    if wide.len() < 4096 {
        return Ok((wide.len(), 0));
    }
    let key = |i: usize| (probes[i].sheet, probes[i].image);
    let mut sorted = true;
    for pair in wide.windows(2) {
        control.tick()?;
        if key(pair[0]) > key(pair[1]) {
            sorted = false;
            break;
        }
    }
    if sorted {
        return Ok((0, 0));
    }
    let Some(count) = wide.len().checked_next_power_of_two() else {
        return Ok((wide.len(), 0));
    };
    let scratch = bytes::<u8>(count)?;
    if available.is_some_and(|n| n < scratch) {
        return Ok((wide.len(), 0));
    }
    let bucket = |i: usize| {
        let p = &probes[i];
        let hash = rustc_hash::FxBuildHasher.hash_one((p.sheet, p.image));
        // Related row bounds often share low bits; use both halves of the hash.
        let mixed = (hash ^ (hash >> 32)).wrapping_mul(0x9e3779b97f4a7c15);
        (mixed >> (64 - count.trailing_zeros())) as usize
    };
    let mut frequency = Vec::<u8>::new();
    if frequency.try_reserve_exact(count).is_err() {
        return Ok((wide.len(), 0));
    }
    while frequency.len() < count {
        let n = (count - frequency.len()).min(control.until_checkpoint() as usize);
        frequency.resize(frequency.len() + n, 0);
        control.charge(n as u64)?;
    }
    for &i in wide.iter() {
        control.tick()?;
        let f = &mut frequency[bucket(i)];
        *f = f.saturating_add(1);
    }
    let mut candidates = 0;
    for i in 0..wide.len() {
        control.tick()?;
        if usize::from(frequency[bucket(wide[i])]) >= MIN_READERS {
            wide.swap(candidates, i);
            candidates += 1;
        }
    }
    Ok((candidates, scratch))
}

// In-place heap sort lets the first failed checkpoint interrupt comparison
// work without another scratch buffer. Equal keys need no stable ordering.
fn sort_candidates(
    ids: &mut [usize],
    probes: &[Probe],
    control: &mut PlanControl<impl FnMut(u64) -> Result<(), ExcelError>>,
) -> Result<(), ExcelError> {
    let key = |i: usize| (probes[i].sheet, probes[i].image);
    let mut sift = |ids: &mut [usize], mut root: usize| -> Result<(), ExcelError> {
        while root < ids.len() / 2 {
            let mut child = 2 * root + 1;
            if child + 1 < ids.len() {
                control.tick()?;
                if key(ids[child]) < key(ids[child + 1]) {
                    child += 1;
                }
            }
            control.tick()?;
            if key(ids[root]) >= key(ids[child]) {
                break;
            }
            ids.swap(root, child);
            root = child;
        }
        Ok(())
    };
    for i in (0..ids.len() / 2).rev() {
        sift(ids, i)?;
    }
    for end in (1..ids.len()).rev() {
        ids.swap(0, end);
        sift(&mut ids[..end], 0)?;
    }
    Ok(())
}

fn next_group<'a>(
    ids: &mut &'a [usize],
    probes: &[Probe],
    control: &mut PlanControl<impl FnMut(u64) -> Result<(), ExcelError>>,
) -> Result<Option<&'a [usize]>, ExcelError> {
    let Some(&first) = ids.first() else {
        return Ok(None);
    };
    let key = |i: usize| (probes[i].sheet, probes[i].image);
    let mut n = 1;
    control.tick()?;
    while n < ids.len() && key(ids[n]) == key(first) {
        control.tick()?;
        n += 1;
    }
    let (group, rest) = ids.split_at(n);
    *ids = rest;
    Ok(Some(group))
}

fn eligible(slices: &[Slice], p: &Probe) -> bool {
    if p.image.c1.saturating_sub(p.image.c0) < MIN_WIDTH - 1 {
        return false;
    }
    let Some(s) = slices.get(p.reader) else {
        return false;
    };
    s.sheet != p.sheet
        || s.col < p.image.c0
        || s.col > p.image.c1
        || s.r1 < p.image.r0
        || s.r0 > p.image.r1
}

fn bytes<T>(n: usize) -> Result<u64, AuthorityError> {
    n.checked_mul(size_of::<T>())
        .and_then(|n| n.try_into().ok())
        .ok_or(AuthorityError::Alloc)
}

fn reserve<T>(n: usize) -> Result<Vec<T>, AuthorityError> {
    let mut out = Vec::new();
    out.try_reserve_exact(n)
        .map_err(|_| AuthorityError::Alloc)?;
    Ok(out)
}

/// A group with zero or one matching producer needs no auxiliary node.
#[derive(Clone, Copy)]
enum Targets {
    Empty,
    One { column: usize, node: usize },
    Many { node: usize },
}

pub(crate) fn plan_topology(
    slices: &[Slice],
    probes: &[Probe],
    limit: Option<u64>,
    arc_limit: Option<u64>,
    discovery_limit: Option<u64>,
    mut checkpoint: impl FnMut(u64) -> Result<(), ExcelError>,
) -> Result<Topology, TopologyError> {
    let ordinary = |checkpoint: &mut dyn FnMut(u64) -> Result<(), ExcelError>| {
        topology_impl::<false>(
            slices,
            probes,
            limit,
            arc_limit,
            discovery_limit,
            checkpoint,
        )
    };
    if probes.len() < MIN_WIDE_PROBES {
        return ordinary(&mut checkpoint);
    }
    let mut control = PlanControl::new(&mut checkpoint)?;
    let mut wide_count = 0;
    for p in probes {
        control.tick()?;
        wide_count += usize::from(eligible(slices, p));
    }
    if wide_count < MIN_WIDE_PROBES {
        control.flush()?;
        let work = control.total();
        let mut result = ordinary(&mut checkpoint)?;
        result.sweep.work.input += work;
        return Ok(result);
    }

    let index_bytes = bytes::<usize>(wide_count)?;
    remaining(limit, index_bytes)?;
    let mut wide = reserve(wide_count)?;
    for (i, p) in probes.iter().enumerate() {
        control.tick()?;
        if eligible(slices, p) {
            wide.push(i);
        }
    }
    let (candidates, buckets) = group_candidates(
        &mut wide,
        probes,
        remaining(limit, index_bytes)?,
        &mut control,
    )?;
    let grouping_peak = add(index_bytes, buckets)?;
    sort_candidates(&mut wide[..candidates], probes, &mut control)?;
    let mut shared = 0;
    let mut readers = 0;
    // Each partition pass visits the entire index, including groups filtered out.
    let mut rest = wide.as_slice();
    while let Some(group) = next_group(&mut rest, probes, &mut control)? {
        if group.len() < MIN_READERS {
            continue;
        }
        shared += 1;
        readers += group.len();
    }
    if shared == 0 {
        drop(wide);
        control.flush()?;
        let work = control.total();
        let mut result = ordinary(&mut checkpoint)?;
        result.peak_heap_bytes = result.peak_heap_bytes.max(grouping_peak);
        result.sweep.work.input += work;
        return Ok(result);
    }
    let reduced_len = probes.len() - readers + shared;
    slices
        .len()
        .checked_add(shared)
        .ok_or(AuthorityError::Alloc)?;
    let held = add(
        add(index_bytes, bytes::<(Targets, usize)>(shared)?)?,
        bytes::<usize>(reduced_len)?,
    )?;
    remaining(limit, held)?;
    let mut targets = reserve(shared)?;
    // Keep only the permutation. The sweep can read each projection
    // directly from the caller instead of copying the entire probe array.
    let mut original = reserve(reduced_len)?;
    for (i, p) in probes.iter().enumerate() {
        control.tick()?;
        if !eligible(slices, p) {
            original.push(i);
        }
    }
    let mut rest = wide.as_slice();
    while let Some(group) = next_group(&mut rest, probes, &mut control)? {
        if group.len() >= MIN_READERS {
            continue;
        }
        for &i in group {
            original.push(i);
        }
    }
    // Shared probes form one suffix. A sweep hit is then associated with
    // its group by subtraction, without a group/copy tuple per ordinary probe.
    let shared_start = reduced_len - shared;
    let mut rest = wide.as_slice();
    while let Some(group) = next_group(&mut rest, probes, &mut control)? {
        if group.len() < MIN_READERS {
            continue;
        }
        original.push(group[0]);
        targets.push((Targets::Empty, group.len()));
    }

    control.flush()?;
    let grouping_work = control.total();
    let mut sweep = sweep_with_extra_outputs(
        slices,
        original.len(),
        |i| &probes[original[i]],
        remaining(limit, held)?,
        discovery_limit,
        (1, readers),
        &mut checkpoint,
    )
    .map_err(TopologyError::Sweep)?;
    let peak = add(held, sweep.peak_heap_bytes)?;
    let mut control = PlanControl::new(&mut checkpoint)?;
    let mut pairwise_hits = 0u64;
    for (hit, &q) in sweep.hits.iter().zip(&sweep.probes) {
        control.tick()?;
        let count = hit.end - hit.start;
        if q < shared_start {
            pairwise_hits = add(pairwise_hits, count as u64)?;
            continue;
        }
        let (group, copies) = &mut targets[q - shared_start];
        pairwise_hits = add(
            pairwise_hits,
            (count as u64)
                .checked_mul(*copies as u64)
                .ok_or(AuthorityError::Alloc)?,
        )?;
        if count != 0 {
            *group = if matches!(group, Targets::Empty) && count == 1 {
                Targets::One {
                    column: hit.column,
                    node: hit.start,
                }
            } else {
                Targets::Many { node: 0 }
            };
        }
    }
    let mut nodes = slices.len();
    for (target, _) in &mut targets {
        control.tick()?;
        if let Targets::Many { node } = target {
            *node = nodes;
            nodes = nodes.checked_add(1).ok_or(AuthorityError::Alloc)?;
        }
    }
    // Once redirected, hits no longer need projection witnesses.
    let mut write = 0;
    for i in 0..sweep.hits.len() {
        control.tick()?;
        let q = sweep.probes[i];
        let mut hit = sweep.hits[i];
        if q >= shared_start {
            if let Targets::Many { node } = targets[q - shared_start].0 {
                hit.reader = node;
            } else {
                continue;
            }
        }
        sweep.hits[write] = hit;
        write += 1;
    }
    sweep.hits.truncate(write);
    sweep.probes = Vec::new();
    drop(original);
    let shared_column = sweep.columns.len();
    if nodes > slices.len() {
        sweep.columns.push(Column {
            start: slices.len(),
            end: nodes,
        });
    }
    let mut rest = wide.as_slice();
    let mut shared_targets = targets.iter();
    while let Some(group) = next_group(&mut rest, probes, &mut control)? {
        if group.len() < MIN_READERS {
            continue;
        }
        let (target, _) = shared_targets.next().expect("one target per shared group");
        let (column, node) = match *target {
            Targets::Empty => continue,
            Targets::One { column, node } => (column, node),
            Targets::Many { node } => (shared_column, node),
        };
        for &q in group {
            control.tick()?;
            sweep.hits.push(Hit {
                reader: probes[q].reader,
                column,
                start: node,
                end: node + 1,
            });
        }
    }
    control.flush()?;
    sweep.work.input += grouping_work + control.total();
    drop(wide);
    drop(targets);
    let mut result = finish::<false>(
        nodes,
        nodes - slices.len(),
        sweep,
        limit,
        arc_limit,
        checkpoint,
    )?;
    result.emission.pairwise_equivalent_hits = pairwise_hits;
    result.peak_heap_bytes = result.peak_heap_bytes.max(peak).max(grouping_peak);
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::authority::geom::Rect;
    use std::collections::BTreeMap;

    #[test]
    fn cancellation_interrupts_candidate_sort_and_long_equal_groups() {
        let probes: Vec<_> = (0..16384)
            .map(|i| Probe {
                reader: i,
                sheet: 0,
                image: Rect::new(0, 0, (i as u32 * 997) % 2048, 7),
            })
            .collect();
        let mut ids: Vec<_> = (0..probes.len()).collect();
        let stop = |work| {
            if work == 0 {
                Ok(())
            } else {
                Err(ExcelError::new(
                    formualizer_common::ExcelErrorKind::Cancelled,
                ))
            }
        };
        let mut sorting = PlanControl::new(stop).unwrap();
        assert!(sort_candidates(&mut ids, &probes, &mut sorting).is_err());
        assert!(
            ids.windows(2)
                .any(|w| probes[w[0]].image > probes[w[1]].image)
        );
        let mut run = PlanControl::new(|_| Ok(())).unwrap();
        sort_candidates(&mut ids, &probes, &mut run).unwrap();
        assert!(
            ids.windows(2)
                .all(|w| probes[w[0]].image <= probes[w[1]].image)
        );
        ids.fill(0);
        let mut rest = ids.as_slice();
        let mut scanning = PlanControl::new(stop).unwrap();
        assert!(next_group(&mut rest, &probes, &mut scanning).is_err());
        assert_eq!(
            next_group(&mut rest, &probes, &mut run).unwrap(),
            Some(ids.as_slice())
        );
        assert!(rest.is_empty());
    }

    #[test]
    fn large_wide_batches_preserve_all_repeated_images_with_and_without_hash_scratch() {
        let probes: Vec<_> = (0..8192)
            .map(|i| {
                let row = if i % 11 == 0 { 9000 } else { (i * 533) % 8192 };
                Probe {
                    reader: i,
                    sheet: (i % 3) as u16,
                    image: Rect::new(row as u32, 2, row as u32, 10),
                }
            })
            .collect();
        let key = |i: usize| (probes[i].sheet, probes[i].image);
        let mut counts = BTreeMap::new();
        for i in 0..probes.len() {
            *counts.entry(key(i)).or_insert(0) += 1;
        }
        counts.retain(|_, count| *count >= MIN_READERS);
        for limit in [None, Some(0)] {
            let mut ids: Vec<_> = (0..probes.len()).collect();
            let mut control = PlanControl::new(|_| Ok(())).unwrap();
            let (n, bytes) = group_candidates(&mut ids, &probes, limit, &mut control).unwrap();
            if limit.is_some() {
                assert_eq!((n, bytes), (probes.len(), 0));
            } else {
                assert!(n < probes.len() && bytes > 0);
            }
            ids[..n].sort_unstable_by_key(|&i| key(i));
            let groups: BTreeMap<_, _> = ids
                .chunk_by(|&a, &b| key(a) == key(b))
                .filter(|g| g.len() >= MIN_READERS)
                .map(|g| (key(g[0]), g.len()))
                .collect();
            assert_eq!(groups, counts);
        }
    }
}
