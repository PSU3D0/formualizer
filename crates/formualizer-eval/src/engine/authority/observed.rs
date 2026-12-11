//! Reverse routing for observed grid reads, including empty producer cells.
//! Reuses the authority's geometric index; slots are recycled on retargeting.

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn inline_and_larger_read_sets_remove_and_reuse_all_routes() {
        let mut routes = ObservedRoutes::default();
        let reads = [(0, 0, 0, 0, 0), (0, 1, 0, 3, 0), (1, 0, 0, 0, 0)];
        for count in [2, 3, 1] {
            let slots = routes.insert(VertexId(1), &reads[..count]);
            assert_eq!(slots.spilled(), count > 2);
            let mut found = Vec::new();
            routes.query(0, &Rect::cell(0, 0), &mut found);
            assert_eq!(found, [VertexId(1)]);
            routes.remove(&reads[..count], &slots);
            for sheet in [0, 1] {
                found.clear();
                routes.query(sheet, &Rect::new(0, 0, 3, 0), &mut found);
                assert!(found.is_empty());
            }
        }
    }

    #[test]
    fn tall_observed_queries_build_and_maintain_column_rows_after_repeated_misses() {
        let mut routes = ObservedRoutes::default();
        for r in 0..256 {
            routes.insert(VertexId(r), &[(0, r, 2, r, 2)]);
        }
        let dense = Rect::new(0, 2, 255, 2);
        let sparse = Rect::new(0, 3, 255, 3);
        let mut hits = Vec::new();
        routes.query(0, &dense, &mut hits);
        assert_eq!(hits.len(), 256);
        assert!(routes.sheets[&0].column_rows.get().is_none());
        hits.clear();
        for _ in 0..2 {
            routes.query(0, &sparse, &mut hits);
        }
        assert!(hits.is_empty() && routes.sheets[&0].column_rows.get().is_some());

        let cell = [(0, 77, 3, 77, 3)];
        let first = routes.insert(VertexId(300), &cell);
        let second = routes.insert(VertexId(301), &cell);
        routes.query(0, &sparse, &mut hits);
        assert_eq!(hits, [VertexId(300), VertexId(301)]);
        routes.remove(&cell, &first);
        hits.clear();
        routes.query(0, &sparse, &mut hits);
        assert_eq!(hits, [VertexId(301)]);
        routes.remove(&cell, &second);
        hits.clear();
        routes.query(0, &sparse, &mut hits);
        assert!(hits.is_empty());
        routes.query(0, &Rect::new(77, 0, 77, 9), &mut hits);
        assert_eq!(hits, [VertexId(77)]);
    }

    #[test]
    fn point_and_range_routes_survive_slot_reuse_at_the_same_coordinate() {
        let mut routes = ObservedRoutes::default();
        let point = [(0, 5, 6, 5, 6)];
        let range = [(0, 3, 5, 7, 8)];
        let first = routes.insert(VertexId(1), &point);
        let second = routes.insert(VertexId(2), &point);
        let third = routes.insert(VertexId(3), &range);
        routes.remove(&point, &first);
        let fourth = routes.insert(VertexId(4), &point);
        routes.remove(&point, &second);
        let mut hits = Vec::new();
        routes.query(0, &Rect::new(4, 5, 5, 6), &mut hits);
        hits.sort();
        assert_eq!(hits, vec![VertexId(3), VertexId(4)]);
        routes.remove(&range, &third);
        routes.remove(&point, &fourth);
        assert!(routes.is_empty());
    }
    #[test]
    fn observed_route_slots_recycle_across_index_levels() {
        let mut routes = ObservedRoutes::default();
        let mut records: Vec<_> = (0..130)
            .map(|r| {
                let reads = vec![(0, r, 1, r, 1)];
                let slots = routes.insert(VertexId(r), &reads);
                (reads, slots)
            })
            .collect();
        for r in (0..130).step_by(2) {
            routes.remove(&records[r].0, &records[r].1);
        }
        for n in 0..300 {
            let reads = vec![(0, 1000 + n, 2, 1000 + n, 2)];
            let slots = routes.insert(VertexId(1000), &reads);
            let mut out = Vec::new();
            routes.query(0, &Rect::cell(1000 + n, 2), &mut out);
            assert_eq!(out, vec![VertexId(1000)]);
            routes.remove(&reads, &slots);
            assert!(routes.sheets[&0].readers.len() <= 130);
        }
        for r in (1..130).step_by(2) {
            let mut out = Vec::new();
            routes.query(0, &Rect::cell(r as u32, 1), &mut out);
            assert_eq!(out, vec![VertexId(r as u32)]);
            let (reads, slots) = std::mem::take(&mut records[r]);
            routes.remove(&reads, &slots);
        }
        assert!(routes.is_empty());
    }
}
use super::geom::Rect;
use super::level_index::{LevelIndex, NONE};
use crate::engine::VertexId;
use rustc_hash::FxHashMap;
use smallvec::SmallVec;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::OnceLock;
use std::sync::atomic::{AtomicUsize, Ordering};

// A point read plus its selector can keep both reverse-index handles
// inline. Larger read sets spill to the heap as before.
pub(super) type RouteSlots = SmallVec<[u32; 2]>;

#[derive(Debug, Default)]
struct SheetRoutes {
    // A scalar read needs one point lookup. Keep rows and columns ordered
    // so range edits can visit just the populated coordinates they cover.
    points: BTreeMap<u32, BTreeMap<u32, SmallVec<[u32; 1]>>>,
    // Build the reverse coordinate index only after repeated tall edits have
    // scanned at least one routing table's worth of rows. Most sheets only
    // receive point edits and never allocate it. Subscriber lists stay in points.
    column_rows: OnceLock<BTreeMap<u32, BTreeSet<u32>>>,
    missed_rows: AtomicUsize,
    ranges: LevelIndex,
    locations: Vec<u32>,
    readers: Vec<VertexId>,
    free: Vec<u32>,
}
impl SheetRoutes {
    fn query_points(&self, rect: &Rect, out: &mut Vec<VertexId>) {
        // At most 32 column lookups for the narrow orientation. A small or
        // short sheet has little row scanning to recover.
        let tall = self.points.len() >= 128 && rect.height() >= 128 && rect.width() <= 32;
        let mut track_misses = false;
        if tall {
            let columns = if self.missed_rows.load(Ordering::Relaxed)
                >= self.readers.len() - self.free.len()
            {
                Some(self.column_rows.get_or_init(|| {
                    let mut columns = BTreeMap::<u32, BTreeSet<u32>>::new();
                    for (&row, values) in &self.points {
                        for &col in values.keys() {
                            columns.entry(col).or_default().insert(row);
                        }
                    }
                    columns
                }))
            } else {
                self.column_rows.get()
            };
            if let Some(columns) = columns {
                let selected = columns.range(rect.c0..=rect.c1);
                // A dense column is cheaper in row order: its slots are
                // already available there without a second point lookup.
                let cells: usize = selected.clone().map(|(_, rows)| rows.len()).sum();
                if cells <= (rect.height() as usize).min(self.points.len()) / 2 {
                    for (&col, rows) in selected {
                        for row in rows.range(rect.r0..=rect.r1) {
                            out.extend(
                                self.points[row][&col]
                                    .iter()
                                    .map(|&id| self.readers[id as usize]),
                            );
                        }
                    }
                    return;
                }
            } else {
                track_misses = true;
            }
        }
        let mut missed = 0;
        for (_, row) in self.points.range(rect.r0..=rect.r1) {
            let before = out.len();
            for (_, slots) in row.range(rect.c0..=rect.c1) {
                out.extend(slots.iter().map(|&id| self.readers[id as usize]));
            }
            if track_misses && before == out.len() {
                missed += 1;
            }
        }
        if track_misses {
            // Concurrent readers may share this scan estimate. A lower
            // estimate only delays construction; the index stays exact.
            let prior = self.missed_rows.load(Ordering::Relaxed);
            self.missed_rows
                .fetch_max(prior.saturating_add(missed), Ordering::Relaxed);
        }
    }
}

#[derive(Debug, Default)]
pub(crate) struct ObservedRoutes {
    sheets: FxHashMap<u16, SheetRoutes>,
}
impl ObservedRoutes {
    pub(super) fn is_empty(&self) -> bool {
        self.sheets.is_empty()
    }

    pub(super) fn insert(
        &mut self,
        reader: VertexId,
        reads: &[(u16, u32, u32, u32, u32)],
    ) -> RouteSlots {
        reads
            .iter()
            .map(|&(sheet, r0, c0, r1, c1)| {
                let s = self.sheets.entry(sheet).or_default();
                let id = if let Some(id) = s.free.pop() {
                    s.readers[id as usize] = reader;
                    id
                } else {
                    let id = u32::try_from(s.readers.len()).expect("observed route slot capacity");
                    s.readers.push(reader);
                    s.locations.push(NONE);
                    id
                };
                if r0 == r1 && c0 == c1 {
                    let slots = s.points.entry(r0).or_default().entry(c0).or_default();
                    if slots.is_empty()
                        && let Some(columns) = s.column_rows.get_mut()
                    {
                        columns.entry(c0).or_default().insert(r0);
                    }
                    s.locations[id as usize] = slots.len() as u32;
                    slots.push(id);
                } else {
                    s.ranges
                        .insert(Rect::new(r0, c0, r1, c1).as_box(), id, &mut s.locations);
                }
                id
            })
            .collect()
    }

    pub(super) fn remove(&mut self, reads: &[(u16, u32, u32, u32, u32)], slots: &[u32]) {
        debug_assert_eq!(reads.len(), slots.len());
        for (&(sheet, r0, c0, r1, c1), &id) in reads.iter().zip(slots) {
            let s = self.sheets.get_mut(&sheet).expect("indexed observed sheet");
            if r0 == r1 && c0 == c1 {
                let row = s.points.get_mut(&r0).expect("indexed observed row");
                let slots = row.get_mut(&c0).expect("indexed observed point");
                let pos = s.locations[id as usize] as usize;
                slots.swap_remove(pos);
                if let Some(&moved) = slots.get(pos) {
                    s.locations[moved as usize] = pos as u32;
                }
                if slots.is_empty() {
                    if let Some(columns) = s.column_rows.get_mut() {
                        let rows = columns.get_mut(&c0).expect("indexed observed column");
                        rows.remove(&r0);
                        if rows.is_empty() {
                            columns.remove(&c0);
                        }
                    }
                    row.remove(&c0);
                    if row.is_empty() {
                        s.points.remove(&r0);
                    }
                }
            } else {
                s.ranges.remove(id, &mut s.locations);
                s.ranges.settle(&mut s.locations);
            }
            s.free.push(id);
            if s.free.len() == s.readers.len() {
                self.sheets.remove(&sheet);
            }
        }
    }

    pub(super) fn query(&self, sheet: u16, rect: &Rect, out: &mut Vec<VertexId>) {
        if let Some(s) = self.sheets.get(&sheet) {
            if rect.r0 == rect.r1 {
                if let Some(row) = s.points.get(&rect.r0) {
                    if rect.c0 == rect.c1 {
                        if let Some(slots) = row.get(&rect.c0) {
                            out.extend(slots.iter().map(|&id| s.readers[id as usize]));
                        }
                    } else {
                        for (_, slots) in row.range(rect.c0..=rect.c1) {
                            out.extend(slots.iter().map(|&id| s.readers[id as usize]));
                        }
                    }
                }
            } else {
                s.query_points(rect, out);
            }
            s.ranges
                .query(&rect.as_box(), &mut |id| out.push(s.readers[id as usize]));
        }
    }
}
