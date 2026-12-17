//! Fallible cell-plan to executor Schedule adapter. Numeric theta gaps never
//! allocate empty layers. Runtime IDs are explicitly resolved from cells: the
//! authority's private identity allocator is not the executor's allocator.

use super::plan_control::PlanControl;
use super::planner::OrderedCell;
use super::store::AuthorityError;
use crate::engine::scheduler::{Layer, LayerRun, Schedule, ScheduleUnit};
use crate::engine::vertex::VertexId;
use formualizer_common::ExcelError;
use std::borrow::Cow;

#[derive(Debug)]
pub(crate) enum ScheduleError {
    Authority(AuthorityError),
    Runtime(ExcelError),
}
impl From<AuthorityError> for ScheduleError {
    fn from(value: AuthorityError) -> Self {
        Self::Authority(value)
    }
}
impl From<ExcelError> for ScheduleError {
    fn from(value: ExcelError) -> Self {
        Self::Runtime(value)
    }
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct Entry {
    pub cell: OrderedCell,
    pub vertex: VertexId,
}
impl Entry {
    fn group(self) -> (u64, Option<u64>, bool) {
        (self.cell.layer, self.cell.cycle, self.cell.chain)
    }
    // LSD order: member key, cycle ID, acyclic/cyclic, numeric layer.
    // Acyclic cells at a layer precede all cycle units at that layer. The
    // member key of an acyclic cell is its position (sheet, column, row), so
    // a family's cells at one layer are adjacent and form execution runs;
    // cycle members keep runtime-ID order (the iteration order of a cycle
    // unit is observable).
    fn keys(self) -> [u64; 4] {
        let member = if self.cell.cycle.is_some() {
            u64::from(self.vertex.0)
        } else {
            // Rows below 2^24 and columns below 2^20 order exactly; beyond
            // that only run formation (checked explicitly) is affected.
            (u64::from(self.cell.sheet) << 44)
                | (u64::from(self.cell.col) << 24)
                | u64::from(self.cell.row)
        };
        // A chain unit's cells form their own group after the layer's
        // other acyclic cells (independent of them: same layer).
        [
            member,
            self.cell.cycle.unwrap_or(0),
            u64::from(self.cell.cycle.is_some()) | (u64::from(self.cell.chain) << 1),
            self.cell.layer,
        ]
    }
}

#[derive(Debug)]
pub(crate) struct ExecutablePlan {
    pub schedule: Schedule,
    /// Cell/owner/stable-ID side table in canonical schedule walk order.
    pub entries: Vec<Entry>,
    pub work: u64,
    /// Includes borrowed planner storage supplied as `held_bytes`.
    pub peak_heap_bytes: u64,
}
impl ExecutablePlan {
    /// This output alone; borrowed ordered-plan storage is not retained here.
    pub fn heap_bytes(&self) -> u64 {
        (self.entries.capacity() * size_of::<Entry>()
            + self.schedule.units.capacity() * size_of::<ScheduleUnit>()
            + self.schedule.layers.capacity() * size_of::<Layer>()
            + self.schedule.cycles.capacity() * size_of::<Vec<VertexId>>()
            + self
                .schedule
                .layers
                .iter()
                .map(|l| {
                    l.vertices.capacity() * size_of::<VertexId>()
                        + l.runs.capacity() * size_of::<LayerRun>()
                })
                .sum::<usize>()
            + self
                .schedule
                .cycles
                .iter()
                .map(|c| c.capacity() * size_of::<VertexId>())
                .sum::<usize>()) as u64
    }
}

fn bytes<T>(n: usize) -> Result<u64, AuthorityError> {
    n.checked_mul(size_of::<T>())
        .and_then(|n| u64::try_from(n).ok())
        .ok_or(AuthorityError::Alloc)
}
fn sum(a: u64, b: u64) -> Result<u64, AuthorityError> {
    a.checked_add(b).ok_or(AuthorityError::Alloc)
}
fn admit(limit: Option<u64>, needed: u64) -> Result<(), AuthorityError> {
    if let Some(limit) = limit
        && needed > limit
    {
        return Err(AuthorityError::Admission {
            resource: "scratch",
            needed,
            limit,
        });
    }
    Ok(())
}
fn reserve<T>(n: usize) -> Result<Vec<T>, AuthorityError> {
    let mut out = Vec::new();
    out.try_reserve_exact(n)
        .map_err(|_| AuthorityError::Alloc)?;
    Ok(out)
}

/// Maximal runs (length >= 2) of consecutive rows of one column sharing an
/// owner: a family node's cells at one layer (a singleton owns one cell).
/// Visits each run as `(start, len)`.
fn for_each_family_run<C: FnMut(u64) -> Result<(), ExcelError>>(
    entries: &[Entry],
    work: &mut PlanControl<C>,
    mut visit: impl FnMut(usize, usize),
) -> Result<(), ExcelError> {
    let mut i = 0;
    while i < entries.len() {
        work.tick()?;
        let first = entries[i].cell;
        let mut j = i + 1;
        while j < entries.len() {
            work.tick()?;
            let c = entries[j].cell;
            if c.owner != first.owner
                || c.sheet != first.sheet
                || c.col != first.col
                || c.row != first.row + (j - i) as u32
            {
                break;
            }
            j += 1;
        }
        if j - i >= 2 && first.sheet != crate::engine::authority::geom::SYMBOL_SHEET {
            visit(i, j - i);
        }
        i = j;
    }
    Ok(())
}

fn family_runs<C: FnMut(u64) -> Result<(), ExcelError>>(
    entries: &[Entry],
    work: &mut PlanControl<C>,
) -> Result<Vec<LayerRun>, ScheduleError> {
    let mut n = 0;
    for_each_family_run(entries, work, |_, _| n += 1)?;
    let mut runs = reserve(n)?;
    for_each_family_run(entries, work, |start, len| {
        let c = entries[start].cell;
        runs.push(LayerRun {
            start: start as u32,
            len: len as u32,
            sheet: c.sheet,
            col: c.col,
            row0: c.row,
            owner: c.owner,
        });
    })?;
    Ok(runs)
}

/// Stable LSD radix sort of `entries` by [`Entry::keys`].
fn radix_sort<C: FnMut(u64) -> Result<(), ExcelError>>(
    entries: &mut Vec<Entry>,
    work: &mut PlanControl<C>,
) -> Result<(), ScheduleError> {
    let n = entries.len();
    let mut temp = reserve(n)?;
    // Finish tick-before-operation work before charge-after-copy batches.
    work.flush()?;
    let mut i = 0;
    while i < n {
        let end = (i + work.until_checkpoint() as usize).min(n);
        temp.extend_from_slice(&entries[i..end]);
        work.charge((end - i) as u64)?;
        i = end;
    }
    if n > 1 {
        // Passes whose byte is equal in every entry are no-ops of a stable
        // sort: skip them (typically all but a few of the 32).
        let first = entries[0].keys();
        let mut differs = [0u64; 4];
        let mut i = 0;
        while i < n {
            let end = (i + work.until_checkpoint() as usize).min(n);
            for entry in &entries[i..end] {
                let keys = entry.keys();
                for k in 0..4 {
                    differs[k] |= keys[k] ^ first[k];
                }
            }
            work.charge((end - i) as u64)?;
            i = end;
        }
        radix_passes::<0>(entries, &mut temp, differs[0], work)?;
        radix_passes::<1>(entries, &mut temp, differs[1], work)?;
        radix_passes::<2>(entries, &mut temp, differs[2], work)?;
        radix_passes::<3>(entries, &mut temp, differs[3], work)?;
    }
    Ok(())
}

// Keep the key index constant for both loops. A runtime index would
// compute the entire four-word key on each visit, even for the layer byte.
fn radix_passes<const K: usize>(
    entries: &mut Vec<Entry>,
    temp: &mut Vec<Entry>,
    differs: u64,
    work: &mut PlanControl<impl FnMut(u64) -> Result<(), ExcelError>>,
) -> Result<(), ScheduleError> {
    for shift in (0..64).step_by(8) {
        if (differs >> shift) & 255 == 0 {
            continue;
        }
        let digit = |e: &Entry| ((e.keys()[K] >> shift) & 255) as usize;
        if work.until_checkpoint() < 256 {
            work.flush()?;
        }
        let mut hist = [0usize; 256];
        work.charge(256)?;
        let mut i = 0;
        while i < entries.len() {
            let end = (i + work.until_checkpoint() as usize).min(entries.len());
            for entry in &entries[i..end] {
                hist[digit(entry)] += 1;
            }
            work.charge((end - i) as u64)?;
            i = end;
        }
        let mut start = 0;
        for count in &mut hist {
            work.tick()?;
            let n = *count;
            *count = start;
            start += n;
        }
        // The prefix loop polls before its operations; the scatter batches
        // poll after theirs, so flush the transition before starting a batch.
        work.flush()?;
        let mut i = 0;
        while i < entries.len() {
            let end = (i + work.until_checkpoint() as usize).min(entries.len());
            for entry in &entries[i..end] {
                let d = digit(entry);
                temp[hist[d]] = *entry;
                hist[d] += 1;
            }
            work.charge((end - i) as u64)?;
            i = end;
        }
        std::mem::swap(entries, temp);
    }
    Ok(())
}

/// Plans at least this large try the run-level sort.
const RUN_SORT_MIN: usize = 4096;

/// The LSD key order as one comparable tuple (most significant first).
#[inline]
fn order_key(e: &Entry) -> [u64; 4] {
    let k = e.keys();
    [k[3], k[2], k[1], k[0]]
}

/// [`radix_sort`]'s order from runs of the input: maximal runs of
/// acyclic cells of one layer at consecutive rows of one column (exact
/// position keys) are sorted as units (a cycle cell is a unit of its
/// own), then expanded. `None` when the input has too few runs to pay, or
/// the result is not strictly increasing (duplicate keys: the cell sort's
/// stable order decides).
fn run_sorted<C: FnMut(u64) -> Result<(), ExcelError>>(
    entries: &[Entry],
    work: &mut PlanControl<C>,
) -> Result<Option<Vec<Entry>>, ScheduleError> {
    let n = entries.len();
    if n < RUN_SORT_MIN {
        return Ok(None);
    }
    let exact = |c: &OrderedCell| c.row < (1 << 24) && c.col < (1 << 20) && c.cycle.is_none();
    let mut runs: Vec<(usize, usize)> = reserve(n / 8 + 1)?;
    let mut i = 0;
    while i < n {
        work.tick()?;
        let c = entries[i].cell;
        let mut j = i + 1;
        if exact(&c) {
            while j < n {
                work.tick()?;
                let d = entries[j].cell;
                if !exact(&d)
                    || d.layer != c.layer
                    || d.chain != c.chain
                    || d.sheet != c.sheet
                    || d.col != c.col
                    || d.row != c.row + (j - i) as u32
                {
                    break;
                }
                j += 1;
            }
        }
        if runs.len() == runs.capacity() {
            return Ok(None);
        }
        runs.push((i, j - i));
        i = j;
    }
    work.sort_unstable_by_key(&mut runs, |&(start, _)| order_key(&entries[start]))?;
    let mut out = reserve(n)?;
    work.flush()?;
    for &(start, len) in &runs {
        let mut i = start;
        while i < start + len {
            let end = (i + work.until_checkpoint() as usize).min(start + len);
            out.extend_from_slice(&entries[i..end]);
            work.charge((end - i) as u64)?;
            i = end;
        }
    }
    for pair in out.windows(2) {
        work.tick()?;
        if order_key(&pair[0]) >= order_key(&pair[1]) {
            return Ok(None);
        }
    }
    Ok(Some(out))
}

/// `checkpoint` receives actual work deltas (at most 4096) for resource charging
/// and cancellation, including a zero-work entry checkpoint and a final flush.
/// The borrowed `cells` and other still-live planner capacities must be included
/// in `held_bytes`; `limit` is the simultaneous total budget, not an output cap.
/// Owned cells are charged here and released before sorting. Translation must
/// be read-only. No executor-visible output escapes on error.
pub(crate) fn schedule<'a>(
    cells: impl Into<Cow<'a, [OrderedCell]>>,
    held_bytes: u64,
    limit: Option<u64>,
    mut translate: impl FnMut(&OrderedCell) -> Result<VertexId, ExcelError>,
    checkpoint: impl FnMut(u64) -> Result<(), ExcelError>,
) -> Result<ExecutablePlan, ScheduleError> {
    let mut work = PlanControl::new(checkpoint)?;
    let cells = cells.into();
    let n = cells.len();
    let translating = match &cells {
        Cow::Borrowed(_) => 0, // already included in held_bytes
        Cow::Owned(v) => sum(
            held_bytes,
            sum(bytes::<OrderedCell>(v.capacity())?, bytes::<Entry>(n)?)?,
        )?,
    };
    let sorting = sum(
        held_bytes,
        sum(
            sum(bytes::<Entry>(n)?, bytes::<Entry>(n)?)?,
            // The run table (`run_sorted`, large plans only).
            if n >= RUN_SORT_MIN {
                bytes::<(usize, usize)>(n / 8 + 1)?
            } else {
                0
            },
        )?,
    )?;
    admit(limit, translating.max(sorting))?;
    let mut entries: Vec<Entry> = reserve(n)?;
    for cell in cells.iter() {
        work.tick()?;
        entries.push(Entry {
            cell: *cell,
            vertex: translate(cell)?,
        });
    }
    drop(cells);
    // A planner emits a family slice's cells at one layer as one run of
    // consecutive rows: sort those runs, not the cells, when that pays.
    match run_sorted(&entries, &mut work)? {
        Some(sorted) => {
            entries = sorted;
        }
        None => radix_sort(&mut entries, &mut work)?,
    }
    let mut layers = 0usize;
    let mut cycles = 0usize;
    let mut previous = None;
    for entry in &entries {
        work.tick()?;
        if previous != Some(entry.group()) {
            if entry.cell.cycle.is_some() {
                cycles += 1;
            } else {
                layers += 1;
            }
            previous = Some(entry.group());
        }
    }
    // Family runs of the acyclic groups (bounded by n / 2).
    let mut runs = 0usize;
    let mut start = 0;
    while start < n {
        work.tick()?;
        let group = entries[start].group();
        let mut end = start + 1;
        while end < n {
            work.tick()?;
            if entries[end].group() != group {
                break;
            }
            end += 1;
        }
        if group.1.is_none() {
            for_each_family_run(&entries[start..end], &mut work, |_, _| runs += 1)?;
        }
        start = end;
    }
    // Public ScheduleUnit indices are u32. Reject before allocation/casts.
    u32::try_from(layers).map_err(|_| AuthorityError::Alloc)?;
    u32::try_from(cycles).map_err(|_| AuthorityError::Alloc)?;
    let groups = layers.checked_add(cycles).ok_or(AuthorityError::Alloc)?;
    let output = sum(
        sum(bytes::<Entry>(n)?, bytes::<VertexId>(n)?)?,
        sum(
            bytes::<ScheduleUnit>(groups)?,
            sum(
                sum(bytes::<Layer>(layers)?, bytes::<Vec<VertexId>>(cycles)?)?,
                bytes::<LayerRun>(runs)?,
            )?,
        )?,
    )?;
    let simultaneous = sum(held_bytes, output)?;
    admit(limit, simultaneous)?;
    let mut schedule = Schedule {
        units: reserve(groups)?,
        layers: reserve(layers)?,
        cycles: reserve(cycles)?,
    };
    let mut start = 0;
    while start < n {
        work.tick()?;
        let group = entries[start].group();
        let mut end = start + 1;
        while end < n {
            work.tick()?;
            if entries[end].group() != group {
                break;
            }
            end += 1;
        }
        let mut vertices = reserve(end - start)?;
        for entry in &entries[start..end] {
            work.tick()?;
            vertices.push(entry.vertex);
        }
        if group.1.is_some() {
            schedule
                .units
                .push(ScheduleUnit::Cycle(schedule.cycles.len() as u32));
            schedule.cycles.push(vertices);
        } else {
            // A chain unit's cells are one run, executed in row order.
            let runs = family_runs(&entries[start..end], &mut work)?;
            schedule
                .units
                .push(ScheduleUnit::Layer(schedule.layers.len() as u32));
            schedule.layers.push(Layer {
                vertices,
                runs,
                sequential: group.2,
            });
        }
        start = end;
    }
    work.flush()?;
    Ok(ExecutablePlan {
        schedule,
        entries,
        work: work.total(),
        peak_heap_bytes: translating.max(sorting).max(simultaneous),
    })
}
