//! Counted closed-interval queries over single-column refined pieces.
//! START < Q_LO < Q_HI < END is load-bearing: touching either endpoint hits.
//! Input slice order is (sheet, column, row); readers use that same numbering.

use super::arc_emit::{Column, Hit};
use super::geom::{MAX_COL, MAX_ROW, Rect};
use super::plan_control::PlanControl;
use super::store::AuthorityError;
use formualizer_common::ExcelError;

#[derive(Clone, Copy, Debug)]
pub(crate) struct Slice {
    pub sheet: u16,
    pub col: u32,
    pub r0: u32,
    pub r1: u32,
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct Probe {
    pub reader: usize,
    pub sheet: u16,
    pub image: Rect,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct SweepWork {
    pub input: u64,
    pub initialize: u64,
    pub sort: u64,
    pub columns: u64,
    pub pairs: u64,
    pub keys: u64,
}
impl SweepWork {
    pub fn total(self) -> u64 {
        self.input + self.initialize + self.sort + self.columns + self.pairs + self.keys
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum SweepError {
    Authority(AuthorityError),
    Runtime(ExcelError),
    InvalidInput,
    /// Candidate query-column incidences, including geometrically empty hits.
    DiscoveryLimit {
        needed: u64,
        limit: u64,
        work: SweepWork,
    },
}
impl From<AuthorityError> for SweepError {
    fn from(e: AuthorityError) -> Self {
        Self::Authority(e)
    }
}

impl From<ExcelError> for SweepError {
    fn from(error: ExcelError) -> Self {
        Self::Runtime(error)
    }
}

#[derive(Debug)]
pub(crate) struct Sweep {
    pub columns: Vec<Column>,
    pub hits: Vec<Hit>,
    /// Parallel to hits: the projection witness, independent of sorting.
    pub probes: Vec<usize>,
    /// Candidate query-column pairs, including those without a row hit.
    pub discoveries: u64,
    pub work: SweepWork,
    pub peak_heap_bytes: u64,
}
impl Sweep {
    pub fn heap_bytes(&self) -> u64 {
        (self.columns.capacity() * size_of::<Column>()
            + self.hits.capacity() * size_of::<Hit>()
            + self.probes.capacity() * size_of::<usize>()) as u64
    }
}

#[derive(Clone, Copy, Default)]
struct Key {
    key: u64,
    payload: usize,
}

fn bytes<T>(n: usize) -> Result<u64, AuthorityError> {
    n.checked_mul(size_of::<T>())
        .and_then(|v| u64::try_from(v).ok())
        .ok_or(AuthorityError::Alloc)
}
fn add(a: u64, b: u64) -> Result<u64, AuthorityError> {
    a.checked_add(b).ok_or(AuthorityError::Alloc)
}
fn reserve<T>(n: usize) -> Result<Vec<T>, AuthorityError> {
    let mut v = Vec::new();
    v.try_reserve_exact(n).map_err(|_| AuthorityError::Alloc)?;
    Ok(v)
}
fn admit(needed: u64, limit: Option<u64>) -> Result<(), AuthorityError> {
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
fn colkey(sheet: u16, col: u32) -> u64 {
    (u64::from(sheet) << 14) | u64::from(col)
}
fn event_key(column: usize, row: u32, kind: u64) -> u64 {
    ((column as u64) << 22) | (u64::from(row) << 2) | kind
}

/// Eight byte passes, stable, no comparison-sort tail and no heap histogram.
fn sort(
    keys: &mut [Key],
    temp: &mut [Key],
    work: &mut SweepWork,
    control: &mut PlanControl<impl FnMut(u64) -> Result<(), ExcelError>>,
) -> Result<(), SweepError> {
    if keys.is_empty() {
        return Ok(());
    }
    // Work is accounted per pass exactly as the element-wise loops count
    // it (256 buckets twice, three element passes), charged in batches.
    // A pass whose byte is equal in every key is a no-op of a stable sort
    // and is skipped (its work is still charged).
    let n = keys.len() as u64;
    let first = keys[0].key;
    let differs = keys.iter().fold(0u64, |d, k| d | (k.key ^ first));
    // A few keys (a small edit's plan): one stable comparison sort orders
    // exactly as the stable byte passes; the passes' work is still charged.
    let small = keys.len() <= SMALL_SORT;
    for shift in (0..64).step_by(8) {
        let pass = 512 + 3 * n;
        work.sort += pass;
        control.charge(pass)?;
        if small || (differs >> shift) & 255 == 0 {
            continue;
        }
        let mut counts = [0usize; 256];
        for k in keys.iter() {
            counts[((k.key >> shift) & 255) as usize] += 1;
        }
        let mut pos = 0;
        for c in &mut counts {
            let n = *c;
            *c = pos;
            pos += n;
        }
        for &k in keys.iter() {
            let digit = ((k.key >> shift) & 255) as usize;
            temp[counts[digit]] = k;
            counts[digit] += 1;
        }
        keys.copy_from_slice(&temp[..keys.len()]);
    }
    if small {
        keys.sort_by_key(|k| k.key);
    }
    Ok(())
}

/// Key counts sorted by one comparison sort instead of byte passes.
const SMALL_SORT: usize = 32;

/// Wide query batches often hit many short columns. Search the already
/// ordered slices directly when the event buffers would dwarf the inputs.
/// Both row endpoints are monotone within a column because slices are
/// disjoint. The boundary checks also handle fully covered and empty columns
/// without a binary search.
#[inline]
fn direct_row_hit(
    slices: &[Slice],
    col: &Column,
    image: Rect,
    work: &mut SweepWork,
    control: &mut PlanControl<impl FnMut(u64) -> Result<(), ExcelError>>,
) -> Result<(usize, usize), SweepError> {
    let rows = &slices[col.start..col.end];
    let first = rows.first().expect("nonempty sweep column");
    let last = rows.last().expect("nonempty sweep column");
    let mut comparisons = 2;
    let hit = if image.r1 < first.r0 {
        (col.start, col.start)
    } else if image.r0 > last.r1 {
        (col.end, col.end)
    } else {
        comparisons += 2;
        let lo = if first.r1 >= image.r0 {
            0
        } else {
            rows.partition_point(|s| {
                comparisons += 1;
                s.r1 < image.r0
            })
        };
        let hi = if last.r0 <= image.r1 {
            rows.len()
        } else {
            lo + rows[lo..].partition_point(|s| {
                comparisons += 1;
                s.r0 <= image.r1
            })
        };
        (col.start + lo, col.start + hi)
    };
    work.keys += comparisons;
    control.charge(comparisons)?;
    Ok(hit)
}

/// The caller has already computed exact images from refined piece/edge
/// projections. Candidate columns come from a merge over column starts.
/// Row bounds use an event sweep for ordinary batches and a direct search
/// for large batches with many query-column incidences per input.
/// Borrowed slices/probes are excluded from the supplied remaining budget.
/// `discovery_limit` caps query-column incidences during the sizing merge,
/// before allocating or filling hit/event arrays. Empty row hits count too.
/// It is separate from the emitter's structural/arc allowance; a future
/// planner must pass the remaining per-plan discovery allowance at each level.
pub(crate) fn sweep(
    slices: &[Slice],
    probes: &[Probe],
    limit: Option<u64>,
    discovery_limit: Option<u64>,
) -> Result<Sweep, SweepError> {
    sweep_controlled(slices, probes, limit, discovery_limit, |_| Ok(()))
}

pub(crate) fn sweep_controlled(
    slices: &[Slice],
    probes: &[Probe],
    limit: Option<u64>,
    discovery_limit: Option<u64>,
    checkpoint: impl FnMut(u64) -> Result<(), ExcelError>,
) -> Result<Sweep, SweepError> {
    sweep_with_extra_outputs(
        slices,
        probes.len(),
        |i| &probes[i],
        limit,
        discovery_limit,
        (0, 0),
        checkpoint,
    )
}

/// Reserve space for the shared-range adapter's synthetic column and
/// reader links while allocating the sweep output only once.
pub(super) fn sweep_with_extra_outputs<'a>(
    slices: &[Slice],
    probe_count: usize,
    probe: impl Fn(usize) -> &'a Probe,
    limit: Option<u64>,
    discovery_limit: Option<u64>,
    (extra_columns, extra_hits): (usize, usize),
    checkpoint: impl FnMut(u64) -> Result<(), ExcelError>,
) -> Result<Sweep, SweepError> {
    let mut control = PlanControl::new(checkpoint)?;
    let mut work = SweepWork::default();
    if slices.len() > u32::MAX as usize {
        return Err(SweepError::InvalidInput);
    }
    let mut columns = 0usize;
    let mut previous: Option<Slice> = None;
    for &s in slices {
        work.input += 1;
        control.tick()?;
        if s.col > MAX_COL || s.r0 > s.r1 || s.r1 > MAX_ROW {
            return Err(SweepError::InvalidInput);
        }
        if let Some(p) = previous {
            let (pk, sk) = (colkey(p.sheet, p.col), colkey(s.sheet, s.col));
            if sk < pk || (sk == pk && s.r0 <= p.r1) {
                return Err(SweepError::InvalidInput);
            }
            if sk != pk {
                columns += 1;
            }
        } else {
            columns += 1;
        }
        previous = Some(s);
    }
    for i in 0..probe_count {
        let q = probe(i);
        work.input += 1;
        control.tick()?;
        if q.reader >= slices.len()
            || q.image.r0 > q.image.r1
            || q.image.c0 > q.image.c1
            || q.image.r1 > MAX_ROW
            || q.image.c1 > MAX_COL
        {
            return Err(SweepError::InvalidInput);
        }
    }
    let column_capacity = columns
        .checked_add(extra_columns)
        .ok_or(AuthorityError::Alloc)?;
    let column_bytes = bytes::<Column>(column_capacity)?;
    let index_bytes = add(bytes::<u64>(columns)?, bytes::<Key>(probe_count)?)?;
    let phase1 = add(add(column_bytes, index_bytes)?, bytes::<Key>(probe_count)?)?;
    admit(phase1, limit)?;
    let mut cols: Vec<Column> = reserve(column_capacity)?;
    let mut cc = reserve(columns)?;
    let mut starts = reserve(probe_count)?;
    let mut start_temp = reserve(probe_count)?;
    for (i, s) in slices.iter().enumerate() {
        work.input += 1;
        control.tick()?;
        let key = colkey(s.sheet, s.col);
        if cc.last() != Some(&key) {
            cc.push(key);
            cols.push(Column {
                start: i,
                end: i + 1,
            });
        } else {
            cols.last_mut().expect("column exists").end = i + 1;
        }
    }
    for i in 0..probe_count {
        let q = probe(i);
        work.input += 1;
        control.tick()?;
        starts.push(Key {
            key: colkey(q.sheet, q.image.c0),
            payload: i,
        });
        start_temp.push(Key::default());
        work.initialize += 1;
        control.tick()?;
    }
    sort(&mut starts, &mut start_temp, &mut work, &mut control)?;
    drop(start_temp);
    // First merge sizes exact query-column incidences. The fill merge repeats
    // the identical work, and both passes increment the counters.
    let mut pairs = 0usize;
    let mut ptr = 0;
    for k in &starts {
        work.input += 1;
        control.tick()?;
        while ptr < cc.len() && cc[ptr] < k.key {
            work.columns += 1;
            control.tick()?;
            ptr += 1;
        }
        let q = probe(k.payload);
        let end = colkey(q.sheet, q.image.c1);
        let mut c = ptr;
        while c < cc.len() && cc[c] <= end {
            work.pairs += 1;
            control.tick()?;
            if let Some(limit) = discovery_limit
                && work.pairs > limit
            {
                return Err(SweepError::DiscoveryLimit {
                    needed: work.pairs,
                    limit,
                    work,
                });
            }
            pairs = pairs.checked_add(1).ok_or(AuthorityError::Alloc)?;
            c += 1;
        }
    }
    // The sort path keeps two event arrays with two keys per incidence.
    // Keep its linear comparison bound for narrow or small queries; a
    // wide batch benefits from resolving the original column slices in
    // place and touching only the hit output.
    let direct =
        pairs >= 4_096 && (extra_hits != 0 || pairs / 4 > slices.len().saturating_add(probe_count));
    let key_count = if direct {
        0
    } else {
        slices
            .len()
            .checked_add(pairs)
            .and_then(|n| n.checked_mul(2))
            .ok_or(AuthorityError::Alloc)?
    };
    let hit_capacity = pairs.checked_add(extra_hits).ok_or(AuthorityError::Alloc)?;
    // Filling the events needs the column index. Sorting them needs a
    // second event buffer. Only the larger of those two is ever live.
    let event_bytes = bytes::<Key>(key_count)?;
    let output_bytes = add(
        column_bytes,
        add(bytes::<Hit>(hit_capacity)?, bytes::<usize>(hit_capacity)?)?,
    )?;
    let phase2 = add(
        output_bytes,
        add(event_bytes, index_bytes.max(event_bytes))?,
    )?;
    admit(phase2, limit)?;
    let mut hits = reserve(hit_capacity)?;
    let mut query_ids = reserve(hit_capacity)?;
    let mut keys = reserve(key_count)?;
    if !direct {
        for (column, col) in cols.iter().enumerate() {
            work.columns += 1;
            control.tick()?;
            for s in &slices[col.start..col.end] {
                work.keys += 2;
                control.charge(2)?;
                keys.push(Key {
                    key: event_key(column, s.r0, 0),
                    payload: 0,
                });
                keys.push(Key {
                    key: event_key(column, s.r1, 3),
                    payload: 0,
                });
            }
        }
    }
    ptr = 0;
    for k in &starts {
        work.input += 1;
        control.tick()?;
        while ptr < cc.len() && cc[ptr] < k.key {
            work.columns += 1;
            control.tick()?;
            ptr += 1;
        }
        let q = probe(k.payload);
        let end = colkey(q.sheet, q.image.c1);
        let mut c = ptr;
        while c < cc.len() && cc[c] <= end {
            work.pairs += 1;
            control.tick()?;
            let (start, end) = if direct {
                direct_row_hit(slices, &cols[c], q.image, &mut work, &mut control)?
            } else {
                let id = hits.len();
                keys.push(Key {
                    key: event_key(c, q.image.r0, 1),
                    payload: id,
                });
                keys.push(Key {
                    key: event_key(c, q.image.r1, 2),
                    payload: id,
                });
                work.keys += 2;
                control.charge(2)?;
                (0, 0)
            };
            // The direct bounds are final. Empty pairs have no arc or
            // projection witness, so only their discovery work survives.
            if !direct || start < end {
                hits.push(Hit {
                    reader: q.reader,
                    column: c,
                    start,
                    end,
                });
                query_ids.push(k.payload);
            }
            c += 1;
        }
    }
    drop(starts);
    drop(cc);
    let mut temp = reserve(key_count)?;
    for _ in 0..key_count {
        work.initialize += 1;
        temp.push(Key::default());
        control.tick()?;
    }
    sort(&mut keys, &mut temp, &mut work, &mut control)?;
    let (mut current, mut started, mut ended) = (usize::MAX, 0, 0);
    for k in keys {
        work.keys += 1;
        control.tick()?;
        let column = (k.key >> 22) as usize;
        if column != current {
            current = column;
            started = cols[column].start;
            ended = started;
        }
        match k.key & 3 {
            0 => started += 1,
            1 => hits[k.payload].start = ended,
            2 => hits[k.payload].end = started,
            _ => ended += 1,
        }
    }
    control.flush()?;
    Ok(Sweep {
        columns: cols,
        hits,
        probes: query_ids,
        discoveries: pairs as u64,
        work,
        peak_heap_bytes: phase1.max(phase2),
    })
}
