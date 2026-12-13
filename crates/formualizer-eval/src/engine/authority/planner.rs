//! Store-to-cell ARC planning driver. Discovery, refinement/images, topology,
//! affine classification, SCC-local exact fallback and per-cell levels share
//! one scratch budget. Runtime Schedule adaptation/resources remain separate.

use super::arc_sweep::{Probe, Slice};
use super::arc_topology::{Topology, TopologyError, plan_topology};
use super::candidates::discover;
use super::geom::Cover;
use super::plan_control::PlanControl;
use super::proj::RefProj;
use super::store::{AuthorityError, Store};
use formualizer_common::ExcelError;
use std::borrow::Cow;

/// The planner's request-local checkpoint: called with bounded work deltas
/// (see [`PlanControl`]); its error stops planning unchanged.
pub(crate) type PlanCheckpoint<'a> = &'a mut dyn FnMut(u64) -> Result<(), ExcelError>;

fn unchecked(_: u64) -> Result<(), ExcelError> {
    Ok(())
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct PieceIdentity {
    pub owner: u32,
    pub first_id: u32,
    pub probe_start: usize,
    pub probe_end: usize,
}

#[derive(Debug)]
pub(crate) struct PlanningInput {
    pub slices: Vec<Slice>,
    pub identities: Vec<PieceIdentity>,
    pub probes: Vec<Probe>,
    /// Parallel to probes. After refinement, only the projection is needed
    /// for displacement proofs and exact fallback, not the store key.
    pub edges: Vec<PlanningEdge>,
    pub cells: u64,
    /// R = sum of reference incidences over candidate cells, counted once.
    pub references: u64,
    pub work: u64,
    pub peak_heap_bytes: u64,
}
/// Only the projection of a store edge is needed after refinement.
#[derive(Clone, Copy, Debug)]
pub(crate) struct PlanningEdge {
    pub proj: RefProj,
}

impl PlanningInput {
    pub fn heap_bytes(&self) -> u64 {
        (self.slices.capacity() * size_of::<Slice>()
            + self.identities.capacity() * size_of::<PieceIdentity>()
            + self.probes.capacity() * size_of::<Probe>()
            + self.edges.capacity() * size_of::<PlanningEdge>()) as u64
    }
}

#[derive(Debug)]
pub(crate) struct PreparedPlan {
    pub input: PlanningInput,
    pub topology: Topology,
    pub classification: Classification,
    pub peak_heap_bytes: u64,
}
impl PreparedPlan {
    pub fn heap_bytes(&self) -> u64 {
        self.input.heap_bytes() + self.topology.heap_bytes() + self.classification.heap_bytes()
    }
    pub fn total_work(&self) -> u64 {
        self.input.work + self.topology.total_work() + self.classification.work
    }
}

fn add(a: u64, b: u64) -> Result<u64, AuthorityError> {
    a.checked_add(b).ok_or(AuthorityError::Alloc)
}
fn bytes<T>(n: usize) -> Result<u64, AuthorityError> {
    n.checked_mul(size_of::<T>())
        .and_then(|n| u64::try_from(n).ok())
        .ok_or(AuthorityError::Alloc)
}
fn reserve<T>(n: usize) -> Result<Vec<T>, AuthorityError> {
    let mut out = Vec::new();
    out.try_reserve_exact(n)
        .map_err(|_| AuthorityError::Alloc)?;
    Ok(out)
}
fn remaining(limit: Option<u64>, held: u64) -> Result<Option<u64>, AuthorityError> {
    limit
        .map(|limit| {
            limit.checked_sub(held).ok_or(AuthorityError::Admission {
                resource: "scratch",
                needed: held,
                limit,
            })
        })
        .transpose()
}

/// One refinement per candidate: each candidate's refined pieces are kept
/// until the exact output sizes are known, then copied into exactly
/// reserved outputs and dropped (refining twice, once to size and once to
/// fill, doubled the index queries and allocations per candidate, which
/// dominated planning of workbooks made of many small owners). Everything
/// that coexists is admitted together and counted in the peak: the
/// candidates, the kept refinements (and the list holding them), each
/// refinement's own temporaries, and the outputs. No whole-store scan or
/// cell expansion occurs. The borrowed cover and Store are caller-owned.
pub(crate) fn input(
    store: &Store,
    cover: &Cover,
    scratch_limit: Option<u64>,
) -> Result<PlanningInput, TopologyError> {
    input_controlled(store, cover, scratch_limit, &mut unchecked)
}

/// [`input`] that calls `checkpoint` as it refines: one refinement per
/// candidate slice, so a request of many small owners (one per distinct
/// formula) checks between them (#682).
fn input_controlled(
    store: &Store,
    cover: &Cover,
    scratch_limit: Option<u64>,
    checkpoint: PlanCheckpoint<'_>,
) -> Result<PlanningInput, TopologyError> {
    let mut control = PlanControl::new(checkpoint).map_err(TopologyError::Runtime)?;
    let candidates = discover(store, cover, scratch_limit)?;
    let held = candidates.heap_bytes();
    let mut peak = candidates.peak_heap_bytes;
    let mut work = candidates.work.total();
    let mut pieces = 0usize;
    let mut probes = 0usize;
    let mut references = 0u64;
    let list_bytes = bytes::<super::refine::RefinedSlice>(candidates.slices.len())?;
    let mut live = add(held, list_bytes)?;
    remaining(scratch_limit, live)?;
    peak = peak.max(live);
    let mut refinements: Vec<super::refine::RefinedSlice> = reserve(candidates.slices.len())?;
    for c in &candidates.slices {
        work += 1;
        let refined = store.refine_owner_column(
            c.owner,
            c.col,
            c.r0,
            c.r1,
            remaining(scratch_limit, live)?,
        )?;
        control
            .charge(1 + refined.work.total())
            .map_err(TopologyError::Runtime)?;
        peak = peak.max(add(live, refined.peak_heap_bytes)?);
        live = add(live, refined.retained_heap_bytes())?;
        work += refined.work.total();
        references = add(references, refined.cell_references)?;
        pieces = pieces
            .checked_add(refined.pieces.len())
            .ok_or(AuthorityError::Alloc)?;
        for piece in &refined.pieces {
            work += 1;
            for edge in &refined.edges[piece.edge_start..piece.edge_end] {
                work += 1;
                if edge.proj.forward(&piece.domain).is_some() {
                    probes = probes.checked_add(1).ok_or(AuthorityError::Alloc)?;
                }
            }
        }
        refinements.push(refined);
    }
    let aggregate = add(
        add(bytes::<Slice>(pieces)?, bytes::<PieceIdentity>(pieces)?)?,
        add(bytes::<Probe>(probes)?, bytes::<PlanningEdge>(probes)?)?,
    )?;
    let live = add(live, aggregate)?;
    remaining(scratch_limit, live)?;
    peak = peak.max(live);
    let mut out = PlanningInput {
        slices: reserve(pieces)?,
        identities: reserve(pieces)?,
        probes: reserve(probes)?,
        edges: reserve(probes)?,
        cells: candidates.cells,
        references,
        work: 0,
        peak_heap_bytes: 0,
    };
    for (c, refined) in candidates.slices.iter().zip(&refinements) {
        work += 1;
        for piece in &refined.pieces {
            work += 1;
            let reader = out.slices.len();
            out.slices.push(Slice {
                sheet: piece.sheet,
                col: piece.domain.c0,
                r0: piece.domain.r0,
                r1: piece.domain.r1,
            });
            out.identities.push(PieceIdentity {
                owner: piece.owner,
                probe_start: out.probes.len(),
                probe_end: 0,
                first_id: c
                    .first_id
                    .checked_add(piece.domain.r0 - c.r0)
                    .ok_or(AuthorityError::Alloc)?,
            });
            for &edge in &refined.edges[piece.edge_start..piece.edge_end] {
                work += 1;
                if let Some(image) = edge.proj.forward(&piece.domain) {
                    out.probes.push(Probe {
                        reader,
                        sheet: edge.proj.sheet,
                        image,
                    });
                    out.edges.push(PlanningEdge { proj: edge.proj });
                }
            }
            out.identities[reader].probe_end = out.probes.len();
        }
    }
    drop(refinements);
    control.flush().map_err(TopologyError::Runtime)?;
    debug_assert_eq!(out.slices.len(), pieces);
    debug_assert_eq!(out.probes.len(), probes);
    out.work = work;
    out.peak_heap_bytes = peak;
    Ok(out)
}

/// Assemble discovery -> refinement/images -> sweep -> emission -> CSR/SCC.
/// Limits are explicit until the engine resource ledger supplies plan defaults.
/// Retained input witnesses are subtracted from topology's scratch allowance.
pub(crate) fn prepare(
    store: &Store,
    cover: &Cover,
    scratch_limit: Option<u64>,
    arc_limit: Option<u64>,
    discovery_limit: Option<u64>,
) -> Result<PreparedPlan, TopologyError> {
    prepare_controlled(
        store,
        cover,
        scratch_limit,
        arc_limit,
        discovery_limit,
        &mut unchecked,
    )
}

fn prepare_controlled(
    store: &Store,
    cover: &Cover,
    scratch_limit: Option<u64>,
    arc_limit: Option<u64>,
    discovery_limit: Option<u64>,
    checkpoint: PlanCheckpoint<'_>,
) -> Result<PreparedPlan, TopologyError> {
    let input = input_controlled(store, cover, scratch_limit, &mut *checkpoint)?;
    prepare_input(input, scratch_limit, arc_limit, discovery_limit, checkpoint)
}

fn prepare_input(
    input: PlanningInput,
    scratch_limit: Option<u64>,
    arc_limit: Option<u64>,
    discovery_limit: Option<u64>,
    checkpoint: PlanCheckpoint<'_>,
) -> Result<PreparedPlan, TopologyError> {
    let held = input.heap_bytes();
    let topology = plan_topology(
        &input.slices,
        &input.probes,
        remaining(scratch_limit, held)?,
        arc_limit,
        discovery_limit,
        &mut *checkpoint,
    )?;
    let mut peak_heap_bytes = input
        .peak_heap_bytes
        .max(add(held, topology.peak_heap_bytes)?);
    let live = add(held, topology.heap_bytes())?;
    let classification = classify(
        &input,
        &topology,
        remaining(scratch_limit, live)?,
        checkpoint,
    )?;
    peak_heap_bytes = peak_heap_bytes.max(add(live, classification.peak_heap_bytes)?);
    Ok(PreparedPlan {
        input,
        topology,
        classification,
        peak_heap_bytes,
    })
}

const NONE: usize = usize::MAX;
const DIRECTIONS: [(i64, i64); 16] = [
    (1, 0),
    (-1, 0),
    (0, 1),
    (0, -1),
    (1, 1),
    (1, -1),
    (-1, 1),
    (-1, -1),
    (2, 1),
    (1, 2),
    (2, -1),
    (1, -2),
    (-2, 1),
    (-1, 2),
    (-2, -1),
    (-1, -2),
];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Class {
    Auxiliary,
    Acyclic,
    /// The top SCC is already a cell SCC: reuse it, including ARC members.
    Cell {
        genuine_cycle: bool,
    },
    /// theta = k * (direction.row * row + direction.col * col) + sigma[piece].
    /// Offsets are theta - min; the span is max - min + 1 (not dense ranks).
    Affine {
        direction: (i64, i64),
        k: i64,
        min: i64,
        max: i64,
    },
    /// Unknown order; MUST refine exactly before schedule emission. Never cycle.
    Refine,
}
#[derive(Clone, Copy, Debug)]
pub(crate) struct ComponentClass {
    pub class: Class,
    pub real: usize,
    pub aux: bool,
    pub singletons: bool,
}
#[derive(Debug)]
pub(crate) struct Classification {
    pub components: Vec<ComponentClass>,
    pub sigma: Vec<i64>,
    pub work: u64,
    pub affine_work: u64,
    pub reused_cell_sccs: u64,
    pub peak_heap_bytes: u64,
}
impl Classification {
    pub fn heap_bytes(&self) -> u64 {
        (self.components.capacity() * size_of::<ComponentClass>()
            + self.sigma.capacity() * size_of::<i64>()) as u64
    }
}
#[derive(Clone, Copy)]
struct Displacement {
    next: usize,
    from: usize,
    to: usize,
    rows: (i64, i64),
    cols: (i64, i64),
}

fn axis_displacement(
    map: &super::proj::AxisMap,
    domain: (u32, u32),
    target: (u32, u32),
    max: u32,
) -> Option<(i64, i64)> {
    use super::proj::Bound;
    let (lo, hi) = map.invert(domain.0, domain.1, target.0, target.1, max)?;
    let ylo = map.window(lo, max).0.max(i64::from(target.0));
    let yhi = map.window(hi, max).1.min(i64::from(target.1));
    let mut min = i64::from(lo) - yhi;
    let mut max = i64::from(hi) - ylo;
    if let Bound::Rel(b) = map.hi {
        min = min.max(-i64::from(b));
    }
    if let Bound::Rel(a) = map.lo {
        max = max.min(-i64::from(a));
    }
    debug_assert!(min <= max);
    Some((min, max))
}

/// Classify the assembled topology using just the candidate SCCs' witnesses.
/// There is no whole-graph rescan per SCC, per-SCC allocation, or estimated BF
/// work. Candidate-affine SCCs have at most 64 real members and no auxiliaries.
/// Every relaxation, initialization, direction, member and witness is counted.
fn classify(
    input: &PlanningInput,
    topo: &Topology,
    scratch_limit: Option<u64>,
    checkpoint: PlanCheckpoint<'_>,
) -> Result<Classification, TopologyError> {
    let mut control = PlanControl::new(checkpoint)?;
    let count = topo.components.len();
    let real = input.slices.len();
    let peak = add(
        add(bytes::<ComponentClass>(count)?, bytes::<i64>(real)?)?,
        bytes::<usize>(count)?,
    )?;
    remaining(scratch_limit, peak)?;
    let mut out = Classification {
        components: reserve(count)?,
        sigma: reserve(real)?,
        work: 0,
        affine_work: 0,
        reused_cell_sccs: 0,
        peak_heap_bytes: peak,
    };
    let mut heads: Vec<usize> = reserve(count)?;
    for _ in 0..real {
        control.tick()?;
        out.work += 1;
        out.sigma.push(0);
    }
    for cid in 0..count {
        control.tick()?;
        out.work += 1;
        heads.push(NONE);
        let mut c = ComponentClass {
            class: Class::Auxiliary,
            real: 0,
            aux: false,
            singletons: true,
        };
        let mut selfdep = false;
        for &v in topo.components.members(cid) {
            control.tick()?;
            out.work += 1;
            if v >= real {
                c.aux = true;
                continue;
            }
            c.real += 1;
            c.singletons &= input.slices[v].r0 == input.slices[v].r1;
            selfdep |= topo.emission.selfdep[v] != 0;
        }
        c.class = if c.real == 0 {
            Class::Auxiliary
        } else if c.singletons {
            out.reused_cell_sccs += 1;
            Class::Cell {
                genuine_cycle: c.real > 1 || selfdep,
            }
        } else if c.real == 1 && !c.aux && !selfdep {
            Class::Acyclic
        } else {
            Class::Refine
        };
        out.components.push(c);
    }
    // A hit between members of a non-auxiliary SCC must be pairwise:
    // any auxiliary on its path would itself belong to the SCC. Enumerate
    // the (at most 64) members against just this SCC's reader projections.
    let mut visit_witnesses =
        |work: &mut u64,
         visit: &mut dyn FnMut(usize, usize, usize, usize) -> Result<(), TopologyError>|
         -> Result<(), TopologyError> {
            for (cid, c) in out.components.iter().enumerate() {
                control.tick()?;
                *work += 1;
                if c.class != Class::Refine || c.aux || c.real > 64 {
                    continue;
                }
                let members = topo.components.members(cid);
                for (to, &reader) in members.iter().enumerate() {
                    control.tick()?;
                    *work += 1;
                    let id = input.identities[reader];
                    for q in id.probe_start..id.probe_end {
                        control.tick()?;
                        *work += 1;
                        let p = input.probes[q];
                        for (from, &precedent) in members.iter().enumerate() {
                            control.tick()?;
                            *work += 1;
                            let s = input.slices[precedent];
                            if s.sheet == p.sheet
                                && s.col >= p.image.c0
                                && s.col <= p.image.c1
                                && s.r0 <= p.image.r1
                                && p.image.r0 <= s.r1
                            {
                                visit(cid, from, to, q)?;
                            }
                        }
                    }
                }
            }
            Ok(())
        };
    let mut candidates = 0usize;
    visit_witnesses(&mut out.work, &mut |_, _, _, _| {
        candidates = candidates.checked_add(1).ok_or(AuthorityError::Alloc)?;
        Ok(())
    })?;
    let peak = add(peak, bytes::<Displacement>(candidates)?)?;
    remaining(scratch_limit, peak)?;
    out.peak_heap_bytes = peak;
    let mut boxes: Vec<Displacement> = reserve(candidates)?;
    if candidates != 0 {
        visit_witnesses(&mut out.work, &mut |cid, from, to, q| {
            let members = topo.components.members(cid);
            let (reader, precedent) = (&input.slices[members[to]], &input.slices[members[from]]);
            let proj = &input.edges[q].proj;
            let rows = axis_displacement(
                &proj.rows,
                (reader.r0, reader.r1),
                (precedent.r0, precedent.r1),
                super::geom::MAX_ROW,
            )
            .ok_or(TopologyError::InvalidWitness)?;
            let cols = axis_displacement(
                &proj.cols,
                (reader.col, reader.col),
                (precedent.col, precedent.col),
                super::geom::MAX_COL,
            )
            .ok_or(TopologyError::InvalidWitness)?;
            boxes.push(Displacement {
                next: heads[cid],
                from,
                to,
                rows,
                cols,
            });
            heads[cid] = boxes.len() - 1;
            Ok(())
        })?;
    }
    for (cid, &head) in heads.iter().enumerate() {
        control.tick()?;
        out.work += 1;
        let c = out.components[cid];
        if c.class != Class::Refine || c.aux || c.real > 64 {
            continue;
        }
        let n = c.real;
        let k = n as i64 + 1;
        'direction: for direction in DIRECTIONS {
            control.tick()?;
            out.affine_work += 1;
            let mut sigma = [0i64; 64];
            control.charge(64)?;
            out.affine_work += 64; // fixed stack initialization, not hidden
            for round in 0..=n {
                control.tick()?;
                out.affine_work += 1;
                let mut changed = false;
                let mut at = head;
                while at != NONE {
                    control.tick()?;
                    out.affine_work += 1;
                    let b = boxes[at];
                    let min_axis = |a: i64, d: (i64, i64)| a * if a >= 0 { d.0 } else { d.1 };
                    let weight =
                        k * (min_axis(direction.0, b.rows) + min_axis(direction.1, b.cols)) - 1;
                    if b.from == b.to && weight < 0 {
                        continue 'direction;
                    }
                    let candidate = sigma[b.to] + weight;
                    if candidate < sigma[b.from] {
                        sigma[b.from] = candidate;
                        changed = true;
                    }
                    at = b.next;
                }
                if !changed {
                    let mut min = i64::MAX;
                    let mut max = i64::MIN;
                    for (member, &v) in topo.components.members(cid).iter().enumerate() {
                        control.tick()?;
                        out.affine_work += 1;
                        let s = &input.slices[v];
                        let offset = sigma[member];
                        out.sigma[v] = offset;
                        let at = |row: u32| {
                            k * (direction.0 * i64::from(row) + direction.1 * i64::from(s.col))
                                + offset
                        };
                        min = min.min(at(s.r0)).min(at(s.r1));
                        max = max.max(at(s.r0)).max(at(s.r1));
                    }
                    out.components[cid].class = Class::Affine {
                        direction,
                        k,
                        min,
                        max,
                    };
                    break 'direction;
                }
                if round == n {
                    continue 'direction;
                }
            }
        }
    }
    out.work += out.affine_work;
    control.flush()?;
    Ok(out)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct OrderedCell {
    pub sheet: u16,
    pub row: u32,
    pub col: u32,
    pub id: u32,
    pub owner: u32,
    pub layer: u64,
    pub cycle: Option<u64>,
    /// Part of a chain unit: one piece whose cells read earlier rows of the
    /// piece (an affine order along rows); they share one layer and are
    /// evaluated in row order.
    pub chain: bool,
}
#[derive(Debug)]
pub(crate) struct OrderedPlan {
    pub prepared: PreparedPlan,
    pub cells: Vec<OrderedCell>,
    pub work: u64,
    pub fallback_work: u64,
    pub fallback_components: u64,
    pub fallback_hits: u64,
    pub fallback_reader_arcs: u64,
    pub fallback_structural: u64,
    pub fallback_references: u64,
    pub charged: u64,
    pub discoveries: u64,
    pub peak_heap_bytes: u64,
}
impl OrderedPlan {
    pub fn heap_bytes(&self) -> u64 {
        self.prepared.heap_bytes() + (self.cells.capacity() * size_of::<OrderedCell>()) as u64
    }
}

/// Expand only one unresolved component. Tarjan member order is not geometric;
/// sort real piece indices by counted radix, then expand in the already sorted
/// top input order. Never scan all top pieces/probes once per component.
fn expand_component<C: FnMut(u64) -> Result<(), ExcelError>>(
    top: &PreparedPlan,
    cid: usize,
    limit: Option<u64>,
    control: &mut PlanControl<C>,
) -> Result<PlanningInput, TopologyError> {
    let count = top.classification.components[cid].real;
    let sorting = bytes::<usize>(count.checked_mul(2).ok_or(AuthorityError::Alloc)?)?;
    remaining(limit, sorting)?;
    let mut members: Vec<usize> = reserve(count)?;
    let mut temp: Vec<usize> = reserve(count)?;
    let mut work = 0;
    let mut cells = 0usize;
    let mut refs = 0usize;
    for &v in top.topology.components.members(cid) {
        control.tick()?;
        work += 1;
        if v >= top.input.slices.len() {
            continue;
        }
        let s = &top.input.slices[v];
        let id = &top.input.identities[v];
        let n = (s.r1 - s.r0 + 1) as usize;
        cells = cells.checked_add(n).ok_or(AuthorityError::Alloc)?;
        refs = refs
            .checked_add(
                n.checked_mul(id.probe_end - id.probe_start)
                    .ok_or(AuthorityError::Alloc)?,
            )
            .ok_or(AuthorityError::Alloc)?;
        members.push(v);
        temp.push(0);
    }
    // usize indices are at most 64 bits on supported Rust targets.
    for shift in (0..usize::BITS).step_by(8) {
        // The histogram is initialized as one block. Poll before it if it
        // would reach a checkpoint partway through the initialization.
        if control.until_checkpoint() <= 256 {
            control.flush()?;
        }
        let mut histogram = [0usize; 256];
        control.charge(256)?;
        work += 256;
        for &v in &members {
            control.tick()?;
            work += 1;
            histogram[(v >> shift) & 255] += 1;
        }
        let mut position = 0;
        for h in &mut histogram {
            control.tick()?;
            work += 1;
            let n = *h;
            *h = position;
            position += n;
        }
        for &v in &members {
            control.tick()?;
            work += 1;
            let h = &mut histogram[(v >> shift) & 255];
            temp[*h] = v;
            *h += 1;
        }
        for (dst, &src) in members.iter_mut().zip(&temp) {
            control.tick()?;
            work += 1;
            *dst = src;
        }
    }
    let aggregate = add(
        add(bytes::<Slice>(cells)?, bytes::<PieceIdentity>(cells)?)?,
        bytes::<Probe>(refs)?,
    )?;
    let peak = add(sorting, aggregate)?;
    remaining(limit, peak)?;
    let mut out = PlanningInput {
        slices: reserve(cells)?,
        identities: reserve(cells)?,
        probes: reserve(refs)?,
        // All fallback slices are single cells. Their topology needs exact
        // images but never another affine displacement proof.
        edges: Vec::new(),
        cells: cells as u64,
        references: refs as u64,
        work: 0,
        peak_heap_bytes: peak,
    };
    for v in members {
        control.tick()?;
        work += 1;
        let s = top.input.slices[v];
        let id = top.input.identities[v];
        for row in s.r0..=s.r1 {
            control.tick()?;
            work += 1;
            let reader = out.slices.len();
            out.slices.push(Slice {
                r0: row,
                r1: row,
                ..s
            });
            let start = out.probes.len();
            for &edge in &top.input.edges[id.probe_start..id.probe_end] {
                control.tick()?;
                work += 1;
                if let Some(image) = edge.proj.instantiate(row, s.col) {
                    out.probes.push(Probe {
                        reader,
                        sheet: edge.proj.sheet,
                        image,
                    });
                }
            }
            out.identities.push(PieceIdentity {
                owner: id.owner,
                first_id: id.first_id + row - s.r0,
                probe_start: start,
                probe_end: out.probes.len(),
            });
        }
    }
    out.work = work;
    Ok(out)
}

#[allow(clippy::too_many_arguments)]
fn emit_cells<C: FnMut(u64) -> Result<(), ExcelError>>(
    input: &PlanningInput,
    piece: usize,
    base: u64,
    class: Class,
    sigma: i64,
    cycle: Option<u64>,
    chain: bool,
    cells: &mut Vec<OrderedCell>,
    work: &mut u64,
    control: &mut PlanControl<C>,
) -> Result<(), TopologyError> {
    let s = input.slices[piece];
    let id = input.identities[piece];
    for row in s.r0..=s.r1 {
        control.tick()?;
        *work += 1;
        let offset = if chain {
            0
        } else if let Class::Affine {
            direction, k, min, ..
        } = class
        {
            (k * (direction.0 * i64::from(row) + direction.1 * i64::from(s.col)) + sigma - min)
                as u64
        } else {
            0
        };
        cells.push(OrderedCell {
            sheet: s.sheet,
            row,
            col: s.col,
            id: id.first_id + row - s.r0,
            owner: id.owner,
            layer: add(base, offset)?,
            cycle,
            chain,
        });
    }
    Ok(())
}

/// A chain unit (Program 3): an affine component of one piece whose order
/// runs down its rows (theta grows with the row). Every arc inside the
/// component goes from a row to a later one, so row order is a topological
/// order of its cells: they can share one layer and be evaluated in row
/// order, and the component's dependents start one layer later instead of
/// one per row.
fn is_chain_component(prepared: &PreparedPlan, cid: usize, c: ComponentClass) -> bool {
    let Class::Affine {
        direction,
        k,
        min,
        max,
    } = c.class
    else {
        return false;
    };
    if c.real != 1 || c.aux || max <= min || direction.1 != 0 || direction.0 * k <= 0 {
        return false;
    }
    let slices = prepared.input.slices.len();
    let mut real = prepared
        .topology
        .components
        .members(cid)
        .iter()
        .filter(|&&v| v < slices);
    matches!((real.next(), real.next()), (Some(_), None))
}

/// End-to-end exact per-cell order, prior to adaptation to scheduler::Schedule.
/// Two topology levels at most: top SCCs are proven, reused (already cells), or
/// expanded independently. No unproven SCC is reported as a cycle. Both caps
/// are shared across top + all fallback components, not reset at recursion.
pub(crate) fn plan(
    store: &Store,
    cover: &Cover,
    scratch_limit: Option<u64>,
    arc_limit: Option<u64>,
    discovery_limit: Option<u64>,
) -> Result<OrderedPlan, TopologyError> {
    plan_controlled(
        store,
        cover,
        scratch_limit,
        arc_limit,
        discovery_limit,
        &mut unchecked,
    )
}

fn plan_controlled(
    store: &Store,
    cover: &Cover,
    scratch_limit: Option<u64>,
    arc_limit: Option<u64>,
    discovery_limit: Option<u64>,
    checkpoint: PlanCheckpoint<'_>,
) -> Result<OrderedPlan, TopologyError> {
    let prepared = prepare_controlled(
        store,
        cover,
        scratch_limit,
        arc_limit,
        discovery_limit,
        &mut *checkpoint,
    )?;
    plan_prepared(
        prepared,
        scratch_limit,
        arc_limit,
        discovery_limit,
        checkpoint,
    )
}

/// The plan of a request that is one formula cell without hints, when the
/// cell does not read itself: the cell alone at layer 0, no cycle (what
/// [`plan`] orders for it; debug builds compare). Its only possible arc is
/// a self-read (every other node is outside the request), so `None` when
/// any of its edge images contains the cell, and the caller plans in
/// general. Skips discovery's and topology's per-request allocations.
pub(crate) fn plan_single(store: &Store, cell: (u16, u32, u32)) -> Option<OrderedCell> {
    let (sheet, row, col) = cell;
    let (id, _) = store.ids().lookup(cell)?;
    let owner = store.owner_at(cell)?;
    let refined = store.refine_owner_column(owner, col, row, row, None).ok()?;
    let [piece] = refined.pieces.as_slice() else {
        return None;
    };
    for edge in &refined.edges[piece.edge_start..piece.edge_end] {
        if let Some(image) = edge.proj.forward(&piece.domain)
            && edge.proj.sheet == sheet
            && image.r0 <= row
            && row <= image.r1
            && image.c0 <= col
            && col <= image.c1
        {
            return None;
        }
    }
    Some(OrderedCell {
        sheet,
        row,
        col,
        id,
        owner: piece.owner,
        layer: 0,
        cycle: None,
        chain: false,
    })
}

/// The largest request [`plan_small`] orders.
pub(crate) const SMALL_PLAN_MAX: usize = 32;

/// The plan of a small request of formula cells and names without hints
/// (Program 3): each cell's direct precedents among the request, from its
/// own owner column refined to its row, ordered by longest path (a cell's
/// layer is one more than its precedents' deepest). `None` when a cell
/// reads itself or the request has a cycle (the caller plans in general).
/// Its layers are a valid order; debug builds check it against the arcs
/// and the planner's cells. Skips discovery's and topology's work.
pub(crate) fn plan_small(store: &Store, cells: &[(u16, u32, u32)]) -> Option<Vec<OrderedCell>> {
    let n = cells.len();
    if !(2..=SMALL_PLAN_MAX).contains(&n) {
        return None;
    }
    let mut out = Vec::with_capacity(n);
    // preds[i]: bitmask of the request cells cell i reads.
    let mut preds = [0u64; SMALL_PLAN_MAX];
    for (i, &(sheet, row, col)) in cells.iter().enumerate() {
        // Symbol nodes (names) are cells of the symbol plane with owners of
        // their own, as the planner treats them.
        let (id, _) = store.ids().lookup((sheet, row, col))?;
        let owner = store.owner_at((sheet, row, col))?;
        let refined = store.refine_owner_column(owner, col, row, row, None).ok()?;
        let [piece] = refined.pieces.as_slice() else {
            return None;
        };
        for edge in &refined.edges[piece.edge_start..piece.edge_end] {
            let Some(image) = edge.proj.forward(&piece.domain) else {
                continue;
            };
            for (j, &(s2, r2, c2)) in cells.iter().enumerate() {
                if edge.proj.sheet == s2
                    && image.r0 <= r2
                    && r2 <= image.r1
                    && image.c0 <= c2
                    && c2 <= image.c1
                {
                    if i == j {
                        return None;
                    }
                    preds[i] |= 1 << j;
                }
            }
        }
        out.push(OrderedCell {
            sheet,
            row,
            col,
            id,
            owner: piece.owner,
            layer: 0,
            cycle: None,
            chain: false,
        });
    }
    // Longest-path levels by relaxation (n <= 32); a cycle never settles.
    let mut done = 0u64;
    for _ in 0..n {
        let mut progressed = false;
        for i in 0..n {
            if done >> i & 1 == 1 || preds[i] & !done != 0 {
                continue;
            }
            let mut layer = 0;
            let mut p = preds[i];
            while p != 0 {
                let j = p.trailing_zeros() as usize;
                p &= p - 1;
                layer = layer.max(out[j].layer + 1);
            }
            out[i].layer = layer;
            done |= 1 << i;
            progressed = true;
        }
        if !progressed {
            break;
        }
    }
    if done.count_ones() as usize != n {
        return None;
    }
    #[cfg(debug_assertions)]
    for i in 0..n {
        let mut p = preds[i];
        while p != 0 {
            let j = p.trailing_zeros() as usize;
            p &= p - 1;
            debug_assert!(out[j].layer < out[i].layer, "small plan order");
        }
    }
    Some(out)
}

/// Request-local exact cell hint. Sorted by (sheet, column, row).
#[derive(Clone, Copy, Debug)]
pub(crate) struct PlanHint {
    pub reader: (u16, u32, u32),
    // Dynamic reads are absolute. Keep the rectangle, and build the full
    // projection only for reads not already covered by a static edge.
    pub sheet: u16,
    pub target: super::geom::Rect,
}

#[expect(
    clippy::ptr_arg,
    reason = "Scratch accounting must distinguish borrowed hints from an owned vector and include its spare capacity"
)]
fn owned_hint_bytes(hints: &Cow<'_, [PlanHint]>) -> Result<u64, AuthorityError> {
    match hints {
        Cow::Borrowed(_) => Ok(0),
        Cow::Owned(v) => bytes::<PlanHint>(v.capacity()),
    }
}

/// Infer the projection for one edge from the first two rows of a run.
/// Every endpoint can stay fixed or advance by exactly one per reader row.
fn hint_run_edge(first: RefProj, next: RefProj, row: u32) -> Option<RefProj> {
    use super::proj::{AxisMap, Bound};
    if first.sheet != next.sheet || first.cols != next.cols {
        return None;
    }
    let endpoint = |a, b| match (a, b) {
        (Bound::Abs(a), Bound::Abs(b)) if a == b => Some(Bound::Abs(a)),
        (Bound::Abs(a), Bound::Abs(b)) if a.checked_add(1) == Some(b) => {
            i32::try_from(i64::from(a) - i64::from(row))
                .ok()
                .map(Bound::Rel)
        }
        _ => None,
    };
    let rows = AxisMap {
        lo: endpoint(first.rows.lo, next.rows.lo)?,
        hi: endpoint(first.rows.hi, next.rows.hi)?,
    };
    Some(RefProj { rows, ..first })
}

/// Visit the static pieces split only where their hint projections change.
/// A run never crosses a static piece or a row without its full hint set.
fn visit_hinted_pieces<C: FnMut(u64) -> Result<(), ExcelError>>(
    source: &PlanningInput,
    hints: &[PlanHint],
    buffers: &mut [Vec<RefProj>; 2],
    control: &mut PlanControl<C>,
    mut visit: impl FnMut(
        Slice,
        u32,
        PieceIdentity,
        &[RefProj],
        &mut PlanControl<C>,
    ) -> Result<(), TopologyError>,
) -> Result<(), TopologyError> {
    use super::geom::{MAX_COL, MAX_ROW, Rect};
    use super::proj::AxisMap;
    let grid = Rect::new(0, 0, MAX_ROW, MAX_COL);
    let [previous, current] = buffers;
    let mut hint = 0;
    for (&slice, &identity) in source.slices.iter().zip(&source.identities) {
        control.tick()?;
        let first = (slice.sheet, slice.col, slice.r0);
        let last = (slice.sheet, slice.col, slice.r1);
        let static_edges = &source.edges[identity.probe_start..identity.probe_end];
        while hint < hints.len() && hints[hint].reader < first {
            control.tick()?;
            hint += 1;
        }
        let mut row = slice.r0;
        let mut run_start = slice.r0;
        let mut run_end = slice.r0;
        previous.clear();
        while hint < hints.len() && hints[hint].reader <= last {
            let reader = hints[hint].reader;
            current.clear();
            'read: while hint < hints.len() && hints[hint].reader == reader {
                control.tick()?;
                let read = hints[hint];
                hint += 1;
                // Compare this hint's exact row image with the static reads.
                // Guards often repeat a static read alongside a new target.
                let Some(target) = read.target.intersect(&grid) else {
                    continue;
                };
                for e in static_edges {
                    control.tick()?;
                    if e.proj.sheet == read.sheet
                        && e.proj
                            .instantiate(reader.2, reader.1)
                            .is_some_and(|image| image.contains_rect(&target))
                    {
                        continue 'read;
                    }
                }
                current.push(RefProj {
                    sheet: read.sheet,
                    rows: AxisMap::fixed(target.r0, target.r1),
                    cols: AxisMap::fixed(target.c0, target.c1),
                });
            }
            if current.is_empty() {
                continue;
            }
            control.sort_unstable_by_key(current, |e| (e.sheet, e.cols, e.rows))?;
            let mut unique = 0;
            for i in 0..current.len() {
                control.tick()?;
                if unique == 0 || current[i] != current[unique - 1] {
                    current[unique] = current[i];
                    unique += 1;
                }
            }
            current.truncate(unique);
            if run_end + 1 == reader.2 && previous.len() == current.len() {
                let starts_run = run_start == run_end;
                let mut matches = true;
                for (&a, &b) in previous.iter().zip(current.iter()) {
                    control.tick()?;
                    let same = if starts_run {
                        hint_run_edge(a, b, run_start).is_some()
                    } else {
                        let (r0, r1) = a.rows.window(reader.2, MAX_ROW);
                        match (u32::try_from(r0), u32::try_from(r1)) {
                            (Ok(r0), Ok(r1)) => {
                                RefProj {
                                    rows: AxisMap::fixed(r0, r1),
                                    ..a
                                } == b
                            }
                            _ => false,
                        }
                    };
                    if !same {
                        matches = false;
                        break;
                    }
                }
                if matches {
                    if starts_run {
                        for (a, &b) in previous.iter_mut().zip(current.iter()) {
                            control.tick()?;
                            *a = hint_run_edge(*a, b, run_start).expect("verified row pair");
                        }
                    }
                    run_end = reader.2;
                    continue;
                }
            }
            if !previous.is_empty() {
                visit(
                    Slice {
                        r0: run_start,
                        r1: run_end,
                        ..slice
                    },
                    slice.r0,
                    identity,
                    previous,
                    control,
                )?;
                row = run_end + 1;
            }
            if row < reader.2 {
                visit(
                    Slice {
                        r0: row,
                        r1: reader.2 - 1,
                        ..slice
                    },
                    slice.r0,
                    identity,
                    &[],
                    control,
                )?;
            }
            std::mem::swap(previous, current);
            run_start = reader.2;
            run_end = reader.2;
        }
        if !previous.is_empty() {
            visit(
                Slice {
                    r0: run_start,
                    r1: run_end,
                    ..slice
                },
                slice.r0,
                identity,
                previous,
                control,
            )?;
            row = run_end + 1;
        }
        if row <= slice.r1 {
            visit(Slice { r0: row, ..slice }, slice.r0, identity, &[], control)?;
        }
    }
    Ok(())
}

/// Apply each residual hint only where its projection exactly matches the
/// supplied cell hints. Consecutive rows may share a projection.
pub(crate) fn plan_with_hints(
    store: &Store,
    cover: &Cover,
    hints: &[PlanHint],
    scratch_limit: Option<u64>,
    arc_limit: Option<u64>,
    discovery_limit: Option<u64>,
) -> Result<OrderedPlan, TopologyError> {
    plan_with_hints_controlled(
        store,
        cover,
        hints,
        scratch_limit,
        arc_limit,
        discovery_limit,
        &mut unchecked,
    )
}

/// [`plan_with_hints`] that calls `checkpoint` during refinement, topology
/// and fallback; its error stops planning and is returned as
/// [`TopologyError::Runtime`] (or a stage's `Runtime`). Nothing escapes an
/// interrupted plan.
pub(crate) fn plan_with_hints_controlled<'a>(
    store: &Store,
    cover: &Cover,
    hints: impl Into<Cow<'a, [PlanHint]>>,
    scratch_limit: Option<u64>,
    arc_limit: Option<u64>,
    discovery_limit: Option<u64>,
    checkpoint: PlanCheckpoint<'_>,
) -> Result<OrderedPlan, TopologyError> {
    let hints = hints.into();
    let input = input_controlled(
        store,
        cover,
        remaining(scratch_limit, owned_hint_bytes(&hints)?)?,
        &mut *checkpoint,
    )?;
    plan_input_with_hints_controlled(
        input,
        hints,
        scratch_limit,
        arc_limit,
        discovery_limit,
        checkpoint,
    )
}

/// Static refinement is independent of request-local reads. A caller may
/// prepare it while discovering the hints, then join the two here.
pub(crate) fn plan_input_with_hints_controlled<'a>(
    mut source: PlanningInput,
    hint_source: impl Into<Cow<'a, [PlanHint]>>,
    scratch_limit: Option<u64>,
    arc_limit: Option<u64>,
    discovery_limit: Option<u64>,
    checkpoint: PlanCheckpoint<'_>,
) -> Result<OrderedPlan, TopologyError> {
    // Requests own their hint vector. Once the source or split input is
    // complete, topology and ordering no longer need that allocation.
    let hint_source = hint_source.into();
    let hint_bytes = owned_hint_bytes(&hint_source)?;
    source.peak_heap_bytes = add(source.peak_heap_bytes, hint_bytes)?;
    remaining(scratch_limit, source.peak_heap_bytes)?;
    let hints = hint_source.as_ref();
    if hints.is_empty() {
        drop(hint_source);
        let prepared = prepare_input(
            source,
            scratch_limit,
            arc_limit,
            discovery_limit,
            &mut *checkpoint,
        )?;
        return plan_prepared(
            prepared,
            scratch_limit,
            arc_limit,
            discovery_limit,
            checkpoint,
        );
    }
    let mut pieces = 0usize;
    let mut probes = 0usize;
    let work = source.work;
    let mut control = PlanControl::new(&mut *checkpoint)?;
    let mut previous_reader = None;
    let mut per_reader = 0usize;
    let mut max_per_reader = 0usize;
    for h in hints {
        control.tick()?;
        if previous_reader != Some(h.reader) {
            previous_reader = Some(h.reader);
            per_reader = 0;
        }
        per_reader += 1;
        max_per_reader = max_per_reader.max(per_reader);
    }
    let buffers_bytes = add(
        bytes::<RefProj>(max_per_reader)?,
        bytes::<RefProj>(max_per_reader)?,
    )?;
    let source_and_buffers = add(add(source.heap_bytes(), hint_bytes)?, buffers_bytes)?;
    remaining(scratch_limit, source_and_buffers)?;
    let mut buffers = [reserve(max_per_reader)?, reserve(max_per_reader)?];
    let mut references = source.references;
    visit_hinted_pieces(
        &source,
        hints,
        &mut buffers,
        &mut control,
        |slice, _, id, attached, _| {
            pieces = pieces.checked_add(1).ok_or(AuthorityError::Alloc)?;
            probes = probes
                .checked_add(id.probe_end - id.probe_start)
                .and_then(|n| n.checked_add(attached.len()))
                .ok_or(AuthorityError::Alloc)?;
            references = add(
                references,
                attached.len() as u64 * u64::from(slice.r1 - slice.r0 + 1),
            )?;
            Ok(())
        },
    )?;
    if references == source.references {
        source.work = work + control.total();
        source.peak_heap_bytes = source.peak_heap_bytes.max(source_and_buffers);
        drop(buffers);
        drop(hint_source);
        control.flush()?;
        let prepared = prepare_input(
            source,
            scratch_limit,
            arc_limit,
            discovery_limit,
            &mut *checkpoint,
        )?;
        return plan_prepared(
            prepared,
            scratch_limit,
            arc_limit,
            discovery_limit,
            checkpoint,
        );
    }
    let aggregate = add(
        add(bytes::<Slice>(pieces)?, bytes::<PieceIdentity>(pieces)?)?,
        add(bytes::<Probe>(probes)?, bytes::<PlanningEdge>(probes)?)?,
    )?;
    let live = add(source_and_buffers, aggregate)?;
    remaining(scratch_limit, live)?;
    let mut split = PlanningInput {
        slices: reserve(pieces)?,
        identities: reserve(pieces)?,
        probes: reserve(probes)?,
        edges: reserve(probes)?,
        cells: source.cells,
        references,
        work: 0,
        peak_heap_bytes: source.peak_heap_bytes.max(live),
    };
    visit_hinted_pieces(
        &source,
        hints,
        &mut buffers,
        &mut control,
        |slice, original_row, id, attached, control| {
            let reader = split.slices.len();
            split.slices.push(slice);
            let start = split.probes.len();
            let domain = super::geom::Rect::new(slice.r0, slice.col, slice.r1, slice.col);
            let static_range = id.probe_start..id.probe_end;
            let static_probes = &source.probes[static_range.clone()];
            let mut static_edges = &source.edges[static_range];
            if let Some(first) = static_probes.first() {
                let original = source.slices[first.reader];
                if slice.r0 == original.r0 && slice.r1 == original.r1 {
                    // Hints often leave a whole static slice intact. Its
                    // projected images are already in the source plan.
                    for (&probe, &edge) in static_probes.iter().zip(static_edges) {
                        control.tick()?;
                        split.probes.push(Probe { reader, ..probe });
                        split.edges.push(edge);
                    }
                    static_edges = &[];
                }
            }
            for edge in static_edges
                .iter()
                .map(|edge| edge.proj)
                .chain(attached.iter().copied())
            {
                control.tick()?;
                if let Some(image) = edge.forward(&domain) {
                    split.probes.push(Probe {
                        reader,
                        sheet: edge.sheet,
                        image,
                    });
                    split.edges.push(PlanningEdge { proj: edge });
                }
            }
            split.identities.push(PieceIdentity {
                owner: id.owner,
                first_id: id.first_id + (slice.r0 - original_row),
                probe_start: start,
                probe_end: split.probes.len(),
            });
            Ok(())
        },
    )?;
    split.work = work + control.total();
    drop(buffers);
    drop(source);
    drop(hint_source);
    control.flush()?;
    let prepared = prepare_input(
        split,
        scratch_limit,
        arc_limit,
        discovery_limit,
        &mut *checkpoint,
    )?;
    plan_prepared(
        prepared,
        scratch_limit,
        arc_limit,
        discovery_limit,
        checkpoint,
    )
}

fn plan_prepared(
    mut prepared: PreparedPlan,
    scratch_limit: Option<u64>,
    arc_limit: Option<u64>,
    discovery_limit: Option<u64>,
    checkpoint: PlanCheckpoint<'_>,
) -> Result<OrderedPlan, TopologyError> {
    let mut control = PlanControl::new(checkpoint)?;
    // Classification consumed the probe images. Exact fallback only
    // needs the projections and the per-slice offsets into them.
    prepared.input.probes = Vec::new();
    let count = usize::try_from(prepared.input.cells).map_err(|_| AuthorityError::Alloc)?;
    let output_bytes = bytes::<OrderedCell>(count)?;
    let starts_bytes = bytes::<u64>(prepared.topology.components.len())?;
    let held = add(prepared.heap_bytes(), add(output_bytes, starts_bytes)?)?;
    remaining(scratch_limit, held)?;
    let mut out = OrderedPlan {
        peak_heap_bytes: prepared.peak_heap_bytes.max(held),
        work: prepared.total_work(),
        fallback_work: 0,
        fallback_components: 0,
        fallback_hits: 0,
        fallback_reader_arcs: 0,
        fallback_structural: 0,
        fallback_references: 0,
        charged: prepared.topology.emission.charged,
        discoveries: prepared.topology.sweep.discoveries,
        prepared,
        cells: reserve(count)?,
    };
    let mut starts: Vec<u64> = reserve(out.prepared.topology.components.len())?;
    for _ in 0..out.prepared.topology.components.len() {
        control.tick()?;
        out.work += 1;
        starts.push(0);
    }
    let mut cycles = 0u64;
    for cid in (0..starts.len()).rev() {
        control.tick()?;
        out.work += 1;
        let c = out.prepared.classification.components[cid];
        let base = starts[cid];
        let span = if c.class == Class::Refine {
            let sub = expand_component(
                &out.prepared,
                cid,
                remaining(scratch_limit, held)?,
                &mut control,
            )?;
            out.peak_heap_bytes = out.peak_heap_bytes.max(add(held, sub.peak_heap_bytes)?);
            let subheld = add(held, sub.heap_bytes())?;
            // Existing top charges never exceed these limits (prepare checked).
            let arcs_left = arc_limit.map(|n| n - out.charged);
            let discovery_left = discovery_limit.map(|n| n - out.discoveries);
            control.flush()?;
            let topo = plan_topology(
                &sub.slices,
                &sub.probes,
                remaining(scratch_limit, subheld)?,
                arcs_left,
                discovery_left,
                &mut |delta| {
                    control.charge(delta)?;
                    control.flush()
                },
            )?;
            out.peak_heap_bytes = out.peak_heap_bytes.max(add(subheld, topo.peak_heap_bytes)?);
            out.charged = add(out.charged, topo.emission.charged)?;
            out.discoveries = add(out.discoveries, topo.sweep.discoveries)?;
            out.fallback_components += 1;
            out.fallback_hits = add(out.fallback_hits, topo.emission.pairwise_equivalent_hits)?;
            out.fallback_reader_arcs = add(out.fallback_reader_arcs, topo.emission.reader_arcs)?;
            out.fallback_structural = add(
                out.fallback_structural,
                add(topo.emission.structural_arcs, topo.emission.aux_nodes)?,
            )?;
            out.fallback_references = add(out.fallback_references, sub.references)?;
            let before = out.work;
            out.work += sub.work + topo.total_work();
            let local_live = add(
                add(subheld, topo.heap_bytes())?,
                bytes::<u64>(topo.components.len())?,
            )?;
            remaining(scratch_limit, local_live)?;
            out.peak_heap_bytes = out.peak_heap_bytes.max(local_live);
            let mut local: Vec<u64> = reserve(topo.components.len())?;
            for _ in 0..topo.components.len() {
                control.tick()?;
                out.work += 1;
                local.push(0);
            }
            let mut span = 0;
            for scid in (0..local.len()).rev() {
                control.tick()?;
                out.work += 1;
                let mut real = 0;
                let mut selfdep = false;
                for &v in topo.components.members(scid) {
                    control.tick()?;
                    out.work += 1;
                    if v < sub.slices.len() {
                        real += 1;
                        selfdep |= topo.emission.selfdep[v] != 0;
                    }
                }
                let cycle = if real > 1 || selfdep {
                    let id = cycles;
                    cycles = add(cycles, 1)?;
                    Some(id)
                } else {
                    None
                };
                let next = add(local[scid], u64::from(real > 0))?;
                span = span.max(next);
                for &v in topo.components.members(scid) {
                    control.tick()?;
                    out.work += 1;
                    if v < sub.slices.len() {
                        emit_cells(
                            &sub,
                            v,
                            add(base, local[scid])?,
                            Class::Cell {
                                genuine_cycle: cycle.is_some(),
                            },
                            0,
                            cycle,
                            false,
                            &mut out.cells,
                            &mut out.work,
                            &mut control,
                        )?;
                    }
                    for &to in topo.graph.successors(v) {
                        control.tick()?;
                        out.work += 1;
                        let target = topo.components.component_of[to];
                        if target != scid {
                            local[target] = local[target].max(next);
                        }
                    }
                }
            }
            out.fallback_work += out.work - before;
            span
        } else {
            let chain = is_chain_component(&out.prepared, cid, c);
            let span = match c.class {
                Class::Auxiliary => 0,
                Class::Affine { .. } if chain => 1,
                Class::Affine { min, max, .. } => (max - min + 1) as u64,
                _ => 1,
            };
            let cycle = if matches!(
                c.class,
                Class::Cell {
                    genuine_cycle: true
                }
            ) {
                let id = cycles;
                cycles = add(cycles, 1)?;
                Some(id)
            } else {
                None
            };
            for &v in out.prepared.topology.components.members(cid) {
                control.tick()?;
                out.work += 1;
                if v < out.prepared.input.slices.len() {
                    emit_cells(
                        &out.prepared.input,
                        v,
                        base,
                        c.class,
                        out.prepared.classification.sigma[v],
                        cycle,
                        chain,
                        &mut out.cells,
                        &mut out.work,
                        &mut control,
                    )?;
                }
            }
            span
        };
        let next = add(base, span)?;
        for &v in out.prepared.topology.components.members(cid) {
            control.tick()?;
            out.work += 1;
            for &to in out.prepared.topology.graph.successors(v) {
                control.tick()?;
                out.work += 1;
                let target = out.prepared.topology.components.component_of[to];
                if target != cid {
                    starts[target] = starts[target].max(next);
                }
            }
        }
    }
    debug_assert_eq!(out.cells.len(), count);
    control.flush()?;
    Ok(out)
}

#[cfg(test)]
mod cancellation_tests {
    use super::*;
    use crate::engine::authority::geom::Rect;
    use crate::engine::authority::tests::support::{Formula, abs, column};
    use formualizer_common::ExcelErrorKind;

    const HINTS: u32 = 65_536;

    #[test]
    fn final_emission_cancels_with_bounded_work_and_retries() {
        let formula = Formula {
            refs: vec![],
            l: 0,
            literal: 0,
        };
        let store = Store::build(
            (0..HINTS)
                .map(|row| ((0, row, 0), formula.facts()))
                .collect(),
        );
        let mut cover = Cover::new();
        cover.insert_rect(0, &Rect::new(0, 0, HINTS - 1, 0));
        let prepared = prepare(&store, &cover, None, None, None).unwrap();
        assert_eq!(prepared.input.slices.len(), 1);
        let mut charged = 0;
        let result = plan_prepared(prepared, None, None, None, &mut |delta| {
            assert!(delta <= 4096);
            charged += delta;
            if charged > 0 {
                return Err(ExcelError::new(ExcelErrorKind::Cancelled));
            }
            Ok(())
        });
        assert!(
            matches!(result, Err(TopologyError::Runtime(e)) if e.kind == ExcelErrorKind::Cancelled)
        );
        assert_eq!(charged, 4096);
        let prepared = prepare(&store, &cover, None, None, None).unwrap();
        let before = prepared.total_work();
        let mut charged = 0;
        let retry = plan_prepared(prepared, None, None, None, &mut |delta| {
            assert!(delta <= 4096);
            charged += delta;
            Ok(())
        })
        .unwrap();
        assert_eq!(retry.cells.len(), HINTS as usize);
        assert_eq!(retry.work - before, u64::from(HINTS) + 4);
        assert_eq!(charged, retry.work - before);
        assert_eq!(retry.fallback_work, 0);
    }

    #[test]
    fn fallback_expansion_cancels_and_topology_checkpoints_still_propagate() {
        let formula = Formula {
            refs: vec![column(0, 0)],
            l: 0,
            literal: 0,
        };
        let store = Store::build(
            (0..HINTS)
                .map(|row| ((0, row, 0), formula.facts()))
                .collect(),
        );
        let mut cover = Cover::new();
        cover.insert_rect(0, &Rect::new(0, 0, HINTS - 1, 0));
        let prepared = prepare(&store, &cover, None, None, None).unwrap();
        assert_eq!(prepared.classification.components[0].class, Class::Refine);
        let mut charged = 0;
        let mut control = PlanControl::new(|delta| {
            assert!(delta <= 4096);
            charged += delta;
            if charged >= 8192 {
                return Err(ExcelError::new(ExcelErrorKind::Cancelled));
            }
            Ok(())
        })
        .unwrap();
        let result = expand_component(&prepared, 0, None, &mut control);
        assert!(
            matches!(result, Err(TopologyError::Runtime(e)) if e.kind == ExcelErrorKind::Cancelled)
        );
        let mut control = PlanControl::new(|_| Ok(())).unwrap();
        let retry = expand_component(&prepared, 0, None, &mut control).unwrap();
        assert_eq!(retry.slices.len(), HINTS as usize);
        assert_eq!(retry.work, control.total());

        // Keep exact topology small; cancellation must reach its entry poll.
        let mut cover = Cover::new();
        cover.insert_rect(0, &Rect::new(0, 0, 30, 0));
        let prepared = prepare(&store, &cover, None, None, None).unwrap();
        let mut entries = 0;
        let result = plan_prepared(prepared, None, None, None, &mut |delta| {
            assert!(delta <= 4096);
            if delta == 0 {
                entries += 1;
                if entries == 2 {
                    return Err(ExcelError::new(ExcelErrorKind::Cancelled));
                }
            }
            Ok(())
        });
        assert_eq!(entries, 2);
        assert!(
            result
                .unwrap_err()
                .runtime()
                .is_some_and(|e| e.kind == ExcelErrorKind::Cancelled)
        );
        let prepared = prepare(&store, &cover, None, None, None).unwrap();
        let before = prepared.total_work();
        let mut charged = 0;
        let retry = plan_prepared(prepared, None, None, None, &mut |delta| {
            assert!(delta <= 4096);
            charged += delta;
            Ok(())
        })
        .unwrap();
        assert_eq!(retry.cells.len(), 31);
        assert_eq!(retry.fallback_components, 1);
        assert_eq!(charged, retry.work - before);
        assert_eq!(retry.work - before, retry.fallback_work + 3);
    }

    fn fixture(static_points: bool) -> (Store, Cover, Vec<PlanHint>) {
        let reader = Formula {
            refs: if static_points {
                (0..HINTS).map(|row| abs(row, 0, 0)).collect()
            } else {
                vec![column(0, 0)]
            },
            l: 0,
            literal: 0,
        };
        let store = Store::build(vec![((0, 0, 1), reader.facts())]);
        let mut cover = Cover::new();
        cover.insert_rect(0, &Rect::cell(0, 1));
        let count = if static_points { 1 } else { HINTS };
        let hints = (0..count)
            .map(|i| PlanHint {
                reader: (0, 1, 0),
                sheet: 0,
                target: Rect::cell((i * 40_503) % HINTS, 2),
            })
            .collect();
        (store, cover, hints)
    }

    #[test]
    fn hint_sort_cancels_before_visiting_the_piece_and_retries() {
        let (store, cover, hints) = fixture(false);
        let source = input(&store, &cover, None).unwrap();
        let mut buffers = [
            reserve(HINTS as usize).unwrap(),
            reserve(HINTS as usize).unwrap(),
        ];
        let scan_work = 1 + 2 * u64::from(HINTS);
        let mut charged = 0;
        let mut control = PlanControl::new(|delta| {
            assert!(delta <= 4096);
            charged += delta;
            if charged > scan_work {
                return Err(ExcelError::new(ExcelErrorKind::Cancelled));
            }
            Ok(())
        })
        .unwrap();
        let mut visited = false;
        let result = visit_hinted_pieces(
            &source,
            &hints,
            &mut buffers,
            &mut control,
            |_, _, _, _, _| {
                visited = true;
                Ok(())
            },
        );
        assert!(
            matches!(result, Err(TopologyError::Runtime(e)) if e.kind == ExcelErrorKind::Cancelled)
        );
        assert!(!visited, "sorting must stop before publishing the piece");
        assert!(
            !buffers[1].is_sorted_by_key(|e| (e.sheet, e.cols, e.rows)),
            "cancellation must interrupt the sort itself"
        );
        let retry = plan_with_hints(&store, &cover, &hints, None, None, None).unwrap();
        assert_eq!(retry.prepared.input.references, u64::from(HINTS) + 1);
        assert_eq!(retry.cells.len(), 1);
    }

    #[test]
    fn hint_images_cancel_before_topology_and_retry() {
        // Exercise both new hint projections and the cached static-image copy.
        for static_points in [false, true] {
            let (store, cover, hints) = fixture(static_points);
            let source = input(&store, &cover, None).unwrap();
            let mut buffers = [reserve(hints.len()).unwrap(), reserve(hints.len()).unwrap()];
            let mut control = PlanControl::new(|_| Ok(())).unwrap();
            visit_hinted_pieces(
                &source,
                &hints,
                &mut buffers,
                &mut control,
                |_, _, _, _, _| Ok(()),
            )
            .unwrap();
            // Measure the piece scan directly. Both passes visit the same
            // hints before the fill pass starts copying/projecting images.
            let before_images = hints.len() as u64 + 2 * control.total();
            let stop_at = before_images + 8192;
            let mut charged = 0;
            let mut started = false;
            let result =
                plan_input_with_hints_controlled(source, &hints, None, None, None, &mut |delta| {
                    assert!(delta <= 4096);
                    assert!(charged < stop_at, "checkpoint after cancellation");
                    assert!(
                        !started || delta != 0,
                        "image cancellation must precede topology"
                    );
                    started = true;
                    charged += delta;
                    if charged >= stop_at {
                        return Err(ExcelError::new(ExcelErrorKind::Cancelled));
                    }
                    Ok(())
                });
            assert!(
                matches!(result, Err(TopologyError::Runtime(e)) if e.kind == ExcelErrorKind::Cancelled)
            );
            let retry = plan_with_hints(&store, &cover, &hints, None, None, None).unwrap();
            assert_eq!(retry.prepared.input.edges.len(), HINTS as usize + 1);
            assert_eq!(retry.cells.len(), 1);
        }
    }
}
