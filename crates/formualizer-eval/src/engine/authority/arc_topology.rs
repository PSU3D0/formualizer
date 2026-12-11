//! ARC topology stage over sorted refined slices and their exact images.
//! Controlled topology only: candidate discovery, refinement, classification,
//! fallback and levels belong to the enclosing planner. The runtime caller
//! must supply cancellation/work charging and admit all live caller storage.

use super::arc_emit::{Emission, EmitError, emit_with_shared_nodes};
use super::arc_sweep::{Probe, Slice, Sweep, SweepError, sweep_controlled};
use super::plan_graph::{Components, GraphError, PlanGraph};
use super::store::AuthorityError;
use formualizer_common::ExcelError;

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum TopologyError {
    Authority(AuthorityError),
    Sweep(SweepError),
    Emit(EmitError),
    Graph(GraphError),
    /// A realized pair witness could not produce a displacement box.
    InvalidWitness,
    /// The caller's checkpoint stopped planning (cancellation, deadline).
    Runtime(ExcelError),
}
impl TopologyError {
    /// The checkpoint error that stopped planning, from any stage.
    pub fn runtime(&self) -> Option<&ExcelError> {
        match self {
            Self::Runtime(e)
            | Self::Sweep(SweepError::Runtime(e))
            | Self::Emit(EmitError::Runtime(e))
            | Self::Graph(GraphError::Runtime(e)) => Some(e),
            _ => None,
        }
    }
}
impl From<AuthorityError> for TopologyError {
    fn from(e: AuthorityError) -> Self {
        Self::Authority(e)
    }
}
impl From<ExcelError> for TopologyError {
    fn from(e: ExcelError) -> Self {
        Self::Runtime(e)
    }
}

#[derive(Debug)]
pub(crate) struct Topology {
    pub sweep: Sweep,
    pub emission: Emission,
    pub graph: PlanGraph,
    pub components: Components,
    pub peak_heap_bytes: u64,
}
impl Topology {
    pub fn heap_bytes(&self) -> u64 {
        self.sweep.heap_bytes()
            + self.emission.heap_bytes()
            + self.graph.heap_bytes()
            + self.components.heap_bytes()
    }
    pub fn total_work(&self) -> u64 {
        self.sweep.work.total()
            + self.emission.work.total()
            + self.graph.work.total()
            + self.components.work.total()
    }
}
fn add(a: u64, b: u64) -> Result<u64, AuthorityError> {
    a.checked_add(b).ok_or(AuthorityError::Alloc)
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

/// All coexisting stage outputs are charged, not merely the largest helper
/// peak. Borrowed caller input is excluded from the supplied remaining limit.
/// The diagnostic path retains sweep hits and emitted arcs; production planning
/// releases each after its last consumer. No result
/// (including selfdep/SCCs) escapes on allocation or admission failure.
/// `arc_limit` covers emission/structural charges; `discovery_limit` separately
/// bounds query-column discovery before the quadratic hit arrays can be built.
pub(crate) fn topology(
    slices: &[Slice],
    probes: &[Probe],
    scratch_limit: Option<u64>,
    arc_limit: Option<u64>,
    discovery_limit: Option<u64>,
) -> Result<Topology, TopologyError> {
    topology_controlled(
        slices,
        probes,
        scratch_limit,
        arc_limit,
        discovery_limit,
        |_| Ok(()),
    )
}

/// Every topology stage checks cancellation and charges actual work at its
/// inner loops. The callback is request-local and shared across all stages.
pub(crate) fn topology_controlled(
    slices: &[Slice],
    probes: &[Probe],
    scratch_limit: Option<u64>,
    arc_limit: Option<u64>,
    discovery_limit: Option<u64>,
    checkpoint: impl FnMut(u64) -> Result<(), ExcelError>,
) -> Result<Topology, TopologyError> {
    topology_impl::<true>(
        slices,
        probes,
        scratch_limit,
        arc_limit,
        discovery_limit,
        checkpoint,
    )
}

fn topology_impl<const RECORD_WITNESSES: bool>(
    slices: &[Slice],
    probes: &[Probe],
    scratch_limit: Option<u64>,
    arc_limit: Option<u64>,
    discovery_limit: Option<u64>,
    mut checkpoint: impl FnMut(u64) -> Result<(), ExcelError>,
) -> Result<Topology, TopologyError> {
    let sweep = sweep_controlled(
        slices,
        probes,
        scratch_limit,
        discovery_limit,
        &mut checkpoint,
    )
    .map_err(TopologyError::Sweep)?;
    finish::<RECORD_WITNESSES>(slices.len(), 0, sweep, scratch_limit, arc_limit, checkpoint)
}

fn finish<const RECORD_WITNESSES: bool>(
    nodes: usize,
    shared: usize,
    mut sweep: Sweep,
    scratch_limit: Option<u64>,
    arc_limit: Option<u64>,
    mut checkpoint: impl FnMut(u64) -> Result<(), ExcelError>,
) -> Result<Topology, TopologyError> {
    let mut peak = sweep.peak_heap_bytes;
    if !RECORD_WITNESSES {
        // Arc emission only needs columns and hits.
        sweep.probes = Vec::new();
    }
    let mut held = sweep.heap_bytes();
    let mut emission = emit_with_shared_nodes::<RECORD_WITNESSES>(
        nodes,
        shared,
        &sweep.columns,
        &sweep.hits,
        remaining(scratch_limit, held)?,
        arc_limit,
        &mut checkpoint,
    )
    .map_err(TopologyError::Emit)?;
    peak = peak.max(add(held, emission.peak_heap_bytes)?);
    if !RECORD_WITNESSES {
        // Classification uses the retained input projections, not sweep hits.
        // Keep only the sweep counters once emission has consumed its buffers.
        sweep.columns = Vec::new();
        sweep.hits = Vec::new();
    }
    held = add(sweep.heap_bytes(), emission.heap_bytes())?;
    let graph = PlanGraph::build_controlled(
        emission.nodes,
        &emission.arcs,
        remaining(scratch_limit, held)?,
        &mut checkpoint,
    )
    .map_err(TopologyError::Graph)?;
    peak = peak.max(add(held, graph.peak_heap_bytes)?);
    if !RECORD_WITNESSES {
        // CSR preserves every arc and its order. Tarjan and scheduling need
        // only that graph, so the original endpoint tuples can go now.
        emission.arcs = Vec::new();
    }
    held = add(
        add(sweep.heap_bytes(), emission.heap_bytes())?,
        graph.heap_bytes(),
    )?;
    let components = graph
        .components_controlled(remaining(scratch_limit, held)?, &mut checkpoint)
        .map_err(TopologyError::Graph)?;
    peak = peak.max(add(held, components.peak_heap_bytes)?);
    Ok(Topology {
        sweep,
        emission,
        graph,
        components,
        peak_heap_bytes: peak,
    })
}

mod shared_ranges;
pub(crate) use shared_ranges::plan_topology;
