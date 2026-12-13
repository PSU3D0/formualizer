use super::alloc::measure;
use super::support::{Formula, Model, Rng, abs, column, rel, window};
use crate::engine::authority::arc_emit::EmitError;
use crate::engine::authority::arc_sweep::SweepError;
use crate::engine::authority::arc_topology::TopologyError;
use crate::engine::authority::geom::{Cover, Rect};
use crate::engine::authority::plan_graph::GraphError;
use crate::engine::authority::planner::{
    PlanHint, input, plan, plan_input_with_hints_controlled, plan_with_hints,
    plan_with_hints_controlled, prepare,
};
use crate::engine::authority::store::{AuthorityError, Store};
use formualizer_common::{ExcelError, ExcelErrorKind};

#[test]
fn dynamic_rectangles_keep_cross_sheet_targets_and_clip_to_the_grid() {
    use crate::engine::authority::geom::{MAX_COL, MAX_ROW};
    let reader = Formula {
        refs: vec![abs(MAX_ROW, MAX_COL, 0)],
        l: 0,
        literal: 0,
    };
    let source = Formula {
        refs: vec![],
        l: 1,
        literal: 0,
    };
    let store = Store::build(vec![
        ((0, 0, 0), reader.facts()),
        ((1, MAX_ROW, MAX_COL), source.facts()),
    ]);
    let mut cover = Cover::new();
    cover.insert_rect(0, &Rect::cell(0, 0));
    cover.insert_rect(1, &Rect::cell(MAX_ROW, MAX_COL));
    let hints = [
        PlanHint {
            reader: (0, 0, 0),
            sheet: 1,
            target: Rect::new(MAX_ROW - 1, MAX_COL - 1, MAX_ROW + 1, MAX_COL + 1),
        },
        PlanHint {
            reader: (0, 0, 0),
            sheet: 1,
            target: Rect::cell(MAX_ROW + 1, MAX_COL),
        },
    ];
    let order = plan_with_hints(&store, &cover, &hints, None, None, None).unwrap();
    let input = &order.prepared.input;
    assert_eq!(input.probes.capacity(), 0);
    assert_eq!(input.edges.len(), 2);
    let cross = input.edges.iter().find(|q| q.proj.sheet == 1).unwrap();
    assert_eq!(
        cross.proj.instantiate(0, 0).unwrap(),
        Rect::new(MAX_ROW - 1, MAX_COL - 1, MAX_ROW, MAX_COL)
    );
    let layer = |sheet| order.cells.iter().find(|c| c.sheet == sheet).unwrap().layer;
    assert!(layer(1) < layer(0));
}

#[test]
fn sparse_hints_preserve_range_family_pieces_and_only_order_their_readers() {
    const ROWS: u32 = 1_024;
    const HINT_ROW: u32 = ROWS / 2;
    let mut formulas = Vec::new();
    for (col, refs) in [
        (0, vec![]),
        (1, vec![column(0, 0)]),
        (2, vec![rel(0, -1, 0)]),
    ] {
        let formula = Formula {
            refs,
            l: col as u64,
            literal: 0,
        };
        for row in 0..ROWS {
            formulas.push(((0, row, col), formula.facts()));
        }
    }
    let store = Store::build(formulas);
    let mut cover = Cover::new();
    cover.insert_rect(0, &Rect::new(0, 0, ROWS - 1, 2));
    let hint = |reader, target| PlanHint {
        reader,
        sheet: 0,
        target,
    };
    let hints = [
        hint((0, 1, HINT_ROW), Rect::cell(HINT_ROW - 1, 2)),
        hint((0, 1, HINT_ROW), Rect::cell(HINT_ROW, 2)),
        hint((0, 1, ROWS), Rect::cell(0, 0)), // outside the cover
    ];
    let ordered = plan_with_hints(&store, &cover, &hints, None, None, None).unwrap();
    assert_eq!(ordered.cells.len(), (3 * ROWS) as usize);
    assert!(ordered.prepared.input.slices.len() <= 5);
    assert!(ordered.prepared.input.edges.len() <= 6);
    let cells: std::collections::BTreeMap<_, _> = ordered
        .cells
        .iter()
        .map(|cell| ((cell.row, cell.col), cell))
        .collect();
    let middle = cells[&(HINT_ROW, 1)];
    assert!(middle.cycle.is_some());
    assert_eq!(middle.cycle, cells[&(HINT_ROW, 2)].cycle);
    assert!(cells[&(HINT_ROW - 1, 2)].layer < middle.layer);
    for row in 0..ROWS {
        for col in 0..=2 {
            let cell = cells[&(row, col)];
            assert_eq!(cell.id, store.ids().lookup((0, row, col)).unwrap().0);
            assert_eq!(cell.cycle.is_some(), row == HINT_ROW && col > 0);
        }
        assert!(cells[&(ROWS - 1, 0)].layer < cells[&(row, 1)].layer);
        if row != HINT_ROW {
            assert!(cells[&(row, 1)].layer < cells[&(row, 2)].layer);
        }
    }
}

#[test]
fn dynamic_guard_hints_keep_the_static_family_partition() {
    const ROWS: u32 = 128;
    let mut formulas = Vec::new();
    let mut hints = Vec::new();
    let mut cover = Cover::new();
    cover.insert_rect(0, &Rect::new(0, 0, ROWS - 1, 1));
    for row in 0..ROWS {
        for (col, refs) in [(0, vec![]), (1, vec![rel(0, -1, 0)])] {
            let formula = Formula {
                refs,
                l: u64::from(col),
                literal: 0,
            };
            formulas.push(((0, row, col), formula.facts()));
        }
        hints.push(PlanHint {
            reader: (0, 1, row),
            sheet: 0,
            target: Rect::cell(row, 0),
        });
    }
    let store = Store::build(formulas);
    let ordinary = plan(&store, &cover, None, None, None).unwrap();
    let guarded = plan_with_hints(&store, &cover, &hints, None, None, None).unwrap();
    assert_eq!(ordinary.cells, guarded.cells);
    assert_eq!(
        ordinary.prepared.input.slices.len(),
        guarded.prepared.input.slices.len()
    );

    // The target is inside the family image, but outside this reader's
    // own static dependency. The extra edge must survive.
    hints[1].target = Rect::cell(0, 0);
    let mixed = plan_with_hints(&store, &cover, &hints, None, None, None).unwrap();
    assert_eq!(
        mixed.prepared.input.references,
        ordinary.prepared.input.references + 1
    );
    assert!(mixed.prepared.input.slices.len() <= ordinary.prepared.input.slices.len() + 2);
}

#[test]
fn owned_hint_capacity_is_admitted_until_the_last_use() {
    let reader = Formula {
        refs: vec![column(0, 0)],
        l: 0,
        literal: 0,
    };
    let store = Store::build(vec![((0, 0, 1), reader.facts())]);
    let mut cover = Cover::new();
    cover.insert_rect(0, &Rect::cell(0, 1));
    for spare in [0, 4_096] {
        let run = |limit| {
            measure(None, || {
                // B1 already reads A:A. No new edge survives the first pass.
                let mut hints = Vec::with_capacity(65_536 + spare);
                hints.extend((0..65_536).map(|row| PlanHint {
                    reader: (0, 1, 0),
                    sheet: 0,
                    target: Rect::cell(row, 0),
                }));
                plan_with_hints_controlled(
                    &store,
                    &cover,
                    hints,
                    limit,
                    None,
                    None,
                    &mut |_| Ok(()),
                )
            })
        };
        let (result, heap) = run(None);
        let peak = heap.peak as u64;
        assert_eq!(result.unwrap().peak_heap_bytes, peak);
        assert_eq!(run(Some(peak)).0.unwrap().peak_heap_bytes, peak);
        let (result, heap) = run(Some(peak - 1));
        assert_eq!(
            authority_error(result.unwrap_err()),
            AuthorityError::Admission {
                resource: "scratch",
                needed: peak,
                limit: peak - 1,
            }
        );
        assert_eq!(heap.net, 0);
    }
}

#[test]
fn disjoint_hint_scan_can_stop_in_either_pass_and_retry() {
    const N: u32 = 4096;
    let reader = Formula {
        refs: (0..N).map(|i| abs(2 * i, 0, 0)).collect(),
        l: 0,
        literal: 0,
    };
    let store = Store::build(vec![((0, 0, 1), reader.facts())]);
    let mut cover = Cover::new();
    cover.insert_rect(0, &Rect::cell(0, 1));
    let hints: Vec<_> = (0..N)
        .map(|row| PlanHint {
            reader: (0, 1, 0),
            sheet: 0,
            target: Rect::cell(row, 2),
        })
        .collect();
    let comparisons = u64::from(N).pow(2);
    // Each C-column hint misses all N static A-column points, both while
    // sizing the output and while filling it. Start after static refinement.
    for stop_at in [comparisons / 2, comparisons + comparisons / 2] {
        let mut charged = 0;
        let result = plan_input_with_hints_controlled(
            input(&store, &cover, None).unwrap(),
            &hints,
            None,
            None,
            None,
            &mut |delta| {
                assert!(delta <= 4096);
                assert!(charged < stop_at, "checkpoint after cancellation");
                charged += delta;
                if charged >= stop_at {
                    return Err(ExcelError::new(ExcelErrorKind::Cancelled));
                }
                Ok(())
            },
        );
        assert!(matches!(
            result,
            Err(TopologyError::Runtime(e)) if e.kind == ExcelErrorKind::Cancelled
        ));
    }
    let retry = plan_with_hints(&store, &cover, &hints, None, None, None).unwrap();
    assert_eq!(retry.prepared.input.references, 2 * u64::from(N));
    assert_eq!(retry.cells.len(), 1);
}

#[test]
fn adjacent_hints_share_exact_fixed_and_translated_projections() {
    const ROWS: u32 = 128;
    const GAP: u32 = 64;
    let mut formulas = Vec::new();
    let mut hints = Vec::new();
    let mut cover = Cover::new();
    cover.insert_rect(0, &Rect::new(0, 0, ROWS - 1, 3));
    for row in 0..ROWS {
        for (col, refs) in [
            (0, vec![]),
            (1, vec![rel(0, -1, 0)]),
            (2, vec![rel(0, -1, 0)]),
            (3, vec![]),
        ] {
            let formula = Formula {
                refs,
                l: u64::from(col),
                literal: 0,
            };
            formulas.push(((0, row, col), formula.facts()));
        }
        let mut precedents = vec![Rect::cell(row, 0)]; // covered by the reader's static edge
        if row != GAP {
            // Mix a fixed point, a translated point, and a duplicate. Each
            // translated point creates a distinct two-member cycle on its row.
            precedents.extend([Rect::cell(0, 3), Rect::cell(row, 2), Rect::cell(row, 2)]);
        }
        hints.extend(precedents.into_iter().map(|target| PlanHint {
            reader: (0, 1, row),
            sheet: 0,
            target,
        }));
    }
    let store = Store::build(formulas);
    let ordinary = plan(&store, &cover, None, None, None).unwrap();
    let (result, heap) = measure(None, || {
        plan_with_hints(&store, &cover, &hints, None, None, None)
    });
    let grouped = result.unwrap();
    assert_eq!(grouped.peak_heap_bytes, heap.peak as u64);
    assert_eq!(
        grouped.prepared.input.slices.len(),
        ordinary.prepared.input.slices.len() + 2
    );
    assert_eq!(
        grouped.prepared.input.edges.len(),
        ordinary.prepared.input.edges.len() + 6
    );
    assert_eq!(
        grouped.prepared.input.references,
        ordinary.prepared.input.references + u64::from(2 * (ROWS - 1))
    );
    let cells: std::collections::BTreeMap<_, _> = grouped
        .cells
        .iter()
        .map(|cell| ((cell.row, cell.col), cell))
        .collect();
    let mut cycles = std::collections::BTreeSet::new();
    for row in 0..ROWS {
        let reader = cells[&(row, 1)];
        let target = cells[&(row, 2)];
        if row == GAP {
            assert!(reader.cycle.is_none() && target.cycle.is_none());
            assert!(reader.layer < target.layer);
        } else {
            assert_eq!(reader.cycle, target.cycle);
            assert!(cycles.insert(reader.cycle.expect("translated point cycle")));
            assert!(cells[&(0, 3)].layer < reader.layer);
        }
    }
}

#[test]
fn planner_generated_store_topology_matches_raw_cell_piece_oracle() {
    for seed in 1..=64 {
        let mut rng = Rng(seed);
        let mut model = Model::default();
        let mut cover = Cover::new();
        for sheet in 0..2 {
            for col in 0..3 {
                for row in 2..10 {
                    let refs = match rng.below(5) {
                        0 => vec![],
                        1 => vec![rel(-1, 0, sheet)],
                        2 => vec![window(-2, 0, col, sheet)],
                        3 => vec![column(col, sheet)],
                        _ => vec![abs(rng.below(10), rng.below(3), rng.below(2) as u16)],
                    };
                    let cell = (sheet, row, col);
                    if rng.chance(80) {
                        cover.insert_rect(sheet, &Rect::cell(row, col));
                    }
                    if rng.chance(80) {
                        model.cells.insert(
                            cell,
                            Formula {
                                refs,
                                l: 0,
                                literal: row,
                            },
                        );
                    }
                }
            }
        }
        let mut store = Store::build(model.cells.iter().map(|(&c, f)| (c, f.facts())).collect());
        for sheet in 0..2 {
            let cell = (sheet, 5, 1);
            let f = Formula {
                refs: vec![abs(4, 0, 1 - sheet)],
                l: 7,
                literal: 0,
            };
            store.set_formula(cell, &f.facts()).unwrap();
            model.cells.insert(cell, f);
        }
        let out = prepare(&store, &cover, None, None, None).unwrap();
        let input = &out.input;
        let n = input.slices.len();
        let mut membership = std::collections::BTreeMap::new();
        let mut expected_r = 0;
        for (piece, (s, id)) in input.slices.iter().zip(&input.identities).enumerate() {
            for row in s.r0..=s.r1 {
                let cell = (s.sheet, row, s.col);
                assert!(membership.insert(cell, piece).is_none());
                assert_eq!(
                    store.ids().lookup(cell).unwrap().0,
                    id.first_id + row - s.r0
                );
                assert_eq!(store.owner_at(cell), Some(id.owner));
                expected_r += model.cells[&cell].refs.len() as u64;
            }
        }
        assert_eq!(input.cells, membership.len() as u64);
        assert_eq!(input.references, expected_r);
        for (&cell, &from) in &membership {
            for reader in model.direct_dependents(cell) {
                let Some(&to) = membership.get(&reader) else {
                    continue;
                };
                let cid = out.topology.components.component_of[from];
                if cid != out.topology.components.component_of[to] {
                    continue;
                }
                if let crate::engine::authority::planner::Class::Affine {
                    direction,
                    k,
                    min,
                    max,
                } = out.classification.components[cid].class
                {
                    let theta = |c: (u16, u32, u32), p: usize| {
                        k * (direction.0 * i64::from(c.1) + direction.1 * i64::from(c.2))
                            + out.classification.sigma[p]
                    };
                    assert!(theta(reader, to) > theta(cell, from));
                    assert!((min..=max).contains(&theta(cell, from)));
                    assert!((min..=max).contains(&theta(reader, to)));
                }
            }
        }
        let mut reach = vec![vec![false; n]; n];
        // Model expands raw bound endpoints, not production projections/images.
        for (&cell, &from) in &membership {
            for reader in model.direct_dependents(cell) {
                if let Some(&to) = membership.get(&reader) {
                    reach[from][to] = true;
                }
            }
        }
        for (i, row) in reach.iter_mut().enumerate() {
            assert_eq!(out.topology.emission.selfdep[i] != 0, row[i]);
            row[i] = true;
        }
        for via in 0..n {
            for from in 0..n {
                for to in 0..n {
                    reach[from][to] |= reach[from][via] && reach[via][to];
                }
            }
        }
        let comp = &out.topology.components.component_of;
        for (a, row) in reach.iter().enumerate() {
            for (b, reverse) in reach.iter().enumerate() {
                assert_eq!(comp[a] == comp[b], row[b] && reverse[a], "seed={seed}");
            }
        }
        let ordered = plan(&store, &cover, None, None, None).unwrap();
        let positions: std::collections::BTreeMap<_, _> = ordered
            .cells
            .iter()
            .enumerate()
            .map(|(i, c)| ((c.sheet, c.row, c.col), i))
            .collect();
        assert_eq!(positions.len(), membership.len());
        let o3 = oracle_work(&model, &membership);
        let top_h = ordered.prepared.topology.emission.pairwise_equivalent_hits;
        assert!(top_h <= o3);
        assert!(ordered.fallback_hits <= o3);
        assert!(top_h + ordered.fallback_hits <= 2 * o3);
        assert!(ordered.prepared.topology.emission.reader_arcs <= top_h);
        assert!(ordered.fallback_reader_arcs <= ordered.fallback_hits);
        assert!(ordered.fallback_references <= ordered.prepared.input.references);
        assert!(ordered.prepared.topology.sweep.discoveries <= o3);
        assert!(ordered.discoveries <= 2 * o3);
        let n = ordered.cells.len();
        let mut reach = vec![vec![false; n]; n];
        let mut selfdep = vec![false; n];
        for (i, c) in ordered.cells.iter().enumerate() {
            let cell = (c.sheet, c.row, c.col);
            assert!(membership.contains_key(&cell));
            assert_eq!(store.ids().lookup(cell).unwrap().0, c.id);
            assert_eq!(store.owner_at(cell), Some(c.owner));
            for reader in model.direct_dependents(cell) {
                if let Some(&j) = positions.get(&reader) {
                    reach[i][j] = true;
                    selfdep[i] |= i == j;
                    let r = ordered.cells[j];
                    // A chain unit's cells share a layer and run in row
                    // order: an arc inside it goes to a later row.
                    let chained = c.chain
                        && r.chain
                        && c.layer == r.layer
                        && (c.sheet, c.col, c.owner) == (r.sheet, r.col, r.owner)
                        && c.row < r.row;
                    if (c.cycle.is_none() || c.cycle != r.cycle) && !chained {
                        assert!(c.layer < r.layer, "seed={seed} {cell:?}->{reader:?}");
                    }
                }
            }
            reach[i][i] = true;
        }
        for via in 0..n {
            for i in 0..n {
                for j in 0..n {
                    reach[i][j] |= reach[i][via] && reach[via][j];
                }
            }
        }
        for (i, a) in ordered.cells.iter().enumerate() {
            let cyclic = selfdep[i] || (0..n).any(|j| i != j && reach[i][j] && reach[j][i]);
            assert_eq!(a.cycle.is_some(), cyclic, "seed={seed}");
            for (j, b) in ordered.cells.iter().enumerate() {
                if i != j {
                    assert_eq!(
                        a.cycle.is_some() && a.cycle == b.cycle,
                        reach[i][j] && reach[j][i]
                    );
                }
            }
        }
        assert_eq!(input.edges.len(), input.probes.len());
        for (q, edge) in input.probes.iter().zip(&input.edges) {
            assert_eq!(q.sheet, edge.proj.sheet);
        }
    }
}

fn fixture(n: u32) -> (Store, Cover) {
    let store = Store::build(
        (0..n)
            .map(|row| {
                (
                    (0, row, 0),
                    Formula {
                        refs: vec![column(0, 0)],
                        l: u64::from(row % 2),
                        literal: 0,
                    }
                    .facts(),
                )
            })
            .collect(),
    );
    let mut cover = Cover::new();
    cover.insert_rect(0, &Rect::new(0, 0, n - 1, 0));
    (store, cover)
}

fn authority_error(error: TopologyError) -> AuthorityError {
    match error {
        TopologyError::Authority(e)
        | TopologyError::Sweep(SweepError::Authority(e))
        | TopologyError::Emit(EmitError::Authority(e))
        | TopologyError::Graph(GraphError::Authority(e)) => e,
        e => panic!("unexpected: {e:?}"),
    }
}

#[test]
fn planner_assembly_fail_every_allocation_and_exact_simultaneous_peak() {
    let (store, cover) = fixture(31);
    let (result, m) = measure(None, || prepare(&store, &cover, None, None, None));
    let out = result.unwrap();
    assert_eq!(m.peak as u64, out.peak_heap_bytes);
    assert_eq!(m.net as u64, out.heap_bytes());
    for nth in 0..m.allocs {
        let (result, failed) = measure(Some(nth), || prepare(&store, &cover, None, None, None));
        assert!(failed.failed, "allocation {nth}");
        assert_eq!(authority_error(result.unwrap_err()), AuthorityError::Alloc);
        assert_eq!(failed.net, 0);
    }
    for limit in [0, out.peak_heap_bytes - 1] {
        let (result, failed) = measure(None, || prepare(&store, &cover, Some(limit), None, None));
        assert!(matches!(
            authority_error(result.unwrap_err()),
            AuthorityError::Admission { .. }
        ));
        assert_eq!(failed.net, 0);
    }
    prepare(
        &store,
        &cover,
        Some(out.peak_heap_bytes),
        Some(out.topology.emission.charged),
        Some(out.topology.sweep.discoveries),
    )
    .unwrap();
    println!(
        "PLANNER_ASSEMBLY_ALLOC allocations={} peak={} retained={} work={}",
        m.allocs,
        m.peak,
        m.net,
        out.total_work()
    );
}

#[test]
fn planner_assembly_counted_dense_vertical_scaling() {
    let mut prior = 0;
    for n in [1024, 4096, 16384] {
        let (store, cover) = fixture(n);
        let out = prepare(&store, &cover, None, None, None).unwrap();
        assert_eq!(out.input.cells, u64::from(n));
        assert_eq!(out.input.references, u64::from(n));
        assert_eq!(
            out.topology.emission.pairwise_equivalent_hits,
            u64::from(n).pow(2)
        );
        assert!(out.total_work() <= 12000 * u64::from(n) + 16384);
        if prior > 0 {
            assert!(out.total_work() <= 4 * prior);
        }
        prior = out.total_work();
        println!(
            "PLANNER_ASSEMBLY n={n} R={} work={} peak={} H={}",
            out.input.references,
            out.total_work(),
            out.peak_heap_bytes,
            out.topology.emission.pairwise_equivalent_hits
        );
    }
}

#[test]
fn planner_classifies_affine_span_unknown_and_reuses_cell_sccs() {
    use crate::engine::authority::planner::Class;
    use crate::engine::authority::proj::{AxisMap, Bound, RefProj};
    let projection = RefProj {
        sheet: 0,
        rows: AxisMap {
            lo: Bound::Abs(0),
            hi: Bound::Rel(-1),
        },
        cols: AxisMap::point(Bound::Abs(0)),
    };
    let f = Formula {
        refs: vec![projection],
        l: 0,
        literal: 0,
    };
    let store = Store::build((1..1000).map(|r| ((0, r, 0), f.facts())).collect());
    let mut cover = Cover::new();
    cover.insert_rect(0, &Rect::new(1, 0, 999, 0));
    let out = prepare(&store, &cover, None, None, None).unwrap();
    assert_eq!(out.input.slices.len(), 1);
    assert_eq!(
        out.classification.components[0].class,
        Class::Affine {
            direction: (1, 0),
            k: 2,
            min: 2,
            max: 1998
        }
    );
    // SP-1 F2: literal theta span is 1997, NOT number of cells (999).
    assert_eq!(out.input.references, 999);
    assert!(out.classification.affine_work > 0);

    let f = Formula {
        refs: vec![column(0, 0)],
        l: 0,
        literal: 0,
    };
    let store = Store::build((1..1000).map(|r| ((0, r, 0), f.facts())).collect());
    let out = prepare(&store, &cover, None, None, None).unwrap();
    assert_eq!(out.classification.components[0].class, Class::Refine);
    // It may contain real cell cycles, but no cycle claim before exact fallback.
    assert_eq!(out.classification.reused_cell_sccs, 0);

    let (store, cover) = fixture(127);
    let out = prepare(&store, &cover, None, None, None).unwrap();
    assert_eq!(out.classification.components.len(), 1);
    assert!(out.classification.components[0].aux);
    assert_eq!(
        out.classification.components[0].class,
        Class::Cell {
            genuine_cycle: true
        }
    );
    assert_eq!(out.classification.reused_cell_sccs, 1);
    assert_eq!(out.classification.affine_work, 0);
    // ARC top-level graph is already the exact cell SCC: no duplicate graph.
}

#[test]
fn planner_coupled_family_affine_offsets_are_legal() {
    use crate::engine::authority::planner::Class;
    let mut inputs = Vec::new();
    for row in 2..20 {
        inputs.push((
            (0, row, 0),
            Formula {
                refs: vec![rel(-1, 1, 0)],
                l: 0,
                literal: 0,
            }
            .facts(),
        ));
        inputs.push((
            (0, row, 1),
            Formula {
                refs: vec![rel(0, -1, 0)],
                l: 1,
                literal: 0,
            }
            .facts(),
        ));
    }
    let store = Store::build(inputs);
    let mut cover = Cover::new();
    cover.insert_rect(0, &Rect::new(2, 0, 19, 1));
    let out = prepare(&store, &cover, None, None, None).unwrap();
    assert_eq!(out.input.slices.len(), 2);
    let Class::Affine {
        direction,
        k,
        min,
        max,
    } = out.classification.components[0].class
    else {
        panic!("not affine");
    };
    let theta = |r: u32, c: u32| {
        k * (direction.0 * i64::from(r) + direction.1 * i64::from(c))
            + out.classification.sigma[c as usize]
    };
    for r in 2..20 {
        assert!(theta(r, 1) > theta(r, 0));
        if r > 2 {
            assert!(theta(r, 0) > theta(r - 1, 1));
        }
        for c in 0..2 {
            assert!((min..=max).contains(&theta(r, c)));
        }
    }
    let (result, m) = measure(None, || prepare(&store, &cover, None, None, None));
    let measured = result.unwrap();
    assert_eq!(m.peak as u64, measured.peak_heap_bytes);
    assert_eq!(m.net as u64, measured.heap_bytes());
    for nth in 0..m.allocs {
        let (result, failed) = measure(Some(nth), || prepare(&store, &cover, None, None, None));
        assert!(failed.failed);
        assert_eq!(authority_error(result.unwrap_err()), AuthorityError::Alloc);
        assert_eq!(failed.net, 0);
    }
    for limit in [0, measured.peak_heap_bytes - 1] {
        let (result, failed) = measure(None, || prepare(&store, &cover, Some(limit), None, None));
        assert!(matches!(
            authority_error(result.unwrap_err()),
            AuthorityError::Admission { .. }
        ));
        assert_eq!(failed.net, 0);
    }
    prepare(&store, &cover, Some(measured.peak_heap_bytes), None, None).unwrap();
    println!(
        "PLANNER_AFFINE_ALLOC allocations={} peak={} retained={}",
        m.allocs, m.peak, m.net
    );
    println!(
        "PLANNER_AFFINE work={} affine={} span={}",
        out.total_work(),
        out.classification.affine_work,
        max - min + 1
    );
}

#[test]
fn planner_full_fallback_allocation_and_shared_caps() {
    for family in [false, true] {
        let store = Store::build(
            (0..31)
                .map(|row| {
                    (
                        (0, row, 0),
                        Formula {
                            refs: vec![column(0, 0)],
                            l: if family { 0 } else { u64::from(row % 2) },
                            literal: 0,
                        }
                        .facts(),
                    )
                })
                .collect(),
        );
        let mut cover = Cover::new();
        cover.insert_rect(0, &Rect::new(0, 0, 30, 0));
        let (result, m) = measure(None, || plan(&store, &cover, None, None, None));
        let out = result.unwrap();
        assert_eq!(out.cells.len(), 31);
        assert_eq!(out.fallback_components, u64::from(family));
        assert_eq!(m.peak as u64, out.peak_heap_bytes);
        assert_eq!(m.net as u64, out.heap_bytes());
        assert!(out.cells.iter().all(|c| c.layer == 0 && c.cycle == Some(0)));
        for nth in 0..m.allocs {
            let (result, failed) = measure(Some(nth), || plan(&store, &cover, None, None, None));
            assert!(failed.failed);
            assert_eq!(authority_error(result.unwrap_err()), AuthorityError::Alloc);
            assert_eq!(failed.net, 0);
        }
        for limit in [0, out.peak_heap_bytes - 1] {
            let (result, failed) = measure(None, || plan(&store, &cover, Some(limit), None, None));
            assert!(matches!(
                authority_error(result.unwrap_err()),
                AuthorityError::Admission { .. }
            ));
            assert_eq!(failed.net, 0);
        }
        plan(
            &store,
            &cover,
            Some(out.peak_heap_bytes),
            Some(out.charged),
            Some(out.discoveries),
        )
        .unwrap();
        assert!(matches!(
            plan(&store, &cover, None, Some(out.charged - 1), None).unwrap_err(),
            TopologyError::Emit(EmitError::SuperLinearWork { .. })
        ));
        assert!(matches!(
            plan(&store, &cover, None, None, Some(out.discoveries - 1)).unwrap_err(),
            TopologyError::Sweep(SweepError::DiscoveryLimit { .. })
        ));
        println!(
            "FULL_PLAN_ALLOC family={family} allocations={} peak={} retained={} work={} charged={} discovery={}",
            m.allocs, m.peak, m.net, out.work, out.charged, out.discoveries
        );
    }
}

#[test]
fn planner_full_dense_counted_scaling_and_singleton_reuse() {
    for family in [false, true] {
        let mut previous = 0;
        for n in [1024, 4096, 16384] {
            let store = Store::build(
                (0..n)
                    .map(|row| {
                        (
                            (0, row, 0),
                            Formula {
                                refs: vec![column(0, 0)],
                                l: if family { 0 } else { u64::from(row % 2) },
                                literal: 0,
                            }
                            .facts(),
                        )
                    })
                    .collect(),
            );
            let mut cover = Cover::new();
            cover.insert_rect(0, &Rect::new(0, 0, n - 1, 0));
            let out = plan(&store, &cover, None, None, None).unwrap();
            assert_eq!(out.cells.len(), n as usize);
            assert_eq!(out.fallback_components, u64::from(family));
            assert!(out.cells.iter().all(|c| c.cycle == Some(0) && c.layer == 0));
            assert!(out.work <= 12000 * u64::from(n) + 32768);
            if previous != 0 {
                assert!(out.work <= previous * 4);
            }
            previous = out.work;
            println!(
                "FULL_PLAN n={n} family={family} work={} fallback_work={} peak={} charges={} discovery={}",
                out.work, out.fallback_work, out.peak_heap_bytes, out.charged, out.discoveries
            );
        }
    }
}

// SP-1 O3′ with the spike's 64-cell expansion threshold. Raw endpoints and
// candidate cells only; no production image/projection/sweep calls.
fn oracle_work(
    model: &Model,
    candidates: &std::collections::BTreeMap<(u16, u32, u32), usize>,
) -> u64 {
    use crate::engine::authority::proj::Bound;
    let end = |b: Bound, x: u32, open: i64| match b {
        Bound::Abs(v) => i64::from(v),
        Bound::Rel(v) => i64::from(x) + i64::from(v),
        Bound::Open => open,
    };
    let columns: std::collections::BTreeSet<_> =
        candidates.keys().map(|&(s, _, c)| (s, c)).collect();
    let mut work = 0;
    for &(s, r, c) in candidates.keys() {
        for p in &model.cells[&(s, r, c)].refs {
            let (r0, r1, c0, c1) = (
                end(p.rows.lo, r, 0),
                end(p.rows.hi, r, 1_048_575),
                end(p.cols.lo, c, 0),
                end(p.cols.hi, c, 16_383),
            );
            assert!(r0 >= 0 && c0 >= 0 && r0 <= r1 && c0 <= c1);
            let area = ((r1 - r0 + 1) * (c1 - c0 + 1)) as u64;
            if p.rows.lo == p.rows.hi
                && p.cols.lo == p.cols.hi
                && p.rows.lo != Bound::Open
                && p.cols.lo != Bound::Open
            {
                work += 1;
            } else if area <= 64 {
                work += area;
            } else {
                for &(sheet, col) in &columns {
                    if sheet != p.sheet || i64::from(col) < c0 || i64::from(col) > c1 {
                        continue;
                    }
                    let hits = candidates
                        .keys()
                        .filter(|&&(s, r, c)| {
                            s == sheet && c == col && r0 <= i64::from(r) && i64::from(r) <= r1
                        })
                        .count();
                    work += (hits as u64).max(1);
                }
            }
        }
    }
    work
}

/// #682: a request of many small owners is refined one owner at a time; the
/// controlled planner checks between them and stops at the first error.
#[test]
fn controlled_planning_checks_during_refinement_and_stops_on_its_error() {
    let (store, cover) = fixture(20_000);
    let unchecked = plan(&store, &cover, None, None, None).unwrap();
    let mut calls = 0u64;
    let mut charged = 0u64;
    let checked = plan_with_hints_controlled(&store, &cover, &[], None, None, None, &mut |work| {
        assert!(work <= 4096, "a checkpoint delta is bounded: {work}");
        calls += 1;
        charged += work;
        Ok(())
    })
    .unwrap();
    assert_eq!(
        checked.cells, unchecked.cells,
        "checks do not change the plan"
    );
    // Refinement alone charges at least one unit per candidate owner.
    assert!(charged >= 20_000, "charged {charged}");
    assert!(calls >= 20_000 / 4096, "{calls} checkpoints");

    for stop_at in [1, 2, calls / 2, calls] {
        let mut seen = 0u64;
        let error = plan_with_hints_controlled(&store, &cover, &[], None, None, None, &mut |_| {
            seen += 1;
            if seen == stop_at {
                Err(ExcelError::new(ExcelErrorKind::Cancelled))
            } else {
                Ok(())
            }
        })
        .unwrap_err();
        assert_eq!(
            error.runtime().map(|e| e.kind),
            Some(ExcelErrorKind::Cancelled),
            "stop at {stop_at}: {error:?}"
        );
        assert_eq!(seen, stop_at, "no checkpoint after the stop");
    }
}

#[test]
fn mixed_owned_hints_admit_split_overlap_and_release_capacity() {
    let mut formulas = Vec::new();
    for col in 0..3 {
        let formula = Formula {
            refs: if col == 1 {
                vec![rel(0, -1, 0)]
            } else {
                vec![]
            },
            l: col as u64,
            literal: 0,
        };
        for row in 0..12 {
            formulas.push(((0, row, col), formula.facts()));
        }
    }
    let store = Store::build(formulas);
    let mut cover = Cover::new();
    cover.insert_rect(0, &Rect::new(0, 0, 11, 2));
    let run = |fail, limit| {
        let mut hints = Vec::with_capacity(4096);
        for row in [4, 8] {
            // One static-covered and one additional dependency per reader.
            for col in [0, 2] {
                hints.push(PlanHint {
                    reader: (0, 1, row),
                    sheet: 0,
                    target: Rect::cell(row, col),
                });
            }
        }
        let held = (hints.capacity() * size_of::<PlanHint>()) as u64;
        let (result, memory) = measure(fail, || {
            plan_with_hints_controlled(&store, &cover, hints, limit, None, None, &mut |_| Ok(()))
        });
        (result, memory, held)
    };
    let (result, memory, held) = run(None, None);
    let out = result.unwrap();
    let peak = held + memory.peak as u64;
    let allocations = memory.allocs;
    assert_eq!(out.peak_heap_bytes, peak);
    assert_eq!(out.heap_bytes() as i64, memory.net + held as i64);
    let layer = |row, col| {
        out.cells
            .iter()
            .find(|cell| cell.row == row && cell.col == col)
            .unwrap()
            .layer
    };
    for row in [4, 8] {
        assert!(layer(row, 2) < layer(row, 1));
    }
    assert_eq!(run(None, Some(peak)).0.unwrap().cells, out.cells);
    let (below, memory, held) = run(None, Some(peak - 1));
    assert!(matches!(
        authority_error(below.unwrap_err()),
        AuthorityError::Admission {
            resource: "scratch",
            ..
        }
    ));
    assert_eq!(memory.net + held as i64, 0);
    for nth in 0..allocations {
        let (failed, memory, held) = run(Some(nth), None);
        assert!(memory.failed);
        assert_eq!(authority_error(failed.unwrap_err()), AuthorityError::Alloc);
        assert_eq!(memory.net + held as i64, 0);
    }
    assert_eq!(run(None, None).0.unwrap().cells, out.cells);
}
