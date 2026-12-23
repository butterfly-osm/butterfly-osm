//! #460 `edges_flow` — server-side weighted flow accumulation on the
//! predecessor tree.
//!
//! `edges_batch` streams every pair's full edge list (~370 rows/pair) only
//! for the consumer to `GROUP BY (node_from, node_to)` it straight back
//! down — a measured ~2,000× compression ratio thrown away on the wire.
//! `edges_flow` keeps the same routing core (snap → source-group → K-lane
//! restricted tree, #438/#439) but accumulates each pair's `weight` on its
//! path server-side and emits ONE row per traversed edge per `group`.
//!
//! ## Why accumulation runs on CCH arcs, not unpacked EBG edges
//!
//! A pair's tree path is ~10-40 CCH arcs (UP\*DOWN\*) but unpacks to ~370
//! EBG edges — the unpack is the dominant per-pair cost (#436). So:
//!
//! 1. **Deposit** each pair's weight on its tagged CCH arcs (cheap chain
//!    walk via [`tree_lane_path_arcs`]) plus one deposit on the source EBG
//!    rank (the unpacked path starts with the source node itself).
//! 2. **Cascade** shortcut flow to its two children once per DISTINCT
//!    `(group, arc)`: a shortcut `u→v` with middle `m` expands to
//!    `(u→m, m→v)` exactly as `unpack` does. `rank(middle(child)) <
//!    rank(middle(parent))` (the child's bypassed node was contracted
//!    earlier), so popping a max-heap ordered by middle rank processes
//!    every parent before its children — each arc's flow is final when
//!    popped, and the cascade is a single pass.
//! 3. **Flush** base-arc flow to EBG ranks (a base UP/DOWN arc `u→v`
//!    contributes the rank it appends to the unpacked path: `v`), then
//!    expand each DISTINCT rank to **per-OSM-segment** rows via the
//!    [`crate::server::edge_osm::EdgeOsmChains`] id chains (#460 —
//!    NBG-junction granularity left ~49% of flow mass on node pairs
//!    absent from per-segment reference tables). Old containers without
//!    the chains fall back to NBG-endpoint rows.
//!
//! Pairs the tree can't serve (snap misses, singleton groups, lane
//! backtrack misses) ride the same routing core per-pair and fold their
//! unpacked RANK paths into the same accumulator — identical routing
//! semantics to `edges_batch`, identical expansion at flush.
//!
//! Determinism: batches compute in parallel but merge in batch order, the
//! cascade pops `(middle, arc, group)` tuples (total order), and the final
//! rows sort by `(group, osm_from, osm_to)` — byte-identical reruns.
//!
//! ## Attribute weights
//!
//! A pair may carry `k` further weights ([`AttrWeights`]): the path is walked
//! once and every accumulator value is a block of `1 + k` numbers. This is the
//! exact replacement for one `group` per origin followed by a client-side
//! `Σ flow(origin, edge) × share(origin, attr)`.

use rustc_hash::FxHashMap as HashMap;

use rayon::prelude::*;

use super::flight::{GroupedTarget, PerPairWork};
use super::state::{ModeData, ServerState};
use crate::model::types::Mode;
use crate::range::tree_phast::{
    ARC_MASK, DOWN_BIT, TREE_LANES, TreeSettle, tree_lane_path_arcs, tree_settle_restricted_batch,
};

/// Request-level bookkeeping for conservation checks (#460).
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct FlowSummary {
    pub n_pairs: u64,
    pub n_unreachable: u64,
    pub total_weight_in: f64,
    pub total_weight_assigned: f64,
}

/// One output row: accumulated flow on a directed edge for a class.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct FlowRow {
    pub group: u32,
    pub osm_from: i64,
    pub osm_to: i64,
    pub flow: f64,
}

/// Extra weights per pair: `k` more weights that ride the same path as
/// `weight`. Flow is linear in the weight, so `k` weights cost one routing
/// pass plus `k` additions per touched arc, where `k` groups would each
/// carry their own arcs through the cascade and onto the wire.
#[derive(Debug, Clone, Default)]
pub struct AttrWeights {
    k: usize,
    /// Row-major, `n_pairs * k`.
    values: Vec<f64>,
}

impl AttrWeights {
    /// `values` is row-major: pair `i` owns `values[i * k..(i + 1) * k]`.
    pub fn new(k: usize, values: Vec<f64>) -> Self {
        assert!(
            if k == 0 {
                values.is_empty()
            } else {
                values.len().is_multiple_of(k)
            },
            "attr weights: {} values do not split into rows of {k}",
            values.len()
        );
        Self { k, values }
    }

    pub fn k(&self) -> usize {
        self.k
    }

    fn row(&self, pair: usize) -> &[f64] {
        &self.values[pair * self.k..(pair + 1) * self.k]
    }
}

/// The accumulated flows: `rows` sorted by `(group, osm_from, osm_to)`, and
/// for each row the `k` attribute flows of the same edge.
pub struct FlowOutput {
    pub rows: Vec<FlowRow>,
    pub summary: FlowSummary,
    /// `Σ attr_weight` over all pairs / over the routed pairs, per attribute.
    pub attr_weight_in: Vec<f64>,
    pub attr_weight_assigned: Vec<f64>,
    k: usize,
    /// Accumulator values (stride `1 + k`) and each row's slot in them; kept
    /// in place because at `k` ≈ 70 a sorted copy is hundreds of MB.
    vals: Vec<f64>,
    slots: Vec<u32>,
}

impl FlowOutput {
    /// The `k` attribute flows of output row `i`.
    pub fn attrs(&self, i: usize) -> &[f64] {
        let at = self.slots[i] as usize * (1 + self.k) + 1;
        &self.vals[at..at + self.k]
    }
}

/// `key → [flow, attr_0 .. attr_{k-1}]`, one contiguous value block per key.
/// Iterates in first-insertion order, so a fold over it is deterministic.
struct FlowTable<K> {
    stride: usize,
    index: HashMap<K, u32>,
    keys: Vec<K>,
    vals: Vec<f64>,
}

impl<K: Copy + Eq + std::hash::Hash> FlowTable<K> {
    fn new(stride: usize) -> Self {
        Self {
            stride,
            index: HashMap::default(),
            keys: Vec::new(),
            vals: Vec::new(),
        }
    }

    #[inline]
    fn slot(&mut self, key: K) -> usize {
        let next = self.keys.len() as u32;
        let slot = *self.index.entry(key).or_insert(next);
        if slot == next {
            self.keys.push(key);
            self.vals.resize(self.vals.len() + self.stride, 0.0);
        }
        slot as usize
    }

    #[inline]
    fn add(&mut self, key: K, w: &[f64]) -> usize {
        let slot = self.slot(key);
        let at = slot * self.stride;
        for (x, y) in self.vals[at..at + self.stride].iter_mut().zip(w) {
            *x += y;
        }
        slot
    }

    fn row(&self, slot: usize) -> &[f64] {
        &self.vals[slot * self.stride..(slot + 1) * self.stride]
    }

    fn merge_into(self, total: &mut Self) {
        if total.keys.is_empty() {
            *total = self;
            return;
        }
        for (slot, &key) in self.keys.iter().enumerate() {
            total.add(key, self.row(slot));
        }
    }
}

impl FlowTable<(u32, u32)> {
    /// One table per group, ascending. A single group (the usual shape with
    /// attributes) keeps its value blocks in place instead of copying them.
    fn split_by_group(self) -> Vec<(u32, FlowTable<u32>)> {
        let Some(&(first, _)) = self.keys.first() else {
            return Vec::new();
        };
        if self.keys.iter().all(|&(g, _)| g == first) {
            let Self {
                stride,
                index,
                keys,
                vals,
            } = self;
            drop(index);
            let keys: Vec<u32> = keys.into_iter().map(|(_, k)| k).collect();
            let index = keys.iter().zip(0..).map(|(&k, slot)| (k, slot)).collect();
            let table = FlowTable {
                stride,
                index,
                keys,
                vals,
            };
            return vec![(first, table)];
        }
        let mut per_group: HashMap<u32, FlowTable<u32>> = HashMap::default();
        for (slot, &(g, k)) in self.keys.iter().enumerate() {
            per_group
                .entry(g)
                .or_insert_with(|| FlowTable::new(self.stride))
                .add(k, self.row(slot));
        }
        let mut list: Vec<(u32, FlowTable<u32>)> = per_group.into_iter().collect();
        list.sort_unstable_by_key(|(g, _)| *g);
        list
    }
}

/// Per-batch accumulator — merged in batch order for determinism.
struct BatchAcc {
    /// `(group, tagged CCH arc) → flow` from tree-served pairs.
    arc_flow: FlowTable<(u32, u32)>,
    /// `(group, EBG rank) → flow` — source-rank deposits (the unpacked
    /// path includes the source EBG node itself) plus per-pair fallback
    /// rank paths. EVERYTHING converges here so the per-OSM-segment
    /// expansion at flush covers every pair uniformly (#460).
    rank_flow: FlowTable<(u32, u32)>,
    n_unreachable: u64,
    /// Routed weight, then routed attribute weights.
    assigned: Vec<f64>,
}

impl BatchAcc {
    fn new(stride: usize) -> Self {
        Self {
            arc_flow: FlowTable::new(stride),
            rank_flow: FlowTable::new(stride),
            n_unreachable: 0,
            assigned: vec![0.0; stride],
        }
    }

    fn assign(&mut self, w: &[f64]) {
        for (x, y) in self.assigned.iter_mut().zip(w) {
            *x += y;
        }
    }

    fn merge_into(self, total: &mut BatchAcc) {
        self.arc_flow.merge_into(&mut total.arc_flow);
        self.rank_flow.merge_into(&mut total.rank_flow);
        total.n_unreachable += self.n_unreachable;
        total.assign(&self.assigned);
    }
}

/// What each pair deposits on its path: its class and its weights.
#[derive(Clone, Copy)]
struct Loads<'a> {
    weights: &'a [f64],
    groups: &'a [u32],
    attrs: &'a AttrWeights,
}

impl Loads<'_> {
    fn stride(&self) -> usize {
        1 + self.attrs.k
    }

    /// Fill `buf` with `[weight, attrs..]` of `pair`. `None` when all are
    /// zero: the pair is routed (reachability counts) but must not emit
    /// zero-flow rows (Copilot review on #463).
    fn fill<'b>(&self, pair: usize, buf: &'b mut Vec<f64>) -> Option<&'b [f64]> {
        buf.clear();
        buf.push(self.weights[pair]);
        buf.extend_from_slice(self.attrs.row(pair));
        buf.iter().any(|&w| w != 0.0).then_some(buf.as_slice())
    }

    /// Deposit one per-pair route (or its absence) into `acc`.
    fn deposit(
        &self,
        acc: &mut BatchAcc,
        query_idx: u32,
        ranks: Option<Vec<u32>>,
        buf: &mut Vec<f64>,
    ) {
        let Some(rank_path) = ranks else {
            acc.n_unreachable += 1;
            return;
        };
        if let Some(w) = self.fill(query_idx as usize, buf) {
            let g = self.groups[query_idx as usize];
            for rank in rank_path {
                acc.rank_flow.add((g, rank), w);
            }
            acc.assign(w);
        }
    }
}

/// One K-lane batch: settle, then deposit every served target's weight on
/// its CCH arcs + the source rank; misses fall back to the per-pair path
/// LAST (fallback queries reuse thread-local scratch the lane walk needs).
fn process_flow_batch(
    state: &ServerState,
    mode_data: &ModeData,
    mode: Mode,
    batch: &[&(u32, Vec<GroupedTarget>)],
    loads: Loads<'_>,
) -> BatchAcc {
    let mut acc = BatchAcc::new(loads.stride());
    let sources: Vec<u32> = batch.iter().map(|(s, _)| *s).collect();
    let union_targets: Vec<u32> = batch
        .iter()
        .flat_map(|(_, ts)| ts.iter().filter_map(|t| t.dst_rank))
        .collect();

    let settled = !union_targets.is_empty()
        && tree_settle_restricted_batch(
            &mode_data.cch_topo,
            &mode_data.cch_weights,
            &mode_data.down_rev_flat,
            &sources,
            &union_targets,
        ) == TreeSettle::Ok;

    let mut fallbacks: Vec<&GroupedTarget> = Vec::new();
    let mut arc_buf: Vec<u32> = Vec::with_capacity(64);
    let mut w_buf: Vec<f64> = Vec::with_capacity(loads.stride());
    for (k, (src_rank, targets)) in batch.iter().enumerate() {
        for t in targets {
            let hit = if settled {
                t.dst_rank.and_then(|dst| {
                    tree_lane_path_arcs(&mode_data.cch_topo, k, *src_rank, dst, &mut arc_buf)
                })
            } else {
                None
            };
            if hit.is_none() {
                fallbacks.push(t);
                continue;
            }
            if let Some(w) = loads.fill(t.query_idx as usize, &mut w_buf) {
                let g = loads.groups[t.query_idx as usize];
                for &arc in &arc_buf {
                    acc.arc_flow.add((g, arc), w);
                }
                acc.rank_flow.add((g, *src_rank), w);
                acc.assign(w);
            }
        }
    }
    let query = super::query::CchQuery::new(mode_data);
    for t in fallbacks {
        let ranks = super::flight::route_for_pair(state, mode_data, mode, &query, &t.pair)
            .map(|(s, d, r)| unpack_ranks(mode_data, s, d, &r));
        loads.deposit(&mut acc, t.query_idx, ranks, &mut w_buf);
    }
    acc
}

/// EBG ranks of a per-pair route.
fn unpack_ranks(mode_data: &ModeData, s: u32, d: u32, r: &super::query::QueryResult) -> Vec<u32> {
    super::unpack::unpack_path(
        &mode_data.cch_topo,
        &mode_data.cch_weights,
        &r.forward_parent,
        &r.backward_parent,
        s,
        d,
        r.meeting_node,
    )
}

/// Middle rank of a tagged shortcut arc (mirrors `unpack`'s relaxed-middle
/// preference: `CchWeights` middles post-triangle-relaxation, falling back
/// to the contraction middles).
#[inline]
fn arc_middle(mode_data: &ModeData, tagged: u32) -> u32 {
    let idx = (tagged & ARC_MASK) as usize;
    if tagged & DOWN_BIT != 0 {
        if idx < mode_data.cch_weights.down_middle.len() {
            mode_data.cch_weights.down_middle[idx]
        } else {
            mode_data.cch_topo.down_middle.get(idx)
        }
    } else if idx < mode_data.cch_weights.up_middle.len() {
        mode_data.cch_weights.up_middle[idx]
    } else {
        mode_data.cch_topo.up_middle.get(idx)
    }
}

#[inline]
fn arc_is_shortcut(mode_data: &ModeData, tagged: u32) -> bool {
    let idx = (tagged & ARC_MASK) as usize;
    if tagged & DOWN_BIT != 0 {
        mode_data.cch_topo.down_is_shortcut.bit(idx)
    } else {
        mode_data.cch_topo.up_is_shortcut.bit(idx)
    }
}

/// Owner (source node) and target of a tagged arc.
#[inline]
fn arc_endpoints(mode_data: &ModeData, tagged: u32) -> (u32, u32) {
    let idx = (tagged & ARC_MASK) as usize;
    if tagged & DOWN_BIT != 0 {
        (
            crate::range::tree_phast::arc_owner(&mode_data.cch_topo.down_offsets, idx) as u32,
            mode_data.cch_topo.down_targets[idx],
        )
    } else {
        (
            crate::range::tree_phast::arc_owner(&mode_data.cch_topo.up_offsets, idx) as u32,
            mode_data.cch_topo.up_targets[idx],
        )
    }
}

/// Cascade ONE group's shortcut flow down to base arcs, folding base-arc
/// flow into a fresh per-group rank map. Single pass: max-heap by middle
/// rank — every parent pops before its children (child middles are
/// strictly lower-rank), so each arc's flow is final when popped.
fn cascade_group(mode_data: &ModeData, mut flow: FlowTable<u32>) -> FlowTable<u32> {
    use std::collections::BinaryHeap;

    let mut rank_flow: FlowTable<u32> = FlowTable::new(flow.stride);
    // (middle, tagged, slot) — total order keeps pop order deterministic.
    let mut heap: BinaryHeap<(u32, u32, u32)> = BinaryHeap::new();
    // Slots holding flow that has not been cascaded yet.
    let mut pending: Vec<bool> = vec![false; flow.keys.len()];

    for (slot, &tagged) in flow.keys.iter().enumerate() {
        if arc_is_shortcut(mode_data, tagged) {
            pending[slot] = true;
            heap.push((arc_middle(mode_data, tagged), tagged, slot as u32));
        } else {
            let (_, v) = arc_endpoints(mode_data, tagged);
            rank_flow.add(v, flow.row(slot));
        }
    }

    let mut f: Vec<f64> = Vec::with_capacity(flow.stride);
    while let Some((m, tagged, slot)) = heap.pop() {
        let slot = slot as usize;
        if !std::mem::replace(&mut pending[slot], false) {
            continue; // duplicate heap entry — already cascaded
        }
        let at = slot * flow.stride;
        f.clear();
        f.extend_from_slice(flow.row(slot));
        flow.vals[at..at + flow.stride].fill(0.0);
        let (u, v) = arc_endpoints(mode_data, tagged);
        // Children exactly as unpack resolves them: DOWN u→m, UP m→v.
        let down_child = super::unpack::find_down_edge(&mode_data.cch_topo, u as usize, m)
            .map(|i| i as u32 | DOWN_BIT);
        let up_child =
            super::unpack::find_up_edge(&mode_data.cch_topo, m as usize, v).map(|i| i as u32);
        debug_assert!(
            down_child.is_some() && up_child.is_some(),
            "shortcut without resolvable children (arc {tagged:#x}, middle {m})"
        );
        for child in [down_child, up_child].into_iter().flatten() {
            if arc_is_shortcut(mode_data, child) {
                let slot = flow.add(child, &f);
                if slot == pending.len() {
                    pending.push(false);
                }
                if !std::mem::replace(&mut pending[slot], true) {
                    heap.push((arc_middle(mode_data, child), child, slot as u32));
                }
            } else {
                let (_, v) = arc_endpoints(mode_data, child);
                rank_flow.add(v, &f);
            }
        }
    }
    rank_flow
}

/// Cascade shortcut flow down to base arcs per GROUP — groups carry
/// independent flows, so they cascade in parallel with zero coordination —
/// then fold every group's base-arc flow into `rank_flow` in ascending
/// group order (deterministic).
fn cascade_arc_flow(
    mode_data: &ModeData,
    arc_flow: FlowTable<(u32, u32)>,
    rank_flow: &mut FlowTable<(u32, u32)>,
    parallel: bool,
) {
    let group_list = arc_flow.split_by_group();

    let cascaded: Vec<(u32, FlowTable<u32>)> = if parallel {
        group_list
            .into_par_iter()
            .map(|(g, arcs)| (g, cascade_group(mode_data, arcs)))
            .collect()
    } else {
        group_list
            .into_iter()
            .map(|(g, arcs)| (g, cascade_group(mode_data, arcs)))
            .collect()
    };
    for (g, ranks) in cascaded {
        for (slot, &rank) in ranks.keys.iter().enumerate() {
            rank_flow.add((g, rank), ranks.row(slot));
        }
    }
}

/// Compute accumulated flow rows for weighted OD `pairs`. `weights` and
/// `groups` are indexed by pair (`query_idx`). Returns rows sorted by
/// `(group, osm_from, osm_to)` plus the conservation summary.
pub fn compute_edges_flow(
    state: &ServerState,
    mode_data: &ModeData,
    mode: Mode,
    pairs: &[[f64; 4]],
    weights: &[f64],
    groups: &[u32],
    parallel: bool,
) -> (Vec<FlowRow>, FlowSummary) {
    let out = compute_edges_flow_attrs(
        state,
        mode_data,
        mode,
        pairs,
        weights,
        groups,
        &AttrWeights::default(),
        parallel,
    );
    (out.rows, out.summary)
}

/// [`compute_edges_flow`] with [`AttrWeights`]: every output row also
/// carries one accumulated flow per attribute.
#[allow(clippy::too_many_arguments)]
pub fn compute_edges_flow_attrs(
    state: &ServerState,
    mode_data: &ModeData,
    mode: Mode,
    pairs: &[[f64; 4]],
    weights: &[f64],
    groups: &[u32],
    attrs: &AttrWeights,
    parallel: bool,
) -> FlowOutput {
    assert_eq!(pairs.len(), weights.len());
    assert_eq!(pairs.len(), groups.len());
    assert_eq!(pairs.len() * attrs.k, attrs.values.len());
    let loads = Loads {
        weights,
        groups,
        attrs,
    };
    let stride = loads.stride();

    let (group_vec, per_pair_work) =
        super::flight::group_pairs(state, mode_data, mode, pairs, parallel);

    // Locality batching (#438): rank-sort before chunking keeps each
    // batch's union selection tight.
    let mut group_refs: Vec<&(u32, Vec<GroupedTarget>)> = group_vec.iter().collect();
    group_refs.sort_unstable_by_key(|(src, _)| *src);
    let batches: Vec<Vec<&(u32, Vec<GroupedTarget>)>> =
        group_refs.chunks(TREE_LANES).map(|c| c.to_vec()).collect();

    // Parallel compute, DETERMINISTIC merge: collect per-batch accs in
    // batch order, then fold left. With attributes a batch accumulator is
    // `1 + k` times larger, so batches are folded a window at a time:
    // resident accumulators are O(threads), not O(batches).
    let mut total = BatchAcc::new(stride);
    if parallel {
        let window = if attrs.k == 0 {
            batches.len().max(1)
        } else {
            4 * rayon::current_num_threads()
        };
        for win in batches.chunks(window) {
            let accs: Vec<BatchAcc> = win
                .par_iter()
                .map(|b| process_flow_batch(state, mode_data, mode, b, loads))
                .collect();
            for acc in accs {
                acc.merge_into(&mut total);
            }
        }
    } else {
        for b in &batches {
            process_flow_batch(state, mode_data, mode, b, loads).merge_into(&mut total);
        }
    }

    // Per-pair work (snap misses + singletons): routing core only — the
    // unpacked RANK paths fold into the same rank accumulator as the
    // tree path, so the per-OSM-segment expansion at flush covers every
    // pair uniformly (#460: NBG-granularity leakage through the fallback
    // would re-create phantom rows). query_idx order keeps the merge
    // deterministic.
    // Per-pair fallback routes are DEPOSITED as they are produced (#631).
    // They used to be collected first — `Vec<(query_idx, Option<Vec<rank>>)>`
    // over every fallback pair — then walked: on a national run that is
    // millions of unpacked paths resident at once (the 2026-10-06 staging
    // incident: 2 M-pair exchanges drifted from 51 s to 492 s as the node
    // ran out of memory, and the liveness probe killed the server). Now each
    // rayon worker folds its paths into its own accumulator and the
    // accumulators merge; peak memory is O(threads), not O(pairs).
    let route_one = |query: &super::query::CchQuery, w: &PerPairWork| -> Option<Vec<u32>> {
        super::flight::route_per_pair_work(state, mode_data, mode, query, w)
            .map(|(s, d, r)| unpack_ranks(mode_data, s, d, &r))
    };
    if parallel {
        let folded = per_pair_work
            .par_iter()
            .fold(
                || {
                    (
                        super::query::CchQuery::new(mode_data),
                        BatchAcc::new(stride),
                        Vec::new(),
                    )
                },
                |(query, mut acc, mut buf), w: &PerPairWork| {
                    let ranks = route_one(&query, w);
                    loads.deposit(&mut acc, w.query_idx, ranks, &mut buf);
                    (query, acc, buf)
                },
            )
            .map(|(_, acc, _)| acc)
            .reduce(
                || BatchAcc::new(stride),
                |mut a, b| {
                    b.merge_into(&mut a);
                    a
                },
            );
        folded.merge_into(&mut total);
    } else {
        let query = super::query::CchQuery::new(mode_data);
        let mut buf = Vec::new();
        for w in &per_pair_work {
            let ranks = route_one(&query, w);
            loads.deposit(&mut total, w.query_idx, ranks, &mut buf);
        }
    }
    let BatchAcc {
        arc_flow,
        mut rank_flow,
        n_unreachable,
        assigned,
    } = total;
    cascade_arc_flow(mode_data, arc_flow, &mut rank_flow, parallel);

    // Flush: rank → EBG node → per-OSM-segment rows via the id chains
    // (#460). Each DISTINCT rank expands exactly once; direction is
    // resolved by matching the chain endpoint against the EBG tail's
    // OSM id. Containers without the sections (and the rare
    // id/geometry-disagreement edge) fall back to one NBG-endpoint row.
    let chains = &state.edge_osm;
    let mut nbg_fallback_edges = 0u64;
    let mut out: FlowTable<(u32, i64, i64)> = FlowTable::new(stride);
    for (slot, &(g, rank)) in rank_flow.keys.iter().enumerate() {
        let f = rank_flow.row(slot);
        let filt_id = mode_data.cch_topo.rank_to_filtered[rank as usize];
        let ebg_id = mode_data.filtered_to_original[filt_id as usize];
        let node = &state.ebg_nodes.nodes[ebg_id as usize];
        let osm_from = state
            .nbg_node_to_osm
            .get(node.tail_nbg as usize)
            .copied()
            .unwrap_or(0);
        if let Some(segments) = chains.directed_segments(node.geom_idx, osm_from) {
            for (a, b) in segments {
                out.add((g, a, b), f);
            }
        } else {
            let osm_to = state
                .nbg_node_to_osm
                .get(node.head_nbg as usize)
                .copied()
                .unwrap_or(0);
            out.add((g, osm_from, osm_to), f);
            nbg_fallback_edges += 1;
        }
    }
    drop(rank_flow);
    if nbg_fallback_edges > 0 && !chains.is_empty() {
        // With chains PRESENT a fallback means id/geometry disagreement —
        // rare and worth surfacing (absent chains already warned at boot).
        tracing::warn!(
            nbg_fallback_edges,
            "edges_flow: some edges expanded as NBG endpoints despite id chains being loaded"
        );
    }

    let FlowTable { keys, vals, .. } = out;
    let mut slots: Vec<u32> = (0..keys.len() as u32).collect();
    slots.sort_unstable_by_key(|&s| keys[s as usize]);
    let rows: Vec<FlowRow> = slots
        .iter()
        .map(|&s| {
            let (group, osm_from, osm_to) = keys[s as usize];
            FlowRow {
                group,
                osm_from,
                osm_to,
                flow: vals[s as usize * stride],
            }
        })
        .collect();

    let mut attr_weight_in = vec![0.0; attrs.k];
    if attrs.k > 0 {
        for row in attrs.values.chunks_exact(attrs.k) {
            for (x, y) in attr_weight_in.iter_mut().zip(row) {
                *x += y;
            }
        }
    }
    let summary = FlowSummary {
        n_pairs: pairs.len() as u64,
        n_unreachable,
        total_weight_in: weights.iter().sum(),
        total_weight_assigned: assigned[0],
    };
    FlowOutput {
        rows,
        summary,
        attr_weight_in,
        attr_weight_assigned: assigned[1..].to_vec(),
        k: attrs.k,
        vals,
        slots,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::formats::BitsetField;
    use crate::server::isochrone_test::depart_frontier_tests::{fixture, rank_of};

    /// The 6-edge fixture with its DOWN arc e1→e5 turned into a shortcut
    /// over e3 (children: DOWN e1→e3, UP e3→e5).
    fn with_shortcut() -> (ModeData, u32) {
        let mut md = fixture();
        let (e1, e5) = (rank_of(1) as usize, rank_of(5));
        let topo = &mut md.cch_topo;
        let arcs = topo.down_offsets[e1] as usize..topo.down_offsets[e1 + 1] as usize;
        let idx = arcs
            .into_iter()
            .find(|&i| topo.down_targets[i] == e5)
            .expect("e1→e5 is a DOWN arc");
        let n = topo.down_targets.len();
        let mut flags = vec![false; n];
        flags[idx] = true;
        let mut middle = vec![u32::MAX; n];
        middle[idx] = rank_of(3);
        topo.down_is_shortcut = BitsetField::from_bools(&flags);
        topo.down_middle = middle.into();
        (md, idx as u32 | DOWN_BIT)
    }

    #[test]
    fn cascade_moves_every_attribute_of_a_shortcut_to_its_children() {
        let (md, shortcut) = with_shortcut();
        let mut arcs = FlowTable::new(3);
        arcs.add(shortcut, &[2.0, 0.5, 0.0]);
        arcs.add(shortcut, &[1.0, 0.25, 4.0]);
        let ranks = cascade_group(&md, arcs);
        let mut got: Vec<(u32, Vec<f64>)> = ranks
            .keys
            .iter()
            .enumerate()
            .map(|(slot, &r)| (r, ranks.row(slot).to_vec()))
            .collect();
        got.sort_by_key(|(r, _)| *r);
        // e1→e5 unpacks to e1→e3→e5: the two ranks it appends carry it all.
        let mut want = vec![
            (rank_of(3), vec![3.0, 0.75, 4.0]),
            (rank_of(5), vec![3.0, 0.75, 4.0]),
        ];
        want.sort_by_key(|(r, _)| *r);
        assert_eq!(got, want);
    }

    #[test]
    fn split_by_group_keeps_rows_for_one_and_for_many_groups() {
        let mut one = FlowTable::new(2);
        one.add((7, 30), &[1.0, 2.0]);
        one.add((7, 10), &[3.0, 4.0]);
        let mut split = one.split_by_group();
        let (g, mut t) = split.pop().expect("one group");
        assert!(split.is_empty());
        assert_eq!((g, t.keys.as_slice()), (7, [30, 10].as_slice()));
        // The rebuilt index must address the moved blocks.
        t.add(10, &[1.0, 1.0]);
        assert_eq!(t.keys.len(), 2);
        assert_eq!(t.row(1), [4.0, 5.0]);

        let mut many = FlowTable::new(1);
        many.add((9, 1), &[1.0]);
        many.add((2, 1), &[5.0]);
        many.add((9, 2), &[2.0]);
        let split = many.split_by_group();
        let groups: Vec<u32> = split.iter().map(|(g, _)| *g).collect();
        assert_eq!(groups, [2, 9]);
        assert_eq!(split[1].1.vals, [1.0, 2.0]);
        assert!(FlowTable::<(u32, u32)>::new(1).split_by_group().is_empty());
    }

    #[test]
    fn a_pair_deposits_when_any_of_its_weights_is_not_zero() {
        let attrs = AttrWeights::new(2, vec![0.0, 0.0, 0.0, 3.0]);
        let loads = Loads {
            weights: &[0.0, 0.0],
            groups: &[0, 0],
            attrs: &attrs,
        };
        let mut buf = Vec::new();
        assert!(loads.fill(0, &mut buf).is_none());
        assert_eq!(loads.fill(1, &mut buf), Some([0.0, 0.0, 3.0].as_slice()));
    }
}
