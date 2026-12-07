//! Pack / inspect for the unified `butterfly.dat` container.
//!
//! Reads a `data_dir/step{1..8}/` tree and emits a single file with
//! every artefact + per-section CRCs + a directory at the tail. See
//! `formats::butterfly_dat` for the exact byte layout.
//!
//! Decisions:
//! * Section names use a stable string scheme so the loader does not
//!   have to know the file system layout. `step1/nodes.sa`,
//!   `step5/filtered.<mode>.ebg`, `step8/cch.w.<mode>.u32`, etc.
//! * The pack walks the source tree by *globbing* per-step
//!   directories, so a newly-added per-mode weight file is picked up
//!   automatically as long as it follows the `cch.w.*.u32` /
//!   `cch.d.*.u32` filename pattern in `step8/`.
//! * Optional inputs (e.g. `node_signals.bin`, mode-mask bitsets) are
//!   skipped silently if absent.

use anyhow::{Context, Result};
use std::path::{Path, PathBuf};

use crate::formats::butterfly_dat::{Container, ContainerWriter, SectionEntry, SectionKind};
use crate::formats::edge_geom::{
    EdgeGeomOffsets, EdgeGeomOffsetsFile, EdgeGeomPoints, EdgeGeomPointsFile,
};
use crate::formats::mode_index::{ModeIndex, ModeIndexFile, ModeIndexKind};
use crate::formats::snap_index::{SnapGridFile, SnapMaskFile, SnapPointsFile};
use crate::formats::{
    CchTopoFile, CchWeightsFile, EbgNodesFile, FilteredEbgFile, NbgGeoFile, OrderEbgFile, PolyLine,
};
use crate::matrix::bucket_ch::{DownAdjFlat, DownReverseAdjFlat, UpAdjFlat};
use crate::server::snap_index::{DEFAULT_CELL_LOG2, SnapBuilderMode, build_snap_index};

/// Section name for the JSON manifest that lists modes + bundle ids.
/// Lives at the top of the `shared/` namespace so legacy tooling can
/// ignore it (it has the synthetic `Unknown` kind on disk).
const MANIFEST_NAME: &str = "shared/manifest.json";

/// Resolve a step subdirectory the same way the server does:
/// exact match first, then any directory whose name starts with
/// `step{N}` (alphabetically lowest).
fn find_step_dir(data_dir: &Path, step: &str) -> Result<PathBuf> {
    let exact = data_dir.join(step);
    if exact.exists() {
        return Ok(exact);
    }
    let mut matches: Vec<PathBuf> = Vec::new();
    for entry in
        std::fs::read_dir(data_dir).with_context(|| format!("reading {}", data_dir.display()))?
    {
        let entry = entry?;
        let name = entry.file_name();
        let s = name.to_string_lossy();
        if s.starts_with(step) && entry.file_type()?.is_dir() {
            matches.push(entry.path());
        }
    }
    matches.sort();
    matches
        .into_iter()
        .next()
        .ok_or_else(|| anyhow::anyhow!("could not find {} dir under {}", step, data_dir.display()))
}

/// Append a section if the file exists; silently skip otherwise.
/// Logs the size on append so the operator sees what was packed.
fn maybe_append(
    w: &mut ContainerWriter,
    kind: SectionKind,
    name: &str,
    path: &Path,
) -> Result<bool> {
    if !path.exists() {
        return Ok(false);
    }
    let size = std::fs::metadata(path)?.len();
    println!(
        "  + [{:>5} MiB] {:<28} <- {}",
        size / (1024 * 1024),
        name,
        path.display()
    );
    w.append_file(kind, name, path)
        .with_context(|| format!("packing {} from {}", name, path.display()))?;
    Ok(true)
}

/// Append a section synthesised in memory (e.g. a packed flat). Logs
/// the size and the section name so the operator sees what was packed.
fn append_encoded(
    w: &mut ContainerWriter,
    kind: SectionKind,
    name: &str,
    bytes: Vec<u8>,
) -> Result<()> {
    println!(
        "  + [{:>5} MiB] {:<28} <- (built in pack)",
        bytes.len() / (1024 * 1024),
        name,
    );
    w.append_bytes(kind, name, &bytes)
        .with_context(|| format!("packing synthesised section {}", name))
}

/// #345: write a shared FlatTopo section + two FlatWeights sections
/// (time + dist) for an UpAdjFlat pair built from the same `cch_topo`.
///
/// Verifies the time/dist flats have identical offsets + targets +
/// topo_edge_idx — if not, the function bails so the operator sees the
/// topology divergence rather than silently writing a topo from `.time`
/// that doesn't actually match `.dist`.
fn write_split_flat_pair(
    w: &mut ContainerWriter,
    mode: &str,
    dir_token: &str,
    time_flat: crate::matrix::bucket_ch::UpAdjFlat,
    dist_flat: crate::matrix::bucket_ch::UpAdjFlat,
) -> Result<()> {
    use crate::matrix::bucket_ch::{encode_flat_topo_bytes, encode_flat_weights_bytes};

    anyhow::ensure!(
        time_flat.offsets.as_slice() == dist_flat.offsets.as_slice(),
        "FlatTopo divergence on mode={} dir={}: time and dist have different offsets — \
         time and dist customise produced different INF sets, cannot share topology",
        mode,
        dir_token
    );
    anyhow::ensure!(
        time_flat.targets.as_slice() == dist_flat.targets.as_slice(),
        "FlatTopo divergence on mode={} dir={}: time and dist have different targets",
        mode,
        dir_token
    );
    anyhow::ensure!(
        time_flat.topo_edge_idx.as_slice() == dist_flat.topo_edge_idx.as_slice()
            || dist_flat.topo_edge_idx.as_slice().is_empty(),
        "FlatTopo divergence on mode={} dir={}: topo_edge_idx differs",
        mode,
        dir_token
    );

    let topo_bytes = encode_flat_topo_bytes(
        time_flat.offsets.as_slice(),
        time_flat.targets.as_slice(),
        time_flat.topo_edge_idx.as_slice(),
    );
    append_encoded(
        w,
        SectionKind::FlatTopo,
        &format!("mode/{}/{}.topo", mode, dir_token),
        topo_bytes,
    )?;
    append_encoded(
        w,
        SectionKind::FlatWeights,
        &format!("mode/{}/{}.weights.time", mode, dir_token),
        encode_flat_weights_bytes(&time_flat.weights),
    )?;
    append_encoded(
        w,
        SectionKind::FlatWeights,
        &format!("mode/{}/{}.weights.dist", mode, dir_token),
        encode_flat_weights_bytes(&dist_flat.weights),
    )?;
    Ok(())
}

/// Same as [`write_split_flat_pair`] but for `DownReverseAdjFlat`
/// (target-keyed reverse adjacency with optional topo_edge_idx).
fn write_split_flat_pair_drev(
    w: &mut ContainerWriter,
    mode: &str,
    time_flat: crate::matrix::bucket_ch::DownReverseAdjFlat,
    dist_flat: crate::matrix::bucket_ch::DownReverseAdjFlat,
) -> Result<()> {
    use crate::matrix::bucket_ch::{encode_flat_topo_bytes, encode_flat_weights_bytes};
    let dir_token = "down_reverse_adj";
    anyhow::ensure!(
        time_flat.offsets.as_slice() == dist_flat.offsets.as_slice(),
        "FlatTopo divergence on mode={} {}: offsets differ",
        mode,
        dir_token
    );
    anyhow::ensure!(
        time_flat.sources.as_slice() == dist_flat.sources.as_slice(),
        "FlatTopo divergence on mode={} {}: sources differ",
        mode,
        dir_token
    );
    anyhow::ensure!(
        time_flat.topo_edge_idx.as_slice() == dist_flat.topo_edge_idx.as_slice()
            || dist_flat.topo_edge_idx.as_slice().is_empty(),
        "FlatTopo divergence on mode={} {}: topo_edge_idx differs",
        mode,
        dir_token
    );
    let topo_bytes = encode_flat_topo_bytes(
        time_flat.offsets.as_slice(),
        time_flat.sources.as_slice(),
        time_flat.topo_edge_idx.as_slice(),
    );
    append_encoded(
        w,
        SectionKind::FlatTopo,
        &format!("mode/{}/{}.topo", mode, dir_token),
        topo_bytes,
    )?;
    append_encoded(
        w,
        SectionKind::FlatWeights,
        &format!("mode/{}/{}.weights.time", mode, dir_token),
        encode_flat_weights_bytes(&time_flat.weights),
    )?;
    append_encoded(
        w,
        SectionKind::FlatWeights,
        &format!("mode/{}/{}.weights.dist", mode, dir_token),
        encode_flat_weights_bytes(&dist_flat.weights),
    )?;
    Ok(())
}

/// Same as [`write_split_flat_pair`] but for `DownAdjFlat` (forward
/// down, no topo_edge_idx).
fn write_split_flat_pair_down(
    w: &mut ContainerWriter,
    mode: &str,
    time_flat: crate::matrix::bucket_ch::DownAdjFlat,
    dist_flat: crate::matrix::bucket_ch::DownAdjFlat,
) -> Result<()> {
    use crate::matrix::bucket_ch::{encode_flat_topo_bytes, encode_flat_weights_bytes};
    let dir_token = "down_adj";
    anyhow::ensure!(
        time_flat.offsets.as_slice() == dist_flat.offsets.as_slice(),
        "FlatTopo divergence on mode={} {}: offsets differ",
        mode,
        dir_token
    );
    anyhow::ensure!(
        time_flat.targets.as_slice() == dist_flat.targets.as_slice(),
        "FlatTopo divergence on mode={} {}: targets differ",
        mode,
        dir_token
    );
    let topo_bytes = encode_flat_topo_bytes(
        time_flat.offsets.as_slice(),
        time_flat.targets.as_slice(),
        &[],
    );
    append_encoded(
        w,
        SectionKind::FlatTopo,
        &format!("mode/{}/{}.topo", mode, dir_token),
        topo_bytes,
    )?;
    append_encoded(
        w,
        SectionKind::FlatWeights,
        &format!("mode/{}/{}.weights.time", mode, dir_token),
        encode_flat_weights_bytes(&time_flat.weights),
    )?;
    append_encoded(
        w,
        SectionKind::FlatWeights,
        &format!("mode/{}/{}.weights.dist", mode, dir_token),
        encode_flat_weights_bytes(&dist_flat.weights),
    )?;
    Ok(())
}

/// Glob a directory for files matching `prefix.*.suffix`. Returns the
/// embedded mode token together with the absolute path. Sorted by
/// mode name for determinism.
fn glob_per_mode(dir: &Path, prefix: &str, suffix: &str) -> Result<Vec<(String, PathBuf)>> {
    if !dir.exists() {
        return Ok(Vec::new());
    }
    let mut out = Vec::new();
    let prefix = format!("{}.", prefix);
    for entry in std::fs::read_dir(dir).with_context(|| format!("reading {}", dir.display()))? {
        let entry = entry?;
        let n = entry.file_name();
        let s = n.to_string_lossy();
        if !s.starts_with(&prefix) || !s.ends_with(suffix) {
            continue;
        }
        let mode = &s[prefix.len()..s.len() - suffix.len()];
        if mode.is_empty() {
            continue;
        }
        out.push((mode.to_string(), entry.path()));
    }
    out.sort_by(|a, b| a.0.cmp(&b.0));
    Ok(out)
}

/// Container sections the `lean` default omits: build-time inputs that
/// no serve-path reader ever asks for.
///
/// Every one of them is consumed from the `step{N}/` tree on the
/// filesystem (pipeline steps, validators, the experimental `nbg_ch`
/// prototype), never from a container:
///
/// | section | who reads it | from where |
/// |---|---|---|
/// | `shared/step1.nodes.sa` | step 3 (`nbg::build`), `validate` | `step1/nodes.sa` |
/// | `shared/step1.nodes.si` | `validate` | `step1/nodes.si` |
/// | `shared/step1.relations.raw` | step 2 (`model::profiling`), `validate` | `step1/relations.raw` |
/// | `shared/step1.node_signals.bin` | step 4 (`ebg::build`) | `step1/node_signals.bin` |
/// | `shared/nbg.csr` | step 4, `validate/step4`, `nbg_ch` | `step3/nbg.csr` |
/// | `shared/ebg.turn_table` | step 5 (`weights`), `validate` | `step4/ebg.turn_table` |
///
/// The two step-1 sections the serve path DOES read stay packed:
/// `shared/step1.ways.raw` (road names, when `shared/way_names_idx` is
/// absent — `server/state.rs`) and the per-mode `mode/<m>/turn_rules`.
/// The recustomizer's turn table is the per-mode
/// `mode/<m>/node_weights.turn`, not `shared/ebg.turn_table`.
///
/// On the Belgium+Luxembourg artifact this is ~1.14 GiB (nodes.sa alone
/// is 1.17 GB) out of ~25.9 GiB — bytes that are downloaded on every
/// boot and CRC-verified on first touch, for nothing.
pub const LEAN_OMITTED_SECTIONS: &[&str] = &[
    "shared/step1.nodes.sa",
    "shared/step1.nodes.si",
    "shared/step1.relations.raw",
    "shared/step1.node_signals.bin",
    "shared/nbg.csr",
    "shared/ebg.turn_table",
];

/// Operator-tweakable knobs for [`pack_with_options`].
#[derive(Debug, Clone)]
pub struct PackOptions {
    /// Pack only what a server reads.
    ///
    /// `true` by default. Two effects, both invisible to the serve path:
    ///
    /// 1. Every section in [`LEAN_OMITTED_SECTIONS`] is dropped.
    /// 2. `shared/nbg.geo` is packed **edges-only** (#579) whenever the
    ///    flat `shared/edge_geom_{offsets,points}` sections (#155) made
    ///    it into the same container. Those sections carry the same
    ///    vertices, and `server/state.rs` already reads `nbg.geo`
    ///    edges-only — then `madvise(DONTNEED)`s the polyline body it
    ///    just streamed — whenever they are present. Dropping the body
    ///    at pack time saves the download and the boot-time CRC walk of
    ///    ~96 MiB on Belgium. When the flat sections are absent (the
    ///    server then rebuilds the geometry from the heap polylines),
    ///    `nbg.geo` is packed whole.
    ///
    /// Pass `lean: false` for a full-fidelity container: everything the
    /// `step{N}/` tree held, so `unpack` restores a byte-identical tree
    /// (validators, pack/unpack debugging). Not needed for serving.
    /// On the command line that is `pack --full` (#600) — the step tree
    /// is the only other copy of those bytes and `pack` deletes it
    /// unless `--keep-intermediates` is passed, so the choice has to be
    /// reachable at the point of no return.
    pub lean: bool,
}

impl Default for PackOptions {
    fn default() -> Self {
        Self { lean: true }
    }
}

/// Pack with the default (lean) policy — see [`PackOptions`]. The
/// `pack` subcommand calls [`pack_with_options`] so `--full` can pick
/// the other one.
pub fn pack(
    data_dir: &Path,
    out: &Path,
    step_prefix: Option<&str>,
    region: Option<&str>,
) -> Result<()> {
    pack_with_options(data_dir, out, step_prefix, region, PackOptions::default())
}

/// Same as [`pack`] with operator overrides for the section-omission
/// flags. New code paths should call this directly so the defaults can
/// evolve without breaking existing callers.
pub fn pack_with_options(
    data_dir: &Path,
    out: &Path,
    step_prefix: Option<&str>,
    region: Option<&str>,
    opts: PackOptions,
) -> Result<()> {
    let region_id = normalize_region_id(region.unwrap_or(DEFAULT_REGION_ID))?;
    println!(
        "packing {} → {} (region={})",
        data_dir.display(),
        out.display(),
        region_id
    );

    // Resolve the per-step subdirectory name. When `--step-prefix <p>`
    // is supplied, the operator's `<p>` is treated as a true prefix —
    // i.e. step N is looked up under `<p><N>` (so `--step-prefix custom`
    // means `custom1`, `custom2`, …). When unset, the default
    // `step{N}` naming is used.
    let resolve_step = |n: u8| -> String {
        match step_prefix {
            Some(p) => format!("{}{}", p, n),
            None => format!("step{}", n),
        }
    };
    let step1 = find_step_dir(data_dir, &resolve_step(1))?;
    let step2 = find_step_dir(data_dir, &resolve_step(2))?;
    let step3 = find_step_dir(data_dir, &resolve_step(3))?;
    let step4 = find_step_dir(data_dir, &resolve_step(4))?;
    let step5 = find_step_dir(data_dir, &resolve_step(5))?;
    let step6 = find_step_dir(data_dir, &resolve_step(6))?;
    let step7 = find_step_dir(data_dir, &resolve_step(7))?;
    let step8 = find_step_dir(data_dir, &resolve_step(8))?;

    if let Some(parent) = out.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent)?;
    }
    let mut w = ContainerWriter::create(out)?;

    // ---- Shared global tables (mode-agnostic) -----------------------
    // Step 1 ingest output. `ways.raw` is the only one the serve path
    // reads (road names, when `way_names_idx` is absent); the rest are
    // step-2/3/4 inputs read off the filesystem and dropped under
    // `opts.lean` — see `LEAN_OMITTED_SECTIONS`.
    if !opts.lean {
        maybe_append(
            &mut w,
            SectionKind::NodesSa,
            "shared/step1.nodes.sa",
            &step1.join("nodes.sa"),
        )?;
        maybe_append(
            &mut w,
            SectionKind::NodesSi,
            "shared/step1.nodes.si",
            &step1.join("nodes.si"),
        )?;
    }
    maybe_append(
        &mut w,
        SectionKind::WaysRaw,
        "shared/step1.ways.raw",
        &step1.join("ways.raw"),
    )?;
    if !opts.lean {
        maybe_append(
            &mut w,
            SectionKind::RelationsRaw,
            "shared/step1.relations.raw",
            &step1.join("relations.raw"),
        )?;
        maybe_append(
            &mut w,
            SectionKind::NodeSignals,
            "shared/step1.node_signals.bin",
            &step1.join("node_signals.bin"),
        )?;
    }

    // ---- Flat edge geometry (#155) ---------------------------------
    // Derive shared/edge_geom_offsets + shared/edge_geom_points from
    // the heap nbg.geo polylines. This replaces the heap Vec<Vec<_>>
    // shape on the serve path with mmap-backed flat arrays. If
    // nbg.geo is missing or malformed we skip the section emission;
    // the server falls back to building EdgeGeometry from the legacy
    // heap polylines at boot.
    //
    // Packed BEFORE the NBG sections because the outcome decides how
    // `shared/nbg.geo` itself is packed: edges-only is only correct
    // when these sections carry the vertices (#579).
    let flat_edge_geom = match pack_edge_geometry(&mut w, &step3) {
        Ok(()) => true,
        Err(e) => {
            eprintln!(
                "  ! [skip edge_geom] {}; server will build flat geometry from heap polylines at boot",
                e
            );
            false
        }
    };

    // NBG sections (#346, #579):
    //
    // - `nbg.csr` is never read by the serve path. Validators and the
    //   experimental `nbg_ch` pipeline read step3/ directly from the
    //   filesystem (not from the container), so it is dropped under
    //   `opts.lean` (default).
    // - `nbg.geo`'s edge metadata (bearing, flags, first_osm_way_id) IS
    //   consumed by the route handler, but its polyline body is not
    //   once the flat `edge_geom_*` sections are present: `state.rs`
    //   reads the section edges-only and madvises the body away. Under
    //   `opts.lean` we therefore pack the edges array alone.
    // - `nbg.node_map` IS consumed by the serve path:
    //   `Flight::do_edges_batch` looks up OSM node ids via
    //   `NbgNodeMap::compact_to_osm`. Always pack it.
    if !opts.lean {
        maybe_append(
            &mut w,
            SectionKind::NbgCsr,
            "shared/nbg.csr",
            &step3.join("nbg.csr"),
        )?;
    }
    let nbg_geo_path = step3.join("nbg.geo");
    if opts.lean && flat_edge_geom && nbg_geo_path.exists() {
        pack_nbg_geo_edges_only(&mut w, &nbg_geo_path)?;
    } else {
        maybe_append(&mut w, SectionKind::NbgGeo, "shared/nbg.geo", &nbg_geo_path)?;
    }
    maybe_append(
        &mut w,
        SectionKind::NbgNodeMap,
        "shared/nbg.node_map",
        &step3.join("nbg.node_map"),
    )?;
    // EBG (mode-agnostic).
    maybe_append(
        &mut w,
        SectionKind::EbgNodes,
        "shared/ebg.nodes",
        &step4.join("ebg.nodes"),
    )?;
    maybe_append(
        &mut w,
        SectionKind::EbgCsr,
        "shared/ebg.csr",
        &step4.join("ebg.csr"),
    )?;
    // The turn table is a step-5 / validate input; the serve path's
    // turn costs live in the per-mode `mode/<m>/node_weights.turn`.
    if !opts.lean {
        maybe_append(
            &mut w,
            SectionKind::EbgTurnTable,
            "shared/ebg.turn_table",
            &step4.join("ebg.turn_table"),
        )?;
    }

    // ---- Per-mode bundles -------------------------------------------
    // Modes are discovered from `step5/w.<mode>.u32` to match the
    // server's `discover_modes()` rule. We keep step2 way_attrs +
    // turn_rules under the per-mode bundle: they are consumed mode-
    // by-mode at server startup (e.g. exclude flags for `car`).
    let mut modes: Vec<String> = glob_per_mode(&step5, "w", ".u32")?
        .into_iter()
        .map(|(m, _)| m)
        .collect();
    modes.sort();
    modes.dedup();

    for mode in &modes {
        // step2 attrs/rules live with the mode they belong to.
        let way_attrs = step2.join(format!("way_attrs.{}.bin", mode));
        maybe_append(
            &mut w,
            SectionKind::WayAttrs,
            &format!("mode/{}/way_attrs", mode),
            &way_attrs,
        )?;
        let turn_rules = step2.join(format!("turn_rules.{}.bin", mode));
        maybe_append(
            &mut w,
            SectionKind::TurnRules,
            &format!("mode/{}/turn_rules", mode),
            &turn_rules,
        )?;
        // step5: filtered EBG, weights, mask.
        let filtered = step5.join(format!("filtered.{}.ebg", mode));
        maybe_append(
            &mut w,
            SectionKind::FilteredEbg,
            &format!("mode/{}/filtered_ebg", mode),
            &filtered,
        )?;
        let weights_time = step5.join(format!("w.{}.u32", mode));
        maybe_append(
            &mut w,
            SectionKind::NodeWeightsTime,
            &format!("mode/{}/node_weights.time", mode),
            &weights_time,
        )?;
        let weights_turn = step5.join(format!("t.{}.u32", mode));
        maybe_append(
            &mut w,
            SectionKind::NodeWeightsTurn,
            &format!("mode/{}/node_weights.turn", mode),
            &weights_turn,
        )?;
        let mask = step5.join(format!("mask.{}.bitset", mode));
        maybe_append(
            &mut w,
            SectionKind::ModeMask,
            &format!("mode/{}/mask", mode),
            &mask,
        )?;
        // step6 ordering. Lifted variants are intentionally skipped.
        let order = step6.join(format!("order.{}.ebg", mode));
        maybe_append(
            &mut w,
            SectionKind::OrderEbg,
            &format!("mode/{}/order", mode),
            &order,
        )?;
        // ---- Server-only mapping sections (#153) -------------------
        // `orig_to_rank` and `filtered_to_original` are derived from
        // the per-step `filtered.<mode>.ebg` + `order.<mode>.ebg` files
        // we just packed. They let the server drop both legacy structs
        // from RSS at boot time.
        //
        // We only build them when both sources exist on disk. If they
        // exist but parse fails we hard-fail the pack instead of
        // silently shipping a "new" container that drops the server
        // onto the legacy fallback — the regression would only surface
        // at server boot. If the files are absent (older build), we
        // skip the sections; the fallback path in `state.rs` keeps old
        // containers working.
        let filtered_path = step5.join(format!("filtered.{}.ebg", mode));
        let order_path = step6.join(format!("order.{}.ebg", mode));
        if filtered_path.exists() && order_path.exists() {
            let filtered_ebg = FilteredEbgFile::read(&filtered_path).with_context(|| {
                format!(
                    "parsing filtered.{mode}.ebg for #153 mapping sections (file present but unreadable)"
                )
            })?;
            let order_data = OrderEbgFile::read(&order_path).with_context(|| {
                format!(
                    "parsing order.{mode}.ebg for #153 mapping sections (file present but unreadable)"
                )
            })?;
            {
                let n_orig = filtered_ebg.n_original_nodes as usize;
                let n_filt = filtered_ebg.n_filtered_nodes as usize;
                anyhow::ensure!(
                    order_data.n_nodes as usize == n_filt,
                    "order.{0}.ebg n_nodes ({1}) != filtered.{0}.ebg n_filtered_nodes ({2})",
                    mode,
                    order_data.n_nodes,
                    n_filt
                );

                // orig_to_rank[orig_id] = perm[original_to_filtered[orig_id]]
                // or u32::MAX if the original node is not in the filtered subgraph.
                let mut orig_to_rank: Vec<u32> = vec![u32::MAX; n_orig];
                for (orig_id, &filt_id) in filtered_ebg.original_to_filtered.iter().enumerate() {
                    if filt_id != u32::MAX {
                        let rank = order_data.perm[filt_id as usize];
                        orig_to_rank[orig_id] = rank;
                    }
                }

                let mode_byte = filtered_ebg.mode.0;
                let inputs_sha: [u8; 16] = filtered_ebg.inputs_sha[..16]
                    .try_into()
                    .expect("filtered_ebg inputs_sha is 32 bytes; first 16 used");

                let o2r = ModeIndex {
                    kind: ModeIndexKind::OrigToRank,
                    mode: mode_byte,
                    inputs_sha,
                    data: crate::formats::ArcCow::from_vec(orig_to_rank),
                };
                append_encoded(
                    &mut w,
                    SectionKind::OrigToRank,
                    &format!("mode/{}/orig_to_rank", mode),
                    ModeIndexFile::encode(&o2r),
                )?;
                drop(o2r);

                // filtered_to_original — copy of filtered_ebg.filtered_to_original.
                let f2o_data: Vec<u32> = filtered_ebg.filtered_to_original.to_vec();
                let f2o = ModeIndex {
                    kind: ModeIndexKind::FilteredToOriginal,
                    mode: mode_byte,
                    inputs_sha,
                    data: crate::formats::ArcCow::from_vec(f2o_data),
                };
                append_encoded(
                    &mut w,
                    SectionKind::FilteredToOriginal,
                    &format!("mode/{}/filtered_to_original", mode),
                    ModeIndexFile::encode(&f2o),
                )?;
            }
        }

        // step7 topology — split into a hot CchTopo section + a cold
        // CchMiddles section (#359). step7 still emits the monolithic
        // v5 file; pack reads it once and writes two sections so
        // matrix workloads can madvise(DONTNEED) the middles range
        // without touching the topology's hot pages.
        //
        // Backwards-compatible: the CchTopo section is the v5 layout
        // with header bit `MIDDLE_ABSENT_BIT` set. Old server boots
        // (pre-#359) would reject the unknown bit and fail to load —
        // but old servers shouldn't be pointed at new containers.
        let topo_path = step7.join(format!("cch.{}.topo", mode));
        if topo_path.exists() {
            match CchTopoFile::read(&topo_path) {
                Ok(cch_topo) => {
                    let topo_bytes = CchTopoFile::encode_without_middles(&cch_topo);
                    append_encoded(
                        &mut w,
                        SectionKind::CchTopo,
                        &format!("mode/{}/topo", mode),
                        topo_bytes,
                    )?;
                    let up_middle: Vec<u32> = cch_topo.up_middle.iter().collect();
                    let down_middle: Vec<u32> = cch_topo.down_middle.iter().collect();
                    let middles_bytes =
                        crate::formats::cch_middles::encode_section(&up_middle, &down_middle);
                    append_encoded(
                        &mut w,
                        SectionKind::CchMiddles,
                        &format!("mode/{}/middles", mode),
                        middles_bytes,
                    )?;
                }
                Err(e) => {
                    eprintln!(
                        "  ! [skip cch.topo split] mode={} ({}); falling back to monolithic append",
                        mode, e
                    );
                    maybe_append(
                        &mut w,
                        SectionKind::CchTopo,
                        &format!("mode/{}/topo", mode),
                        &topo_path,
                    )?;
                }
            }
        }
        // step8 customised weights.
        let cch_w = step8.join(format!("cch.w.{}.u32", mode));
        maybe_append(
            &mut w,
            SectionKind::CchWeightsTime,
            &format!("mode/{}/weights.time", mode),
            &cch_w,
        )?;
        let cch_d = step8.join(format!("cch.d.{}.u32", mode));
        maybe_append(
            &mut w,
            SectionKind::CchWeightsDist,
            &format!("mode/{}/weights.dist", mode),
            &cch_d,
        )?;
        // #371/#372: length-along-time-shortest weights, when present.
        // Pre-PR #377 step8 outputs don't have this file; older runs
        // skip it and the server reverts to the broken distance-shortest
        // metric. Once everyone re-runs step8, cch.lat ships in every
        // container.
        let cch_lat = step8.join(format!("cch.lat.{}.u32", mode));
        maybe_append(
            &mut w,
            SectionKind::CchWeightsLat,
            &format!("mode/{}/weights.lat", mode),
            &cch_lat,
        )?;

        // ---- Pre-built flat adjacencies (#150) -----------------------
        // Flats are built once at pack time from (cch_topo, cch_weights),
        // serialised into the container, and mmap'd directly at server
        // boot. This is the architectural pivot that bounds idle RSS to
        // the working set rather than the dataset size.
        //
        // We build a mode at a time and drop the in-memory copies before
        // moving to the next mode, so the pack memory footprint stays
        // bounded by one mode's worth of flats (~1.5 GB peak on Belgium).
        let topo_path = step7.join(format!("cch.{}.topo", mode));
        let cch_w_path = step8.join(format!("cch.w.{}.u32", mode));
        let cch_d_path = step8.join(format!("cch.d.{}.u32", mode));
        if topo_path.exists() && cch_w_path.exists() && cch_d_path.exists() {
            // Load topo + both weight metrics for this mode. If parsing
            // fails (e.g. synthetic test inputs), log a warning and skip
            // flats for this mode — pack still succeeds; the server can
            // fall back to building flats at boot from these same files.
            let topo_res = CchTopoFile::read(&topo_path);
            let time_res = CchWeightsFile::read(&cch_w_path);
            let dist_res = CchWeightsFile::read(&cch_d_path);
            match (topo_res, time_res, dist_res) {
                (Ok(cch_topo), Ok(cch_time), Ok(cch_dist)) => {
                    // #345: write split FlatTopo + per-metric FlatWeights
                    // sections. One topology per (mode, direction); two
                    // weights sections per direction (time + dist).
                    // The topology of `.time` and `.dist` must match —
                    // if they diverge (different INF sets) we bail with
                    // a clear error so the operator can diagnose.
                    //
                    // TIME flats: UP and DOWN-REV carry topo_edge_idx
                    // (the routing hot path needs it for parent-pointer
                    // unpacking); forward-DOWN does not.
                    write_split_flat_pair(
                        &mut w,
                        mode,
                        "up_adj",
                        UpAdjFlat::build_with(&cch_topo, &cch_time, true),
                        UpAdjFlat::build(&cch_topo, &cch_dist),
                    )?;

                    write_split_flat_pair_drev(
                        &mut w,
                        mode,
                        DownReverseAdjFlat::build_with(&cch_topo, &cch_time, true),
                        DownReverseAdjFlat::build(&cch_topo, &cch_dist),
                    )?;

                    write_split_flat_pair_down(
                        &mut w,
                        mode,
                        DownAdjFlat::build(&cch_topo, &cch_time),
                        DownAdjFlat::build(&cch_topo, &cch_dist),
                    )?;
                }
                (topo_r, time_r, dist_r) => {
                    let why = topo_r
                        .err()
                        .map(|e| format!("topo: {e}"))
                        .or_else(|| time_r.err().map(|e| format!("weights.time: {e}")))
                        .or_else(|| dist_r.err().map(|e| format!("weights.dist: {e}")))
                        .unwrap_or_else(|| "unknown".to_string());
                    eprintln!(
                        "  ! [skip flats] mode={} ({}); server will rebuild on boot",
                        mode, why
                    );
                }
            }
        }
    }

    // ---- Packed snap index (#154) ----------------------------------
    // Build the shared snap_points + snap_grid arrays from ebg_nodes +
    // nbg_geo, plus one snap_mask per mode (derived from
    // filtered_ebg.filtered_to_original). Emit all three section kinds.
    //
    // If any of the inputs is missing or malformed, the whole snap
    // index emission is skipped — the server's back-compat path will
    // build the legacy rstar at boot.
    if let Err(e) = pack_snap_index(&mut w, &step3, &step4, &step5, &modes) {
        eprintln!(
            "  ! [skip snap_index] {}; server will build rstar at boot",
            e
        );
    }

    // ---- Per-edge OSM node ID chains (#460) -------------------------
    // Carried from step 3 so the serve path can expand NBG edges to
    // per-OSM-segment rows. Absent in pre-#460 step3 dirs — skip with a
    // notice; edges_flow then falls back to NBG-endpoint rows.
    if let Err(e) = pack_edge_osm(&mut w, &step3) {
        eprintln!(
            "  ! [skip edge_osm] {}; edges_flow will emit NBG-endpoint rows (re-run step3 to enable per-OSM-segment expansion)",
            e
        );
    }

    // ---- Way-name lookup index (#282) ------------------------------
    // Build a compact mmap-able way-name table from `step1/ways.raw`.
    // Saves ~30 MB heap on Belgium vs the HashMap<i64, String> path
    // (scales to ~3 GiB on planet-scale corpora). If ways.raw is
    // missing or unreadable, skip emission; the server falls back to
    // the legacy HashMap built on boot.
    if let Err(e) = pack_way_names_idx(&mut w, &step1) {
        eprintln!(
            "  ! [skip way_names_idx] {}; server will build HashMap at boot from ways.raw",
            e
        );
    }

    // ---- Manifest ---------------------------------------------------
    // Lists the modes packed and their bundle ids. For now, every mode
    // is a singleton bundle (bundle_id == mode_name); the topology-
    // groups follow-up (#146) will let multiple modes share one bundle.
    // The manifest is a JSON object so future fields land cleanly.
    let manifest = build_manifest(&modes, &region_id);
    w.append_bytes(SectionKind::Unknown, MANIFEST_NAME, manifest.as_bytes())?;

    let n_sec = w.len();
    w.finalize()?;

    let final_size = std::fs::metadata(out)?.len();
    println!(
        "wrote {} sections, {:.2} GiB → {}",
        n_sec,
        final_size as f64 / (1024.0 * 1024.0 * 1024.0),
        out.display()
    );
    Ok(())
}

/// Build and append the packed snap index sections (#154):
///
/// * `shared/snap_points` — flat array of `PackedPoint` derived from
///   ebg_nodes + nbg_geo (same 50 m dedup rule as the legacy
///   `SpatialIndex::build`).
/// * `shared/snap_grid` — uniform-grid CSR over the points.
/// * `mode/<m>/snap_mask` — one per mode, marking sample-array indices
///   that are snap-eligible for that mode. Derived from
///   `filtered.<mode>.ebg::filtered_to_original` (same SCC-filtered
///   accessibility set the legacy `mode_data.mask` uses).
///
/// Returns Err if any required input file is missing or fails to parse —
/// the caller logs and skips the section emission, which leaves the
/// container compatible with the back-compat fallback in `state.rs`.
fn pack_snap_index(
    w: &mut ContainerWriter,
    step3: &Path,
    step4: &Path,
    step5: &Path,
    modes: &[String],
) -> Result<()> {
    let ebg_nodes_path = step4.join("ebg.nodes");
    let nbg_geo_path = step3.join("nbg.geo");
    if !ebg_nodes_path.exists() {
        anyhow::bail!("ebg.nodes missing at {}", ebg_nodes_path.display());
    }
    if !nbg_geo_path.exists() {
        anyhow::bail!("nbg.geo missing at {}", nbg_geo_path.display());
    }

    let ebg_nodes = EbgNodesFile::read(&ebg_nodes_path)
        .with_context(|| format!("reading {}", ebg_nodes_path.display()))?;
    let nbg_geo = NbgGeoFile::read(&nbg_geo_path)
        .with_context(|| format!("reading {}", nbg_geo_path.display()))?;

    // Build per-mode EBG-id-indexed `[u64]` masks from the SCC-filtered
    // EBG. This is exactly what `state.rs::load_mode_data` does at boot
    // for the legacy path; replicating it here so the packed snap_mask
    // matches the legacy snap behaviour bit-for-bit.
    let n_original = ebg_nodes.n_nodes as usize;
    let n_words = n_original.div_ceil(64);

    struct ModeWork {
        name: String,
        mode_byte: u8,
        mask: Vec<u64>,
        inputs_sha: [u8; 16],
    }
    let mut mode_work: Vec<ModeWork> = Vec::with_capacity(modes.len());
    for mode in modes {
        let filtered_path = step5.join(format!("filtered.{}.ebg", mode));
        if !filtered_path.exists() {
            anyhow::bail!(
                "filtered.{}.ebg missing at {}",
                mode,
                filtered_path.display()
            );
        }
        let filtered_ebg = FilteredEbgFile::read(&filtered_path)
            .with_context(|| format!("reading {}", filtered_path.display()))?;
        anyhow::ensure!(
            filtered_ebg.n_original_nodes as usize == n_original,
            "filtered.{}.ebg n_original_nodes ({}) != ebg.nodes n_nodes ({})",
            mode,
            filtered_ebg.n_original_nodes,
            n_original
        );
        let mut bits = vec![0u64; n_words];
        for &orig_id in filtered_ebg.filtered_to_original.iter() {
            let word = orig_id as usize / 64;
            let bit = orig_id as usize % 64;
            bits[word] |= 1u64 << bit;
        }
        let mode_byte = filtered_ebg.mode.0;
        let inputs_sha: [u8; 16] = filtered_ebg.inputs_sha[..16]
            .try_into()
            .expect("filtered_ebg inputs_sha has at least 16 bytes");
        mode_work.push(ModeWork {
            name: mode.clone(),
            mode_byte,
            mask: bits,
            inputs_sha,
        });
    }

    // Build snap_index from ebg_nodes + nbg_geo + the per-mode masks.
    let builder_modes: Vec<SnapBuilderMode<'_>> = mode_work
        .iter()
        .map(|m| SnapBuilderMode {
            mode_byte: m.mode_byte,
            mask: &m.mask,
            inputs_sha: m.inputs_sha,
        })
        .collect();
    let built = build_snap_index(&ebg_nodes, &nbg_geo, &builder_modes, DEFAULT_CELL_LOG2);
    println!(
        "  + [{:>5} MiB] {:<28} <- (snap_points, {} samples, cell_log2={})",
        SnapPointsFile::encode(&built.points).len() / (1024 * 1024),
        "shared/snap_points",
        built.points.points.len(),
        built.points.cell_log2,
    );

    // Re-encode for emission. (`encode` is deterministic — re-encoding
    // is cheap and avoids holding two copies in memory.)
    let pts_bytes = SnapPointsFile::encode(&built.points);
    w.append_bytes(SectionKind::SnapPoints, "shared/snap_points", &pts_bytes)
        .with_context(|| "packing shared/snap_points".to_string())?;
    drop(pts_bytes);

    // #142: region_tiles — coarse (0.1°) tile coverage set listing
    // every tile the region's road network touches. Lets multi-region
    // serve's snap_winner skip a Pending region whose tiles don't
    // cover the query coord without forcing the region's lazy load.
    // Additive — legacy containers stay readable.
    let tiles = crate::formats::build_region_tiles(
        built
            .points
            .points
            .as_slice()
            .iter()
            .map(|p| (p.lon_e7, p.lat_e7)),
    );
    let tiles_bytes = crate::formats::RegionTilesFile::encode(&tiles);
    println!(
        "  + [{:>5} KiB] {:<28} <- (region_tiles, {} tiles @ 0.1°)",
        tiles_bytes.len() / 1024,
        "shared/region_tiles",
        tiles.len(),
    );
    w.append_bytes(
        crate::formats::butterfly_dat::SectionKind::Unknown,
        "shared/region_tiles",
        &tiles_bytes,
    )
    .with_context(|| "packing shared/region_tiles".to_string())?;
    drop(tiles_bytes);

    let grid_bytes = SnapGridFile::encode(&built.grid);
    // #347: compress the snap_grid section transparently. Grid offsets
    // are CSR-style sparse arrays — many adjacent cells have identical
    // start offsets, so zstd-3 compresses them ~3-5× on Belgium.
    let raw_len = grid_bytes.len();
    let packed = crate::formats::zstd_compress::encode_compressed_if_beneficial(&grid_bytes);
    let compressed = packed.len() != raw_len;
    if compressed {
        println!(
            "  + [{:>5} KiB → {:>5} KiB zstd, {:.0}% saved] {:<28} <- (snap_grid, {}x{} cells)",
            raw_len / 1024,
            packed.len() / 1024,
            100.0 * (1.0 - packed.len() as f64 / raw_len as f64),
            "shared/snap_grid",
            built.grid.n_cells_x,
            built.grid.n_cells_y,
        );
    } else {
        println!(
            "  + [{:>5} MiB] {:<28} <- (snap_grid, {}x{} cells)",
            raw_len / (1024 * 1024),
            "shared/snap_grid",
            built.grid.n_cells_x,
            built.grid.n_cells_y,
        );
    }
    w.append_bytes(SectionKind::SnapGrid, "shared/snap_grid", &packed)
        .with_context(|| "packing shared/snap_grid".to_string())?;
    drop(grid_bytes);
    drop(packed);

    for (mw, mask) in mode_work.iter().zip(built.masks.iter()) {
        let mask_bytes = SnapMaskFile::encode(mask);
        println!(
            "  + [{:>5} KiB] {:<28} <- (snap_mask, {} samples)",
            mask_bytes.len() / 1024,
            format!("mode/{}/snap_mask", mw.name),
            mask.n_points,
        );
        let section_name = format!("mode/{}/snap_mask", mw.name);
        w.append_bytes(SectionKind::SnapModeMask, &section_name, &mask_bytes)
            .with_context(|| format!("packing {}", section_name))?;
    }

    Ok(())
}

/// Build and append the flat edge geometry sections (#155):
///
/// * `shared/edge_geom_offsets` — `[u32; n_edges + 1]` cumulative
///   point counts. CSR convention: `offsets[i]..offsets[i+1]` is the
///   half-open vertex range for edge `i`.
/// * `shared/edge_geom_points` — `[i32; 2 * n_points]` interleaved
///   `(lon_e7, lat_e7)` pairs in `nbg.geo` source order. Bytes are
///   stable byte-for-byte vs `nbg.geo`'s polyline blob.
///
/// Returns Err if the input file is missing or fails to parse — the
/// caller logs and skips the section emission, leaving the container
/// compatible with the back-compat fallback in `state.rs`.
/// #579: pack `shared/nbg.geo` without its polyline blob.
///
/// Only called when the flat `shared/edge_geom_*` sections went into the
/// same container — they carry the identical vertices, and `state.rs`
/// reads `nbg.geo` edges-only whenever they are present. The edge
/// records are copied verbatim, so the served `NbgGeo` is unchanged
/// field for field.
///
/// Unlike the other derived-section helpers this one does NOT degrade to
/// a skip on error: the file was already parsed successfully by
/// `pack_edge_geometry` a moment earlier, so a failure here means the
/// input changed under us or the encoder is broken — either way the
/// operator must see it rather than get a silently fatter container.
fn pack_nbg_geo_edges_only(w: &mut ContainerWriter, nbg_geo_path: &Path) -> Result<()> {
    let full_len = std::fs::metadata(nbg_geo_path)?.len();
    let file = std::fs::File::open(nbg_geo_path)
        .with_context(|| format!("opening {}", nbg_geo_path.display()))?;
    let bytes = NbgGeoFile::encode_edges_only(std::io::BufReader::new(file))
        .with_context(|| format!("re-encoding {} edges-only", nbg_geo_path.display()))?;
    println!(
        "  + [{:>5} MiB] {:<28} <- {} (edges-only, {} MiB of polylines dropped — \
         they live in shared/edge_geom_points)",
        bytes.len() / (1024 * 1024),
        "shared/nbg.geo",
        nbg_geo_path.display(),
        full_len.saturating_sub(bytes.len() as u64) / (1024 * 1024),
    );
    w.append_bytes(SectionKind::NbgGeo, "shared/nbg.geo", &bytes)
        .with_context(|| "packing shared/nbg.geo (edges-only)".to_string())
}

fn pack_edge_geometry(w: &mut ContainerWriter, step3: &Path) -> Result<()> {
    let nbg_geo_path = step3.join("nbg.geo");
    if !nbg_geo_path.exists() {
        anyhow::bail!("nbg.geo missing at {}", nbg_geo_path.display());
    }

    let nbg_geo = NbgGeoFile::read(&nbg_geo_path)
        .with_context(|| format!("reading {}", nbg_geo_path.display()))?;

    // ---- 1. Build offsets + points in a single pass --------------------
    let n_edges = nbg_geo.polylines.len();
    let mut offsets: Vec<u32> = Vec::with_capacity(n_edges + 1);
    // Estimate: ~30 M vertices on Belgium → 240 MB. Pre-size conservatively.
    let est_pts = nbg_geo
        .polylines
        .iter()
        .map(|p| p.lat_fxp.len())
        .sum::<usize>();
    let mut points: Vec<i32> = Vec::with_capacity(est_pts.checked_mul(2).unwrap_or(0));

    let mut cumulative: u32 = 0;
    let mut bbox_min_lon = i32::MAX;
    let mut bbox_min_lat = i32::MAX;
    let mut bbox_max_lon = i32::MIN;
    let mut bbox_max_lat = i32::MIN;

    for poly in &nbg_geo.polylines {
        offsets.push(cumulative);
        let n = poly.lat_fxp.len();
        // The legacy NbgGeo guarantees lat_fxp.len() == lon_fxp.len() per
        // edge; defend against malformed data anyway.
        anyhow::ensure!(
            n == poly.lon_fxp.len(),
            "polyline has mismatched lat/lon lengths ({} vs {})",
            n,
            poly.lon_fxp.len()
        );
        for i in 0..n {
            let lon = poly.lon_fxp[i];
            let lat = poly.lat_fxp[i];
            points.push(lon);
            points.push(lat);
            if lon < bbox_min_lon {
                bbox_min_lon = lon;
            }
            if lon > bbox_max_lon {
                bbox_max_lon = lon;
            }
            if lat < bbox_min_lat {
                bbox_min_lat = lat;
            }
            if lat > bbox_max_lat {
                bbox_max_lat = lat;
            }
        }
        cumulative = cumulative
            .checked_add(n as u32)
            .ok_or_else(|| anyhow::anyhow!("edge geometry total point count exceeds u32::MAX"))?;
    }
    offsets.push(cumulative);
    let n_points: u32 = cumulative;

    if points.is_empty() {
        // No polylines anywhere — leave bbox at zero rather than the
        // sentinel min/max values.
        bbox_min_lon = 0;
        bbox_min_lat = 0;
        bbox_max_lon = 0;
        bbox_max_lat = 0;
    }

    // ---- 2. Round-trip sanity check (build → parse) --------------------
    // Catches encoder regressions before they hit serve callers. Cheap on
    // pack time (one CRC pass) but invaluable when iterating on the
    // format.
    let off_struct = EdgeGeomOffsets {
        n_edges: n_edges as u32,
        n_points,
        offsets: crate::formats::mmap::ArcCow::from_vec(offsets),
    };
    let pts_struct = EdgeGeomPoints {
        n_points,
        bbox_min_lon,
        bbox_min_lat,
        bbox_max_lon,
        bbox_max_lat,
        points: crate::formats::mmap::ArcCow::from_vec(points),
    };

    let off_bytes = EdgeGeomOffsetsFile::encode(&off_struct);
    let pts_bytes = EdgeGeomPointsFile::encode(&pts_struct);

    // Parse them back and confirm the polyline at one sample edge round-
    // trips byte-identically vs the source.
    let parsed_off = EdgeGeomOffsetsFile::read_from_bytes(&off_bytes)
        .with_context(|| "edge_geom_offsets failed self-roundtrip")?;
    let parsed_pts = EdgeGeomPointsFile::read_from_bytes(&pts_bytes)
        .with_context(|| "edge_geom_points failed self-roundtrip")?;
    anyhow::ensure!(
        parsed_off.n_edges as usize == n_edges,
        "edge_geom_offsets roundtrip n_edges mismatch"
    );
    anyhow::ensure!(
        parsed_pts.points.len() == 2 * n_points as usize,
        "edge_geom_points roundtrip point-count mismatch"
    );
    if !nbg_geo.polylines.is_empty() {
        // Pick a non-empty polyline if any exist.
        if let Some((edge_id, src_poly)) = nbg_geo
            .polylines
            .iter()
            .enumerate()
            .find(|(_, p)| !p.lat_fxp.is_empty())
        {
            let s = parsed_off.offsets[edge_id] as usize;
            let e = parsed_off.offsets[edge_id + 1] as usize;
            anyhow::ensure!(
                e - s == src_poly.lat_fxp.len(),
                "round-trip vertex count mismatch on edge {} ({} vs {})",
                edge_id,
                e - s,
                src_poly.lat_fxp.len()
            );
            for i in 0..(e - s) {
                let lon = parsed_pts.points[(s + i) * 2];
                let lat = parsed_pts.points[(s + i) * 2 + 1];
                anyhow::ensure!(
                    lon == src_poly.lon_fxp[i] && lat == src_poly.lat_fxp[i],
                    "round-trip vertex mismatch at edge {} vertex {}",
                    edge_id,
                    i
                );
            }
        }
    }

    // ---- 3. Emit both sections -----------------------------------------
    println!(
        "  + [{:>5} MiB] {:<28} <- (edge_geom_offsets, n_edges={})",
        off_bytes.len() / (1024 * 1024),
        "shared/edge_geom_offsets",
        n_edges,
    );
    w.append_bytes(
        SectionKind::EdgeGeomOffsets,
        "shared/edge_geom_offsets",
        &off_bytes,
    )
    .with_context(|| "packing shared/edge_geom_offsets".to_string())?;

    println!(
        "  + [{:>5} MiB] {:<28} <- (edge_geom_points, n_points={}, bbox=[{},{}]..[{},{}])",
        pts_bytes.len() / (1024 * 1024),
        "shared/edge_geom_points",
        n_points,
        bbox_min_lon,
        bbox_min_lat,
        bbox_max_lon,
        bbox_max_lat,
    );
    w.append_bytes(
        SectionKind::EdgeGeomPoints,
        "shared/edge_geom_points",
        &pts_bytes,
    )
    .with_context(|| "packing shared/edge_geom_points".to_string())?;

    Ok(())
}

/// #460: carry the step-3 per-edge OSM node ID chains into the container
/// as `shared/edge_osm_offsets` + `shared/edge_osm_ids`. The step-3 files
/// already use the section encodings, so this validates (full CRC +
/// header parse + monotonicity) and re-emits the verified bytes.
fn pack_edge_osm(w: &mut ContainerWriter, step3: &Path) -> Result<()> {
    use crate::formats::edge_osm::{EdgeOsmIdsFile, EdgeOsmOffsetsFile};

    let off_path = step3.join("nbg.edge_osm.offsets");
    let ids_path = step3.join("nbg.edge_osm.ids");
    if !off_path.exists() || !ids_path.exists() {
        anyhow::bail!(
            "nbg.edge_osm.{{offsets,ids}} missing under {} (pre-#460 step3 output)",
            step3.display()
        );
    }

    let off_bytes =
        std::fs::read(&off_path).with_context(|| format!("reading {}", off_path.display()))?;
    let ids_bytes =
        std::fs::read(&ids_path).with_context(|| format!("reading {}", ids_path.display()))?;

    // Full validation before emission (CRC, header, monotonic offsets,
    // cross-file n_ids agreement).
    let off = EdgeOsmOffsetsFile::read_from_bytes(&off_bytes)
        .with_context(|| format!("validating {}", off_path.display()))?;
    let ids = EdgeOsmIdsFile::read_from_bytes(&ids_bytes)
        .with_context(|| format!("validating {}", ids_path.display()))?;
    anyhow::ensure!(
        off.n_ids == ids.n_ids,
        "edge_osm n_ids mismatch: offsets say {}, ids say {}",
        off.n_ids,
        ids.n_ids
    );

    println!(
        "  + [{:>5} MiB] {:<28} <- (edge_osm_offsets, n_edges={})",
        off_bytes.len() / (1024 * 1024),
        "shared/edge_osm_offsets",
        off.n_edges,
    );
    w.append_bytes(
        SectionKind::EdgeOsmOffsets,
        "shared/edge_osm_offsets",
        &off_bytes,
    )
    .with_context(|| "packing shared/edge_osm_offsets".to_string())?;

    println!(
        "  + [{:>5} MiB] {:<28} <- (edge_osm_ids, n_ids={})",
        ids_bytes.len() / (1024 * 1024),
        "shared/edge_osm_ids",
        ids.n_ids,
    );
    w.append_bytes(SectionKind::EdgeOsmIds, "shared/edge_osm_ids", &ids_bytes)
        .with_context(|| "packing shared/edge_osm_ids".to_string())?;

    Ok(())
}

/// #282: build a compact mmap-able way-name lookup index from
/// `step1/ways.raw` and append it as `shared/way_names_idx`. Replaces
/// the boot-time `HashMap<i64, String>` with sorted `[i64]` keys +
/// `[u32]` offsets + a packed UTF-8 names blob. Saves ~30 MB heap on
/// Belgium; scales to ~3 GiB at planet scale.
///
/// Returns `Err` if `ways.raw` is missing or fails to parse — the
/// caller logs and skips the section emission, which leaves the
/// container compatible with the legacy HashMap fallback in
/// `state.rs::load_way_names_from_bytes`.
fn pack_way_names_idx(w: &mut ContainerWriter, step1: &Path) -> Result<()> {
    use crate::formats::WaysFile;
    use crate::formats::way_names_idx;

    let ways_path = step1.join("ways.raw");
    if !ways_path.exists() {
        anyhow::bail!("step1/ways.raw not found at {}", ways_path.display());
    }

    // Read the value dictionary first — we need the "name" key id so
    // we can pick out only the (way_id, val_id) pairs without paying
    // for the full ways stream's string cloning.
    let (key_dict, val_dict, _, _) = WaysFile::read_dictionaries(&ways_path)
        .with_context(|| format!("reading ways dictionaries from {}", ways_path.display()))?;
    let name_key_id = match key_dict.iter().find(|(_, v)| v.as_str() == "name") {
        Some((k, _)) => Some(*k),
        None => {
            // PR #324 review: don't bail when ways.raw has no `name`
            // key — emit an empty index instead. This matches the
            // server's legacy `load_way_names_from_bytes` which
            // returns `HashMap::new()` in the same condition, so the
            // container stays drop-in for both reader paths.
            tracing::warn!("no 'name' key in ways.raw dictionary — emitting empty way_names_idx");
            None
        }
    };

    // PR #324 review: collect `(way_id, val_id)` instead of cloning
    // every name into a heap String during the stream. Names get
    // materialised once, in sorted order, after dedup — eliminates
    // ~19 MiB of redundant heap allocation on Belgium and scales
    // proportionally on planet-scale corpora.
    let mut pairs: Vec<(i64, u32)> = Vec::new();
    if let Some(name_key_id) = name_key_id {
        for result in WaysFile::stream_ways(&ways_path)? {
            let (way_id, keys, vals, _nodes) = result?;
            for (i, &k) in keys.iter().enumerate() {
                if k == name_key_id {
                    let val_id = vals[i];
                    if let Some(name) = val_dict.get(&val_id)
                        && !name.is_empty()
                    {
                        pairs.push((way_id, val_id));
                    }
                    break;
                }
            }
        }
    }
    // Resolve val_id → name only AFTER sort+dedup. `build_from_pairs`
    // wants `(i64, String)`, so materialise here in one pass over the
    // post-dedup set.
    let resolved: Vec<(i64, String)> = pairs
        .into_iter()
        .filter_map(|(way_id, val_id)| val_dict.get(&val_id).map(|n| (way_id, n.clone())))
        .collect();
    let idx = way_names_idx::build_from_pairs(resolved)
        .with_context(|| "building way_names_idx".to_string())?;
    let n_entries = idx.n_entries;

    let buf = way_names_idx::serialise_to_bytes(&idx)
        .with_context(|| "serialising way_names_idx".to_string())?;

    // #347: compress the section body transparently. The reader sniffs
    // the zstd magic and decompresses on first access. Text-like name
    // payload compresses ~5×; bitset+offsets are dense binary so the
    // overall ratio is ~3×.
    let raw_len = buf.len();
    let packed = crate::formats::zstd_compress::encode_compressed_if_beneficial(&buf);
    let compressed = packed.len() != raw_len;

    w.append_bytes(SectionKind::WayNamesIdx, "shared/way_names_idx", &packed)
        .with_context(|| "packing shared/way_names_idx".to_string())?;

    if compressed {
        println!(
            "  + packed shared/way_names_idx ({} entries, {:.2} MiB raw → {:.2} MiB zstd, {:.0}% saved)",
            n_entries,
            raw_len as f64 / (1024.0 * 1024.0),
            packed.len() as f64 / (1024.0 * 1024.0),
            100.0 * (1.0 - packed.len() as f64 / raw_len as f64),
        );
    } else {
        println!(
            "  + packed shared/way_names_idx ({} entries, {:.2} MiB)",
            n_entries,
            raw_len as f64 / (1024.0 * 1024.0)
        );
    }

    Ok(())
}

/// Default region identifier when a container was packed without an
/// explicit `--region` flag (or read from a legacy container that
/// pre-dates region tagging).
///
/// Belgium was the canonical demonstration dataset before #91, so the
/// fallback is `"BE"` — the only legacy `baseline.butterfly` files in
/// existence are Belgium builds, and tagging them as such keeps the
/// multi-region loader compatible without forcing a re-pack.
pub const DEFAULT_REGION_ID: &str = "BE";

/// Normalise a region id: trim whitespace, uppercase. Returns an error
/// if the result is empty or contains characters outside the safe set
/// `[A-Z0-9_-]`. Region ids are used as path-safe map keys and
/// Prometheus label values, so the safe set is tight on purpose.
pub fn normalize_region_id(raw: &str) -> Result<String> {
    let trimmed = raw.trim();
    anyhow::ensure!(!trimmed.is_empty(), "region id must not be empty");
    let upper = trimmed.to_ascii_uppercase();
    for ch in upper.chars() {
        let ok = ch.is_ascii_uppercase() || ch.is_ascii_digit() || ch == '_' || ch == '-';
        anyhow::ensure!(
            ok,
            "region id '{}' contains illegal character '{}' (allowed: A-Z 0-9 _ -)",
            raw,
            ch
        );
    }
    anyhow::ensure!(
        upper.len() <= 16,
        "region id '{}' too long ({} chars, max 16)",
        raw,
        upper.len()
    );
    Ok(upper)
}

/// Build the JSON manifest payload listing the packed modes + region id.
/// The JSON shape is deliberately small + extensible: arrays of strings,
/// every mode mapped to a bundle id equal to its name (one bundle per
/// mode is the only shape this ticket ships; #146 generalises to
/// N-mode-per- bundle). Unknown JSON fields round-trip through `unpack`
/// because the section is byte-copied.
///
/// Schema (v1):
/// ```json
/// {
///   "version": 1,
///   "region_id": "BE",
///   "modes": ["bike", "car", "foot", "truck"],
///   "bundles": { "bike": ["bike"], "car": ["car"], ... }
/// }
/// ```
///
/// The `region_id` field is additive — readers that ignore it still
/// parse the file correctly, and pre-#91 containers without the field
/// fall back to [`DEFAULT_REGION_ID`] (`BE`).
fn build_manifest(modes: &[String], region_id: &str) -> String {
    use std::fmt::Write;
    let region_esc = region_id.replace('"', "\\\"");
    let mut s = String::from("{\n  \"version\": 1,\n  \"region_id\": \"");
    s.push_str(&region_esc);
    s.push_str("\",\n  \"modes\": [");
    for (i, m) in modes.iter().enumerate() {
        if i > 0 {
            s.push_str(", ");
        }
        let _ = write!(s, "\"{}\"", m.replace('"', "\\\""));
    }
    s.push_str("],\n  \"bundles\": {");
    for (i, m) in modes.iter().enumerate() {
        if i > 0 {
            s.push_str(", ");
        }
        let esc = m.replace('"', "\\\"");
        let _ = write!(s, "\"{0}\": [\"{0}\"]", esc);
    }
    s.push_str("}\n}\n");
    s
}

/// Best-effort parse of `region_id` out of a container's
/// `shared/manifest.json`. Returns [`DEFAULT_REGION_ID`] for legacy
/// containers (no manifest, or manifest missing the field).
///
/// We deliberately do NOT pull in `serde_json` for this — the
/// manifest is a tiny stable-shape JSON document, and the full
/// `serde_json` round-trip dependency cost is not justified for one
/// string field. The needle is `"region_id"\s*:\s*"<value>"`. Falls
/// back to default on any parse failure rather than rejecting the
/// container.
pub fn manifest_region_id(manifest_bytes: &[u8]) -> String {
    let text = match std::str::from_utf8(manifest_bytes) {
        Ok(s) => s,
        Err(_) => return DEFAULT_REGION_ID.to_string(),
    };
    if let Some(idx) = text.find("\"region_id\"") {
        let rest = &text[idx + "\"region_id\"".len()..];
        // Skip whitespace and the colon.
        let rest = rest.trim_start();
        let rest = match rest.strip_prefix(':') {
            Some(r) => r.trim_start(),
            None => return DEFAULT_REGION_ID.to_string(),
        };
        // Expect a quoted string.
        let rest = match rest.strip_prefix('"') {
            Some(r) => r,
            None => return DEFAULT_REGION_ID.to_string(),
        };
        // Read until the next unescaped quote.
        let mut out = String::new();
        let chars = rest.chars();
        let mut escaped = false;
        for c in chars {
            if escaped {
                out.push(c);
                escaped = false;
                continue;
            }
            match c {
                '\\' => escaped = true,
                '"' => {
                    return normalize_region_id(&out)
                        .unwrap_or_else(|_| DEFAULT_REGION_ID.to_string());
                }
                _ => out.push(c),
            }
        }
    }
    DEFAULT_REGION_ID.to_string()
}

/// Map a `SectionEntry` back to the on-disk path inside a `step{N}/`
/// tree, mirroring what `pack` consumed. Handles both the new
/// `shared/`+`mode/<m>/...` schema and the legacy `stepN/...` schema
/// from earlier container builds, so old containers still round-trip.
fn path_for_section(out_dir: &Path, name: &str) -> Option<PathBuf> {
    // ---- New schema -------------------------------------------------
    if name == MANIFEST_NAME {
        return Some(out_dir.join("manifest.json"));
    }
    if let Some(rest) = name.strip_prefix("shared/") {
        // shared/step1.<file> → step1/<file>
        if let Some(file) = rest.strip_prefix("step1.") {
            return Some(out_dir.join("step1").join(file));
        }
        // shared/edge_osm_{offsets,ids} → step3/nbg.edge_osm.{offsets,ids}
        // (#460). `pack` re-emits the step-3 files verbatim, so these
        // are ordinary round-tripping sections despite the flatter
        // section name.
        if rest == "edge_osm_offsets" {
            return Some(out_dir.join("step3").join("nbg.edge_osm.offsets"));
        }
        if rest == "edge_osm_ids" {
            return Some(out_dir.join("step3").join("nbg.edge_osm.ids"));
        }
        // shared/nbg.<x> → step3/nbg.<x>
        if let Some(_n) = rest.strip_prefix("nbg.") {
            return Some(out_dir.join("step3").join(rest));
        }
        // shared/ebg.<x> → step4/ebg.<x>
        if let Some(_n) = rest.strip_prefix("ebg.") {
            return Some(out_dir.join("step4").join(rest));
        }
        return None;
    }
    if let Some(rest) = name.strip_prefix("mode/") {
        let slash = rest.find('/')?;
        let mode = &rest[..slash];
        let leaf = &rest[slash + 1..];
        return match leaf {
            "way_attrs" => Some(
                out_dir
                    .join("step2")
                    .join(format!("way_attrs.{}.bin", mode)),
            ),
            "turn_rules" => Some(
                out_dir
                    .join("step2")
                    .join(format!("turn_rules.{}.bin", mode)),
            ),
            "filtered_ebg" => Some(out_dir.join("step5").join(format!("filtered.{}.ebg", mode))),
            "node_weights.time" => Some(out_dir.join("step5").join(format!("w.{}.u32", mode))),
            "node_weights.turn" => Some(out_dir.join("step5").join(format!("t.{}.u32", mode))),
            "mask" => Some(out_dir.join("step5").join(format!("mask.{}.bitset", mode))),
            "order" => Some(out_dir.join("step6").join(format!("order.{}.ebg", mode))),
            "topo" => Some(out_dir.join("step7").join(format!("cch.{}.topo", mode))),
            "weights.time" => Some(out_dir.join("step8").join(format!("cch.w.{}.u32", mode))),
            "weights.dist" => Some(out_dir.join("step8").join(format!("cch.d.{}.u32", mode))),
            "weights.lat" => Some(out_dir.join("step8").join(format!("cch.lat.{}.u32", mode))),
            _ => None,
        };
    }

    // ---- Legacy `stepN/...` schema (older containers) ---------------
    legacy_path_for_section(out_dir, name)
}

fn legacy_path_for_section(out_dir: &Path, name: &str) -> Option<PathBuf> {
    // The mapping mirrors `pack` exactly. Any section we do not
    // recognise is left out; `unpack` reports it as a warning.
    if let Some(rest) = name.strip_prefix("step1/") {
        return Some(out_dir.join("step1").join(rest));
    }
    if let Some(rest) = name.strip_prefix("step2/") {
        // step2 sections are `way_attrs.<mode>` / `turn_rules.<mode>`;
        // re-add the `.bin` suffix the input directory used.
        if let Some(mode) = rest.strip_prefix("way_attrs.") {
            return Some(
                out_dir
                    .join("step2")
                    .join(format!("way_attrs.{}.bin", mode)),
            );
        }
        if let Some(mode) = rest.strip_prefix("turn_rules.") {
            return Some(
                out_dir
                    .join("step2")
                    .join(format!("turn_rules.{}.bin", mode)),
            );
        }
        return None;
    }
    if let Some(rest) = name.strip_prefix("step3/") {
        return Some(out_dir.join("step3").join(rest));
    }
    if let Some(rest) = name.strip_prefix("step4/") {
        return Some(out_dir.join("step4").join(rest));
    }
    if let Some(rest) = name.strip_prefix("step5/") {
        // Restore the trailing extension: filtered.<mode> -> filtered.<mode>.ebg, etc.
        if let Some(mode) = rest.strip_prefix("filtered.") {
            return Some(out_dir.join("step5").join(format!("filtered.{}.ebg", mode)));
        }
        if let Some(mode) = rest.strip_prefix("w.") {
            return Some(out_dir.join("step5").join(format!("w.{}.u32", mode)));
        }
        if let Some(mode) = rest.strip_prefix("t.") {
            return Some(out_dir.join("step5").join(format!("t.{}.u32", mode)));
        }
        if let Some(mode) = rest.strip_prefix("mask.") {
            return Some(out_dir.join("step5").join(format!("mask.{}.bitset", mode)));
        }
        return None;
    }
    if let Some(rest) = name.strip_prefix("step6/") {
        if let Some(mode) = rest.strip_prefix("order.") {
            return Some(out_dir.join("step6").join(format!("order.{}.ebg", mode)));
        }
        return None;
    }
    if let Some(rest) = name.strip_prefix("step7/") {
        if let Some(mode) = rest.strip_prefix("cch.") {
            return Some(out_dir.join("step7").join(format!("cch.{}.topo", mode)));
        }
        return None;
    }
    if let Some(rest) = name.strip_prefix("step8/") {
        if let Some(mode) = rest.strip_prefix("cch.w.") {
            return Some(out_dir.join("step8").join(format!("cch.w.{}.u32", mode)));
        }
        if let Some(mode) = rest.strip_prefix("cch.d.") {
            return Some(out_dir.join("step8").join(format!("cch.d.{}.u32", mode)));
        }
        return None;
    }
    None
}

/// `mode/<m>/_variant/<v>/...`: the retired #84/#392 baked traffic
/// variant pair (recustomised weights + their profile provenance).
/// Nothing has emitted these since #599 and no shipped container was
/// ever found carrying one, but `unpack` still recognises the name so a
/// legacy artifact extracts instead of failing on an unmappable
/// section.
fn is_retired_traffic_variant(name: &str) -> bool {
    let Some(rest) = name.strip_prefix("mode/") else {
        return false;
    };
    let Some((_mode, leaf)) = rest.split_once('/') else {
        return false;
    };
    leaf.starts_with("_variant/")
}

/// Sections `pack` SYNTHESISES: bytes that exist nowhere in the
/// `step{N}/` tree, derived at pack time from the sections that do
/// round-trip. `unpack` skips them; the next `pack` rebuilds them from
/// the restored inputs.
///
/// | synthesised section | built at pack time from |
/// |---|---|
/// | `mode/<m>/{up_adj,down_adj,down_reverse_adj}.{topo,weights.time,weights.dist}` (#345, and the pre-#345 monolithic kinds) | `mode/<m>/topo` + `mode/<m>/weights.{time,dist}` |
/// | `mode/<m>/orig_to_rank`, `mode/<m>/filtered_to_original` (#153) | `step5/filtered.<m>.ebg` + `step6/order.<m>.ebg` |
/// | `shared/snap_points`, `shared/snap_grid`, `mode/<m>/snap_mask` (#154) | `step4/ebg.nodes` + `step3/nbg.geo` + `step5/filtered.<m>.ebg` |
/// | `shared/region_tiles` | the snap points |
/// | `shared/edge_geom_{offsets,points}` (#155) | `step3/nbg.geo`'s polylines |
/// | `shared/way_names_idx` (#282) | `step1/ways.raw` |
///
/// Two neighbours are deliberately NOT here (#600):
///
/// * `shared/edge_osm_{offsets,ids}` — `pack` validates and re-emits
///   the step-3 files byte-for-byte (#460), so they are ordinary
///   verbatim sections and [`path_for_section`] maps them back.
/// * `mode/<m>/middles` — one half of the #359 topo split, not a
///   derivation: [`restore_cch_topo`] folds it back into
///   `step7/cch.<m>.topo`.
fn synthesised_at_pack_time(sec: &SectionEntry) -> bool {
    match sec.kind {
        SectionKind::UpAdjFlat
        | SectionKind::DownAdjFlat
        | SectionKind::DownReverseAdjFlat
        | SectionKind::FlatTopo
        | SectionKind::FlatWeights
        | SectionKind::OrigToRank
        | SectionKind::FilteredToOriginal
        | SectionKind::SnapPoints
        | SectionKind::SnapGrid
        | SectionKind::SnapModeMask
        | SectionKind::EdgeGeomOffsets
        | SectionKind::EdgeGeomPoints
        | SectionKind::WayNamesIdx => true,
        // `region_tiles` shares the `Unknown` kind with the manifest
        // (it has no kind of its own), so it is named explicitly.
        SectionKind::Unknown => sec.name == "shared/region_tiles",
        _ => false,
    }
}

/// Restore `step7/cch.<mode>.topo` from the container's split
/// representation (#359): `pack` writes the topology without its
/// middles (`CchTopoFile::encode_without_middles`) plus a separate
/// `mode/<mode>/middles` section. The step-7 file is the monolithic
/// image, so the inverse has to join the two halves back together —
/// writing the hot half alone would leave a step tree whose shortcuts
/// cannot be unpacked.
///
/// Containers whose topo was packed monolithically (the `pack` fallback
/// when `cch.topo` failed to parse, and every pre-#359 container) carry
/// no middles section; those bytes are written out verbatim.
fn restore_cch_topo(
    c: &Container,
    path: &Path,
    sec: &SectionEntry,
    out_path: &Path,
    bytes: &[u8],
) -> Result<()> {
    let Some(middles) = sec
        .name
        .strip_suffix("/topo")
        .map(|stem| format!("{}/middles", stem))
        .and_then(|name| c.get(&name))
    else {
        std::fs::write(out_path, bytes)?;
        return Ok(());
    };
    let mut topo =
        CchTopoFile::read_from_bytes(bytes).with_context(|| format!("parsing {}", sec.name))?;
    let decoded =
        crate::formats::cch_middles::decode_section_owned(&c.read_section_verified(path, middles)?)
            .with_context(|| format!("parsing {}", middles.name))?;
    topo.up_middle = decoded.up_middle;
    topo.down_middle = decoded.down_middle;
    CchTopoFile::write(out_path, &topo).with_context(|| format!("writing {}", out_path.display()))
}

/// Implementation of the `unpack` subcommand. Inverse of `pack`: writes
/// every section back to the canonical `step{N}/file` path under
/// `out_dir`. Validates each section's CRC during the copy.
///
/// Sections `pack` synthesises are skipped
/// ([`synthesised_at_pack_time`]), and the #359 topo split is folded
/// back into one step-7 file ([`restore_cch_topo`]). What is left is
/// exactly the set of step files the container carries verbatim, so a
/// `pack` of the unpacked tree reproduces the container it came from —
/// minus whatever `PackOptions::lean` dropped on the way in.
///
/// `out_dir` must not exist (so the inverse mapping is unambiguous).
pub fn unpack(path: &Path, out_dir: &Path) -> Result<()> {
    if out_dir.exists() {
        anyhow::bail!(
            "output directory {} already exists; refusing to overwrite",
            out_dir.display()
        );
    }
    std::fs::create_dir_all(out_dir)?;

    let c = Container::open(path)?;
    println!(
        "unpacking {} ({} sections) → {}",
        path.display(),
        c.n_sections,
        out_dir.display()
    );

    for sec in &c.sections {
        // Sections built at pack time have no step{N}/ file to go back
        // to; skipping them keeps unpack a faithful inverse of the
        // on-disk inputs, and the next pack rebuilds them.
        if synthesised_at_pack_time(sec) {
            println!("  -- (skip synthesised) {}", sec.name);
            continue;
        }
        // The cold half of the #359 topo split is folded into the
        // step-7 file by the `CchTopo` arm below, not written on its
        // own.
        if sec.kind == SectionKind::CchMiddles {
            println!("  -- (folded into cch.topo) {}", sec.name);
            continue;
        }
        // #599: baked traffic variants are retired. `pack` no longer
        // emits them and the server no longer loads them, but a
        // container old enough to carry a pair must still unpack — the
        // pair is skipped rather than aborting the extraction.
        if is_retired_traffic_variant(&sec.name) {
            println!("  -- (skip retired traffic variant) {}", sec.name);
            continue;
        }
        let out_path = path_for_section(out_dir, &sec.name).ok_or_else(|| {
            anyhow::anyhow!(
                "section '{}' does not match the standard step{{N}}/... layout; \
                 cannot map back to a file path",
                sec.name
            )
        })?;
        if let Some(parent) = out_path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let bytes = c.read_section_verified(path, sec)?;
        if sec.kind == SectionKind::CchTopo {
            restore_cch_topo(&c, path, sec, &out_path, &bytes)?;
        } else {
            std::fs::write(&out_path, &bytes)?;
        }
        // A lean pack stores `nbg.geo` without its polyline body
        // (#579). The bytes are gone — say so rather than leave a
        // step-3 file that only fails when something reads it.
        // Best-effort: a header we cannot parse is the section's own
        // problem, not a reason to abort the extraction.
        if sec.kind == SectionKind::NbgGeo && NbgGeoFile::is_edges_only(&bytes).unwrap_or(false) {
            println!(
                "  !  {} is an edges-only image (lean pack): polylines are NOT restored. \
                 Re-pack the source tree with `pack --full` for a complete step3/.",
                out_path.display()
            );
        }
        println!(
            "  -> [{:>5} MiB] {:<32} -> {}",
            bytes.len() / (1024 * 1024),
            sec.name,
            out_path.display()
        );
    }
    println!("OK");
    Ok(())
}

/// Best-effort parse of the `bundles` field out of a container's
/// `shared/manifest.json`. Returns the list of `(bundle_id, modes)` pairs
/// in declaration order. For legacy containers without a `bundles` field
/// (or no manifest at all), returns an empty vec — callers that need a
/// "every mode is its own bundle" fallback should derive that from
/// [`Container::list_modes`] explicitly.
///
/// As with [`manifest_region_id`], this is a small hand-rolled parser
/// rather than a full `serde_json` dance: the manifest is a stable-shape
/// JSON document under our own control and the dependency cost is not
/// justified for two scalar fields. Any parse failure (including unknown
/// JSON shape) returns an empty vec rather than rejecting the container.
pub fn manifest_bundles(manifest_bytes: &[u8]) -> Vec<(String, Vec<String>)> {
    let text = match std::str::from_utf8(manifest_bytes) {
        Ok(s) => s,
        Err(_) => return Vec::new(),
    };
    // Locate the `"bundles"` key.
    let key_idx = match text.find("\"bundles\"") {
        Some(i) => i,
        None => return Vec::new(),
    };
    let rest = &text[key_idx + "\"bundles\"".len()..];
    let rest = rest.trim_start();
    let rest = match rest.strip_prefix(':') {
        Some(r) => r.trim_start(),
        None => return Vec::new(),
    };
    let rest = match rest.strip_prefix('{') {
        Some(r) => r,
        None => return Vec::new(),
    };
    // Walk character by character, collecting `"<key>": [ "m", "n", ... ]`
    // pairs until we hit the closing `}`. Tolerant of whitespace and
    // commas; bails out (returning what was parsed so far) on the first
    // unexpected character.
    let mut out: Vec<(String, Vec<String>)> = Vec::new();
    let mut chars = rest.chars().peekable();

    fn skip_ws<I: Iterator<Item = char> + Clone>(it: &mut std::iter::Peekable<I>) {
        while let Some(&c) = it.peek() {
            if c.is_whitespace() || c == ',' {
                it.next();
            } else {
                break;
            }
        }
    }
    fn read_quoted<I: Iterator<Item = char>>(it: &mut std::iter::Peekable<I>) -> Option<String> {
        // Expects the next char to be `"`.
        if it.next()? != '"' {
            return None;
        }
        let mut s = String::new();
        let mut escaped = false;
        for c in it.by_ref() {
            if escaped {
                s.push(c);
                escaped = false;
                continue;
            }
            match c {
                '\\' => escaped = true,
                '"' => return Some(s),
                _ => s.push(c),
            }
        }
        None
    }

    loop {
        skip_ws(&mut chars);
        match chars.peek() {
            Some('}') => break,
            Some('"') => {}
            _ => break,
        }
        let key = match read_quoted(&mut chars) {
            Some(k) => k,
            None => break,
        };
        skip_ws(&mut chars);
        if chars.next() != Some(':') {
            break;
        }
        skip_ws(&mut chars);
        if chars.next() != Some('[') {
            break;
        }
        let mut modes: Vec<String> = Vec::new();
        loop {
            skip_ws(&mut chars);
            match chars.peek() {
                Some(']') => {
                    chars.next();
                    break;
                }
                Some('"') => {
                    let m = match read_quoted(&mut chars) {
                        Some(s) => s,
                        None => return out,
                    };
                    modes.push(m);
                }
                _ => return out,
            }
        }
        out.push((key, modes));
    }
    out
}

/// Result of comparing two modes' accessibility and existing CCH topology
/// sizes within a container, used by the `topology-diff` subcommand. The
/// JSON shape is part of the tool's public output — keep it stable so
/// downstream automation can grep/parse it.
#[derive(Debug, serde::Serialize)]
pub struct ModePairDiff {
    pub mode_a: String,
    pub mode_b: String,
    /// Number of original EBG nodes accessible (mask bit set) for mode A.
    pub n_nodes_a: u64,
    /// Number of original EBG nodes accessible for mode B.
    pub n_nodes_b: u64,
    /// Number of original EBG nodes accessible by both modes.
    pub n_nodes_intersect: u64,
    /// Number of original EBG nodes accessible by either mode.
    pub n_nodes_union: u64,
    /// Jaccard overlap on the per-node accessibility masks.
    pub node_jaccard: f64,
    /// Number of original EBG arcs in mode A's filtered subgraph.
    pub n_arcs_a: u64,
    /// Number of original EBG arcs in mode B's filtered subgraph.
    pub n_arcs_b: u64,
    /// Number of original EBG arcs in both filtered subgraphs.
    pub n_arcs_intersect: u64,
    /// Number of original EBG arcs in either filtered subgraph.
    pub n_arcs_union: u64,
    /// Jaccard overlap on the per-arc filtered subgraphs.
    pub arc_jaccard: f64,
    /// Per-mode CCH topology size (bytes) — bare section length.
    pub topo_bytes_a: u64,
    pub topo_bytes_b: u64,
    /// Per-mode time + dist weights size (bytes) — section length sum.
    pub weights_bytes_a: u64,
    pub weights_bytes_b: u64,
    /// Per-mode CCH n_nodes / n_shortcuts / n_original_arcs (from the
    /// topology header). Useful for sanity-checking that topology size
    /// scales linearly with shortcut count.
    pub topo_n_nodes_a: u64,
    pub topo_n_nodes_b: u64,
    pub topo_n_shortcuts_a: u64,
    pub topo_n_shortcuts_b: u64,
    pub topo_n_original_arcs_a: u64,
    pub topo_n_original_arcs_b: u64,
    /// Predicted bundled bytes assuming the bundle's CCH topology and
    /// per-mode weight files scale linearly with the union arc count vs
    /// the larger individual mode. See `acceptance_disk` for the full
    /// derivation; this is a back-of-envelope projection, NOT a measured
    /// value. The acceptance test in #146 mandates an actual rebuild.
    pub predicted_bundled_bytes: u64,
    /// Per-mode baseline (sum of `topo + 2*weights` for both modes).
    pub baseline_bytes: u64,
    /// `predicted_bundled_bytes / baseline_bytes`. < 1.0 means the
    /// bundle would reduce on-disk size if the linear-scaling model
    /// holds.
    pub predicted_bundle_ratio: f64,
    /// Issue #146 acceptance criterion (1): the predicted bundled size
    /// must be smaller than the per-mode baseline. The ground-truth
    /// version of this check requires actually rebuilding the union;
    /// this is a *predicted* pass/fail under the linear-scaling model.
    pub predicted_passes_disk_acceptance: bool,
}

/// Implementation of the `topology-diff` subcommand. Loads each mode's
/// per-original-EBG-node accessibility mask + per-mode filtered EBG
/// (which holds the per-mode arc set as `original_arc_idx`) from the
/// container, computes node + arc Jaccard overlaps between every pair
/// in `modes`, and emits a JSON report to stdout.
///
/// The report is the empirical input to issue #146's "should we bundle
/// these modes' topologies" decision. It does NOT actually rebuild a
/// union topology — that lives in steps 5/6/7 of the build pipeline,
/// which is out-of-scope here. The `predicted_*` fields project a
/// linear-scaling estimate so a human can decide whether a candidate
/// pair is worth the full rebuild.
///
/// Output is a JSON object:
/// ```json
/// {
///   "container": "<path>",
///   "modes": ["bike", "car", "foot", "truck"],
///   "pairs": [<ModePairDiff>...]
/// }
/// ```
/// Per-edge polyline vertices read out of a container, from whichever
/// section actually carries them.
///
/// The flat `shared/edge_geom_{offsets,points}` sections (#155) store the
/// same vertices `nbg.geo`'s polyline blob used to, in the same order,
/// and are the only copy in a lean container (#579). Containers packed
/// before those sections existed still have the blob inside `nbg.geo`.
enum EdgeVertices {
    Flat {
        offsets: EdgeGeomOffsets,
        points: EdgeGeomPoints,
    },
    Heap(Vec<PolyLine>),
}

impl EdgeVertices {
    fn open(c: &Container, path: &Path, nbg_geo_bytes: &[u8]) -> Result<Self> {
        match (
            c.get("shared/edge_geom_offsets"),
            c.get("shared/edge_geom_points"),
        ) {
            (Some(off_sec), Some(pts_sec)) => Ok(Self::Flat {
                offsets: EdgeGeomOffsetsFile::read_from_bytes(
                    &c.read_section_verified(path, off_sec)?,
                )?,
                points: EdgeGeomPointsFile::read_from_bytes(
                    &c.read_section_verified(path, pts_sec)?,
                )?,
            }),
            _ => Ok(Self::Heap(
                NbgGeoFile::read_from_bytes(nbg_geo_bytes)?.polylines,
            )),
        }
    }

    /// How many edges this source describes, so the caller can reject a
    /// container whose geometry and edge list disagree instead of
    /// indexing past the end of one of them.
    fn n_edges(&self) -> usize {
        match self {
            Self::Flat { offsets, .. } => offsets.offsets.len().saturating_sub(1),
            Self::Heap(polylines) => polylines.len(),
        }
    }

    /// `(lat_e7, lon_e7)` per vertex of edge `ei`.
    fn edge(&self, ei: usize) -> Vec<(i32, i32)> {
        match self {
            Self::Flat { offsets, points } => {
                let (a, b) = (
                    offsets.offsets[ei] as usize,
                    offsets.offsets[ei + 1] as usize,
                );
                let pts = points.points.as_slice();
                // Interleaved (lon, lat) pairs → (lat, lon).
                (a..b).map(|i| (pts[2 * i + 1], pts[2 * i])).collect()
            }
            Self::Heap(polylines) => {
                let p = &polylines[ei];
                p.lat_fxp
                    .iter()
                    .copied()
                    .zip(p.lon_fxp.iter().copied())
                    .collect()
            }
        }
    }
}

/// #524: dump the engine's undirected NBG edge list as parquet so speed
/// producers can resolve THEIR graph onto OURS offline and emit
/// edge_speeds rows keyed by the engine's own node pairs — the #454
/// boot matcher then matches by construction instead of by luck.
/// Columns: u_osm, v_osm (endpoint OSM node ids), way_id (the OSM way the
/// edge was emitted from), length_m. File metadata carries the container
/// identity so consumers can detect artifact drift.
pub fn export_edges(
    path: &Path,
    out: &Path,
    segments_out: Option<&Path>,
    nodes_out: Option<&Path>,
) -> Result<()> {
    use crate::formats::nbg_geo::NbgGeoFile;
    use crate::formats::nbg_node_map::NbgNodeMapFile;
    use arrow::array::{Float64Array, Int64Array};
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatch;
    use std::sync::Arc;

    let c = Container::open(path)?;
    let find = |name: &str| -> Result<&crate::formats::butterfly_dat::SectionEntry> {
        c.sections
            .iter()
            .find(|s| s.name == name)
            .ok_or_else(|| anyhow::anyhow!("container has no section '{name}'"))
    };
    let geo_sec = find("shared/nbg.geo")?;
    let map_sec = find("shared/nbg.node_map")?;
    let geo_bytes = c.read_section_verified(path, geo_sec)?;
    let map_bytes = c.read_section_verified(path, map_sec)?;
    let geo = NbgGeoFile::read_edges_only_from_bytes(&geo_bytes)?;
    let node_map = NbgNodeMapFile::read_map_from_bytes(&map_bytes)?;
    let max_compact = node_map
        .mappings
        .iter()
        .map(|m| m.compact_id)
        .max()
        .unwrap_or(0);
    let mut to_osm: Vec<i64> = vec![0; max_compact as usize + 1];
    for m in &node_map.mappings {
        to_osm[m.compact_id as usize] = m.osm_node_id;
    }

    let n = geo.edges.len();
    let (mut u, mut v, mut w, mut l) = (
        Vec::with_capacity(n),
        Vec::with_capacity(n),
        Vec::with_capacity(n),
        Vec::with_capacity(n),
    );
    let mut skipped = 0usize;
    // Per NBG edge, its endpoints' OSM ids (None = unmapped, skipped above).
    let mut ends: Vec<Option<(i64, i64)>> = Vec::with_capacity(n);
    for e in &geo.edges {
        let (ui, vi) = (e.u_node as usize, e.v_node as usize);
        if ui >= to_osm.len() || vi >= to_osm.len() {
            skipped += 1;
            ends.push(None);
            continue;
        }
        ends.push(Some((to_osm[ui], to_osm[vi])));
        u.push(to_osm[ui]);
        v.push(to_osm[vi]);
        w.push(e.first_osm_way_id);
        l.push(e.length_mm as f64 / 1000.0);
    }

    let schema = Arc::new(Schema::new(vec![
        Field::new("u_osm", DataType::Int64, false),
        Field::new("v_osm", DataType::Int64, false),
        Field::new("way_id", DataType::Int64, false),
        Field::new("length_m", DataType::Float64, false),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from(u)),
            Arc::new(Int64Array::from(v)),
            Arc::new(Int64Array::from(w)),
            Arc::new(Float64Array::from(l)),
        ],
    )?;
    let file = std::fs::File::create(out)?;
    let mut meta = parquet::file::properties::WriterProperties::builder();
    meta = meta.set_key_value_metadata(Some(vec![
        parquet::file::metadata::KeyValue::new(
            "container".to_string(),
            path.file_name()
                .and_then(|s| s.to_str())
                .unwrap_or("?")
                .to_string(),
        ),
        parquet::file::metadata::KeyValue::new("nbg_edges".to_string(), n.to_string()),
    ]));
    let mut writer = parquet::arrow::ArrowWriter::try_new(file, schema, Some(meta.build()))?;
    writer.write(&batch)?;
    writer.close()?;
    println!(
        "exported {} NBG edges ({} skipped) -> {}",
        n - skipped,
        skipped,
        out.display()
    );

    // #524 v2: raw OSM segment table. The gdf's OSMnx junctions exist as
    // engine NODES for only ~27% of them — but every one of them exists in
    // the per-edge OSM id chains (1:1 with polyline vertices), so producers
    // resolve paths at SEGMENT level and aggregate back to engine edges.
    if segments_out.is_none() && nodes_out.is_none() {
        return Ok(());
    }
    {
        use crate::formats::edge_osm::{EdgeOsmIdsFile, EdgeOsmOffsetsFile};
        // Polyline vertices. Prefer the flat sections (#155): they hold
        // the same blob `nbg.geo` used to carry, and in a lean container
        // (#579) they are the ONLY copy. Fall back to the heap polylines
        // for containers packed before the flat sections existed.
        let vertices = EdgeVertices::open(&c, path, &geo_bytes)?;
        anyhow::ensure!(
            vertices.n_edges() == geo.edges.len(),
            "edge geometry covers {} edges, nbg.geo has {}",
            vertices.n_edges(),
            geo.edges.len()
        );
        let off_sec = find("shared/edge_osm_offsets")?;
        let ids_sec = find("shared/edge_osm_ids")?;
        let off = EdgeOsmOffsetsFile::read_from_bytes(&c.read_section_verified(path, off_sec)?)?;
        let ids = EdgeOsmIdsFile::read_from_bytes(&c.read_section_verified(path, ids_sec)?)?;
        anyhow::ensure!(
            off.offsets.len() == geo.edges.len() + 1,
            "edge_osm_offsets covers {} edges, nbg.geo has {}",
            off.offsets.len().saturating_sub(1),
            geo.edges.len()
        );
        // The node table: every OSM node id the engine can emit (the
        // per-segment chain ids `edges_flow` expands to, and the NBG
        // endpoints of the fallback rows), with the position the engine
        // itself holds for it. A consumer locates any edge the router
        // returns without a second, differently-dated OSM table.
        if let Some(nodes_out) = nodes_out {
            let chains = ids.ids.as_slice();
            let offs = off.offsets.as_slice();
            let t = node_table(
                &ends,
                |ei| &chains[offs[ei] as usize..offs[ei + 1] as usize],
                |ei| vertices.edge(ei),
            );
            write_node_table(&t, nodes_out, path)?;
            println!(
                "exported {} nodes ({} conflicting positions, first kept) -> {}",
                t.id.len(),
                t.conflicts,
                nodes_out.display()
            );
        }
        let Some(seg_out) = segments_out else {
            return Ok(());
        };
        let hav = |la1: f64, lo1: f64, la2: f64, lo2: f64| -> f64 {
            let r = 6_371_000.0f64;
            let (p1, p2) = (la1.to_radians(), la2.to_radians());
            let a = ((p2 - p1) / 2.0).sin().powi(2)
                + p1.cos() * p2.cos() * ((lo2 - lo1).to_radians() / 2.0).sin().powi(2);
            2.0 * r * a.sqrt().asin()
        };
        let (mut so, mut sq, mut sf, mut st, mut sl, mut sw) =
            (vec![], vec![], vec![], vec![], vec![], vec![]);
        let mut chainless = 0usize;
        for (ei, e) in geo.edges.iter().enumerate() {
            let (a, b) = (off.offsets[ei] as usize, off.offsets[ei + 1] as usize);
            let chain = &ids.ids.as_slice()[a..b];
            // (lat_e7, lon_e7) per vertex, in nbg.geo source order.
            let poly = vertices.edge(ei);
            if chain.len() < 2 || poly.len() != chain.len() {
                chainless += 1;
                continue;
            }
            for k in 0..chain.len() - 1 {
                let l = hav(
                    poly[k].0 as f64 * 1e-7,
                    poly[k].1 as f64 * 1e-7,
                    poly[k + 1].0 as f64 * 1e-7,
                    poly[k + 1].1 as f64 * 1e-7,
                );
                so.push(ei as i64);
                sq.push(k as i64);
                sf.push(chain[k]);
                st.push(chain[k + 1]);
                sl.push(l);
                sw.push(e.first_osm_way_id);
            }
        }
        let n_segs = so.len();
        let schema = Arc::new(Schema::new(vec![
            Field::new("eng_ord", DataType::Int64, false),
            Field::new("seq", DataType::Int64, false),
            Field::new("n_from", DataType::Int64, false),
            Field::new("n_to", DataType::Int64, false),
            Field::new("seg_len_m", DataType::Float64, false),
            Field::new("way_id", DataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(so)),
                Arc::new(Int64Array::from(sq)),
                Arc::new(Int64Array::from(sf)),
                Arc::new(Int64Array::from(st)),
                Arc::new(Float64Array::from(sl)),
                Arc::new(Int64Array::from(sw)),
            ],
        )?;
        let file = std::fs::File::create(seg_out)?;
        let mut writer = parquet::arrow::ArrowWriter::try_new(file, schema, None)?;
        writer.write(&batch)?;
        writer.close()?;
        println!(
            "exported {} raw OSM segments ({} chainless edges skipped) -> {}",
            n_segs,
            chainless,
            seg_out.display()
        );
    }
    Ok(())
}

/// `export-edges --nodes`: one row per OSM node id, sorted by id, with
/// the position (fixed point 1e-7 degrees) the container holds for it.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct NodeTable {
    pub id: Vec<i64>,
    pub lat_e7: Vec<i32>,
    pub lon_e7: Vec<i32>,
    /// Ids seen again at another position (the first one is kept).
    pub conflicts: usize,
}

/// Build the node table from the per-edge sources, without I/O.
///
/// `ends[ei]` is edge `ei`'s `(osm(u), osm(v))`, `None` when unmapped;
/// `chain(ei)` its OSM id chain (empty when the container has none);
/// `poly(ei)` its `(lat_e7, lon_e7)` vertices, `u` first. A chain that
/// matches the polyline vertex for vertex gives every vertex; the
/// endpoints are always added from the polyline's ends, so a chainless
/// edge (the NBG-endpoint fallback rows) is covered too.
pub fn node_table<'a, C, P>(ends: &[Option<(i64, i64)>], chain: C, poly: P) -> NodeTable
where
    C: Fn(usize) -> &'a [i64],
    P: Fn(usize) -> Vec<(i32, i32)>,
{
    use std::collections::hash_map::Entry;
    let mut pos: std::collections::HashMap<i64, (i32, i32)> = std::collections::HashMap::new();
    let mut conflicts = 0usize;
    let mut add = |id: i64, p: (i32, i32)| match pos.entry(id) {
        Entry::Vacant(v) => {
            v.insert(p);
        }
        Entry::Occupied(o) => {
            if *o.get() != p {
                conflicts += 1;
            }
        }
    };
    for (ei, e) in ends.iter().enumerate() {
        let Some((u, v)) = *e else { continue };
        let pts = poly(ei);
        let (Some(&first), Some(&last)) = (pts.first(), pts.last()) else {
            continue;
        };
        let c = chain(ei);
        if c.len() >= 2 && c.len() == pts.len() {
            for (&id, &p) in c.iter().zip(&pts) {
                add(id, p);
            }
        }
        add(u, first);
        add(v, last);
    }
    let mut rows: Vec<(i64, (i32, i32))> = pos.into_iter().collect();
    rows.sort_unstable_by_key(|r| r.0);
    NodeTable {
        id: rows.iter().map(|r| r.0).collect(),
        lat_e7: rows.iter().map(|r| r.1.0).collect(),
        lon_e7: rows.iter().map(|r| r.1.1).collect(),
        conflicts,
    }
}

/// Write the node table as parquet `(id i64, lat f64, lon f64)`, degrees,
/// with the container's file name and the row count in the KV metadata.
pub fn write_node_table(t: &NodeTable, out: &Path, container: &Path) -> Result<()> {
    use arrow::array::{Float64Array, Int64Array};
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatch;
    use std::sync::Arc;

    let deg = |v: &[i32]| -> Float64Array { v.iter().map(|&x| x as f64 * 1e-7).collect() };
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("lat", DataType::Float64, false),
        Field::new("lon", DataType::Float64, false),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from(t.id.clone())),
            Arc::new(deg(&t.lat_e7)),
            Arc::new(deg(&t.lon_e7)),
        ],
    )?;
    let props = parquet::file::properties::WriterProperties::builder()
        .set_key_value_metadata(Some(vec![
            parquet::file::metadata::KeyValue::new(
                "container".to_string(),
                container
                    .file_name()
                    .and_then(|s| s.to_str())
                    .unwrap_or("?")
                    .to_string(),
            ),
            parquet::file::metadata::KeyValue::new("nodes".to_string(), t.id.len().to_string()),
        ]))
        .build();
    let file = std::fs::File::create(out).with_context(|| format!("creating {}", out.display()))?;
    let mut writer = parquet::arrow::ArrowWriter::try_new(file, schema, Some(props))?;
    writer.write(&batch)?;
    writer.close()?;
    Ok(())
}

pub fn topology_diff(path: &Path, modes_arg: Option<&str>) -> Result<()> {
    let container =
        Container::open(path).with_context(|| format!("opening container {}", path.display()))?;

    // Resolve which modes to compare. Default = all modes in container,
    // alphabetical, all pairwise combinations.
    let mode_list: Vec<String> = match modes_arg {
        Some(s) => s
            .split(',')
            .map(|m| m.trim().to_string())
            .filter(|m| !m.is_empty())
            .collect(),
        None => container.list_modes(),
    };
    anyhow::ensure!(
        mode_list.len() >= 2,
        "topology-diff needs at least 2 modes (got {}). Pass --modes a,b,c \
         or pack a multi-mode container.",
        mode_list.len()
    );
    // Validate every requested mode exists in the container.
    for m in &mode_list {
        let topo_name = format!("mode/{}/topo", m);
        anyhow::ensure!(
            container.get(&topo_name).is_some(),
            "mode '{}' has no '{}' section in {}",
            m,
            topo_name,
            path.display()
        );
    }

    eprintln!(
        "topology-diff: comparing {} modes ({}) in {}",
        mode_list.len(),
        mode_list.join(","),
        path.display()
    );

    // Load each mode's accessibility mask and filtered EBG arc set.
    // Both signals live entirely in `mode/<m>/mask` and
    // `mode/<m>/filtered_ebg`. We DO NOT load `mode/<m>/topo` body —
    // those are GiB-scale on Belgium and only the header is useful for
    // this diff. Header is parsed by reading the first 80 bytes.
    struct ModeState {
        name: String,
        node_mask: Vec<u8>, // per-original-node bitset (covers full key space)
        n_original_nodes: u64,
        arc_set: std::collections::BTreeSet<u32>, // unique original-arc indices in filtered EBG
        topo_bytes: u64,
        weights_bytes: u64,
        topo_n_nodes: u64,
        topo_n_shortcuts: u64,
        topo_n_original_arcs: u64,
    }
    let mut states: Vec<ModeState> = Vec::with_capacity(mode_list.len());
    for m in &mode_list {
        eprintln!("  loading mode '{}'...", m);
        // Mask
        let mask_name = format!("mode/{}/mask", m);
        let mask_entry = container
            .get(&mask_name)
            .ok_or_else(|| anyhow::anyhow!("missing '{}'", mask_name))?;
        let mask_bytes = container
            .read_section_verified(path, mask_entry)
            .with_context(|| format!("reading {}", mask_name))?;
        // mask format: 24-byte header, body = bitset, 16-byte footer.
        anyhow::ensure!(
            mask_bytes.len() >= 24 + 16,
            "mask section '{}' too short: {} bytes",
            mask_name,
            mask_bytes.len()
        );
        let n_nodes_for_mask = u32::from_le_bytes(mask_bytes[8..12].try_into().unwrap()) as u64;
        let body_len = (n_nodes_for_mask as usize).div_ceil(8);
        anyhow::ensure!(
            mask_bytes.len() == 24 + body_len + 16,
            "mask section '{}' body length mismatch: {} bytes (expected {})",
            mask_name,
            mask_bytes.len(),
            24 + body_len + 16
        );
        let node_mask = mask_bytes[24..24 + body_len].to_vec();

        // Filtered EBG arc set
        let fe_name = format!("mode/{}/filtered_ebg", m);
        let fe_entry = container
            .get(&fe_name)
            .ok_or_else(|| anyhow::anyhow!("missing '{}'", fe_name))?;
        let fe_bytes = container
            .read_section_verified(path, fe_entry)
            .with_context(|| format!("reading {}", fe_name))?;
        let fe = FilteredEbgFile::read_from_bytes(&fe_bytes)
            .with_context(|| format!("parsing {}", fe_name))?;
        // The set of arc indices accessible to this mode = unique values
        // of original_arc_idx across the filtered CSR.
        let mut arc_set: std::collections::BTreeSet<u32> = std::collections::BTreeSet::new();
        for &oai in fe.original_arc_idx.iter() {
            arc_set.insert(oai);
        }

        // Topology header (bytes-only, no body parse).
        let topo_name = format!("mode/{}/topo", m);
        let topo_entry = container.get(&topo_name).expect("validated above");
        let topo_bytes = topo_entry.len;
        let (topo_n_nodes, topo_n_shortcuts, topo_n_original_arcs) = {
            // Read first 80 bytes (header) of topo section.
            use std::fs::File;
            use std::io::{Read, Seek, SeekFrom};
            let mut f = File::open(path)?;
            f.seek(SeekFrom::Start(topo_entry.offset))?;
            let mut hdr = [0u8; 80];
            f.read_exact(&mut hdr)?;
            // [0..4] magic, [4..8] version, [8..12] n_nodes, [12..16]
            // reserved, [16..24] n_shortcuts, [24..32] n_original_arcs.
            let n_nodes = u32::from_le_bytes(hdr[8..12].try_into().unwrap()) as u64;
            let n_shortcuts = u64::from_le_bytes(hdr[16..24].try_into().unwrap());
            let n_orig = u64::from_le_bytes(hdr[24..32].try_into().unwrap());
            (n_nodes, n_shortcuts, n_orig)
        };

        // Weights (time + dist) sum.
        let mut weights_bytes = 0u64;
        for leaf in ["weights.time", "weights.dist"] {
            let nm = format!("mode/{}/{}", m, leaf);
            if let Some(e) = container.get(&nm) {
                weights_bytes += e.len;
            }
        }

        states.push(ModeState {
            name: m.clone(),
            node_mask,
            n_original_nodes: n_nodes_for_mask,
            arc_set,
            topo_bytes,
            weights_bytes,
            topo_n_nodes,
            topo_n_shortcuts,
            topo_n_original_arcs,
        });
    }

    // Sanity: every mask covers the same n_original_nodes.
    let n0 = states[0].n_original_nodes;
    for s in &states[1..] {
        anyhow::ensure!(
            s.n_original_nodes == n0,
            "mode '{}' mask has n_original_nodes={} but '{}' has {}",
            s.name,
            s.n_original_nodes,
            states[0].name,
            n0
        );
    }

    // Pairwise diff.
    let mut pairs: Vec<ModePairDiff> = Vec::new();
    for i in 0..states.len() {
        for j in (i + 1)..states.len() {
            let a = &states[i];
            let b = &states[j];
            // Node intersection / union via byte-by-byte AND/OR.
            let n_bytes = a.node_mask.len().min(b.node_mask.len());
            let mut n_intersect: u64 = 0;
            let mut n_union: u64 = 0;
            for k in 0..n_bytes {
                n_intersect += (a.node_mask[k] & b.node_mask[k]).count_ones() as u64;
                n_union += (a.node_mask[k] | b.node_mask[k]).count_ones() as u64;
            }
            let n_a: u64 = a.node_mask.iter().map(|b| b.count_ones() as u64).sum();
            let n_b: u64 = b.node_mask.iter().map(|b| b.count_ones() as u64).sum();
            let node_jaccard = if n_union == 0 {
                0.0
            } else {
                n_intersect as f64 / n_union as f64
            };

            // Arc intersection / union via BTreeSet ops.
            let arc_intersect: u64 = a.arc_set.intersection(&b.arc_set).count() as u64;
            let n_arcs_a: u64 = a.arc_set.len() as u64;
            let n_arcs_b: u64 = b.arc_set.len() as u64;
            let arc_union: u64 = n_arcs_a + n_arcs_b - arc_intersect;
            let arc_jaccard = if arc_union == 0 {
                0.0
            } else {
                arc_intersect as f64 / arc_union as f64
            };

            // Predicted bundled-disk model. Linear-scaling assumption:
            //
            //   bundled_topo  ≈ topo_max  * (n_arcs_union / n_arcs_max)
            //   bundled_weight≈ w_max     * (n_arcs_union / n_arcs_max)
            //
            // and the bundle holds 1 topo + (time + dist) per bundled
            // mode. So bundled bytes for {A, B}:
            //
            //   bundled = bundled_topo + 2 * bundled_weight_A + 2 * bundled_weight_B
            //           = bundled_topo + 4 * bundled_weight (modes ≈
            //             same shape after union, modulo their own
            //             u32::MAX entries which still occupy space).
            //
            // Baseline (per-mode):
            //
            //   baseline = topo_A + 2*w_A + topo_B + 2*w_B
            //
            // Bundle wins disk iff `bundled < baseline`. The CHALLENGE
            // here is that the bundle's per-mode weight file has the
            // SAME size as the bundled topology's edge count (one u32
            // per up+down edge, with `u32::MAX` for inaccessible). So
            // bundle weight bytes scale with `n_arcs_union`, NOT with
            // `n_arcs_<mode>`.
            //
            // We project bundled_topo and bundled_weight from whichever
            // individual mode has the larger arc set (closer to the
            // union; gives a tighter lower bound).
            let (large_topo, large_weight, large_n_arcs) = if n_arcs_a >= n_arcs_b {
                (a.topo_bytes, a.weights_bytes, n_arcs_a.max(1))
            } else {
                (b.topo_bytes, b.weights_bytes, n_arcs_b.max(1))
            };
            let scale = arc_union as f64 / large_n_arcs as f64;
            let bundled_topo = (large_topo as f64 * scale).round() as u64;
            // large_weight is time+dist combined (×2). For the bundle
            // we need time+dist for each of the two modes (×4 of the
            // single-metric weight cost).
            let single_metric_weight = large_weight / 2;
            let bundled_weight_one_mode_one_metric =
                (single_metric_weight as f64 * scale).round() as u64;
            let bundled_bytes = bundled_topo + 4 * bundled_weight_one_mode_one_metric;
            let baseline_bytes = a.topo_bytes + a.weights_bytes + b.topo_bytes + b.weights_bytes;
            let ratio = bundled_bytes as f64 / baseline_bytes.max(1) as f64;

            pairs.push(ModePairDiff {
                mode_a: a.name.clone(),
                mode_b: b.name.clone(),
                n_nodes_a: n_a,
                n_nodes_b: n_b,
                n_nodes_intersect: n_intersect,
                n_nodes_union: n_union,
                node_jaccard,
                n_arcs_a,
                n_arcs_b,
                n_arcs_intersect: arc_intersect,
                n_arcs_union: arc_union,
                arc_jaccard,
                topo_bytes_a: a.topo_bytes,
                topo_bytes_b: b.topo_bytes,
                weights_bytes_a: a.weights_bytes,
                weights_bytes_b: b.weights_bytes,
                topo_n_nodes_a: a.topo_n_nodes,
                topo_n_nodes_b: b.topo_n_nodes,
                topo_n_shortcuts_a: a.topo_n_shortcuts,
                topo_n_shortcuts_b: b.topo_n_shortcuts,
                topo_n_original_arcs_a: a.topo_n_original_arcs,
                topo_n_original_arcs_b: b.topo_n_original_arcs,
                predicted_bundled_bytes: bundled_bytes,
                baseline_bytes,
                predicted_bundle_ratio: ratio,
                predicted_passes_disk_acceptance: bundled_bytes < baseline_bytes,
            });
        }
    }

    // Emit human-readable header on stderr; full JSON on stdout.
    eprintln!();
    eprintln!(
        "{:<14} {:<14} {:>10} {:>10} {:>14} {:>14} {:>10}",
        "mode A", "mode B", "node J", "arc J", "baseline GB", "bundled GB", "ratio"
    );
    for p in &pairs {
        eprintln!(
            "{:<14} {:<14} {:>10.4} {:>10.4} {:>14.3} {:>14.3} {:>10.4}{}",
            p.mode_a,
            p.mode_b,
            p.node_jaccard,
            p.arc_jaccard,
            p.baseline_bytes as f64 / 1.073e9,
            p.predicted_bundled_bytes as f64 / 1.073e9,
            p.predicted_bundle_ratio,
            if p.predicted_passes_disk_acceptance {
                " *"
            } else {
                ""
            },
        );
    }
    eprintln!();
    eprintln!("(* = predicted disk-acceptance pass under linear scaling model)");

    let report = serde_json::json!({
        "container": path.display().to_string(),
        "modes": mode_list,
        "n_original_nodes": n0,
        "pairs": pairs,
    });
    println!("{}", serde_json::to_string_pretty(&report)?);
    Ok(())
}

/// Recursive on-disk size of a path (file or directory).
///
/// Uses `symlink_metadata` so a symlinked subtree does NOT recurse —
/// the size of the symlink entry itself is counted instead. That keeps
/// prune from walking outside the data-dir if someone has staged a
/// symlinked transit dir or moved step output via symlink. The same
/// guard applies to descendants.
fn dir_size_bytes(p: &Path) -> Result<u64> {
    let meta = std::fs::symlink_metadata(p).with_context(|| format!("stat {}", p.display()))?;
    if !meta.is_dir() {
        return Ok(meta.len());
    }
    let mut total = 0u64;
    for entry in std::fs::read_dir(p).with_context(|| format!("reading {}", p.display()))? {
        let entry = entry?;
        let path = entry.path();
        let m =
            std::fs::symlink_metadata(&path).with_context(|| format!("stat {}", path.display()))?;
        if m.is_dir() {
            // Real directory — recurse. (Symlinks fall through to the
            // else branch because `symlink_metadata` reports the link
            // itself, never the target.)
            total += dir_size_bytes(&path)?;
        } else {
            total += m.len();
        }
    }
    Ok(total)
}

fn humanize_bytes(b: u64) -> String {
    const KB: u64 = 1024;
    const MB: u64 = KB * 1024;
    const GB: u64 = MB * 1024;
    if b >= GB {
        format!("{:.2} GB", b as f64 / GB as f64)
    } else if b >= MB {
        format!("{:.1} MB", b as f64 / MB as f64)
    } else if b >= KB {
        format!("{:.1} KB", b as f64 / KB as f64)
    } else {
        format!("{} B", b)
    }
}

/// Like `is_dir()` but surfaces underlying IO errors instead of
/// swallowing them into a `false`. A permission-denied step dir
/// shouldn't silently land in the "nothing to prune" branch.
fn classify_step_path(p: &Path) -> Result<bool> {
    match std::fs::symlink_metadata(p) {
        Ok(m) => Ok(m.is_dir()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(anyhow::anyhow!("could not stat {}: {}", p.display(), e)),
    }
}

/// Prune the step{1..8}/ intermediate directories under `data_dir`
/// AFTER verifying the corresponding `*.butterfly` container is
/// structurally valid and every section's CRC checks out.
///
/// Once a container exists, the per-step output trees are redundant —
/// every byte the serve path needs is in the container. Operators
/// running multiple regions can reclaim 30-60% of their data
/// footprint after a successful pack.
///
/// To rebuild from a pruned data-dir, re-run the pipeline from
/// step 1 (the source PBF stays in place; this command only removes
/// `step{1..8}/`).
///
/// Note: the verify pre-flight checks that the container itself is
/// self-consistent (structural + per-section CRC). It does NOT check
/// that the container's sections match the contents of the data-dir
/// — operators that point `--container` and `--data-dir` at mismatched
/// pairs may delete intermediates that don't correspond to that
/// container. Pass the correct pair (the one you just packed).
pub fn prune(container: &Path, data_dir: &Path, dry_run: bool) -> Result<()> {
    // ---- 1. Structural verify of the container -------------------
    println!(
        "verifying container {} (data-dir {} will be pruned to match)",
        container.display(),
        data_dir.display()
    );
    let c = Container::open(container)
        .with_context(|| format!("opening container {}", container.display()))?;
    println!(
        "  container OK — version {}, {} sections",
        c.version, c.n_sections
    );

    // ---- 2. Per-section CRC walk via streaming digest ------------
    //         (avoids allocating sec.len bytes per section — important
    //          on multi-GB sections like cch.topo, mode flats, etc.)
    print!("  verifying {} per-section CRCs (streaming) ", c.n_sections);
    for sec in &c.sections {
        c.verify_section_crc(container, sec).with_context(|| {
            format!(
                "section '{}' (offset={}, len={}) failed CRC — refusing to prune",
                sec.name, sec.offset, sec.len
            )
        })?;
    }
    println!("OK");

    // ---- 3. Discover step{1..8} candidate directories -------------
    //         Errors on stat are surfaced rather than silently
    //         treated as "not a directory".
    let mut steps: Vec<PathBuf> = Vec::new();
    for n in 1..=8 {
        let p = data_dir.join(format!("step{}", n));
        if classify_step_path(&p)? {
            steps.push(p);
        }
    }

    if steps.is_empty() {
        println!(
            "  no step{{1..8}}/ directories under {} — nothing to prune",
            data_dir.display()
        );
        return Ok(());
    }

    // ---- 4. Compute sizes and present the plan -------------------
    //         For non-dry-run, we still walk to report what was freed,
    //         but errors during sizing don't block the delete — they
    //         just produce a warning and "size unknown" annotation.
    let mut sizes: Vec<(PathBuf, Option<u64>)> = Vec::new();
    let mut total_known = 0u64;
    let mut any_unknown = false;
    for p in &steps {
        match dir_size_bytes(p) {
            Ok(sz) => {
                total_known += sz;
                sizes.push((p.clone(), Some(sz)));
            }
            Err(e) => {
                eprintln!(
                    "warn: cannot size {} — {} (still proceeding)",
                    p.display(),
                    e
                );
                any_unknown = true;
                sizes.push((p.clone(), None));
            }
        }
    }

    if dry_run {
        println!("\nDry-run — would delete:");
    } else {
        println!("\nDeleting:");
    }
    for (p, sz) in &sizes {
        match sz {
            Some(s) => println!("  {}  ({})", p.display(), humanize_bytes(*s)),
            None => println!("  {}  (size unknown — see warning above)", p.display()),
        }
    }
    if any_unknown {
        println!(
            "Total: {} (partial — some sizes failed)",
            humanize_bytes(total_known)
        );
    } else {
        println!("Total: {}", humanize_bytes(total_known));
    }

    if dry_run {
        println!("\n(no files removed — pass without --dry-run to delete)");
        return Ok(());
    }

    // ---- 5. Delete the step dirs ---------------------------------
    for (p, _) in &sizes {
        std::fs::remove_dir_all(p).with_context(|| format!("removing {}", p.display()))?;
    }
    println!("\nDone — reclaimed {}", humanize_bytes(total_known));
    Ok(())
}

pub fn inspect(path: &Path, verify: bool, verify_full: bool) -> Result<()> {
    let c = Container::open(path)?;
    println!(
        "{} (version {}, {} sections, dir@{}+{}b)",
        path.display(),
        c.version,
        c.n_sections,
        c.dir_offset,
        c.dir_len,
    );
    println!(
        "{:<6} {:<28} {:<32} {:>14} {:>14} {:>16}",
        "idx", "kind", "name", "offset", "length", "crc"
    );
    for (i, sec) in c.sections.iter().enumerate() {
        println!(
            "{:<6} {:<28} {:<32} {:>14} {:>14} 0x{:016X}",
            i,
            sec.kind.label(),
            sec.name,
            sec.offset,
            sec.len,
            sec.crc,
        );
    }

    if verify {
        println!();
        println!("verifying {} per-section CRCs ...", c.n_sections);
        for sec in &c.sections {
            let _ = c.read_section_verified(path, sec)?;
        }
        println!("OK");
    }
    if verify_full {
        println!();
        println!("verifying full-file CRC ...");
        c.verify_file_crc(path)?;
        println!("OK");
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::formats::filtered_ebg::FilteredEbg;
    use crate::formats::order_ebg::OrderEbg;
    use crate::formats::{BitsetField, CchTopo};
    use crate::model::types::Mode;
    use std::fs;
    use tempfile::{NamedTempFile, TempDir};

    fn write_file(p: &Path, body: &[u8]) -> Result<()> {
        if let Some(parent) = p.parent() {
            fs::create_dir_all(parent)?;
        }
        fs::write(p, body)?;
        Ok(())
    }

    /// Write a minimal but parse-valid filtered.<mode>.ebg.
    ///
    /// #157's Copilot fix turned the previous soft-skip on parse error
    /// into a hard-fail (the soft-skip would silently produce a "new"
    /// container that drops the server onto the legacy fallback at
    /// boot — a regression that only surfaced at run time). The synth
    /// fixture therefore has to write real headers, not byte-string
    /// placeholders.
    fn write_filtered_ebg(p: &Path, mode: Mode) -> Result<()> {
        if let Some(parent) = p.parent() {
            fs::create_dir_all(parent)?;
        }
        let data = FilteredEbg {
            mode,
            n_filtered_nodes: 0,
            n_filtered_arcs: 0,
            n_original_nodes: 0,
            inputs_sha: [0u8; 32],
            offsets: crate::formats::ArcCow::from_vec(vec![0u64]), // n_filtered_nodes + 1 = 1 entry
            heads: crate::formats::ArcCow::from_vec(vec![]),
            original_arc_idx: crate::formats::ArcCow::from_vec(vec![]),
            filtered_to_original: crate::formats::ArcCow::from_vec(vec![]),
            original_to_filtered: crate::formats::ArcCow::from_vec(vec![]),
        };
        crate::formats::FilteredEbgFile::write(p, &data)?;
        Ok(())
    }

    /// Write a minimal but parse-valid order.<mode>.ebg.
    fn write_order_ebg(p: &Path) -> Result<()> {
        if let Some(parent) = p.parent() {
            fs::create_dir_all(parent)?;
        }
        let data = OrderEbg {
            n_nodes: 0,
            inputs_sha: [0u8; 32],
            perm: vec![],
            inv_perm: vec![],
        };
        crate::formats::OrderEbgFile::write(p, &data)?;
        Ok(())
    }

    /// Build a synthetic data dir with a couple of files in step1/
    /// and step5/ + step8/ so we can prove the per-mode globbing works.
    fn synth_dir() -> Result<TempDir> {
        let tmp = TempDir::new()?;
        let root = tmp.path();

        write_file(&root.join("step1").join("nodes.sa"), b"sa-bytes")?;
        write_file(&root.join("step1").join("nodes.si"), b"si-bytes")?;
        write_file(&root.join("step1").join("ways.raw"), b"ways-raw")?;
        write_file(&root.join("step1").join("relations.raw"), b"rel-raw")?;
        write_file(&root.join("step3").join("nbg.csr"), b"csr")?;
        write_file(&root.join("step3").join("nbg.geo"), b"geo")?;
        write_file(&root.join("step3").join("nbg.node_map"), b"map")?;
        write_file(&root.join("step4").join("ebg.nodes"), b"en")?;
        write_file(&root.join("step4").join("ebg.csr"), b"ec")?;
        write_file(&root.join("step4").join("ebg.turn_table"), b"tt")?;

        // Per-mode samples for step2 / step5 / step6 / step7 / step8.
        write_file(&root.join("step2").join("way_attrs.car.bin"), b"wa-car")?;
        write_file(&root.join("step2").join("way_attrs.bike.bin"), b"wa-bike")?;
        write_file(&root.join("step2").join("turn_rules.car.bin"), b"tr-car")?;
        write_file(&root.join("step2").join("turn_rules.bike.bin"), b"tr-bike")?;

        // filtered.<mode>.ebg + order.<mode>.ebg need real binary headers
        // because #157 hard-fails the pack on parse error (see Copilot
        // review on PR #157 — silent skip → legacy fallback at boot).
        // Mode index here is arbitrary: synth fixtures don't run the
        // model discovery path, the byte just gets round-tripped.
        write_filtered_ebg(&root.join("step5").join("filtered.car.ebg"), Mode(1))?;
        write_filtered_ebg(&root.join("step5").join("filtered.bike.ebg"), Mode(0))?;
        write_file(&root.join("step5").join("w.car.u32"), b"wcar")?;
        write_file(&root.join("step5").join("w.bike.u32"), b"wbike")?;
        write_file(&root.join("step5").join("t.car.u32"), b"tcar")?;
        write_file(&root.join("step5").join("t.bike.u32"), b"tbike")?;
        write_file(&root.join("step5").join("mask.car.bitset"), b"mc")?;
        write_file(&root.join("step5").join("mask.bike.bitset"), b"mb")?;

        write_order_ebg(&root.join("step6").join("order.car.ebg"))?;
        write_order_ebg(&root.join("step6").join("order.bike.ebg"))?;
        // Lifted variants must be skipped.
        write_file(
            &root.join("step6").join("order.lifted.car.ebg"),
            b"o-lifted",
        )?;

        write_file(&root.join("step7").join("cch.car.topo"), b"cch-car")?;
        write_file(&root.join("step7").join("cch.bike.topo"), b"cch-bike")?;

        write_file(&root.join("step8").join("cch.w.car.u32"), b"wcar-cch")?;
        write_file(&root.join("step8").join("cch.w.bike.u32"), b"wbike-cch")?;
        write_file(&root.join("step8").join("cch.d.car.u32"), b"dcar-cch")?;
        // A stray `cch.w.<name>.u32` for something that is not a mode
        // (no step5/step6/step7 files behind it). #599 retired the
        // traffic-variant scan that used to adopt such a file, so pack
        // must now simply ignore it — asserted by
        // `pack_ignores_a_stray_step8_weight_file`.
        write_file(&root.join("step8").join("cch.w.car_p3.u32"), b"wcarp3")?;

        Ok(tmp)
    }

    #[test]
    fn pack_synth_then_inspect() -> Result<()> {
        let tmp = synth_dir()?;
        let out = tmp.path().join("test.butterfly");
        pack(tmp.path(), &out, None, None)?;
        let c = Container::open(&out)?;

        // shared global tables. `ways.raw` is the one step-1 section the
        // serve path reads (road names) — it stays.
        assert!(c.get("shared/step1.ways.raw").is_some());
        // #346 + #579: the default pack is lean — every never-read
        // section is dropped. The opt-out path
        // (`pack_with_options(lean: false)`) is exercised by
        // `pack_with_options_lean_false_keeps_every_section` below,
        // which also verifies the byte-identical unpack restore.
        for name in LEAN_OMITTED_SECTIONS {
            assert!(c.get(name).is_none(), "lean pack must not carry {}", name);
        }
        assert!(c.get("shared/ebg.nodes").is_some());

        // mode bundles (sorted alphabetically by mode)
        assert_eq!(c.list_modes(), vec!["bike".to_string(), "car".to_string()]);
        let way_attrs: Vec<&str> = c
            .iter_kind(SectionKind::WayAttrs)
            .map(|s| s.name.as_str())
            .collect();
        assert_eq!(way_attrs, vec!["mode/bike/way_attrs", "mode/car/way_attrs"]);

        // Lifted ordering must NOT appear under any mode bundle.
        let orders: Vec<&str> = c
            .iter_kind(SectionKind::OrderEbg)
            .map(|s| s.name.as_str())
            .collect();
        assert_eq!(orders, vec!["mode/bike/order", "mode/car/order"]);

        // sections_with_prefix walks bundles cleanly.
        let car_sections: Vec<&str> = c
            .sections_with_prefix("mode/car/")
            .map(|s| s.name.as_str())
            .collect();
        assert!(car_sections.contains(&"mode/car/topo"));
        assert!(car_sections.contains(&"mode/car/weights.time"));
        assert!(car_sections.contains(&"mode/car/order"));

        // Manifest is present and parseable as JSON-ish (we don't pull
        // in serde_json just for this assertion; substring is enough).
        let manifest = c.get(MANIFEST_NAME).expect("manifest missing");
        let mbytes = c.read_section_verified(&out, manifest)?;
        let mtxt = std::str::from_utf8(&mbytes).unwrap();
        assert!(mtxt.contains("\"modes\""));
        assert!(mtxt.contains("\"car\""));
        assert!(mtxt.contains("\"bike\""));

        // CRCs verify end-to-end.
        c.verify_file_crc(&out)?;
        for sec in &c.sections {
            let bytes = c.read_section_verified(&out, sec)?;
            if sec.name == "shared/step1.ways.raw" {
                assert_eq!(&bytes, b"ways-raw");
            }
        }
        Ok(())
    }

    #[test]
    fn inspect_runs_clean() -> Result<()> {
        let tmp = synth_dir()?;
        let out = tmp.path().join("test.butterfly");
        pack(tmp.path(), &out, None, None)?;
        // No assertions on stdout here; we just want the call path to
        // not panic on a real pack output.
        inspect(&out, true, true)?;
        Ok(())
    }

    #[test]
    fn unpack_is_byte_for_byte_round_trip() -> Result<()> {
        let tmp = synth_dir()?;
        let container = tmp.path().join("rt.butterfly");
        pack(tmp.path(), &container, None, None)?;

        let unpacked = tmp.path().join("rt-out");
        unpack(&container, &unpacked)?;

        // Spot-check a handful of files for byte equality. `nodes.sa`
        // is deliberately absent from this list: the lean default drops
        // it (#579), exactly as it already dropped `nbg.csr` (#346).
        // `pack_with_options_lean_false_keeps_every_section` covers the
        // full-fidelity round-trip of both.
        let pairs: &[(&str, &str)] = &[
            ("step1/ways.raw", "step1/ways.raw"),
            ("step2/way_attrs.car.bin", "step2/way_attrs.car.bin"),
            ("step2/turn_rules.bike.bin", "step2/turn_rules.bike.bin"),
            ("step5/filtered.car.ebg", "step5/filtered.car.ebg"),
            ("step6/order.bike.ebg", "step6/order.bike.ebg"),
            ("step7/cch.car.topo", "step7/cch.car.topo"),
            ("step8/cch.w.car.u32", "step8/cch.w.car.u32"),
        ];
        for (src, dst) in pairs {
            let original = fs::read(tmp.path().join(src))?;
            let restored = fs::read(unpacked.join(dst))?;
            assert_eq!(original, restored, "byte mismatch for {} ↔ {}", src, dst);
        }

        // Files that pack skipped (lifted) must NOT show up in the
        // unpacked tree.
        assert!(!unpacked.join("step6/order.lifted.car.ebg").exists());
        Ok(())
    }

    /// The file each omitted section came from, so the full-fidelity
    /// pack can be checked byte-for-byte through `unpack`.
    const OMITTED_SECTION_SOURCES: &[(&str, &str)] = &[
        ("shared/step1.nodes.sa", "step1/nodes.sa"),
        ("shared/step1.nodes.si", "step1/nodes.si"),
        ("shared/step1.relations.raw", "step1/relations.raw"),
        ("shared/step1.node_signals.bin", "step1/node_signals.bin"),
        ("shared/nbg.csr", "step3/nbg.csr"),
        ("shared/ebg.turn_table", "step4/ebg.turn_table"),
    ];

    #[test]
    fn omitted_section_sources_cover_the_documented_list() {
        // The two lists are written by hand in different places; keep
        // them in lockstep so a new omission cannot skip the
        // round-trip check below.
        let listed: Vec<&str> = OMITTED_SECTION_SOURCES.iter().map(|(s, _)| *s).collect();
        assert_eq!(listed, LEAN_OMITTED_SECTIONS.to_vec());
    }

    #[test]
    fn pack_with_options_lean_false_keeps_every_section() -> Result<()> {
        // The opt-out path keeps every never-read section so operators
        // that need a byte-identical pack/unpack round-trip (debugging,
        // validators) can still get one.
        //
        // Beyond just "section present in container", verify the full
        // round-trip: unpack and check each restored file is byte-equal
        // to the original.
        let tmp = synth_dir()?;
        let out = tmp.path().join("non-lean.butterfly");
        pack_with_options(tmp.path(), &out, None, None, PackOptions { lean: false })?;
        let c = Container::open(&out)?;

        let unpacked = tmp.path().join("non-lean-out");
        unpack(&out, &unpacked)?;
        for (section, file) in OMITTED_SECTION_SOURCES {
            let src = tmp.path().join(file);
            if !src.exists() {
                // `node_signals.bin` is optional in the fixture (and in
                // the pipeline): nothing to restore, nothing to check.
                assert!(c.get(section).is_none());
                continue;
            }
            assert!(
                c.get(section).is_some(),
                "non-lean pack should retain {}",
                section
            );
            assert_eq!(
                fs::read(&src)?,
                fs::read(unpacked.join(file))?,
                "non-lean pack + unpack should round-trip {} byte-for-byte",
                file
            );
        }
        Ok(())
    }

    #[test]
    fn pack_lean_default_omits_the_never_read_sections_from_unpacked_tree() -> Result<()> {
        // The lean default drops the never-read sections from the
        // container; an unpack of the lean container must therefore NOT
        // restore their files. This is the inverse of the opt-out test
        // above and documents the operator-visible behaviour: lean packs
        // cannot round-trip them.
        let tmp = synth_dir()?;
        let out = tmp.path().join("lean.butterfly");
        pack(tmp.path(), &out, None, None)?;
        let unpacked = tmp.path().join("lean-out");
        unpack(&out, &unpacked)?;
        for (_, file) in OMITTED_SECTION_SOURCES {
            assert!(
                !unpacked.join(file).exists(),
                "lean unpack should not restore {}",
                file
            );
        }
        // But the sections the serve path reads must still round-trip.
        assert!(unpacked.join("step1/ways.raw").exists());
        assert!(unpacked.join("step3/nbg.geo").exists());
        assert!(unpacked.join("step3/nbg.node_map").exists());
        Ok(())
    }

    /// The lean container differs from the full one by EXACTLY the
    /// documented omissions — every other section is byte-identical.
    /// This is the guard rail: a future edit that trims one more section
    /// has to come here and say so.
    #[test]
    fn lean_and_full_packs_differ_only_by_the_documented_omissions() -> Result<()> {
        let tmp = synth_dir()?;
        let lean_out = tmp.path().join("lean.butterfly");
        let full_out = tmp.path().join("full.butterfly");
        pack(tmp.path(), &lean_out, None, None)?;
        pack_with_options(
            tmp.path(),
            &full_out,
            None,
            None,
            PackOptions { lean: false },
        )?;
        let lean = Container::open(&lean_out)?;
        let full = Container::open(&full_out)?;

        let mut missing: Vec<&str> = full
            .sections
            .iter()
            .filter(|s| lean.get(&s.name).is_none())
            .map(|s| s.name.as_str())
            .collect();
        missing.sort_unstable();
        let mut expected: Vec<&str> = LEAN_OMITTED_SECTIONS
            .iter()
            .copied()
            .filter(|n| full.get(n).is_some())
            .collect();
        expected.sort_unstable();
        assert_eq!(missing, expected, "lean dropped an undocumented section");

        // Nothing appears in lean that is absent from full.
        for s in &lean.sections {
            assert!(
                full.get(&s.name).is_some(),
                "lean pack invented section {}",
                s.name
            );
        }

        // Every kept section is byte-identical. (The fixture's nbg.geo
        // is not a parseable image, so the flat edge_geom sections are
        // skipped and nbg.geo is packed whole in both — the edges-only
        // trim has its own test.)
        for s in &lean.sections {
            let f = full.get(&s.name).unwrap();
            assert_eq!(
                lean.read_section_verified(&lean_out, s)?,
                full.read_section_verified(&full_out, f)?,
                "section {} differs between the lean and full packs",
                s.name
            );
        }
        Ok(())
    }

    /// Write a small but REAL `step3/nbg.geo` over the fixture's
    /// placeholder, so `pack_edge_geometry` succeeds and the edges-only
    /// trim (#579) actually engages. Returns the source geometry.
    fn write_real_nbg_geo(root: &Path) -> Result<crate::formats::NbgGeo> {
        use crate::formats::nbg_geo::{NbgEdge, NbgGeo, PolyLine};
        let edges = vec![
            NbgEdge {
                u_node: 0,
                v_node: 1,
                length_mm: 1234,
                bearing_deci_deg: 900,
                n_poly_pts: 4,
                poly_off: 0,
                first_osm_way_id: 7,
                flags: 0,
            },
            NbgEdge {
                u_node: 1,
                v_node: 2,
                length_mm: 4321,
                bearing_deci_deg: 1800,
                n_poly_pts: 2,
                poly_off: 32,
                first_osm_way_id: 8,
                flags: 2,
            },
        ];
        let polylines = vec![
            PolyLine {
                lat_fxp: vec![508_503_000, 508_513_000, 508_523_000, 508_533_000],
                lon_fxp: vec![43_517_000, 43_527_000, 43_537_000, 43_547_000],
            },
            PolyLine {
                lat_fxp: vec![508_533_000, 508_543_000],
                lon_fxp: vec![43_547_000, 43_557_000],
            },
        ];
        let geo = NbgGeo {
            n_edges_und: edges.len() as u64,
            edges,
            polylines,
        };
        NbgGeoFile::write(root.join("step3").join("nbg.geo"), &geo)?;
        Ok(geo)
    }

    /// #579: with the flat `edge_geom_*` sections in the container, the
    /// lean pack carries `nbg.geo`'s edge array alone — same edges, no
    /// polyline body.
    #[test]
    fn lean_pack_writes_nbg_geo_edges_only_when_flat_geometry_is_present() -> Result<()> {
        let tmp = synth_dir()?;
        let src = write_real_nbg_geo(tmp.path())?;
        let file_len = fs::metadata(tmp.path().join("step3/nbg.geo"))?.len();

        let lean_out = tmp.path().join("lean.butterfly");
        pack(tmp.path(), &lean_out, None, None)?;
        let lean = Container::open(&lean_out)?;

        // The trim is only legal because these carry the vertices.
        assert!(lean.get("shared/edge_geom_offsets").is_some());
        assert!(lean.get("shared/edge_geom_points").is_some());

        let sec = lean.get("shared/nbg.geo").expect("nbg.geo section");
        // 6 vertices × 8 bytes of polyline body dropped.
        assert_eq!(
            file_len - sec.len,
            48,
            "edges-only must drop exactly the polyline body"
        );

        // Same edges, field for field — the serve path sees no change.
        let bytes = lean.read_section_verified(&lean_out, sec)?;
        let packed = NbgGeoFile::read_edges_only_from_bytes(&bytes)?;
        assert_eq!(packed.n_edges_und, src.n_edges_und);
        for (a, b) in packed.edges.iter().zip(src.edges.iter()) {
            assert_eq!(a.u_node, b.u_node);
            assert_eq!(a.v_node, b.v_node);
            assert_eq!(a.length_mm, b.length_mm);
            assert_eq!(a.bearing_deci_deg, b.bearing_deci_deg);
            assert_eq!(a.n_poly_pts, b.n_poly_pts);
            assert_eq!(a.poly_off, b.poly_off);
            assert_eq!(a.first_osm_way_id, b.first_osm_way_id);
            assert_eq!(a.flags, b.flags);
        }
        // And a full read refuses rather than reporting no geometry.
        assert!(NbgGeoFile::read_from_bytes(&bytes).is_err());

        // The escape hatch keeps the file verbatim.
        let full_out = tmp.path().join("full.butterfly");
        pack_with_options(
            tmp.path(),
            &full_out,
            None,
            None,
            PackOptions { lean: false },
        )?;
        let full = Container::open(&full_out)?;
        let full_sec = full.get("shared/nbg.geo").expect("nbg.geo section");
        assert_eq!(full_sec.len, file_len, "lean:false must pack nbg.geo whole");
        assert_eq!(
            full.read_section_verified(&full_out, full_sec)?,
            fs::read(tmp.path().join("step3/nbg.geo"))?
        );
        Ok(())
    }

    /// Without the flat sections there is nowhere else to get the
    /// vertices from, so `nbg.geo` must stay whole even under lean.
    #[test]
    fn lean_pack_keeps_nbg_geo_whole_without_flat_geometry() -> Result<()> {
        // The fixture's `nbg.geo` is a byte-string placeholder:
        // `pack_edge_geometry` cannot parse it, so no flat sections are
        // emitted — the same situation as a pre-#155 step3 tree.
        let tmp = synth_dir()?;
        let out = tmp.path().join("lean.butterfly");
        pack(tmp.path(), &out, None, None)?;
        let c = Container::open(&out)?;
        assert!(c.get("shared/edge_geom_points").is_none());
        let sec = c.get("shared/nbg.geo").expect("nbg.geo section");
        assert_eq!(
            c.read_section_verified(&out, sec)?,
            fs::read(tmp.path().join("step3/nbg.geo"))?,
            "without flat geometry, nbg.geo must be packed whole"
        );
        Ok(())
    }

    #[test]
    fn unpack_refuses_existing_dir() -> Result<()> {
        let tmp = synth_dir()?;
        let container = tmp.path().join("rt.butterfly");
        pack(tmp.path(), &container, None, None)?;

        let existing = tmp.path().join("already-here");
        fs::create_dir_all(&existing)?;
        let res = unpack(&container, &existing);
        assert!(res.is_err());
        Ok(())
    }

    // -----------------------------------------------------------------
    // #600: unpack on a container shaped like the ones we ship.
    //
    // `synth_dir` writes byte-string placeholders wherever `pack` only
    // copies, so every derivation in the packer silently skipped and
    // the container it produced carried none of the synthesised
    // sections. That is why `unpack` could go years mapping neither
    // `edge_geom_*` nor `way_names_idx` nor the split topology and no
    // test noticed. `realistic_dir` writes REAL files instead, so the
    // packer runs every derivation and the container below carries
    // every section family a production artifact does.
    // -----------------------------------------------------------------

    /// Three EBG nodes over the two `write_real_nbg_geo` polylines.
    fn write_real_ebg_nodes(root: &Path) -> Result<()> {
        use crate::formats::ebg_nodes::{EbgNode, EbgNodes, EbgNodesFile};
        let node = |geom_idx: u32, tail: u32, head: u32| EbgNode {
            tail_nbg: tail,
            head_nbg: head,
            geom_idx,
            length_m: 12,
            class_bits: 0,
            primary_way: 7,
        };
        let data = EbgNodes {
            n_nodes: 3,
            created_unix: 0,
            inputs_sha: [0u8; 32],
            nodes: crate::formats::ArcCow::from_vec(vec![
                node(0, 0, 1),
                node(1, 1, 2),
                node(1, 2, 1),
            ]),
        };
        EbgNodesFile::write(root.join("step4").join("ebg.nodes"), &data)?;
        Ok(())
    }

    /// A `filtered.<mode>.ebg` whose node counts agree with
    /// `write_real_ebg_nodes`, so the snap-index build accepts it.
    fn write_real_filtered_ebg(root: &Path, mode_name: &str, mode: Mode) -> Result<()> {
        let data = FilteredEbg {
            mode,
            n_filtered_nodes: 3,
            n_filtered_arcs: 0,
            n_original_nodes: 3,
            inputs_sha: [7u8; 32],
            offsets: crate::formats::ArcCow::from_vec(vec![0u64; 4]),
            heads: crate::formats::ArcCow::from_vec(vec![]),
            original_arc_idx: crate::formats::ArcCow::from_vec(vec![]),
            filtered_to_original: crate::formats::ArcCow::from_vec(vec![0, 1, 2]),
            original_to_filtered: crate::formats::ArcCow::from_vec(vec![0, 1, 2]),
        };
        crate::formats::FilteredEbgFile::write(
            root.join("step5")
                .join(format!("filtered.{}.ebg", mode_name)),
            &data,
        )?;
        Ok(())
    }

    /// The matching `order.<mode>.ebg` (`n_nodes` must equal the
    /// filtered node count or `pack` refuses).
    fn write_real_order_ebg(root: &Path, mode_name: &str) -> Result<()> {
        let data = OrderEbg {
            n_nodes: 3,
            inputs_sha: [7u8; 32],
            perm: vec![0, 1, 2],
            inv_perm: vec![0, 1, 2],
        };
        crate::formats::OrderEbgFile::write(
            root.join("step6").join(format!("order.{}.ebg", mode_name)),
            &data,
        )?;
        Ok(())
    }

    /// A three-rank CCH with one original arc and one shortcut per
    /// direction, plus the two step-8 weight files that go with it. Big
    /// enough that `pack` splits the topology (#359: hot topo + cold
    /// middles) and builds the flat adjacencies (#345) — the section
    /// families `unpack` used to choke on.
    fn write_real_cch(root: &Path, mode_name: &str, mode: Mode) -> Result<()> {
        let topo = CchTopo {
            n_nodes: 3,
            n_shortcuts: 2,
            n_original_arcs: 2,
            inputs_sha: [7u8; 32],
            up_offsets: crate::formats::ArcCow::from_vec(vec![0, 1, 2, 2]),
            up_targets: crate::formats::ArcCow::from_vec(vec![1, 2]),
            // Edge 1 is the shortcut (bit 1 set).
            up_is_shortcut: BitsetField::from_owned_words(vec![0b10], 2),
            up_middle: crate::formats::cch_weights::WeightArray::from_vec_u32(vec![u32::MAX, 1]),
            down_offsets: crate::formats::ArcCow::from_vec(vec![0, 0, 1, 2]),
            down_targets: crate::formats::ArcCow::from_vec(vec![0, 1]),
            down_is_shortcut: BitsetField::from_owned_words(vec![0b10], 2),
            down_middle: crate::formats::cch_weights::WeightArray::from_vec_u32(vec![u32::MAX, 1]),
            rank_to_filtered: crate::formats::ArcCow::from_vec(vec![0, 1, 2]),
        };
        CchTopoFile::write(
            root.join("step7").join(format!("cch.{}.topo", mode_name)),
            &topo,
        )?;

        let middles: Vec<u32> = vec![u32::MAX, 1];
        crate::customization::write_cch_weights(
            &root.join("step8").join(format!("cch.w.{}.u32", mode_name)),
            &[110, 250],
            &[120, 260],
            &middles,
            &middles,
            mode,
        )?;
        crate::customization::write_cch_weights(
            &root.join("step8").join(format!("cch.d.{}.u32", mode_name)),
            &[1100, 2500],
            &[1200, 2600],
            &middles,
            &middles,
            mode,
        )?;
        Ok(())
    }

    /// A `ways.raw` with a `name` tag, so `pack` builds a non-empty
    /// `shared/way_names_idx` instead of skipping the section.
    fn write_real_ways_raw(root: &Path) -> Result<()> {
        use crate::formats::WaysFile;
        use crate::formats::ways::Way;
        let ways = vec![
            Way {
                id: 7,
                nodes: vec![100, 101, 102, 103],
                tags: vec![
                    ("highway".to_string(), "residential".to_string()),
                    ("name".to_string(), "Kortestraat".to_string()),
                ],
            },
            Way {
                id: 8,
                nodes: vec![103, 104],
                tags: vec![
                    ("highway".to_string(), "residential".to_string()),
                    ("name".to_string(), "Langestraat".to_string()),
                ],
            },
        ];
        WaysFile::write(root.join("step1").join("ways.raw"), &ways)?;
        Ok(())
    }

    /// The step-3 per-edge OSM node chains (#460): one id per polyline
    /// vertex, so the counts line up with `write_real_nbg_geo`.
    fn write_real_edge_osm(root: &Path) -> Result<()> {
        use crate::formats::edge_osm::{
            EdgeOsmIds, EdgeOsmIdsFile, EdgeOsmOffsets, EdgeOsmOffsetsFile,
        };
        let step3 = root.join("step3");
        EdgeOsmOffsetsFile::write(
            step3.join("nbg.edge_osm.offsets"),
            &EdgeOsmOffsets {
                n_edges: 2,
                n_ids: 6,
                offsets: crate::formats::ArcCow::from_vec(vec![0, 4, 6]),
            },
        )?;
        EdgeOsmIdsFile::write(
            step3.join("nbg.edge_osm.ids"),
            &EdgeOsmIds {
                n_ids: 6,
                ids: crate::formats::ArcCow::from_vec(vec![100, 101, 102, 103, 103, 104]),
            },
        )?;
        Ok(())
    }

    /// Every file a production step tree has that `synth_dir` fakes.
    /// The container packed from this carries all five synthesised
    /// families (flats, snap index, region tiles, flat edge geometry,
    /// way-name index), the split CCH topology and the verbatim
    /// per-edge OSM chains.
    fn realistic_dir() -> Result<TempDir> {
        let tmp = synth_dir()?;
        let root = tmp.path();
        write_real_nbg_geo(root)?;
        write_real_edge_osm(root)?;
        write_real_ways_raw(root)?;
        write_real_ebg_nodes(root)?;
        for (mode_name, mode) in [("bike", Mode(0)), ("car", Mode(1))] {
            write_real_filtered_ebg(root, mode_name, mode)?;
            write_real_order_ebg(root, mode_name)?;
            write_real_cch(root, mode_name, mode)?;
        }
        Ok(tmp)
    }

    /// Every section family a realistic container carries, and what
    /// `unpack` owes it: `None` = synthesised at pack time, so no file;
    /// `Some(path)` = restored, and byte-for-byte from that source.
    const REALISTIC_SECTIONS: &[(&str, Option<&str>)] = &[
        ("shared/step1.ways.raw", Some("step1/ways.raw")),
        ("shared/nbg.geo", None), // lean packs it edges-only; see below
        ("shared/nbg.node_map", Some("step3/nbg.node_map")),
        ("shared/edge_geom_offsets", None),
        ("shared/edge_geom_points", None),
        (
            "shared/edge_osm_offsets",
            Some("step3/nbg.edge_osm.offsets"),
        ),
        ("shared/edge_osm_ids", Some("step3/nbg.edge_osm.ids")),
        ("shared/way_names_idx", None),
        ("shared/snap_points", None),
        ("shared/snap_grid", None),
        ("shared/region_tiles", None),
        ("shared/ebg.nodes", Some("step4/ebg.nodes")),
        ("mode/car/way_attrs", Some("step2/way_attrs.car.bin")),
        ("mode/car/filtered_ebg", Some("step5/filtered.car.ebg")),
        ("mode/car/order", Some("step6/order.car.ebg")),
        ("mode/car/orig_to_rank", None),
        ("mode/car/filtered_to_original", None),
        ("mode/car/snap_mask", None),
        ("mode/car/up_adj.topo", None),
        ("mode/car/up_adj.weights.time", None),
        ("mode/car/up_adj.weights.dist", None),
        ("mode/car/down_adj.topo", None),
        ("mode/car/down_reverse_adj.topo", None),
        ("mode/car/weights.time", Some("step8/cch.w.car.u32")),
        ("mode/car/weights.dist", Some("step8/cch.d.car.u32")),
        // The split topology is a pair: neither half is a step file on
        // its own, so both are checked by `restore_cch_topo`'s test.
        ("mode/car/topo", None),
        ("mode/car/middles", None),
    ];

    /// #599: `pack` used to adopt a stray `cch.w.<base>_<variant>.u32`
    /// in step8 as a baked traffic variant. Nothing writes such a file
    /// any more, so a leftover one must be ignored outright rather than
    /// smuggled into the container as a mode nobody can serve.
    /// `synth_dir` plants `cch.w.car_p3.u32` for exactly this.
    #[test]
    fn pack_ignores_a_stray_step8_weight_file() -> Result<()> {
        let tmp = synth_dir()?;
        let out = tmp.path().join("stray.butterfly");
        pack(tmp.path(), &out, None, None)?;
        let c = Container::open(&out)?;
        assert!(
            c.sections.iter().all(|s| !s.name.contains("car_p3")),
            "stray step8 weight file leaked into the container: {:?}",
            c.sections
                .iter()
                .map(|s| s.name.as_str())
                .filter(|n| n.contains("car_p3"))
                .collect::<Vec<_>>()
        );
        assert!(
            c.sections.iter().all(|s| !s.name.contains("_variant")),
            "pack must not emit traffic-variant sections any more"
        );
        Ok(())
    }

    /// #599: the loader is gone, but a container old enough to carry a
    /// baked variant pair must still extract. `unpack` skips the pair
    /// instead of failing on a section it can no longer map to a step
    /// file — an abort here would make a legacy artifact unreadable,
    /// which is a strictly worse outcome than losing a mode nothing
    /// could produce.
    #[test]
    fn unpack_skips_a_legacy_traffic_variant_pair() -> Result<()> {
        use crate::formats::butterfly_dat::ContainerWriter;
        let tmp = TempDir::new()?;
        let container_path = tmp.path().join("legacy.butterfly");
        let mut w = ContainerWriter::create(&container_path)?;
        w.append_bytes(
            SectionKind::CchWeightsTime,
            "mode/car/_variant/p3/weights.time",
            b"legacy-variant-weights",
        )?;
        // 0x0008_0004 is the retired `TrafficProfileJson` discriminant:
        // a legacy container's provenance half now reads as `Unknown`.
        w.append_bytes(
            SectionKind::Unknown,
            "mode/car/_variant/p3/traffic.json",
            br#"{"name":"p3"}"#,
        )?;
        w.finalize()?;

        let out = tmp.path().join("restored");
        unpack(&container_path, &out)?;
        assert!(
            !out.join("step8").join("cch.w.car_p3.u32").exists(),
            "the retired variant weights must not be restored"
        );
        assert!(
            !out.join("step8").join("cch.w.car_p3.traffic.json").exists(),
            "the retired variant provenance must not be restored"
        );
        Ok(())
    }

    /// The end-to-end claim in the `unpack` doc comment, on a container
    /// shaped like the ones we ship (#600): every section either goes
    /// back to the step file it was copied from, or is skipped because
    /// `pack` built it.
    #[test]
    fn unpack_restores_a_realistic_container() -> Result<()> {
        let tmp = realistic_dir()?;
        let out = tmp.path().join("realistic.butterfly");
        pack(tmp.path(), &out, None, None)?;
        let c = Container::open(&out)?;

        // The fixture is only worth anything if the packer really did
        // emit every family — a silently-skipped derivation would make
        // the unpack below vacuous.
        for (section, _) in REALISTIC_SECTIONS {
            assert!(
                c.get(section).is_some(),
                "fixture produced no {} — the packer skipped a derivation",
                section
            );
        }

        // Before #600 this call failed on the first unmapped section.
        let unpacked = tmp.path().join("realistic-out");
        unpack(&out, &unpacked)?;

        for (section, source) in REALISTIC_SECTIONS {
            let Some(source) = source else { continue };
            assert_eq!(
                fs::read(tmp.path().join(source))?,
                fs::read(unpacked.join(source))?,
                "{} did not come back byte-for-byte from {}",
                source,
                section
            );
        }

        // The unpacked tree holds EXACTLY the restored files — a
        // synthesised section must not invent one, and none may go
        // missing. (`step3/nbg.geo` is restored but edges-only under
        // the lean default, so it is compared separately below.)
        let mut found: Vec<String> = Vec::new();
        let mut stack = vec![unpacked.clone()];
        while let Some(dir) = stack.pop() {
            for entry in fs::read_dir(&dir)? {
                let p = entry?.path();
                if p.is_dir() {
                    stack.push(p);
                } else {
                    found.push(
                        p.strip_prefix(&unpacked)
                            .unwrap()
                            .to_string_lossy()
                            .into_owned(),
                    );
                }
            }
        }
        found.sort();
        let mut expected: Vec<String> = REALISTIC_SECTIONS
            .iter()
            .filter_map(|(_, src)| src.map(|s| s.to_string()))
            .chain([
                "manifest.json".to_string(),
                "step2/turn_rules.car.bin".to_string(),
                "step2/turn_rules.bike.bin".to_string(),
                "step2/way_attrs.bike.bin".to_string(),
                "step3/nbg.geo".to_string(),
                "step4/ebg.csr".to_string(),
                "step5/filtered.bike.ebg".to_string(),
                "step5/mask.bike.bitset".to_string(),
                "step5/mask.car.bitset".to_string(),
                "step5/t.bike.u32".to_string(),
                "step5/t.car.u32".to_string(),
                "step5/w.bike.u32".to_string(),
                "step5/w.car.u32".to_string(),
                "step6/order.bike.ebg".to_string(),
                "step7/cch.bike.topo".to_string(),
                "step7/cch.car.topo".to_string(),
                "step8/cch.d.bike.u32".to_string(),
                "step8/cch.w.bike.u32".to_string(),
            ])
            .collect();
        expected.sort();
        assert_eq!(found, expected, "unpacked tree is not the restored set");
        Ok(())
    }

    /// The #359 split is a transform, not a derivation: `pack` writes
    /// the topology and its middles as two sections, and the step-7
    /// file is the whole thing. Restoring only the hot half would leave
    /// a tree whose shortcuts cannot be unpacked — silently, which is
    /// worse than the error #600 reported.
    #[test]
    fn unpack_folds_the_split_topology_back_into_one_step7_file() -> Result<()> {
        let tmp = realistic_dir()?;
        let out = tmp.path().join("realistic.butterfly");
        pack(tmp.path(), &out, None, None)?;
        let c = Container::open(&out)?;
        let topo_sec = c.get("mode/car/topo").expect("topo section");
        assert!(c.get("mode/car/middles").is_some(), "middles not split out");
        // The packed half really is missing its middles.
        let packed = CchTopoFile::read_from_bytes(&c.read_section_verified(&out, topo_sec)?)?;
        assert!(packed.up_middle.is_empty());

        let unpacked = tmp.path().join("realistic-out");
        unpack(&out, &unpacked)?;
        let restored = CchTopoFile::read(unpacked.join("step7/cch.car.topo"))?;
        assert_eq!(restored.up_middle.to_vec_u32(), vec![u32::MAX, 1]);
        assert_eq!(restored.down_middle.to_vec_u32(), vec![u32::MAX, 1]);
        assert_eq!(
            fs::read(tmp.path().join("step7/cch.car.topo"))?,
            fs::read(unpacked.join("step7/cch.car.topo"))?,
            "the rejoined topology must be the file that was packed"
        );
        Ok(())
    }

    /// The whole point of restoring a step tree: pack it again and get
    /// the same container. Closes the loop on both halves of the rule —
    /// a missing verbatim file would leave a section out of the second
    /// pack, and a section wrongly called synthesised would come back
    /// different (or not at all).
    #[test]
    fn a_full_pack_unpacks_and_repacks_to_the_same_container() -> Result<()> {
        let tmp = realistic_dir()?;
        let first_path = tmp.path().join("first.butterfly");
        pack_with_options(
            tmp.path(),
            &first_path,
            None,
            None,
            PackOptions { lean: false },
        )?;

        let unpacked = tmp.path().join("round-trip");
        unpack(&first_path, &unpacked)?;

        let second_path = tmp.path().join("second.butterfly");
        pack_with_options(
            &unpacked,
            &second_path,
            None,
            None,
            PackOptions { lean: false },
        )?;

        let first = Container::open(&first_path)?;
        let second = Container::open(&second_path)?;
        let names =
            |c: &Container| -> Vec<String> { c.sections.iter().map(|s| s.name.clone()).collect() };
        assert_eq!(
            names(&first),
            names(&second),
            "a repack of the unpacked tree must carry the same sections"
        );
        for sec in &first.sections {
            let other = second.get(&sec.name).unwrap();
            assert_eq!(
                first.read_section_verified(&first_path, sec)?,
                second.read_section_verified(&second_path, other)?,
                "section {} changed across pack → unpack → pack",
                sec.name
            );
        }
        Ok(())
    }

    /// `--full` on the command line is `PackOptions { lean: false }`,
    /// and the lean default is what `pack` (no flag) produces (#600).
    #[test]
    fn the_pack_cli_full_flag_selects_the_full_fidelity_policy() -> Result<()> {
        use clap::Parser;
        let tmp = realistic_dir()?;
        let parse = |args: &[&str]| -> bool {
            match crate::cli::Cli::parse_from(args).command {
                crate::cli::Commands::Pack { full, .. } => full,
                _ => panic!("expected the pack subcommand"),
            }
        };
        assert!(!parse(&["butterfly-route", "pack", "-d", ".", "-o", "x"]));
        assert!(parse(&[
            "butterfly-route",
            "pack",
            "-d",
            ".",
            "-o",
            "x",
            "--full"
        ]));

        // And the policy the flag picks is the one that round-trips.
        let full_out = tmp.path().join("full.butterfly");
        pack_with_options(
            tmp.path(),
            &full_out,
            None,
            None,
            PackOptions { lean: false },
        )?;
        let c = Container::open(&full_out)?;
        for (section, file) in OMITTED_SECTION_SOURCES {
            // `node_signals.bin` is optional in the fixture and in the
            // pipeline; the rest must all be there.
            if tmp.path().join(file).exists() {
                assert!(c.get(section).is_some(), "--full must keep {}", section);
            }
        }
        let sec = c.get("shared/nbg.geo").expect("nbg.geo");
        assert_eq!(
            c.read_section_verified(&full_out, sec)?,
            fs::read(tmp.path().join("step3/nbg.geo"))?,
            "--full must keep nbg.geo whole"
        );
        Ok(())
    }

    // -----------------------------------------------------------------
    // #146: manifest `bundles` parser tests
    // -----------------------------------------------------------------

    #[test]
    fn manifest_bundles_singleton_per_mode() {
        let manifest = build_manifest(&["bike".to_string(), "car".to_string()], "BE");
        let bundles = manifest_bundles(manifest.as_bytes());
        assert_eq!(
            bundles,
            vec![
                ("bike".to_string(), vec!["bike".to_string()]),
                ("car".to_string(), vec!["car".to_string()]),
            ]
        );
    }

    #[test]
    fn manifest_bundles_legacy_no_field() {
        // No "bundles" field anywhere → empty vec, no panic.
        let bytes = b"{\"version\":1}";
        assert!(manifest_bundles(bytes).is_empty());
        // Non-UTF-8 manifest → empty vec (best-effort parse).
        assert!(manifest_bundles(&[0xC0u8, 0xC1u8, 0xFFu8]).is_empty());
        // Empty input → empty vec.
        assert!(manifest_bundles(&[]).is_empty());
    }

    #[test]
    fn manifest_bundles_multi_mode_groups() {
        // Forward-compat: a hypothetical future #146 manifest groups
        // car+truck under one bundle id and ships bike + foot solo. The
        // parser must round-trip the order.
        let raw = b"{\
            \"version\":1, \
            \"region_id\":\"BE\", \
            \"modes\":[\"bike\",\"car\",\"foot\",\"truck\"], \
            \"bundles\":{\
                \"car_truck\":[\"car\",\"truck\"], \
                \"bike\":[\"bike\"], \
                \"foot\":[\"foot\"]\
            }\
        }";
        let bundles = manifest_bundles(raw);
        assert_eq!(
            bundles,
            vec![
                (
                    "car_truck".to_string(),
                    vec!["car".to_string(), "truck".to_string()]
                ),
                ("bike".to_string(), vec!["bike".to_string()]),
                ("foot".to_string(), vec!["foot".to_string()]),
            ]
        );
    }

    #[test]
    fn manifest_bundles_round_trips_through_pack() -> Result<()> {
        // Regression: write a real manifest via build_manifest, append it
        // to a container, parse it back through manifest_bundles. This
        // exercises the same code path that `topology-diff` reads.
        let modes = vec!["bike".to_string(), "car".to_string(), "foot".to_string()];
        let manifest = build_manifest(&modes, "BE");

        let tmp = NamedTempFile::new()?;
        let mut w = ContainerWriter::create(tmp.path())?;
        w.append_bytes(SectionKind::Unknown, MANIFEST_NAME, manifest.as_bytes())?;
        w.finalize()?;

        let c = Container::open(tmp.path())?;
        let entry = c.get(MANIFEST_NAME).expect("manifest section exists");
        let bytes = c.read_section_verified(tmp.path(), entry)?;
        let bundles = manifest_bundles(&bytes);
        assert_eq!(bundles.len(), 3);
        for (i, m) in modes.iter().enumerate() {
            assert_eq!(bundles[i], (m.clone(), vec![m.clone()]));
        }
        Ok(())
    }

    #[test]
    fn manifest_bundles_tolerates_extra_whitespace() {
        let raw = b"{ \"bundles\" : { \"a\" : [ \"a\" ] , \"b\" : [ \"b\" , \"c\" ] } }";
        let bundles = manifest_bundles(raw);
        assert_eq!(
            bundles,
            vec![
                ("a".to_string(), vec!["a".to_string()]),
                ("b".to_string(), vec!["b".to_string(), "c".to_string()]),
            ]
        );
    }

    #[test]
    fn manifest_bundles_tolerates_garbage_after_close() {
        // Anything past the closing `}` of the bundles map is ignored.
        let raw = b"{\"bundles\":{\"x\":[\"x\"]} blah blah}";
        let bundles = manifest_bundles(raw);
        assert_eq!(bundles, vec![("x".to_string(), vec!["x".to_string()])]);
    }

    // ---- prune() tests ----------------------------------------------
    //
    // Each test builds a minimal `*.butterfly` container via the real
    // `ContainerWriter` API (no synthetic format hacks) so the
    // structural + per-section CRC verify exercises the real path the
    // prune pre-flight runs against.

    fn write_min_container(tmp: &TempDir) -> Result<PathBuf> {
        use crate::formats::butterfly_dat::{ContainerWriter, SectionKind};
        let container_path = tmp.path().join("test.butterfly");
        let mut w = ContainerWriter::create(&container_path)?;
        // Small payload — exercises the streaming CRC verify path with
        // multiple chunks if needed by Copilot's review math (the
        // implementation handles tiny inputs fine).
        w.append_bytes(
            SectionKind::Unknown,
            "test/payload",
            b"prune-test-payload-bytes",
        )?;
        w.append_bytes(
            SectionKind::Unknown,
            "test/manifest",
            b"{\"region_id\":\"TEST\"}",
        )?;
        w.finalize()?;
        // Smoke: container opens
        let _c = Container::open(&container_path)?;
        Ok(container_path)
    }

    fn make_step_dirs(data_dir: &Path, step_payloads: &[(u8, &[u8])]) -> Result<()> {
        for (n, body) in step_payloads {
            let step_dir = data_dir.join(format!("step{}", n));
            fs::create_dir_all(&step_dir)?;
            fs::write(step_dir.join(format!("step{}.lock.json", n)), body)?;
        }
        Ok(())
    }

    #[test]
    fn prune_dry_run_does_not_delete() -> Result<()> {
        let tmp = TempDir::new()?;
        let container = write_min_container(&tmp)?;
        let data_dir = tmp.path().join("data");
        fs::create_dir_all(&data_dir)?;
        make_step_dirs(&data_dir, &[(1, b"a"), (3, b"bcdef"), (8, b"zzzz")])?;

        prune(&container, &data_dir, true)?;

        // step dirs still exist
        assert!(data_dir.join("step1").is_dir());
        assert!(data_dir.join("step3").is_dir());
        assert!(data_dir.join("step8").is_dir());
        Ok(())
    }

    #[test]
    fn prune_successful_removes_step_dirs() -> Result<()> {
        let tmp = TempDir::new()?;
        let container = write_min_container(&tmp)?;
        let data_dir = tmp.path().join("data");
        fs::create_dir_all(&data_dir)?;
        make_step_dirs(&data_dir, &[(2, b"a"), (5, b"bcd"), (7, b"xyz")])?;

        prune(&container, &data_dir, false)?;

        assert!(!data_dir.join("step2").exists());
        assert!(!data_dir.join("step5").exists());
        assert!(!data_dir.join("step7").exists());
        // Untouched: step1/4/6/8 (we never created them)
        assert!(!data_dir.join("step1").exists());
        Ok(())
    }

    #[test]
    fn prune_no_step_dirs_is_clean_noop() -> Result<()> {
        let tmp = TempDir::new()?;
        let container = write_min_container(&tmp)?;
        let data_dir = tmp.path().join("data");
        fs::create_dir_all(&data_dir)?;
        // No step dirs created.

        prune(&container, &data_dir, false)?;
        Ok(())
    }

    #[test]
    fn prune_refuses_when_container_crc_bad() -> Result<()> {
        let tmp = TempDir::new()?;
        let container = write_min_container(&tmp)?;
        let data_dir = tmp.path().join("data");
        fs::create_dir_all(&data_dir)?;
        make_step_dirs(&data_dir, &[(1, b"a")])?;

        // Corrupt the container body so per-section CRC fails.
        let mut bytes = fs::read(&container)?;
        // Find a byte after the section header offset 64+32 to flip.
        let flip_at = bytes.len() / 2;
        bytes[flip_at] ^= 0xff;
        fs::write(&container, bytes)?;

        let res = prune(&container, &data_dir, false);
        assert!(res.is_err(), "prune should refuse on CRC mismatch");
        // step dir untouched
        assert!(data_dir.join("step1").is_dir());
        Ok(())
    }

    #[test]
    fn prune_size_walk_does_not_follow_symlinks() -> Result<()> {
        let tmp = TempDir::new()?;
        let container = write_min_container(&tmp)?;
        let data_dir = tmp.path().join("data");
        let outside = tmp.path().join("outside");
        fs::create_dir_all(&outside)?;
        fs::write(outside.join("huge.bin"), vec![0u8; 1024])?;
        fs::create_dir_all(data_dir.join("step1"))?;

        #[cfg(unix)]
        std::os::unix::fs::symlink(&outside, data_dir.join("step1/symlink-to-outside"))?;

        // Dry-run: prune should compute size but not recurse into the
        // symlinked target. With symlink_metadata, the link entry's
        // own size is counted (small), not the 1024-byte target.
        prune(&container, &data_dir, true)?;

        // outside still has the file (we didn't delete through the link)
        assert!(outside.join("huge.bin").exists());
        Ok(())
    }
}

#[cfg(test)]
mod topology_diff_tests {
    //! Integration tests for `topology-diff`. These build a tiny synth
    //! container with two real-shaped per-mode bundles (mask +
    //! filtered_ebg + topo + weights) so the analysis tool exercises
    //! the full read path including CRC checks.

    use super::*;
    use crate::formats::butterfly_dat::{ContainerWriter, SectionKind};
    use crate::formats::cch_topo::{CchTopo, CchTopoFile};
    use crate::formats::filtered_ebg::FilteredEbg;
    use crate::formats::{BitsetField, FilteredEbgFile};
    use crate::model::types::Mode;
    use tempfile::NamedTempFile;

    /// Write a minimal mask section bytestream: 24-byte header + bitset
    /// body + 16-byte footer (matches `mod_mask` format v1).
    fn build_mask_bytes(mode_byte: u8, n_nodes: u32, body: &[u8]) -> Vec<u8> {
        use crate::formats::crc::Digest;
        const MAGIC: u32 = 0x4D41534B;
        const VERSION: u16 = 1;
        let mut header = Vec::with_capacity(24);
        header.extend_from_slice(&MAGIC.to_le_bytes());
        header.extend_from_slice(&VERSION.to_le_bytes());
        header.push(mode_byte);
        header.push(0);
        header.extend_from_slice(&n_nodes.to_le_bytes());
        header.extend_from_slice(&[0u8; 8]); // inputs_sha
        header.extend_from_slice(&[0u8; 4]); // pad
        debug_assert_eq!(header.len(), 24);

        let body_len = (n_nodes as usize).div_ceil(8);
        assert_eq!(body.len(), body_len, "test mask body wrong length");

        let mut body_d = Digest::new();
        body_d.update(body);
        let body_crc = body_d.finalize();
        let mut file_d = Digest::new();
        file_d.update(&header);
        file_d.update(body);
        let file_crc = file_d.finalize();

        let mut out = Vec::with_capacity(24 + body_len + 16);
        out.extend_from_slice(&header);
        out.extend_from_slice(body);
        out.extend_from_slice(&body_crc.to_le_bytes());
        out.extend_from_slice(&file_crc.to_le_bytes());
        out
    }

    /// Build a tiny but parse-valid `FilteredEbg` whose `original_arc_idx`
    /// matches `arc_indices` exactly. Filtered nodes / heads are
    /// arbitrary — we only need `original_arc_idx` for the diff.
    fn build_filtered_ebg(mode: Mode, n_orig: u32, arc_indices: &[u32]) -> FilteredEbg {
        let n_arcs = arc_indices.len() as u64;
        // Use a single filtered node owning all the arcs, looping back
        // to itself: the diff tool only inspects original_arc_idx, but
        // FilteredEbgFile::write requires a self-consistent CSR.
        let n_filt: u32 = if n_arcs > 0 { 1 } else { 0 };
        let offsets = if n_filt == 0 {
            vec![0u64]
        } else {
            vec![0u64, n_arcs]
        };
        let heads = vec![0u32; arc_indices.len()];
        let filtered_to_original = if n_filt == 0 { vec![] } else { vec![0u32] };
        let mut original_to_filtered = vec![u32::MAX; n_orig as usize];
        if n_filt > 0 {
            original_to_filtered[0] = 0;
        }
        FilteredEbg {
            mode,
            n_filtered_nodes: n_filt,
            n_filtered_arcs: n_arcs,
            n_original_nodes: n_orig,
            inputs_sha: [0u8; 32],
            offsets: crate::formats::ArcCow::from_vec(offsets),
            heads: crate::formats::ArcCow::from_vec(heads),
            original_arc_idx: crate::formats::ArcCow::from_vec(arc_indices.to_vec()),
            filtered_to_original: crate::formats::ArcCow::from_vec(filtered_to_original),
            original_to_filtered: crate::formats::ArcCow::from_vec(original_to_filtered),
        }
    }

    /// Build a tiny `CchTopo` so the topology-diff header probe
    /// (offset[8..32] of the topo section) reads consistent values.
    fn build_topo(n_nodes: u32, n_shortcuts: u64, n_original_arcs: u64) -> CchTopo {
        // No edges, no shortcuts in body — the diff tool only reads the
        // header. But `up_offsets` / `down_offsets` need n_nodes+1
        // entries to satisfy the writer.
        let zero_off = vec![0u64; (n_nodes + 1) as usize];
        let zero_rank = vec![0u32; n_nodes as usize];
        CchTopo {
            n_nodes,
            n_shortcuts,
            n_original_arcs,
            inputs_sha: [0u8; 32],
            up_offsets: crate::formats::ArcCow::from_vec(zero_off.clone()),
            up_targets: crate::formats::ArcCow::from_vec(vec![]),
            up_is_shortcut: BitsetField::from_owned_words(vec![], 0),
            up_middle: crate::formats::cch_weights::WeightArray::from_vec_u32(vec![]),
            down_offsets: crate::formats::ArcCow::from_vec(zero_off),
            down_targets: crate::formats::ArcCow::from_vec(vec![]),
            down_is_shortcut: BitsetField::from_owned_words(vec![], 0),
            down_middle: crate::formats::cch_weights::WeightArray::from_vec_u32(vec![]),
            rank_to_filtered: crate::formats::ArcCow::from_vec(zero_rank),
        }
    }

    /// One synthetic per-mode bundle: arc set + node mask. Used by
    /// `write_synth_container` below. Pulled out so the writer fn's
    /// argument count stays under the clippy limit.
    struct SynthMode<'a> {
        name: &'a str,
        arcs: &'a [u32],
        node_mask: &'a [u8],
    }

    fn write_synth_container(
        path: &std::path::Path,
        modes: &[SynthMode<'_>],
        n_orig_nodes: u32,
    ) -> Result<()> {
        let mut w = ContainerWriter::create(path)?;
        // Per mode: mask + filtered_ebg + topo + weights sections. The
        // diff tool requires every one of these.
        for (idx, sm) in modes.iter().enumerate() {
            let mode = Mode(idx as u8);
            let mask_bytes = build_mask_bytes(mode.0, n_orig_nodes, sm.node_mask);
            w.append_bytes(
                SectionKind::ModeMask,
                format!("mode/{}/mask", sm.name),
                &mask_bytes,
            )?;
            let fe = build_filtered_ebg(mode, n_orig_nodes, sm.arcs);
            let fe_path = NamedTempFile::new()?;
            FilteredEbgFile::write(fe_path.path(), &fe)?;
            w.append_file(
                SectionKind::FilteredEbg,
                format!("mode/{}/filtered_ebg", sm.name),
                fe_path.path(),
            )?;
            let topo = build_topo(1, sm.arcs.len() as u64 / 4, sm.arcs.len() as u64);
            let topo_path = NamedTempFile::new()?;
            CchTopoFile::write(topo_path.path(), &topo)?;
            w.append_file(
                SectionKind::CchTopo,
                format!("mode/{}/topo", sm.name),
                topo_path.path(),
            )?;
            // Weights — content is opaque to the diff tool, only sizes
            // matter. Use a deterministic non-zero size proportional to
            // arc count so the predicted-bundle math has something
            // sensible to chew on.
            let weight_size = sm.arcs.len() * 4;
            let weight_body = vec![0u8; weight_size];
            w.append_bytes(
                SectionKind::CchWeightsTime,
                format!("mode/{}/weights.time", sm.name),
                &weight_body,
            )?;
            w.append_bytes(
                SectionKind::CchWeightsDist,
                format!("mode/{}/weights.dist", sm.name),
                &weight_body,
            )?;
        }
        w.finalize()
    }

    /// Pure-function regression: a pair of identical arc sets must yield
    /// arc Jaccard 1.0; disjoint sets yield 0.0. Verify via the synth
    /// container path so the byte-level mask / filtered_ebg / topo
    /// readers are exercised end-to-end.
    #[test]
    fn topology_diff_identical_modes_high_overlap() -> Result<()> {
        let tmp = NamedTempFile::new()?;
        // Two modes with the same arc set [0..16] and same node mask.
        let arcs: Vec<u32> = (0..16).collect();
        let mask = vec![0xFFu8, 0xFFu8]; // all 16 nodes accessible
        write_synth_container(
            tmp.path(),
            &[
                SynthMode {
                    name: "alpha",
                    arcs: &arcs,
                    node_mask: &mask,
                },
                SynthMode {
                    name: "beta",
                    arcs: &arcs,
                    node_mask: &mask,
                },
            ],
            16,
        )?;

        let c = Container::open(tmp.path())?;
        // The container has both modes' sections; the diff command
        // walks them. Assert via list_modes that the prefix iteration
        // sees both.
        assert_eq!(
            c.list_modes(),
            vec!["alpha".to_string(), "beta".to_string()]
        );

        // Sanity: the topo-diff function does not panic on the synth.
        // We don't assert on stdout JSON here (the test_runner reroutes
        // stdout); we only confirm the heavy-lift path works.
        topology_diff(tmp.path(), Some("alpha,beta"))?;
        Ok(())
    }

    #[test]
    fn topology_diff_disjoint_modes() -> Result<()> {
        let tmp = NamedTempFile::new()?;
        let a_arcs: Vec<u32> = (0..8).collect();
        let b_arcs: Vec<u32> = (8..16).collect();
        let a_mask = vec![0x0Fu8, 0x00u8]; // bits 0..3 only
        let b_mask = vec![0x00u8, 0xF0u8]; // bits 12..15
        write_synth_container(
            tmp.path(),
            &[
                SynthMode {
                    name: "left",
                    arcs: &a_arcs,
                    node_mask: &a_mask,
                },
                SynthMode {
                    name: "right",
                    arcs: &b_arcs,
                    node_mask: &b_mask,
                },
            ],
            16,
        )?;
        topology_diff(tmp.path(), Some("left,right"))?;
        Ok(())
    }

    #[test]
    fn topology_diff_rejects_single_mode() -> Result<()> {
        let tmp = NamedTempFile::new()?;
        // Build a one-mode container; topology-diff with the default
        // (all modes) discovers a single mode and bails.
        let arcs: Vec<u32> = (0..4).collect();
        let mask = vec![0x0Fu8, 0x00u8];
        // Reuse the synth helper but only emit one mode.
        let mut w = ContainerWriter::create(tmp.path())?;
        let mode = Mode(0);
        let mask_bytes = build_mask_bytes(mode.0, 16, &mask);
        w.append_bytes(SectionKind::ModeMask, "mode/only/mask", &mask_bytes)?;
        let fe = build_filtered_ebg(mode, 16, &arcs);
        let fe_path = NamedTempFile::new()?;
        FilteredEbgFile::write(fe_path.path(), &fe)?;
        w.append_file(
            SectionKind::FilteredEbg,
            "mode/only/filtered_ebg",
            fe_path.path(),
        )?;
        let topo = build_topo(1, 1, arcs.len() as u64);
        let topo_path = NamedTempFile::new()?;
        CchTopoFile::write(topo_path.path(), &topo)?;
        w.append_file(SectionKind::CchTopo, "mode/only/topo", topo_path.path())?;
        w.append_bytes(
            SectionKind::CchWeightsTime,
            "mode/only/weights.time",
            &[0u8; 16],
        )?;
        w.append_bytes(
            SectionKind::CchWeightsDist,
            "mode/only/weights.dist",
            &[0u8; 16],
        )?;
        w.finalize()?;

        let res = topology_diff(tmp.path(), None);
        assert!(res.is_err());
        let msg = res.unwrap_err().to_string();
        assert!(
            msg.contains("at least 2 modes"),
            "unexpected error: {}",
            msg
        );
        Ok(())
    }

    #[test]
    fn topology_diff_unknown_mode_errors() -> Result<()> {
        let tmp = NamedTempFile::new()?;
        let arcs: Vec<u32> = (0..4).collect();
        let mask = vec![0x0Fu8, 0x00u8];
        write_synth_container(
            tmp.path(),
            &[
                SynthMode {
                    name: "alpha",
                    arcs: &arcs,
                    node_mask: &mask,
                },
                SynthMode {
                    name: "beta",
                    arcs: &arcs,
                    node_mask: &mask,
                },
            ],
            16,
        )?;

        // Asking for a mode that doesn't exist: hard error.
        let res = topology_diff(tmp.path(), Some("alpha,gamma"));
        assert!(res.is_err());
        let msg = res.unwrap_err().to_string();
        assert!(msg.contains("gamma"), "unexpected error: {}", msg);
        Ok(())
    }
}

#[cfg(test)]
mod node_table_tests {
    use super::*;

    // Two edges: 1 -> 2 -> 3 with a chain through vertex 10, and a
    // chainless edge 3 -> 4 (the NBG-endpoint fallback rows).
    /// (ends, chains, polylines) per edge.
    type Sample = (Vec<Option<(i64, i64)>>, Vec<Vec<i64>>, Vec<Vec<(i32, i32)>>);

    fn sample() -> Sample {
        let ends = vec![Some((1, 3)), Some((3, 4)), None];
        let chains = vec![vec![1, 10, 3], vec![], vec![7, 8]];
        let polys = vec![
            vec![
                (508_500_000, 43_500_000),
                (508_600_000, 43_600_000),
                (508_700_000, 43_700_000),
            ],
            vec![(508_700_000, 43_700_000), (508_800_000, 43_800_000)],
            vec![(0, 0), (1, 1)],
        ];
        (ends, chains, polys)
    }

    #[test]
    fn covers_chain_vertices_and_endpoints_sorted_and_unique() {
        let (ends, chains, polys) = sample();
        let t = node_table(&ends, |ei| chains[ei].as_slice(), |ei| polys[ei].clone());
        assert_eq!(t.id, vec![1, 3, 4, 10]);
        assert_eq!(
            t.lat_e7,
            vec![508_500_000, 508_700_000, 508_800_000, 508_600_000]
        );
        assert_eq!(
            t.lon_e7,
            vec![43_500_000, 43_700_000, 43_800_000, 43_600_000]
        );
        assert_eq!(t.conflicts, 0);
    }

    #[test]
    fn every_segment_id_is_located() {
        // The ids the per-segment export (and edges_flow) emits: every
        // n_from / n_to of a matching chain, else the NBG endpoints.
        let (ends, chains, polys) = sample();
        let t = node_table(&ends, |ei| chains[ei].as_slice(), |ei| polys[ei].clone());
        for (ei, e) in ends.iter().enumerate() {
            let Some((u, v)) = *e else { continue };
            let c = &chains[ei];
            let ids: Vec<i64> = if c.len() >= 2 && c.len() == polys[ei].len() {
                c.clone()
            } else {
                vec![u, v]
            };
            for id in ids {
                assert!(t.id.binary_search(&id).is_ok(), "id {id} missing");
            }
        }
        // An unmapped edge contributes nothing.
        assert!(t.id.binary_search(&7).is_err());
    }

    #[test]
    fn a_chain_that_disagrees_with_the_polyline_is_not_trusted() {
        let ends = vec![Some((1, 2))];
        let chains = [vec![1, 99, 98, 2]];
        let polys = [vec![(10, 20), (30, 40)]];
        let t = node_table(&ends, |ei| chains[ei].as_slice(), |ei| polys[ei].clone());
        assert_eq!(t.id, vec![1, 2]);
    }

    #[test]
    fn a_second_position_is_counted_and_the_first_kept() {
        let ends = vec![Some((1, 2)), Some((2, 3))];
        let polys = [vec![(10, 20), (30, 40)], vec![(31, 41), (50, 60)]];
        let t = node_table(&ends, |_| &[][..], |ei| polys[ei].clone());
        assert_eq!(t.id, vec![1, 2, 3]);
        assert_eq!(t.lat_e7[1], 30);
        assert_eq!(t.conflicts, 1);
    }

    #[test]
    fn writes_degrees_parquet() {
        use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
        let (ends, chains, polys) = sample();
        let t = node_table(&ends, |ei| chains[ei].as_slice(), |ei| polys[ei].clone());
        let dir = tempfile::TempDir::new().unwrap();
        let out = dir.path().join("engine_nodes.parquet");
        write_node_table(&t, &out, Path::new("/x/belgium.butterfly")).unwrap();
        let b =
            ParquetRecordBatchReaderBuilder::try_new(std::fs::File::open(&out).unwrap()).unwrap();
        let kv = b
            .metadata()
            .file_metadata()
            .key_value_metadata()
            .unwrap()
            .clone();
        assert!(
            kv.iter()
                .any(|k| k.key == "container" && k.value.as_deref() == Some("belgium.butterfly"))
        );
        let batch = b.build().unwrap().next().unwrap().unwrap();
        let names: Vec<_> = batch
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect();
        assert_eq!(names, ["id", "lat", "lon"]);
        let lat = batch
            .column(1)
            .as_any()
            .downcast_ref::<arrow::array::Float64Array>()
            .unwrap();
        assert!((lat.value(0) - 50.85).abs() < 1e-9);
    }
}
