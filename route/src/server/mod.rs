//! Step 9: Query Engine
//!
//! Dual-transport server: Axum REST/JSON + Arrow Flight gRPC, sharing `Arc<ServerState>`.
//!
//! # REST Endpoints (Axum, `--port`)
//!
//! - `GET /route` - Point-to-point routing with geometry, steps, alternatives
//! - `GET /nearest` - Snap to nearest road segments
//! - `POST /table` - Distance matrix (bucket M2M)
//! - `GET /isochrone` - Reachability polygon (GeoJSON/WKB)
//! - (`POST /isochrone/bulk` — removed in #624; batches are the Flight `isochrone` action)
//! - `POST /trip` - TSP/trip optimization
//! - `POST /match` - GPS trace map matching (HMM + Viterbi)
//! - `GET /height` - Elevation lookup (SRTM DEM)
//! - `GET /health` - Health check with uptime and stats
//! - `GET /metrics` - Prometheus metrics
//! - `GET /swagger-ui/` - OpenAPI documentation
//!
//! # Arrow Flight gRPC Endpoints (`--grpc-port`)
//!
//! All via `DoGet` with ticket format `action:profile:params_json`:
//! - `matrix` - Distance/duration matrix (Bucket M2M or PHAST tiling)
//! - `route_batch` - Batch P2P routing with WKB geometry
//! - `isochrone` - Reachability polygons as WKB per interval
//!
//! # Architecture
//!
//! All queries use the same CCH hierarchy with edge-based state:
//! - Bidirectional Dijkstra on up/down graphs
//! - Shortcut unpacking for path reconstruction
//! - Geometry lookup via EBG -> NBG mapping

pub mod api;
pub mod avoid;
pub mod border;
pub mod catchment;
pub mod cross_region;
pub mod edge_geom;
pub mod edge_osm;
pub mod elevation;
pub mod exclude;
pub mod overlay;
pub mod phantom;
// tonic::Status is 176 bytes — the canonical gRPC error type.
// Every gRPC function returns Result<_, Status>; boxing adds indirection with no benefit.
#[allow(clippy::result_large_err)]
pub mod flight;
pub mod flow;
pub mod geometry;
pub mod health_handler;
pub mod height_handler;
pub mod idle_compactor;
pub mod isochrone_handler;
pub mod map_match;
pub mod matching;
pub mod mem;
pub mod metrics;
pub mod nearest;
pub mod query;
pub mod query_context;
pub mod region_metrics;
pub mod regions;
pub mod regions_handler;
pub mod route;
pub mod rss;
pub mod snap_index;
pub mod snap_kbest;
pub mod spatial;
pub mod state;
pub mod table;
pub mod transit_handler;
pub mod trip;
pub mod types;
pub mod unpack;

#[cfg(test)]
mod api_tests;
#[cfg(test)]
mod consistency_test;
#[cfg(test)]
mod isochrone_test;

use anyhow::{Context, Result};
use std::net::TcpListener;
use std::path::Path;
use std::sync::Arc;

pub use state::ServerState;

/// Initialize structured logging with tracing.
///
/// - `log_format`: "text" for human-readable, "json" for structured JSON lines.
/// - Respects RUST_LOG env var for filtering (default: `info,tower_http=debug`).
pub fn init_tracing(log_format: &str) {
    use tracing_subscriber::{EnvFilter, fmt};

    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new("info,tower_http=debug"));

    match log_format {
        "json" => {
            fmt()
                .json()
                .with_env_filter(filter)
                .with_target(true)
                .init();
        }
        _ => {
            fmt().with_env_filter(filter).with_target(false).init();
        }
    }
}

/// Find a free port starting from the given port
pub fn find_free_port(start: u16) -> Result<u16> {
    for port in start..65535 {
        if TcpListener::bind(("127.0.0.1", port)).is_ok() {
            return Ok(port);
        }
    }
    anyhow::bail!("No free port found starting from {}", start);
}

/// Detect whether `dir` contains at least one `*.butterfly` container
/// file. Used to dispatch between the legacy step-tree loader and the
/// multi-region container loader. Errors propagate explicitly rather
/// than getting swallowed into a stale `false` — operators noticing a
/// permission issue at this site is more useful than silently falling
/// back to the legacy path.
/// #292 Phase 6: process-wide override for the RSS budget, set by the
/// CLI via `--rss-budget-gb`. The OnceLock keeps the value initialise-
/// once and lets the eviction poller read it without needing to grow
/// the `serve()` signature.
static RSS_BUDGET_OVERRIDE_GIB: std::sync::OnceLock<f64> = std::sync::OnceLock::new();

/// #400: idle-compact threshold (seconds). 0 disables the compactor.
/// Set once via CLI (`--idle-compact-secs`); default 300 (5 min) when
/// the CLI didn't pass a value.
static IDLE_COMPACT_SECS_OVERRIDE: std::sync::OnceLock<u64> = std::sync::OnceLock::new();

pub fn set_idle_compact_secs(secs: u64) {
    let _ = IDLE_COMPACT_SECS_OVERRIDE.set(secs);
}

/// Lean-deploy transit toggle (`--transit off` / `BUTTERFLY_TRANSIT=off`):
/// when disabled, `transit/` directories are ignored at boot — no feed
/// parse, no transfer-graph build/load — even with the foot mode loaded.
static TRANSIT_ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();

pub fn set_transit_enabled(on: bool) {
    let _ = TRANSIT_ENABLED.set(on);
}

pub(crate) fn transit_enabled() -> bool {
    *TRANSIT_ENABLED.get().unwrap_or(&true)
}

/// Why a transit query cannot be served, in the words the operator needs.
///
/// A deliberate `--transit off` and an absent `transit/` directory call for
/// opposite actions — flip a flag, or ship the feeds — and the message used
/// to name only the second. A lean road-only deploy therefore looked like
/// missing data: on 2026-09-16 a populated `transit/` sat on the volume
/// while `/transit` answered "no transit/ directory", and it took an
/// inspection of the process arguments to learn the flag was the cause
/// (butterfly-osm#614). Pure on `enabled` so both branches are testable in
/// one process — the toggle itself is a set-once `OnceLock`.
pub(crate) fn transit_unavailable_reason(enabled: bool) -> &'static str {
    if enabled {
        "transit subsystem is not loaded (no transit/ directory under the data directory)"
    } else {
        "transit is disabled on this instance (--transit off / BUTTERFLY_TRANSIT=off)"
    }
}

/// `/health`'s one-word transit status, so "disabled" and "nothing loaded"
/// stop looking identical (both used to be `transit_feeds: null`).
pub(crate) fn transit_status_word(enabled: bool, loaded: bool) -> &'static str {
    match (enabled, loaded) {
        (false, _) => "disabled",
        (true, false) => "not_loaded",
        (true, true) => "loaded",
    }
}

fn idle_compact_secs() -> u64 {
    if let Some(&v) = IDLE_COMPACT_SECS_OVERRIDE.get() {
        return v;
    }
    if let Ok(s) = std::env::var("BUTTERFLY_IDLE_COMPACT_SECS")
        && let Ok(v) = s.parse::<u64>()
    {
        return v;
    }
    300
}

/// Set the process-wide RSS budget override (in GiB). Called once by
/// the CLI before `serve()` runs; later sets are ignored (OnceLock
/// semantics).
///
/// Rejects NaN, infinity, and non-positive values with a warning —
/// these would either propagate NaN through the `clamp()` in
/// [`rss_budget_bytes`] or saturate the `as u64` cast to wild
/// numbers. Invalid input falls through to the env-var / MemTotal
/// default path.
pub fn set_rss_budget_override(gib: f64) {
    if !gib.is_finite() || gib <= 0.0 {
        tracing::warn!(
            value = gib,
            "--rss-budget-gb must be finite and > 0; falling back to env / MemTotal default"
        );
        return;
    }
    let _ = RSS_BUDGET_OVERRIDE_GIB.set(gib);
}

/// #292 Phase 6: read the server's RSS budget in bytes.
///
/// Source order: process-wide override (`--rss-budget-gb` CLI flag),
/// then environment variable `BUTTERFLY_RSS_BUDGET_GB` if set and
/// parseable, then 80% of the system's MemTotal (read from
/// `/proc/meminfo` on Linux). The final number is clamped to at
/// least 1 GiB and at most 1 TiB to catch operator typos.
pub(crate) fn rss_budget_bytes() -> u64 {
    const MIN_GIB: f64 = 1.0;
    const MAX_GIB: f64 = 1024.0;
    let gib = if let Some(&v) = RSS_BUDGET_OVERRIDE_GIB.get() {
        v
    } else if let Ok(s) = std::env::var("BUTTERFLY_RSS_BUDGET_GB") {
        match s.parse::<f64>() {
            Ok(v) if v.is_finite() && v > 0.0 => v,
            _ => {
                tracing::warn!(value = %s, "BUTTERFLY_RSS_BUDGET_GB unparseable; using default");
                default_rss_budget_gib()
            }
        }
    } else {
        default_rss_budget_gib()
    };
    let clamped = gib.clamp(MIN_GIB, MAX_GIB);
    (clamped * (1u64 << 30) as f64) as u64
}

/// Default budget: 80% of `MemTotal` from `/proc/meminfo`. If the
/// file can't be read (non-Linux dev env), fall back to 8 GiB so
/// the eviction logic still has a reasonable threshold to enforce.
fn default_rss_budget_gib() -> f64 {
    // #655: 80 % of the memory the process actually has — the cgroup limit
    // when there is one. 80 % of the host's MemTotal was 200 GB inside a
    // 64 GiB pod, i.e. no budget at all.
    let limit = mem::memory_limit_bytes();
    (limit as f64 / (1u64 << 30) as f64) * 0.80
}

/// Read this process's `VmRSS` in bytes from `/proc/self/status`.
/// Returns `None` if the file can't be read or the line can't be
/// parsed (the poller treats `None` as "skip this tick").
///
/// #661: the poller budgets UNRECLAIMABLE memory (`RssAnon + VmLck`), like
/// admission: `VmRSS` counts the clean file pages of the mmapped container,
/// which the kernel reclaims under pressure.
fn read_proc_vm_rss_bytes() -> Option<u64> {
    mem::unreclaimable_bytes()
}

fn directory_has_butterfly_container(dir: &Path) -> Result<bool> {
    let read_dir =
        std::fs::read_dir(dir).with_context(|| format!("reading data dir {}", dir.display()))?;
    for entry in read_dir {
        let entry =
            entry.with_context(|| format!("iterating directory entries in {}", dir.display()))?;
        let path = entry.path();
        let metadata =
            std::fs::metadata(&path).with_context(|| format!("stat {}", path.display()))?;
        if !metadata.is_file() {
            continue;
        }
        let is_butterfly = path
            .extension()
            .and_then(|e| e.to_str())
            .map(|s| s.eq_ignore_ascii_case("butterfly"))
            .unwrap_or(false);
        if is_butterfly {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Shutdown signal: waits for SIGINT (Ctrl-C) or SIGTERM.
async fn shutdown_signal() {
    use tokio::signal;

    let ctrl_c = async {
        signal::ctrl_c()
            .await
            .expect("failed to install Ctrl+C handler");
    };

    #[cfg(unix)]
    let terminate = async {
        signal::unix::signal(signal::unix::SignalKind::terminate())
            .expect("failed to install SIGTERM handler")
            .recv()
            .await;
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }

    tracing::info!("shutdown signal received, starting graceful shutdown");
}

/// Transport mode controlling which servers start
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Transport {
    /// REST/JSON only (Axum HTTP)
    Rest,
    /// Arrow Flight gRPC only
    Grpc,
    /// Both REST and gRPC (default)
    Both,
}

impl Transport {
    pub fn parse(s: &str) -> Result<Self> {
        match s.to_lowercase().as_str() {
            "rest" => Ok(Transport::Rest),
            "grpc" => Ok(Transport::Grpc),
            "both" => Ok(Transport::Both),
            other => anyhow::bail!("Invalid transport '{}'. Use: rest, grpc, both", other),
        }
    }
}

/// Where the server's static data lives.
pub enum DataSource<'a> {
    /// Legacy directory layout with `step{N}/` subtrees, OR a
    /// multi-region directory of `*.butterfly` containers (#91 Phase 1).
    /// Detected at boot: if the directory contains at least one
    /// `*.butterfly` file we treat it as a multi-region container
    /// directory; otherwise we fall back to the legacy step-tree
    /// loader for backwards compatibility.
    Directory(&'a Path),
    /// Single `.butterfly` container produced by `pack`. Loaded via
    /// mmap; per-mode bundles + shared sections are read directly from
    /// the mapped slice. Wrapped as a one-region [`regions::RegionsState`]
    /// so the dispatch + per-region metric paths run uniformly for
    /// single-region deployments.
    Container(&'a Path),
}

/// Load all data and start the server(s)
#[allow(clippy::too_many_arguments)]
pub async fn serve(
    source: DataSource<'_>,
    port: Option<u16>,
    grpc_port: Option<u16>,
    transport: Transport,
    mode_filter: Option<&[String]>,
    region_filter: Option<&[String]>,
    load_options: &crate::server::state::LoadOptions,
    overlay_path: Option<&Path>,
    lazy_regions: bool,
) -> Result<()> {
    // #631: the compute pool leaves two cores to the async runtime, so an
    // all-core rayon job (edges_flow, matrices, isochrone storms) can never
    // starve the HTTP/gRPC workers that answer /health and small queries.
    // Honoured unless the operator sized the pool (RAYON_NUM_THREADS).
    // #655: and never more workers than the scratch budget pays for — every
    // worker keeps one lane of search scratch sized by the largest graph
    // (32 B per node for a 2-channel matrix lane): on a 96-thread host the
    // core count alone gave 94 lanes, 32 GB of scratch, and an OOM kill.
    if std::env::var_os("RAYON_NUM_THREADS").is_none() {
        let cores = std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(4);
        let scratch_budget = mem::scratch_budget_bytes();
        let n_nodes_max = mem::max_ebg_nodes(&source);
        let compute = match n_nodes_max {
            Some(n) => mem::rayon_workers(cores, n as usize, scratch_budget),
            None => {
                tracing::warn!(
                    "cannot read the graph's node count before loading — rayon pool sized by cores only (#655)"
                );
                cores.saturating_sub(2).max(2)
            }
        };
        match rayon::ThreadPoolBuilder::new()
            .num_threads(compute)
            .build_global()
        {
            Ok(()) => tracing::info!(
                cores,
                compute,
                n_nodes_max,
                scratch_budget_gib = scratch_budget as f64 / (1u64 << 30) as f64,
                memory_limit_gib = mem::memory_limit_bytes() as f64 / (1u64 << 30) as f64,
                rss_budget_gib = rss_budget_bytes() as f64 / (1u64 << 30) as f64,
                "rayon pool sized by the scratch budget and the runtime's cores (#631, #655)"
            ),
            Err(e) => {
                tracing::warn!(error = %e, "rayon pool already built — compute threads not capped")
            }
        }
    }
    tracing::info!("Step 9: Starting query server...");

    // ---- Load every region as its own ServerState ------------------
    let (regions_state, data_dir_for_transit): (regions::RegionsState, std::path::PathBuf) =
        match source {
            DataSource::Directory(dir) => {
                let has_container = directory_has_butterfly_container(dir)?;
                if has_container {
                    tracing::info!(
                        dir = %dir.display(),
                        lazy = lazy_regions,
                        "multi-region container directory detected"
                    );
                    let regions_state = regions::RegionsState::load_from_dir_with_opts(
                        dir,
                        region_filter,
                        mode_filter,
                        lazy_regions,
                    )?;
                    (regions_state, dir.to_path_buf())
                } else {
                    tracing::info!(dir = %dir.display(), "legacy step-tree directory detected");
                    if region_filter.is_some() {
                        anyhow::bail!(
                            "--regions filter cannot be used with a legacy step-tree directory ({}); use a directory of *.butterfly containers instead",
                            dir.display()
                        );
                    }
                    let state = ServerState::load(dir, mode_filter)?;
                    let region_id = crate::pack::DEFAULT_REGION_ID.to_string();
                    let regions_state =
                        regions::RegionsState::from_single(region_id, dir.to_path_buf(), state);
                    (regions_state, dir.to_path_buf())
                }
            }
            DataSource::Container(file) => {
                if region_filter.is_some() {
                    anyhow::bail!(
                        "--regions filter cannot be used with --data (single container); use --data-dir for multi-region serve"
                    );
                }
                // load_options carries #160 lazy-CRC + warmup config.
                let state =
                    ServerState::load_from_container_with_options(file, mode_filter, load_options)?;
                let region_id = {
                    use crate::formats::butterfly_dat::Container;
                    let container = Container::open(file)
                        .with_context(|| format!("opening container {}", file.display()))?;
                    container.read_region_id(file).unwrap_or_else(|e| {
                        tracing::warn!(error = %e, "could not read region id; defaulting");
                        crate::pack::DEFAULT_REGION_ID.to_string()
                    })
                };
                let regions_state =
                    regions::RegionsState::from_single(region_id, file.to_path_buf(), state);
                let parent = file
                    .parent()
                    .unwrap_or_else(|| Path::new("."))
                    .to_path_buf();
                (regions_state, parent)
            }
        };

    // ---- Transit bootstrap (per-region, #334) ----------------------
    //
    // Each region can carry its own transit feeds. Discovery order, for
    // every loaded region:
    //   1. `<data_dir>/<region_id_lowercase>/transit/transit.toml`
    //      (multi-region convention — operator stages each region's
    //      feeds next to its container)
    //   2. `<data_dir>/transit/transit.toml`
    //      (legacy single-region convention — kept so an existing
    //      single-region deployment doesn't need reorganisation)
    //
    // For multi-region deployments without per-region transit dirs, only
    // the primary region picks up option 2; the others stay road-only.
    // Cross-region transit (origin in BE, destination in LU) is a future
    // follow-up — for now, each region's transit serves intra-region
    // origin/destination pairs.
    let mut regions_state = regions_state;
    let mut transit_loaded_count = 0usize;
    let n_regions = regions_state.regions.len();
    // Scope the transit toggle to THIS loop only — n_regions is shared by
    // the boot recustomization + overlay paths below (zeroing it silently
    // skipped the #467 traffic recustomize; found in production).
    let transit_regions = if transit_enabled() {
        n_regions
    } else {
        tracing::info!("transit disabled (--transit off / BUTTERFLY_TRANSIT) — road-only serve");
        0
    };
    for idx in 0..transit_regions {
        let region_id_lower = regions_state.regions[idx].id.to_lowercase();
        let per_region_dir = data_dir_for_transit.join(&region_id_lower);

        // Prefer per-region transit/. Fall back to the global
        // <data_dir>/transit/ only for the primary region so we don't
        // accidentally point every region at the same feeds.
        let cfg = match crate::transit::config::load(&per_region_dir)? {
            Some(cfg) => Some(cfg),
            None if idx == 0 => crate::transit::config::load(&data_dir_for_transit)?,
            None => None,
        };

        let Some(cfg) = cfg else {
            continue;
        };

        let region_id = regions_state.regions[idx].id.clone();
        regions_state.regions[idx].with_loaded_state_mut(|state_owned| {
            let foot_idx = match state_owned.mode_lookup.get("foot").copied() {
                Some(idx) => idx,
                None => {
                    tracing::warn!(
                        region = %region_id,
                        "transit configured but foot mode is not loaded; add 'foot' to --modes"
                    );
                    return;
                }
            };
            let foot = state_owned.get_mode(crate::model::types::Mode(foot_idx));
            match crate::transit::load_from_disk(&cfg, &foot, foot_idx, &state_owned.snap_index) {
                Ok(snapshot) => {
                    tracing::info!(
                        region = %region_id,
                        stops = snapshot.timetable.n_stops(),
                        routes = snapshot.timetable.n_routes(),
                        trips = snapshot.timetable.n_total_trips,
                        "transit snapshot loaded"
                    );
                    state_owned.install_transit(crate::transit::TransitState::new(cfg, snapshot));
                }
                Err(e) => {
                    tracing::warn!(
                        region = %region_id,
                        error = %e,
                        "no usable transit feeds on disk — run `butterfly-route transit-fetch` to populate. Continuing in road-only mode for this region."
                    );
                }
            }
        })?;

        if regions_state.regions[idx]
            .state_loaded()
            .is_some_and(|s| s.transit.is_some())
        {
            transit_loaded_count += 1;
        }
    }
    if transit_loaded_count == 0 {
        if n_regions > 1 {
            tracing::info!(
                "multi-region serve — no transit feeds discovered in any region (looked for `<data_dir>/<region>/transit/` + global fallback)"
            );
        } else {
            tracing::info!("no transit/ directory — running in road-only mode");
        }
    } else {
        tracing::info!(
            transit_loaded_count,
            n_regions,
            "transit subsystem loaded for {} of {} regions",
            transit_loaded_count,
            n_regions
        );
    }

    // #450: BUTTERFLY_BOOT_RECUSTOMIZE=off serves the clean legal-limit
    // (free-flow, maxspeed-honoring) car even when an observed-speeds table is
    // staged. Needed when the consumer is a traffic SIMULATION: congested
    // speeds are circular there (congestion is the sim's own output), and the
    // per-density calibration derates motorways below the level where the
    // road hierarchy routes correctly (E411 at ~56 km/h). Default: on.
    let recustomize_enabled = std::env::var("BUTTERFLY_BOOT_RECUSTOMIZE")
        .map(|v| !matches!(v.to_ascii_lowercase().as_str(), "off" | "0" | "false"))
        .unwrap_or(true);
    if !recustomize_enabled {
        tracing::info!(
            "BUTTERFLY_BOOT_RECUSTOMIZE=off — serving the clean legal-limit car (free-flow); observed_speeds.parquet ignored (#450)"
        );
    }

    // ---- Serve-boot car speed recustomization (#450/#454) ----------
    //
    // If a generic DIRECTED per-edge speeds table is staged next to the
    // data — `<data_dir>/<region>/edge_speeds.parquet`, or the global
    // `<data_dir>/edge_speeds.parquet` for the primary region —
    // recustomize the car CCH weights from it in memory, then hot-swap
    // them in. The artifact stays provider-clean: the parquet is a pure
    // runtime input that a deploy init container drops on the data
    // volume; the engine only ever reads generic `(osm_node_from,
    // osm_node_to, <value>)` rows. Failure at any step is non-fatal —
    // the clean legal-limit base car keeps serving.
    //
    // Synchronous (not backgrounded): butterfly is an always-on engine,
    // not a scale-to-zero dashboard, and boot is already dominated by
    // the artifact download — so paying the ~40s recustomize once here,
    // with the car guaranteed calibrated before the first query served
    // (no clean-base window), beats the complexity + eviction-race
    // surface of swapping into the shared region Arc. The recustomize
    // pins the car slot non-evictable so the #402 idle compactor can't
    // later drop the calibrated weights and reload the clean base.
    for idx in 0..n_regions {
        let region_id_lower = regions_state.regions[idx].id.to_lowercase();
        let pick = |name: &str| {
            let per_region = data_dir_for_transit.join(&region_id_lower).join(name);
            let global = data_dir_for_transit.join(name);
            if per_region.exists() {
                Some(per_region)
            } else if idx == 0 && global.exists() {
                Some(global)
            } else {
                None
            }
        };
        let edge_speeds = pick("edge_speeds.parquet");
        // #582: the retired per-way 3-column table is no longer read. A
        // deployment still staging one and NOT staging edge_speeds.parquet
        // silently loses its calibration and serves clean legal-limit car —
        // say so loudly rather than let the level drift unexplained.
        if edge_speeds.is_none()
            && let Some(stale) = pick("observed_speeds.parquet")
        {
            tracing::error!(
                region = %regions_state.regions[idx].id,
                path = %stale.display(),
                "a retired per-way observed_speeds.parquet is staged but no \
                 edge_speeds.parquet — the per-way calibration path was removed \
                 (#582) and car will serve UNCALIBRATED legal-limit weights"
            );
        }
        let Some(edge_path) = edge_speeds else {
            continue;
        };
        let region_id = regions_state.regions[idx].id.clone();
        let report = |status: &'static str, detail: String, matched_fraction: Option<f64>| {
            crate::speeds_stamp::SpeedsReport {
                region: region_id.clone(),
                status,
                detail,
                matched_fraction,
            }
        };
        if !recustomize_enabled {
            regions_state.speeds.push(report(
                "disabled",
                format!(
                    "{} staged, BUTTERFLY_BOOT_RECUSTOMIZE=off",
                    edge_path.display()
                ),
                None,
            ));
            continue;
        }

        // The table is keyed by OSM node pairs, so it "loads" onto any graph
        // and silently calibrates only the edges that survive. Refuse one not
        // stamped for THIS graph (see crate::speeds_stamp): the clean base car
        // serves and /health says why, so the post-deploy gate fails on it.
        let mut ok_identities = String::new();
        let stamp_ok = if crate::speeds_stamp::check_enabled_from_env() {
            let keys = crate::speeds_stamp::stamp_keys_from_env();
            match crate::speeds_stamp::check_table(&edge_path, &keys) {
                Ok(c) if c.verdict == crate::speeds_stamp::StampVerdict::Ok => {
                    tracing::info!(
                        region = %region_id,
                        path = %edge_path.display(),
                        identities = %c.detail,
                        "edge speeds stamped for this graph"
                    );
                    ok_identities = c.detail;
                    true
                }
                Ok(c) if c.verdict.applies() => {
                    tracing::warn!(
                        region = %region_id,
                        path = %edge_path.display(),
                        identities = %c.detail,
                        "edge speeds stamped and gated, but the loaded graph's identity is unknown \
                         (set {}) — applied UNVERIFIED",
                        crate::speeds_stamp::ENV_IDENTITY_FILE
                    );
                    regions_state
                        .speeds
                        .push(report(c.verdict.as_str(), c.detail, None));
                    true
                }
                Ok(c) => {
                    tracing::error!(
                        region = %region_id,
                        path = %edge_path.display(),
                        verdict = c.verdict.as_str(),
                        identities = %c.detail,
                        "edge speeds REFUSED: the table is not stamped for the loaded graph — \
                         car serves the clean base weights"
                    );
                    regions_state
                        .speeds
                        .push(report(c.verdict.as_str(), c.detail, None));
                    false
                }
                Err(e) => {
                    tracing::error!(
                        region = %region_id,
                        path = %edge_path.display(),
                        error = %format!("{e:#}"),
                        "edge speeds REFUSED: cannot read the table stamp or the graph identity — \
                         car serves the clean base weights"
                    );
                    regions_state
                        .speeds
                        .push(report("error", format!("{e:#}"), None));
                    false
                }
            }
        } else {
            tracing::warn!(
                region = %region_id,
                path = %edge_path.display(),
                "{}=off — edge speeds applied WITHOUT the graph stamp check",
                crate::speeds_stamp::ENV_CHECK
            );
            regions_state.speeds.push(report(
                "unchecked",
                format!("{}=off", crate::speeds_stamp::ENV_CHECK),
                None,
            ));
            true
        };
        if !stamp_ok {
            continue;
        }
        // The stamp verdict (`ok`) is pushed once the recustomization outcome
        // is known; `unverified` / `unchecked` already have their report and
        // only gain the matched fraction.
        let pre_reported = regions_state
            .speeds
            .last()
            .is_some_and(|r| r.region == region_id);
        let mut outcome: Option<(Result<f64, String>, String)> = None;

        regions_state.regions[idx].with_loaded_state_mut(|state_owned| {
            if !state_owned.mode_lookup.contains_key("car") {
                tracing::warn!(
                    region = %region_id,
                    "edge speeds present but car mode not loaded; skipping recustomization"
                );
                outcome = Some((Err("car mode not loaded".into()), String::new()));
                return;
            }
            // #552: the typical pass and the two band passes share ONE
            // preparation of the table (parquet CRC, level anchors, directed
            // lookup, turn table, filtered EBG) and ONE cache file. `prep` is
            // local to this closure, so everything it holds is released as
            // soon as the last pass is done.
            let mut prep = crate::server::state::EdgeRecustomizePrep::new(&edge_path);
            match state_owned.recustomize_car_from_edge_speeds(&mut prep) {
                Ok(matched) => {
                    // Matched ÷ routable car edges (weight 0 = inaccessible
                    // sentinel, never matched) — the coverage a wrong-graph
                    // table visibly lacks.
                    let car = state_owned
                        .get_mode(crate::model::types::Mode(state_owned.mode_lookup["car"]));
                    let routable = car.node_weights.iter().filter(|&&w| w != 0).count();
                    let fraction = if routable > 0 {
                        matched as f64 / routable as f64
                    } else {
                        0.0
                    };
                    tracing::info!(
                        region = %region_id,
                        path = %edge_path.display(),
                        matched,
                        routable,
                        matched_fraction = fraction,
                        "car recustomized from DIRECTED per-edge speeds (#454)"
                    );
                    outcome = Some((
                        Ok(fraction),
                        format!("matched {matched} of {routable} routable car edges"),
                    ));
                    // #521: ONE public car profile = the demand-weighted
                    // survey median. Distributional friction is the opt-in
                    // uncertainty bands (uncertainty=bands) — hidden weight
                    // sets from the optional best/worst columns of the SAME
                    // table. Non-fatal: median car keeps serving without
                    // bands.
                    if let Err(e) = state_owned.register_car_bands_from_edge_speeds(&mut prep) {
                        tracing::warn!(
                            region = %region_id,
                            error = %e,
                            "uncertainty-band registration failed (non-fatal)"
                        );
                    }
                }
                Err(e) => {
                    tracing::warn!(
                        region = %region_id,
                        path = %edge_path.display(),
                        error = %e,
                        "car recustomization failed; serving clean base car"
                    );
                    outcome = Some((Err(format!("{e:#}")), String::new()));
                }
            }
        })?;
        match outcome {
            Some((Ok(fraction), matched_detail)) => {
                if pre_reported {
                    if let Some(r) = regions_state.speeds.last_mut() {
                        r.matched_fraction = Some(fraction);
                    }
                } else {
                    regions_state.speeds.push(report(
                        "ok",
                        format!("{ok_identities}; {matched_detail}"),
                        Some(fraction),
                    ));
                }
            }
            Some((Err(e), _)) => {
                if pre_reported {
                    regions_state.speeds.pop();
                }
                regions_state.speeds.push(report("failed", e, None));
            }
            None => {}
        }
        // Dynamic mode registrations (e.g. car_freeflow) happen AFTER the
        // RegionEntry cached its registration-time mode list — refresh it so
        // the regions dispatch (has_mode / available_modes / the "Invalid
        // mode across loaded regions" check) sees the live set. Same class
        // of bug as the #450 car_freeflow 400.
        let live_modes =
            regions_state.regions[idx].with_loaded_state_mut(|s| s.mode_names.clone())?;
        regions_state.regions[idx].mode_names = live_modes;
    }

    // Warm the exclude masks clients use BEFORE listening, like the bands:
    // a cold `exclude=motorway` is a from-scratch customization (~60 s on the
    // build host, 287 s on the 10-core Haswell that runs staging, measured
    // 2026-09-16) that used to land on the first request — and on every
    // deploy gate, which timed out cold and passed warm. Fatal on a bad spec: a typo must not silently warm
    // nothing.
    {
        let masks = exclude::warm_masks_from_env().map_err(|e| anyhow::anyhow!(e))?;
        if masks.is_empty() {
            tracing::info!("exclude warm-up disabled (BUTTERFLY_WARM_EXCLUDES=off)");
        } else {
            let t0 = std::time::Instant::now();
            let mut computed = 0usize;
            for idx in 0..n_regions {
                if let Some(s) = regions_state.regions[idx].state_loaded() {
                    computed += s.warm_exclude_masks(&masks);
                }
            }
            tracing::info!(
                masks = masks.len(),
                computed,
                elapsed_s = t0.elapsed().as_secs_f64(),
                "exclude masks warm — a cold recustomization is no longer a request-path cost"
            );
        }
    }

    // ---- Per-region size metrics -----------------------------------
    // Skip Pending regions on the lazy boot path; their stats publish
    // after the first query loads the ServerState. state_loaded() is a
    // non-loading peek so this loop doesn't trigger N region loads.
    for r in &regions_state.regions {
        if let Some(s) = r.state_loaded() {
            crate::server::region_metrics::register_region_size(
                &r.id,
                s.ebg_nodes.n_nodes as u64,
                s.ebg_csr.n_arcs,
            );
        }
    }

    // ---- Cross-region overlay (#91 Phase 2) ------------------------
    if let Some(p) = overlay_path {
        tracing::info!(path = %p.display(), "loading cross-region overlay");
        let overlay = overlay::OverlayCluster::load(p)
            .with_context(|| format!("loading cross-region overlay from {}", p.display()))?;
        tracing::info!(
            n_regions = overlay.n_regions(),
            n_modes = overlay.modes.len(),
            "overlay loaded"
        );
        regions_state.overlay = Some(overlay);
    }

    let state = Arc::new(regions_state);

    // #152: emit the final RSS checkpoint after every initialization
    // step is done but before REST/gRPC listeners bind. Every
    // demand-paged section has been paged in once, every spatial
    // index is built, and every transit table is populated. This is
    // the steady-state baseline #153/#154/#155 will measure against,
    // captured prior to observable readiness on `/health`.
    crate::server::rss::checkpoint("boot.complete");
    // #661: the unreclaimable floor no request can free — a request larger
    // than the budget above it is refused 413 at once, never queued.
    mem::set_baseline_now();
    // #641: what the eager per-section CRC walks cost this boot (every
    // section the load touches is verified synchronously on the way in).
    for region in state.regions.iter() {
        let Some(lazy) = region.state_loaded().and_then(|st| st.lazy.clone()) else {
            continue;
        };
        let mut per: Vec<(String, f64)> = lazy
            .iter_runtimes()
            .filter_map(|(n, rt)| rt.verify_duration_s().map(|d| (n.clone(), d)))
            .collect();
        per.sort_by(|a, b| b.1.total_cmp(&a.1));
        let total: f64 = per.iter().map(|p| p.1).sum();
        let top: Vec<String> = per
            .iter()
            .take(8)
            .map(|(n, d)| format!("{n}={d:.2}s"))
            .collect();
        tracing::info!(
            region = %region.id,
            sections_verified = per.len(),
            verify_total_s = format!("{total:.1}"),
            top = ?top,
            "boot CRC verification cost (#641)"
        );
    }

    // #400/#409/#410 — lean-at-rest: spawn the idle compactor. Periodically
    // walks the process-global `evictable` registry (thread-agnostic, so it
    // reaches Tokio runtime, spawn_blocking, and rayon threads alike) and
    // drops each worker's per-thread routing scratch (~80 MB bucket-M2M +
    // ~60 MB query state + PHAST per mode) when its cell has been idle for
    // `idle_compact_secs`. Disabled with `--idle-compact-secs 0`.
    {
        let secs = idle_compact_secs();
        let threshold = std::time::Duration::from_secs(secs);
        // Poll quarter as often as the threshold so freshly-idle
        // workers get evicted within ~threshold/4.
        let poll_interval = std::time::Duration::from_secs((secs / 4).max(15).min(secs.max(15)));
        // Hold the handle for the life of the server so the
        // background thread keeps running.
        let _idle_compactor = crate::server::idle_compactor::IdleCompactor::start(
            threshold,
            poll_interval,
            Arc::clone(&state),
        );
        // Leak the handle into a static so it lives forever. Server
        // shutdown is process-exit; explicit cleanup not needed.
        std::mem::forget(_idle_compactor);
    }

    // #292 Phase 6: spawn the LRU eviction poller. Reads VmRSS once
    // per `EVICT_POLL_SECS` and, if over budget, evicts the oldest
    // Loaded region(s) until back under budget or only `keep_min`
    // regions remain. Single-region deployments never evict because
    // the budget check is trivially satisfied (only one region —
    // nothing to compare against).
    {
        let state_for_evictor = Arc::clone(&state);
        let budget_bytes = rss_budget_bytes();
        tokio::spawn(async move {
            const EVICT_POLL_SECS: u64 = 5;
            const KEEP_MIN: usize = 1;
            tracing::info!(
                budget_gib = budget_bytes as f64 / (1u64 << 30) as f64,
                poll_secs = EVICT_POLL_SECS,
                "RSS-budget eviction poller started"
            );
            loop {
                tokio::time::sleep(std::time::Duration::from_secs(EVICT_POLL_SECS)).await;
                let cur = match read_proc_vm_rss_bytes() {
                    Some(v) => v,
                    None => continue,
                };
                if cur <= budget_bytes {
                    continue;
                }
                // #655: idle query scratch first (every thread that ever
                // computed keeps a lane of it); regions only if that is
                // not enough.
                let freed = crate::evictable::evict_idle(std::time::Duration::from_secs(1));
                let after = read_proc_vm_rss_bytes().unwrap_or(cur);
                tracing::info!(
                    rss_gib = cur as f64 / (1u64 << 30) as f64,
                    after_scratch_eviction_gib = after as f64 / (1u64 << 30) as f64,
                    scratch_cells_freed = freed,
                    budget_gib = budget_bytes as f64 / (1u64 << 30) as f64,
                    "over RSS budget; idle scratch evicted (#655)"
                );
                if after <= budget_bytes {
                    continue;
                }
                tracing::info!(
                    rss_gib = after as f64 / (1u64 << 30) as f64,
                    budget_gib = budget_bytes as f64 / (1u64 << 30) as f64,
                    "still over RSS budget; evicting LRU regions"
                );
                let evicted = state_for_evictor.evict_lru_until(
                    || {
                        // Re-read RSS so each round sees fresh state.
                        read_proc_vm_rss_bytes()
                            .map(|r| r <= budget_bytes)
                            .unwrap_or(true)
                    },
                    KEEP_MIN,
                );
                if evicted > 0 {
                    tracing::info!(
                        evicted,
                        loaded_after = state_for_evictor.loaded_count(),
                        "LRU eviction pass complete"
                    );
                }
            }
        });
    }

    // Find free ports
    let http_port = match port {
        Some(p) => p,
        None => find_free_port(8080)?,
    };
    let grpc_port = grpc_port.unwrap_or(http_port + 1);

    match transport {
        Transport::Rest => {
            start_rest_server(state, http_port).await?;
        }
        Transport::Grpc => {
            start_grpc_server(state, grpc_port).await?;
        }
        Transport::Both => {
            let state_rest = Arc::clone(&state);
            let state_grpc = Arc::clone(&state);

            let rest_handle =
                tokio::spawn(async move { start_rest_server(state_rest, http_port).await });
            let grpc_handle =
                tokio::spawn(async move { start_grpc_server(state_grpc, grpc_port).await });

            // Wait for either to finish (typically via shutdown signal)
            tokio::select! {
                res = rest_handle => {
                    if let Err(e) = res {
                        tracing::error!(error = %e, "REST server task failed");
                    }
                }
                res = grpc_handle => {
                    if let Err(e) = res {
                        tracing::error!(error = %e, "gRPC server task failed");
                    }
                }
            }
        }
    }

    tracing::info!("server shut down gracefully");
    Ok(())
}

/// Start only the Axum REST/JSON server
async fn start_rest_server(state: Arc<regions::RegionsState>, port: u16) -> Result<()> {
    let app = api::build_router(state);

    let addr = format!("0.0.0.0:{}", port);
    let listener = tokio::net::TcpListener::bind(&addr).await?;
    // Log the address actually bound, once the bind has succeeded.
    let bound = listener.local_addr()?;
    tracing::info!(port = port, "REST server listening on http://{}", bound);
    tracing::info!(port = port, "Swagger UI: http://{}/swagger-ui/", bound);

    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await?;

    Ok(())
}

/// Start only the Arrow Flight gRPC server
///
/// #336: Flight handlers dispatch per-action to the right region via
/// `dispatch_for_point` / `dispatch_for_pair`. Mixed-region batches
/// return FAILED_PRECONDITION (the gRPC analogue of REST 501).
async fn start_grpc_server(state: Arc<regions::RegionsState>, port: u16) -> Result<()> {
    let grpc_addr: std::net::SocketAddr = format!("0.0.0.0:{}", port).parse()?;
    tracing::info!(port = port, "gRPC Flight server listening on {}", grpc_addr);

    if state.len() > 1 {
        tracing::info!(
            n_regions = state.len(),
            "gRPC Flight multi-region: actions snap their first input point to pick the region; mixed-region batches return FAILED_PRECONDITION (#336)"
        );
    }
    // #292 Phase 3: pass the whole RegionsState; Flight resolves the
    // primary region per request so the default-lazy boot can keep
    // regions Pending until first query.
    let flight_svc = flight::build_flight_server(Arc::clone(&state));

    tonic::transport::Server::builder()
        .add_service(flight_svc)
        .serve_with_shutdown(grpc_addr, shutdown_signal())
        .await?;

    Ok(())
}

#[cfg(test)]
mod transit_reason_tests {
    use super::{transit_status_word, transit_unavailable_reason};

    /// #614: the message must name the cause the operator can act on. A
    /// disabled subsystem names the flag; a missing directory names the
    /// directory. The two must never read the same.
    #[test]
    fn disabled_and_missing_are_told_apart() {
        let off = transit_unavailable_reason(false);
        let missing = transit_unavailable_reason(true);
        assert!(off.contains("--transit off"), "{off}");
        assert!(
            !off.contains("directory"),
            "a flag is not a missing directory: {off}"
        );
        assert!(missing.contains("transit/ directory"), "{missing}");
        assert!(
            !missing.contains("--transit"),
            "a missing directory is not a flag: {missing}"
        );
        assert_ne!(off, missing);
    }

    /// `/health` gives one word per state; `disabled` wins over `loaded`
    /// because a disabled subsystem never loads.
    #[test]
    fn health_word_covers_the_three_states() {
        assert_eq!(transit_status_word(false, false), "disabled");
        assert_eq!(transit_status_word(false, true), "disabled");
        assert_eq!(transit_status_word(true, false), "not_loaded");
        assert_eq!(transit_status_word(true, true), "loaded");
    }
}
