//! Arrow Flight gRPC server for Butterfly routing engine
//!
//! Provides high-performance Arrow-native streaming for:
//! - `matrix` — distance/duration matrix via Bucket M2M or PHAST tiling
//! - `route_batch` — batch point-to-point routing with WKB geometry
//! - `isochrone` — reachability polygons as WKB per interval
//!
//! Ticket format: `action:profile:params_json`

// tonic::Status is 176 bytes — the canonical error type for gRPC services.
// Boxing it would add indirection with zero benefit since every gRPC return type uses it.
// This lint is suppressed module-wide via the mod declaration in mod.rs.

use std::io::Write;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use arrow::array::*;
use arrow::datatypes::*;
use arrow::ipc::writer::StreamWriter;
use arrow::record_batch::RecordBatch;
use arrow_flight::encode::FlightDataEncoderBuilder;
use arrow_flight::flight_service_server::{FlightService, FlightServiceServer};
use arrow_flight::{
    Action, ActionType, Criteria, Empty, FlightData, FlightDescriptor, FlightInfo,
    HandshakeRequest, HandshakeResponse, PollInfo, PutResult, SchemaResult, Ticket,
};
use rayon::prelude::*;

/// #631: heavy exchanges (`edges_flow`) run one at a time per process — a
/// national assignment is minutes of every core and tens of GB; two of them
/// at once is how a node starts swapping and the liveness probe kills the
/// server. One permit, acquired before the compute, released after it.
static HEAVY_EXCHANGE: std::sync::LazyLock<Arc<tokio::sync::Semaphore>> =
    std::sync::LazyLock::new(|| Arc::new(tokio::sync::Semaphore::new(1)));
// Rename arrow_flight::Result to avoid conflict with std::result::Result
use arrow_flight::Result as FlightResult;
use bytes::Bytes;
use futures::StreamExt;
use futures::stream;
use serde::Deserialize;
use tonic::{Request, Response, Status, Streaming};

use crate::matrix::MatrixPlan;
use crate::matrix::bucket_ch::table_bucket_full_flat;
use crate::matrix::neighbors::{
    RadiusParam, RadiusRescue, build_radius_mask, parse_radius, radius_compute_cap_s,
    rescue_radius_cut_cells,
};
use crate::model::types::Mode;
use crate::range::contour::ContourResult;
use crate::range::wkb_stream::encode_polygon_wkb;
use crate::server::mem::with_pool;

use super::geometry::{
    IsochroneFlats, IsochroneQuery, IsochroneSnapError, Point, ThresholdMetric, isochrone_polygons,
};
use super::isochrone_handler::{
    FLIGHT_SPELLING, isochrone_error_message, parse_requested_contours,
};
use super::query::CchQuery;
use super::query_context::QueryContext;
use super::state::ServerState;

/// Butterfly Arrow Flight service. Holds an `Arc<RegionsState>` and
/// resolves the primary `ServerState` lazily per request — this lets
/// the multi-region default-lazy boot keep all regions in Pending
/// state until the first query (#292 Phase 3).
///
/// **Multi-region limitation**: today Flight always serves the
/// *primary* (first) region. Cross-region routing on Flight is filed
/// as future work (PR C in the #91 chain). Until then, multi-region
/// REST works correctly via the per-request dispatcher; Flight is
/// single-region-only.
pub struct ButterflyFlight {
    regions: Arc<super::regions::RegionsState>,
}

impl ButterflyFlight {
    pub fn new(regions: Arc<super::regions::RegionsState>) -> Self {
        Self { regions }
    }

    /// Resolve the primary region's state on demand. Triggers lazy
    /// load (~30 s container load) the first time a Flight handler
    /// reaches this method on a Pending region.
    ///
    /// Used only by handlers that don't carry coordinates (e.g. the
    /// transit subsystem readiness check) — coordinate-bearing actions
    /// dispatch to the right region via
    /// [`ButterflyFlight::dispatch_for_point`] / [`dispatch_for_pair`].
    #[inline]
    fn state(&self) -> Arc<ServerState> {
        self.regions.primary()
    }

    /// #336: snap a single coordinate to the right region. Maps the
    /// regions-layer [`super::regions::DispatchError`] into a gRPC
    /// `Status` so each action handler stays a single statement.
    fn dispatch_for_point(
        &self,
        lon: f64,
        lat: f64,
        profile: &str,
    ) -> std::result::Result<QueryContext, Status> {
        QueryContext::from_point(&self.regions, lon, lat, profile).map_err(dispatch_to_status)
    }

    /// #336: snap a src/dst pair to the right region. Resolves when
    /// both endpoints share a region, or yields a
    /// `FAILED_PRECONDITION` status for cross-region pairs (mirrors
    /// the REST 501 with the same wording).
    fn dispatch_for_pair(
        &self,
        origin_lon: f64,
        origin_lat: f64,
        destination_lon: f64,
        destination_lat: f64,
        profile: &str,
    ) -> std::result::Result<QueryContext, Status> {
        QueryContext::from_pair(
            &self.regions,
            origin_lon,
            origin_lat,
            destination_lon,
            destination_lat,
            profile,
        )
        .map_err(dispatch_to_status)
    }
}

/// Map a [`super::regions::DispatchError`] into a gRPC `Status` that
/// matches the REST-side semantics (400 → InvalidArgument, 501 →
/// FailedPrecondition). Flight has no native 501 so we use
/// FailedPrecondition (status code 9) for cross-region, which is also
/// what the REST handler returns under the hood for "spans regions".
/// Find the first row's (store_lon, store_lat) across a sequence of
/// catchment input batches so [`ButterflyFlight::do_exchange`] can
/// dispatch to the right region.  Returns `None` if no batch has any
/// rows; the caller renders an InvalidArgument in that case.
fn first_store_lonlat(batches: &[arrow::record_batch::RecordBatch]) -> Option<(f64, f64)> {
    for batch in batches {
        if batch.num_rows() == 0 {
            continue;
        }
        let slon = batch
            .column_by_name("store_lon")?
            .as_any()
            .downcast_ref::<Float64Array>()?;
        let slat = batch
            .column_by_name("store_lat")?
            .as_any()
            .downcast_ref::<Float64Array>()?;
        return Some((slon.value(0), slat.value(0)));
    }
    None
}

fn dispatch_to_status(err: super::regions::DispatchError) -> Status {
    use super::regions::DispatchError;
    match err {
        DispatchError::NoRegion {
            endpoint,
            lon,
            lat,
            mode,
            ..
        } => Status::not_found(format!(
            "No road found within snap distance for {} ({}, {}) mode={}",
            endpoint.label(),
            lon,
            lat,
            mode
        )),
        DispatchError::InvalidMode { mode, available } => Status::invalid_argument(format!(
            "Invalid mode '{}'. Available across loaded regions: {}.",
            mode,
            available.join(", ")
        )),
        DispatchError::CrossRegion {
            src_region,
            dst_region,
        } => Status::failed_precondition(format!(
            "request spans regions {} \u{2192} {}; cross-region Flight not yet implemented (#336 follow-up)",
            src_region, dst_region
        )),
        DispatchError::Empty => Status::invalid_argument("no coordinates supplied to dispatcher"),
    }
}

/// Build a configured FlightServiceServer. Takes `Arc<RegionsState>`
/// instead of `Arc<ServerState>` so lazy region boot doesn't get
/// forced into eager construction at boot time.
pub fn build_flight_server(
    regions: Arc<super::regions::RegionsState>,
) -> FlightServiceServer<ButterflyFlight> {
    FlightServiceServer::new(ButterflyFlight::new(regions))
        .max_encoding_message_size(64 * 1024 * 1024)
        .max_decoding_message_size(64 * 1024 * 1024)
}

// =============================================================================
// Ticket parsing
// =============================================================================

struct ParsedTicket {
    action: String,
    profile: String,
    params_json: String,
}

fn parse_ticket(ticket: &Ticket) -> std::result::Result<ParsedTicket, Status> {
    let s = std::str::from_utf8(&ticket.ticket)
        .map_err(|_| Status::invalid_argument("Ticket must be UTF-8"))?;

    let first_colon = s
        .find(':')
        .ok_or_else(|| Status::invalid_argument("Ticket format: action:profile:params_json"))?;
    let rest = &s[first_colon + 1..];
    let second_colon = rest
        .find(':')
        .ok_or_else(|| Status::invalid_argument("Ticket format: action:profile:params_json"))?;

    Ok(ParsedTicket {
        action: s[..first_colon].to_string(),
        profile: rest[..second_colon].to_string(),
        params_json: rest[second_colon + 1..].to_string(),
    })
}

fn resolve_mode(profile: &str, state: &ServerState) -> std::result::Result<Mode, Status> {
    let lower = profile.to_lowercase();
    match state.mode_lookup.get(&lower) {
        Some(&idx) => Ok(Mode(idx)),
        None => {
            let mut available: Vec<&str> = state.mode_lookup.keys().map(|s| s.as_str()).collect();
            available.sort();
            Err(Status::invalid_argument(format!(
                "Unknown profile '{}'. Available: {}",
                profile,
                available.join(", ")
            )))
        }
    }
}

/// The REST validator, wrapped in the gRPC status this transport
/// answers with (#576). Flight carried a third copy of the same three
/// bounds checks whose only difference was the wording it refused with;
/// a coordinate REST calls out-of-range is now out-of-range here, in the
/// same words.
fn validate_coord(lon: f64, lat: f64, label: &str) -> std::result::Result<(), Status> {
    super::types::validate_coord(lon, lat, label).map_err(Status::invalid_argument)
}

// =============================================================================
// Schemas
// =============================================================================

fn matrix_schema() -> Schema {
    Schema::new(vec![
        Field::new("source_idx", DataType::UInt32, false),
        Field::new("target_idx", DataType::UInt32, false),
        Field::new("duration_ms", DataType::UInt32, false),
        Field::new("distance_m", DataType::UInt32, false),
    ])
}

fn route_batch_schema() -> Schema {
    // #482: `pair_idx` is the index of the pair in the input `pairs`
    // array. With `max_meters` set, over-bound pairs are DROPPED — so
    // emitted rows are sparse and pair_idx is the only way to map a row
    // back to its input. It is the FIRST column and never null.
    //
    // `duration_s` and `geometry_wkb` are nullable: the bounded prune
    // runs a DISTANCE-only query (no time, no path geometry), so those
    // two columns are null for every row in a bounded request. In the
    // unbounded path they are always populated (the full time-optimal
    // route + WKB), exactly as before. `distance_m` is always non-null.
    Schema::new(vec![
        Field::new("pair_idx", DataType::UInt32, false),
        Field::new("origin_lon", DataType::Float64, false),
        Field::new("origin_lat", DataType::Float64, false),
        Field::new("destination_lon", DataType::Float64, false),
        Field::new("destination_lat", DataType::Float64, false),
        Field::new("duration_s", DataType::Float32, true),
        Field::new("distance_m", DataType::Float32, false),
        Field::new("geometry_wkb", DataType::Binary, true),
    ])
}

/// #612: the threshold is echoed in the unit the caller asked for —
/// `interval_s` on a time isochrone, `interval_m` on an isodistance, and
/// exactly one of the two is non-null in any given batch. Both are nullable
/// for that reason; every other column is as it was.
fn isochrone_schema() -> Schema {
    Schema::new(vec![
        // #624: the origin's index in the request (0 for the single form).
        Field::new("origin_idx", DataType::UInt32, false),
        Field::new("interval_s", DataType::UInt32, true),
        Field::new("interval_m", DataType::UInt32, true),
        // NULL when the origin could not be snapped (batch semantics — the
        // single form still fails the call, as before).
        Field::new("polygon_wkb", DataType::Binary, true),
    ])
}

/// Schema for `edges_batch` Flight action (#125).
///
/// One row per traversed edge per pair. Unnested on purpose — the
/// output is meant for polars/duckdb/arrow-native flow analytics
/// pipelines that `GROUP BY osm_node_to` or pipe to a traffic
/// assignment solver. Nested `list<struct>` is explicitly rejected
/// per the ticket: it fights every downstream tool.
///
/// Unreachable pairs emit a single row with `edge_seq` / `osm_node_*`
/// / `duration_ms` / `distance_m` all null. Clients filter on
/// `edge_seq IS NULL` cleanly. Sentinels like `u32::MAX` are the kind
/// of decision that bites consumers six months later.
///
/// #462: snap misses are the same failure class — a pair whose source
/// or destination has no road within snap distance emits the same
/// all-null row and NEVER fails the request, including when the miss
/// happens at the region-dispatch stage (e.g. a coordinate far outside
/// every loaded region). Request-level errors are reserved for
/// coordinate VALIDATION (NaN / out-of-range), unknown profiles,
/// cross-region pairs, and the pair-count cap.
///
/// Continuity invariant: for every `(query_idx, target_idx)` pair,
/// consecutive rows satisfy `osm_node_to[i] == osm_node_from[i+1]`.
/// This is what flow-assignment pipelines rely on to walk paths.
pub fn edges_batch_schema() -> Schema {
    Schema::new(vec![
        Field::new("query_idx", DataType::UInt32, false),
        Field::new("target_idx", DataType::UInt32, false),
        Field::new("edge_seq", DataType::UInt32, true),
        Field::new("osm_node_from", DataType::Int64, true),
        Field::new("osm_node_to", DataType::Int64, true),
        Field::new("duration_ms", DataType::UInt32, true),
        Field::new("distance_m", DataType::UInt32, true),
    ])
}

/// Schema for the `edges_flow` DoExchange action (#460).
///
/// ONE row per `(group, directed edge)` with the accumulated flow —
/// the server-side replacement for streaming per-pair edge lists that the
/// consumer immediately re-aggregates. A trailing empty FlightData carries
/// the conservation summary as JSON `app_metadata`:
/// `{"n_pairs", "n_unreachable", "total_weight_in", "total_weight_assigned"}`.
///
/// A request that carries the optional `attr_weights` column gets one more
/// output column, `attr_flows` ([`edges_flow_attrs_schema`]).
pub fn edges_flow_schema() -> Schema {
    Schema::new(vec![
        Field::new("group", DataType::UInt32, false),
        Field::new("osm_node_from", DataType::Int64, false),
        Field::new("osm_node_to", DataType::Int64, false),
        Field::new("flow", DataType::Float64, false),
    ])
}

/// [`edges_flow_schema`] plus `attr_flows: FixedSizeList<Float64, k>`, the
/// accumulated `attr_weights` of the pairs crossing the edge.
pub fn edges_flow_attrs_schema(k: usize) -> Schema {
    let mut fields = edges_flow_schema().fields().to_vec();
    fields.push(Arc::new(Field::new(
        "attr_flows",
        DataType::FixedSizeList(attr_item_field(), k as i32),
        false,
    )));
    Schema::new(fields)
}

fn attr_item_field() -> Arc<Field> {
    Arc::new(Field::new("item", DataType::Float64, false))
}

/// Schema for `transit_bulk` Flight action (#119).
///
/// One row per query in the batch. Successful queries carry the full
/// transit response metadata and a JSON-encoded `legs` array; failed
/// queries carry the HTTP-style `(status, error)` pair with the
/// metadata columns null.
///
/// Why JSON for `legs_json` instead of native Arrow `List<Struct>`?
/// The transit leg schema is a tagged enum with four variants
/// (`walk` / `drive` / `road` / `transit`) and the `transit` variant
/// has 12 nullable fields including `Arc<str>` references to stop
/// names. Encoding that natively is a multi-week schema project. JSON
/// is honest, dictionary-compresses well at scale, and round-trips
/// through every Arrow consumer (pyarrow, polars, DuckDB) without
/// custom decoding. The metadata columns are still natively typed,
/// which is the actual win for query / aggregation workloads.
pub fn transit_bulk_schema() -> Schema {
    Schema::new(vec![
        Field::new("query_idx", DataType::UInt32, false),
        Field::new("status", DataType::Utf8, false), // "ok" | "err"
        Field::new("http_status", DataType::UInt16, false), // 200 / 4xx / 5xx
        Field::new("error", DataType::Utf8, true),
        Field::new("origin_lon", DataType::Float64, false),
        Field::new("origin_lat", DataType::Float64, false),
        Field::new("destination_lon", DataType::Float64, false),
        Field::new("destination_lat", DataType::Float64, false),
        Field::new("depart_time", DataType::Utf8, true),
        Field::new("arrival_time", DataType::Utf8, true),
        Field::new("total_duration_s", DataType::UInt32, true),
        Field::new("access_mode", DataType::Utf8, true),
        Field::new("egress_mode", DataType::Utf8, true),
        Field::new("legs_json", DataType::Utf8, true),
    ])
}

// =============================================================================
// Matrix endpoint
// =============================================================================

#[derive(Deserialize, Clone)]
#[serde(deny_unknown_fields)] // #415: reject unsupported params (e.g. max_minutes on an old build) instead of silently ignoring
struct MatrixParams {
    origins: Vec<[f64; 2]>,
    destinations: Vec<[f64; 2]>,
    /// Named bands (2026-09-03): "bands" streams typical, then best, then
    /// worst rows, tagged by a trailing `band` column. Car only.
    #[serde(default)]
    uncertainty: Option<String>,
    /// Optional Euclidean pre-filter radius in kilometres. Accepts a
    /// positive number, the string "auto", or null/0 to disable.
    #[serde(default)]
    radius_km: Option<serde_json::Value>,
    /// Optional drive-time bound in minutes (#415). When set, only cells whose
    /// travel time ≤ `max_minutes` are returned, and the search early-stops at
    /// the bound (compute ∝ reachable region). Orthogonal to radius_km.
    ///
    /// Returned values are exact for every reachable cell. NOTE: under a bound
    /// the Flight path skips the K-best snap-gap rescue (a bounded MAX cell is
    /// overwhelmingly "beyond the bound", not a snap gap), so a rare in-bound
    /// cell whose PRIMARY snap lands on a disconnected micro-component may be
    /// returned null instead of rescued. Use POST /table for full snap-gap
    /// fidelity under a bound. Values are never wrong — only conservatively
    /// dropped.
    #[serde(default)]
    max_minutes: Option<f64>,
    /// #532: sparse output. When true, sentinel cells (pruned by `radius_km`
    /// or unreachable) are omitted entirely instead of being streamed as
    /// `duration_ms=distance_m=u32::MAX` rows. The schema's
    /// `source_idx`/`target_idx` make every surviving row self-describing, so
    /// an absent (source,target) pair means exactly "no route within bounds" —
    /// the same contract the legacy drivetimes service used. Default false
    /// preserves the dense S×T output. On radius-pruned workloads this drops
    /// ~80%+ of the payload (the sentinel share), which is where the wall time
    /// on those shapes actually goes.
    #[serde(default)]
    sparse: bool,
}

/// Everything a `matrix` ticket must satisfy before the producer touches
/// it. Kept as one function so the checks are testable without a running
/// service, and so the endpoint ceiling cannot be added to one surface
/// and forgotten on the other — `POST /table` applies the same
/// [`validate_matrix_endpoints`](super::types::validate_matrix_endpoints).
///
/// Order matters: size is refused before per-coordinate validation, so an
/// over-large request costs one comparison rather than a scan of a
/// million coordinates.
fn validate_matrix_params(params: &MatrixParams) -> std::result::Result<(), Status> {
    if params.origins.is_empty() || params.destinations.is_empty() {
        return Err(Status::invalid_argument(
            "sources and destinations must not be empty",
        ));
    }
    super::types::validate_matrix_endpoints(params.origins.len(), params.destinations.len())
        .map_err(Status::invalid_argument)?;
    for (i, [lon, lat]) in params.origins.iter().enumerate() {
        validate_coord(*lon, *lat, &format!("source[{}]", i))?;
    }
    for (i, [lon, lat]) in params.destinations.iter().enumerate() {
        validate_coord(*lon, *lat, &format!("dest[{}]", i))?;
    }
    Ok(())
}

/// Build ONE matrix `RecordBatch` from a flat row-major slice
/// (`matrix[row * dst_orig.len() + col]`, CCH seconds).
///
/// This is the SINGLE emit for BOTH matrix paths — the small bucket-M2M
/// branch (one batch for the whole request) and the large PHAST-tiled branch
/// (one batch per source tile). They differ only in what they hand in: the
/// small branch passes every valid endpoint and an unbounded `threshold` (its
/// time bound is already masked into both channels before emit), the tiled
/// branch passes one source block plus the bound. One body is what makes the
/// "a small and a large request return the SAME columns" invariant
/// STRUCTURAL: after #534 it survived only as a comment plus a cross-path
/// test, and the divergence it was written for — the tiled copy hardcoding
/// `distance_m = u32::MAX` while durations were real — had already shipped,
/// with large-request clients reading whole tiles as unreachable.
///
/// `src_orig` / `dst_orig` are ORIGINAL input positions (never compacted tile
/// offsets); they are emitted verbatim as `source_idx` / `target_idx`.
/// `neighbor_mask[orig_src]`, when present, is the sorted set of in-radius
/// destination ORIGINAL indices. Cells above `threshold` are nulled (#415;
/// `u32::MAX` ⇒ unbounded ⇒ never fires). `lat_matrix` shares `matrix`'s
/// layout and carries length-along-time metres.
///
/// Returns `Ok(None)` when no cell survived, so a caller that would otherwise
/// stream an empty batch can skip it; a non-empty dense grid always yields
/// `Ok(Some(_))`.
#[allow(clippy::too_many_arguments)]
fn build_matrix_batch(
    matrix: &[u32],
    lat_matrix: Option<&[u32]>,
    src_orig: &[usize],
    dst_orig: &[usize],
    threshold: u32,
    neighbor_mask: Option<&[Vec<u32>]>,
    schema: Arc<Schema>,
    sparse: bool,
) -> std::result::Result<Option<RecordBatch>, Status> {
    let n_dst = dst_orig.len();
    let capacity = src_orig.len() * n_dst;
    let mut src_idx = UInt32Builder::with_capacity(capacity);
    let mut tgt_idx = UInt32Builder::with_capacity(capacity);
    let mut dur_ms = UInt32Builder::with_capacity(capacity);
    let mut dist_m = UInt32Builder::with_capacity(capacity);
    let mut emitted = 0usize;

    for (row, &orig_src) in src_orig.iter().enumerate() {
        let neighbors: Option<&[u32]> = neighbor_mask.map(|nm| nm[orig_src].as_slice());
        for (col, &orig_dst) in dst_orig.iter().enumerate() {
            let pruned = neighbors.is_some_and(|ns| ns.binary_search(&(orig_dst as u32)).is_err());
            let cell = row * n_dst + col;
            let d = if pruned {
                u32::MAX
            } else {
                let v = matrix[cell];
                // #415: null cells beyond the time bound.
                if v > threshold { u32::MAX } else { v }
            };
            // #532: in sparse mode, omit sentinel cells entirely. Keyed on the
            // DURATION channel only — a reachable cell whose distance_m is
            // unknown (old container without cch.lat, or a K-best-rescued cell)
            // still ships, it just carries u32::MAX in distance_m.
            if sparse && d == u32::MAX {
                continue;
            }
            src_idx.append_value(orig_src as u32);
            tgt_idx.append_value(orig_dst as u32);
            if d == u32::MAX {
                dur_ms.append_value(u32::MAX);
                dist_m.append_value(u32::MAX);
            } else {
                // dur_ms is the time matrix value scaled to ms (post-#297
                // weights are in seconds).
                dur_ms.append_value(d.saturating_mul(1000));
                // #372/#534: emit the length-along-time distance when the
                // 2-channel run produced it (real metres along the time-optimal
                // path); u32::MAX only on containers without cch.lat — never a
                // silent column-wide MAX on one of the two paths.
                dist_m.append_value(lat_matrix.map(|lm| lm[cell]).unwrap_or(u32::MAX));
            }
            emitted += 1;
        }
    }

    if emitted == 0 {
        return Ok(None);
    }
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(src_idx.finish()) as ArrayRef,
            Arc::new(tgt_idx.finish()),
            Arc::new(dur_ms.finish()),
            Arc::new(dist_m.finish()),
        ],
    )
    .map(Some)
    .map_err(|e| Status::internal(format!("Arrow error: {}", e)))
}

pub type BatchStream =
    Pin<Box<dyn futures::Stream<Item = std::result::Result<RecordBatch, Status>> + Send>>;

/// The channel a streamed producer emits its batches on.
type BatchTx = tokio::sync::mpsc::Sender<std::result::Result<RecordBatch, Status>>;

/// #611: why a streamed producer stopped. Returned by every producer body so
/// [`spawn_stream_producer`] can publish completion — and, when the stream is
/// NOT complete, say on the server WHY before the client sees the #533
/// trailer refusal.
enum ProducerEnd {
    /// Everything the request asked for was emitted.
    Complete,
    /// The client went away mid-stream (`blocking_send` failed): nobody is
    /// left to read a trailer, so this is not an engine failure.
    ClientGone,
    /// The producer stopped early and already sent a non-OK `Status` on the
    /// channel. The `&'static str` names the reason for the server log.
    Failed(&'static str),
}

/// #611: run one streamed `do_get` / `do_exchange` producer on the blocking
/// pool (#539) and publish its completion flag.
///
/// **The flag is published BEFORE the channel closes.** The producer body only
/// ever gets `&BatchTx`, so it cannot drop the sender: the channel closes when
/// this helper drops its `tx`, which happens after the `Release` store. The
/// consumer reaches [`completed_flight_stream`]'s trailer only once it has
/// observed end-of-stream — i.e. after that drop — so an `Acquire` load there
/// cannot miss the store.
///
/// This is exactly the bug #611 measured: `route_batch` passed its `Sender`
/// BY VALUE into the producer body, so the sender dropped when that body
/// returned and the flag was stored afterwards, from the blocking thread,
/// while the runtime worker was already polling the trailer. Under host load
/// the worker won that window on 17-35 % of calls: every row had been emitted
/// (the trailer's own row count proved it) and the guard still — correctly,
/// on what it could see — refused the stream. Nothing was ever truncated;
/// the flag was late. Every other producer already stored before dropping,
/// which is why only `route_batch` failed. One helper now, so the ordering
/// is a property of the type and not of each producer's drop order.
///
/// A panic in the body is caught, logged, and leaves the flag unset — the
/// trailer then refuses, as #533 requires, but the server now says why.
fn spawn_stream_producer<F>(action: &'static str, tx: BatchTx, done: Arc<AtomicBool>, body: F)
where
    F: FnOnce(&BatchTx) -> ProducerEnd + Send + 'static,
{
    tokio::task::spawn_blocking(move || {
        let end = match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| body(&tx))) {
            Ok(end) => end,
            Err(payload) => {
                let msg = payload
                    .downcast_ref::<String>()
                    .cloned()
                    .or_else(|| {
                        payload
                            .downcast_ref::<&'static str>()
                            .map(|s| s.to_string())
                    })
                    .unwrap_or_else(|| "<non-string panic>".to_string());
                tracing::error!(
                    action,
                    panic = %msg,
                    "flight producer panicked — the stream will be refused as truncated (#533/#611)"
                );
                ProducerEnd::Failed("panic")
            }
        };
        match end {
            // Ordering::Release + the drop of `tx` below: see the doc comment.
            ProducerEnd::Complete => done.store(true, Ordering::Release),
            ProducerEnd::ClientGone => {
                tracing::warn!(
                    action,
                    "flight producer stopped: client disconnected (#611)"
                )
            }
            ProducerEnd::Failed(why) => tracing::error!(
                action,
                why,
                "flight producer stopped before completion — the stream will be refused (#533/#611)"
            ),
        }
        // Explicit, and load-bearing: the flag above is published first.
        drop(tx);
    });
}

// =============================================================================
// Named bands on Flight (2026-09-03): best / typical / worst
// =============================================================================
//
// `"uncertainty":"bands"` on matrix / route_batch / isochrone streams the
// typical rows first, then the SAME request on the hidden best (nights,
// free-flow) and worst (weekday peaks) weight sets — the profiles the
// speeds artefact carries as `speed_ratio_best` / `speed_ratio_worst`. Every
// batch gains a trailing `band` Utf8 column ("typical" | "best" | "worst");
// without the option the schema is unchanged. Car only, like REST. The
// passes run one after the other, each started on the blocking pool
// (#539), and the completeness trailer is only appended when all three
// passes reported complete.

type BandPlan = Vec<(Mode, &'static str)>;

fn band_plan(
    state: &ServerState,
    profile: &str,
    mode: Mode,
    uncertainty: Option<&str>,
) -> std::result::Result<Option<BandPlan>, Status> {
    match uncertainty {
        None | Some("") => Ok(None),
        Some("bands") => {
            if profile != "car" {
                return Err(Status::invalid_argument(
                    "uncertainty=bands is car-only (best/typical/worst are car profiles)",
                ));
            }
            let Some((worst, best)) = state.band_modes() else {
                return Err(Status::failed_precondition(
                    "bands not available: the loaded edge_speeds table has no best/worst columns",
                ));
            };
            Ok(Some(vec![
                (mode, "typical"),
                (best, "best"),
                (worst, "worst"),
            ]))
        }
        Some(other) => Err(Status::invalid_argument(format!(
            "unknown uncertainty value '{other}' (expected 'bands')"
        ))),
    }
}

fn banded_schema(base: Schema) -> Schema {
    let mut fields: Vec<Field> = base.fields().iter().map(|f| f.as_ref().clone()).collect();
    fields.push(Field::new("band", DataType::Utf8, false));
    Schema::new(fields)
}

fn append_band(b: RecordBatch, band: &'static str) -> std::result::Result<RecordBatch, Status> {
    let n = b.num_rows();
    let mut cols: Vec<ArrayRef> = b.columns().to_vec();
    cols.push(Arc::new(StringArray::from(vec![band; n])) as ArrayRef);
    let schema = Arc::new(banded_schema(b.schema().as_ref().clone()));
    RecordBatch::try_new(schema, cols).map_err(|e| Status::internal(format!("band column: {e}")))
}

type BandRun =
    dyn Fn(Mode) -> std::result::Result<(BatchStream, Arc<AtomicBool>), Status> + Send + Sync;

/// Drives `run` for each (mode, band) of `plan` IN TURN — the next pass only
/// starts after the previous stream is drained — each on the blocking pool.
/// `done_all` becomes true iff every pass reported complete.
fn chain_bands(plan: BandPlan, run: Arc<BandRun>, done_all: Arc<AtomicBool>) -> BatchStream {
    struct St {
        plan: std::vec::IntoIter<(Mode, &'static str)>,
        cur: Option<(BatchStream, Arc<AtomicBool>, &'static str)>,
        all_ok: bool,
    }
    let st = St {
        plan: plan.into_iter(),
        cur: None,
        all_ok: true,
    };
    Box::pin(stream::unfold(st, move |mut st| {
        let run = run.clone();
        let done_all = done_all.clone();
        async move {
            loop {
                if let Some((s, done, band)) = st.cur.as_mut() {
                    match s.next().await {
                        Some(item) => {
                            let band = *band;
                            return Some((item.and_then(|b| append_band(b, band)), st));
                        }
                        None => {
                            if !done.load(Ordering::SeqCst) {
                                st.all_ok = false;
                            }
                            st.cur = None;
                        }
                    }
                }
                match st.plan.next() {
                    Some((mode, band)) => {
                        let run = run.clone();
                        match tokio::task::spawn_blocking(move || run(mode)).await {
                            Ok(Ok((s, done))) => st.cur = Some((s, done, band)),
                            Ok(Err(e)) => {
                                st.plan = Vec::new().into_iter();
                                st.all_ok = false;
                                return Some((Err(e), st));
                            }
                            Err(e) => {
                                st.plan = Vec::new().into_iter();
                                st.all_ok = false;
                                return Some((
                                    Err(Status::internal(format!("compute task failed: {e}"))),
                                    st,
                                ));
                            }
                        }
                    }
                    None => {
                        if st.all_ok {
                            done_all.store(true, Ordering::SeqCst);
                        }
                        return None;
                    }
                }
            }
        }
    }))
}

/// #594: the plan(s) the matrix producer actually ran, shared with the
/// completeness trailer. The small branch records once; the streamed branch
/// folds one record per source tile, so disagreeing tiles report
/// [`MatrixPlan::Mixed`] rather than whichever tile happened to be last. A
/// plain mutex: it is touched once per engine call (never per row), so the
/// hot path cannot notice it.
#[derive(Default)]
pub struct PlanCell(std::sync::Mutex<Option<MatrixPlan>>);

impl PlanCell {
    /// Fold in the plan of one engine call.
    fn record(&self, plan: MatrixPlan) {
        let mut g = self.0.lock().unwrap_or_else(|e| e.into_inner());
        *g = Some(match *g {
            None => plan,
            Some(prev) => prev.merge(plan),
        });
    }

    /// The folded plan, or `None` if no engine call recorded one.
    fn get(&self) -> Option<MatrixPlan> {
        *self.0.lock().unwrap_or_else(|e| e.into_inner())
    }
}

/// One endpoint's primary snap for the matrix path: the primary tuple
/// `(ebg_id, snapped_lon, snapped_lat, snap_distance_m)`, its CCH rank, and
/// the #502 phantom seed set `(rank, part_time, part_len, direct_ok)`.
/// `None` ⇒ the endpoint did not snap and takes no row/column.
type PrimarySnap = Option<((u32, f64, f64, f64), u32, Vec<(u32, u32, u32, bool)>)>;

/// The matrix path's per-role endpoint vectors, split out of the primary
/// snaps. `ranks`, `valid` and `seedsets` are index-aligned with each other
/// and cover only the endpoints that SNAPPED (`valid[p]` is endpoint `p`'s
/// original input position); `snapped` has one entry per INPUT endpoint —
/// the raw coordinate where the snap missed — because the radius mask is
/// built over the full input list.
struct SplitSnaps {
    ranks: Vec<u32>,
    valid: Vec<usize>,
    snapped: Vec<(f64, f64)>,
    seedsets: Vec<Vec<(u32, u32, u32, bool)>>,
}

/// #580: split one endpoint role's primary snaps. Ran once for origins and
/// once for destinations; it was the same loop written twice, each copy
/// CLONING the seed set per endpoint even though the snap vector is dead
/// straight after. `snaps` is taken by value so the seeds MOVE.
fn split_primary_snaps(raw: &[[f64; 2]], snaps: Vec<PrimarySnap>) -> SplitSnaps {
    let n = raw.len();
    let mut out = SplitSnaps {
        ranks: Vec::with_capacity(n),
        valid: Vec::with_capacity(n),
        snapped: Vec::with_capacity(n),
        seedsets: Vec::with_capacity(n),
    };
    for (i, snap) in snaps.into_iter().enumerate() {
        match snap {
            Some(((_, plon, plat, _), rank, seeds)) => {
                out.ranks.push(rank);
                out.valid.push(i);
                out.snapped.push((plon, plat));
                out.seedsets.push(seeds);
            }
            None => {
                let [lon, lat] = raw[i];
                out.snapped.push((lon, lat));
            }
        }
    }
    out
}

/// #580: K=64 rescue candidates for the endpoints the primary pass could not
/// route, indexed by POSITION in `valid` — the third copy of the same
/// "snap the endpoints that need it, in parallel, then look them up" loop.
///
/// `needed[p]` selects endpoint position `p`; unselected positions stay
/// `None` and read back as an empty candidate list. Position-indexed because
/// every lookup is by position: the two `HashMap<usize, Vec<u32>>` this
/// replaces hashed a `usize` on every cell of the fallback join, and had to
/// carry an `&empty` sentinel for the miss.
fn kbest_ranks_by_position(
    state: &ServerState,
    mode_data: &super::state::ModeData,
    mode: Mode,
    coords: &[[f64; 2]],
    valid: &[usize],
    needed: &[bool],
    role: super::types::SnapRole,
) -> Vec<Option<Vec<u32>>> {
    use rayon::prelude::*;
    let mut out: Vec<Option<Vec<u32>>> = vec![None; valid.len()];
    let snapped: Vec<(usize, Vec<u32>)> = (0..valid.len())
        .into_par_iter()
        .filter(|&p| needed[p])
        .map(|p| {
            let [lon, lat] = coords[valid[p]];
            let snap = super::snap_kbest::snap_k_pair_role(
                state,
                mode_data,
                mode,
                lon,
                lat,
                role,
                None,
                super::snap_kbest::SNAP_K,
            );
            (p, snap.ranks)
        })
        .collect();
    for (p, ranks) in snapped {
        out[p] = Some(ranks);
    }
    out
}

/// Execute the matrix Flight action.
fn do_matrix(
    state: &Arc<ServerState>,
    mode: Mode,
    params: MatrixParams,
    plan_cell: &Arc<PlanCell>,
    pool: Option<Arc<rayon::ThreadPool>>,
) -> std::result::Result<(BatchStream, Arc<AtomicBool>), Status> {
    // #533: the returned `done` flag is set true IFF the producer emitted the
    // complete result (every tile). The do_get wrapper turns a stream that
    // closes with `done == false` into a non-OK error + refuses to append the
    // completeness trailer — so a truncated/empty-OK stream can never be
    // mistaken for a valid one.
    let mode_data = state.get_mode(mode);
    let n_nodes = mode_data.cch_topo.n_nodes as usize;

    // #415 max_minutes: time bound in CCH seconds. `u32::MAX` = unbounded.
    let threshold = super::table::parse_max_minutes(params.max_minutes)
        .map_err(Status::invalid_argument)?
        .unwrap_or(u32::MAX);
    let bounded = threshold != u32::MAX;

    use super::types::SnapRole;
    // K-best snap candidates per src/dst with directional role + the
    // SCC-aware connectivity filter (via mode_data.has_outbound /
    // has_inbound). The first candidate per slot feeds the bucket
    // M2M primary pass; the rest power the per-cell P2P fallback for
    // INF cells in the small-matrix branch below
    // ([`kbest_ranks_by_position`]).
    use rayon::prelude::*;
    // Lazy snap (#368 pattern): K=1 primary upfront, K=64 escalation
    // lives in the INF-cell fallback below.
    // #502: primary + phantom seed set per endpoint. Seeds cover both
    // directed twins of up to 3 near-equidistant physical edges; the small-
    // matrix branch expands them into extra rows/columns (SeedExpansion) so
    // the bucket engine stays untouched. The large PHAST-tiled branch keeps
    // the primary-only legacy (engine-level multi-seed is the follow-up).
    let snap_endpoint = |lon: f64, lat: f64, role: SnapRole| -> PrimarySnap {
        if let Some(pe) = super::phantom::phantom_for(state, &mode_data, mode, lon, lat, role, None)
        {
            let seeds: Vec<(u32, u32, u32, bool)> = pe
                .seeds
                .iter()
                .map(|x| (x.rank, x.part_time, x.part_len, x.direct_ok))
                .collect();
            let primary_rank = {
                let r = mode_data.orig_to_rank[pe.primary_ebg as usize];
                if r != u32::MAX { r } else { seeds[0].0 }
            };
            return Some((
                (
                    pe.primary_ebg,
                    pe.snapped_lon,
                    pe.snapped_lat,
                    pe.snap_distance_m,
                ),
                primary_rank,
                seeds,
            ));
        }
        super::snap_kbest::snap_primary_role(state, &mode_data, mode, lon, lat, role, None)
            .map(|(t, r)| (t, r, vec![(r, 0, 0, true)]))
    };
    let src_primary: Vec<PrimarySnap> = params
        .origins
        .par_iter()
        .map(|&[lon, lat]| snap_endpoint(lon, lat, SnapRole::Src))
        .collect();
    let dst_primary: Vec<PrimarySnap> = params
        .destinations
        .par_iter()
        .map(|&[lon, lat]| snap_endpoint(lon, lat, SnapRole::Dst))
        .collect();

    // #580: one split per role — the seed sets MOVE out of the snap vectors,
    // which are dead from here.
    let SplitSnaps {
        ranks: origins_rank,
        valid: valid_origin,
        snapped: origins_snapped,
        seedsets: src_seedsets,
    } = split_primary_snaps(&params.origins, src_primary);
    let SplitSnaps {
        ranks: targets_rank,
        valid: valid_dst,
        snapped: targets_snapped,
        seedsets: tgt_seedsets,
    } = split_primary_snaps(&params.destinations, dst_primary);

    if origins_rank.is_empty() || targets_rank.is_empty() {
        let schema = Arc::new(matrix_schema());
        let empty = RecordBatch::new_empty(schema);
        // Legitimately complete (nothing snapped) — done = true.
        return Ok((
            Box::pin(stream::once(async move { Ok(empty) })),
            Arc::new(AtomicBool::new(true)),
        ));
    }

    let radius_param = parse_radius(params.radius_km.as_ref());
    // #531: per-origin radii must be exactly one entry per origin.
    if let RadiusParam::PerOrigin(radii) = &radius_param
        && radii.len() != params.origins.len()
    {
        return Err(Status::invalid_argument(format!(
            "radius_km array length {} must equal origins length {}",
            radii.len(),
            params.origins.len()
        )));
    }
    // #538/#602: the mask AND the largest radius behind it, from one shared
    // builder — the compute bound below must come from the same number.
    let (neighbor_mask, radius_max_km) =
        build_radius_mask(radius_param, &origins_snapped, &targets_snapped)
            .map_err(Status::invalid_argument)?;
    let neighbor_mask: Option<Arc<Vec<Vec<u32>>>> = neighbor_mask.map(Arc::new);

    let n_origin = params.origins.len();
    let n_dst = params.destinations.len();
    let n_valid_origin = origins_rank.len();
    let n_valid_dst = targets_rank.len();

    // Bucket-M2M handles up to ~1M cells comfortably (4 MB matrix + a
    // few MB of bucket scratch). The pre-#386 threshold of 50_000
    // bounced 250×250+ matrices into the slow PHAST tiled streaming
    // path, which made apples-to-apples Flight bench against libosrm
    // look ~5× worse than reality. Above 1M cells, the streamed PHAST
    // path still wins on memory.
    const BUCKET_M2M_THRESHOLD: usize = 1_000_000;

    if n_origin * n_dst <= BUCKET_M2M_THRESHOLD {
        // ---- SMALL MATRIX: Bucket M2M, single batch ----
        let up = &mode_data.up_adj_flat;
        let down = &mode_data.down_rev_flat;

        // #372: when cch_weights_len_along_time is loaded, run the
        // 2-channel bucket-M2M to populate distance_m correctly (length
        // along the time-shortest path). Falls back to single-channel
        // time-only when the LAT flats aren't available — old containers
        // built before PR #379 emit u32::MAX in distance_m, same as
        // pre-#372 behaviour.
        let lat_flats = mode_data
            .up_adj_flat_len_along_time
            .as_ref()
            .zip(mode_data.down_rev_flat_len_along_time.as_ref());
        // #538: radius_km must prune COMPUTE, not just the emitted rows.
        // Two exact levers, both engine-signature-free:
        //  1. endpoints with NO in-radius counterpart get their seedset
        //     emptied — the engine's forward/backward sweep for an empty
        //     seedset is a no-op and the row/column stays MAX (masked at
        //     emit anyway);
        //  2. the engine runs under an effective bound derived from the
        //     radius ([`radius_compute_cap_s`]), and every in-radius cell it
        //     still cuts is recomputed EXACTLY by the rescue pass below.
        let eff_threshold =
            radius_max_km.map_or(threshold, |r| threshold.min(radius_compute_cap_s(r)));

        let mut src_seedsets = src_seedsets;
        let mut tgt_seedsets = tgt_seedsets;
        if let Some(nm) = &neighbor_mask {
            let mut tgt_active = vec![false; n_dst];
            for i in 0..n_valid_origin {
                let row = &nm[valid_origin[i]];
                if row.is_empty() {
                    src_seedsets[i].clear();
                } else {
                    for &t in row.iter() {
                        tgt_active[t as usize] = true;
                    }
                }
            }
            for j in 0..n_valid_dst {
                if !tgt_active[valid_dst[j]] {
                    tgt_seedsets[j].clear();
                }
            }
        }

        // #509: seeds go INTO the bucket engine (super-source forward,
        // shift-trick backward, pure-meet guard) — S×T cells, replacing the
        // #502 API-layer SeedExpansion (~(avg seeds)^2 engine cells).
        let (mut matrix, mut lat_matrix_opt, stats) = if let Some((up_lat, dn_lat)) = lat_flats {
            let (m, lm, st) = {
                // #527: 2-channel shape-aware router (plain weights).
                let phast_ctx2 = mode_data
                    .down_len_flat()
                    .map(|dl| (&mode_data.down_adj_flat, dl, mode));
                crate::matrix::bucket_ch::table_seeded_bounded_routed_2ch(
                    n_nodes,
                    up,
                    down,
                    up_lat,
                    dn_lat,
                    phast_ctx2,
                    &src_seedsets,
                    &tgt_seedsets,
                    eff_threshold,
                )
            };
            (m, Some(lm), st)
        } else {
            // #526 shape-aware router (duration-only, plain weights).
            let (m, st) = crate::matrix::bucket_ch::table_seeded_bounded_routed(
                n_nodes,
                up,
                down,
                Some((&mode_data.down_adj_flat, mode)),
                &src_seedsets,
                &tgt_seedsets,
                eff_threshold,
            );
            (m, None, st)
        };
        // #594: the plan the engine reported for this (single-shot) request.
        // The #538 radius rescue and the K-best per-cell fallback below are
        // repair passes over individual cells, not the plan that produced the
        // grid — deliberately NOT folded in, so a handful of rescued cells
        // cannot relabel a PHAST-served matrix as `mixed`.
        plan_cell.record(stats.plan);

        // #538/#602 rescue: the radius cap is a heuristic COMPUTE bound, not
        // an output contract — every in-radius cell it cut is recomputed
        // exactly. ONE body with REST /table, so a caller who sets a radius
        // gets the same cells whichever transport it used.
        if let Some(nm) = &neighbor_mask {
            rescue_radius_cut_cells(
                &RadiusRescue {
                    n_nodes,
                    up,
                    down,
                    lat_flats,
                    src_seedsets: &src_seedsets,
                    tgt_seedsets: &tgt_seedsets,
                    neighbor_mask: nm,
                    src_ix: &valid_origin,
                    dst_ix: &valid_dst,
                    eff_threshold,
                    threshold,
                },
                &mut matrix,
                lat_matrix_opt.as_mut(),
            );
        }

        // Per-cell K-best fallback for INF cells (mirrors /table POST).
        // With SCC-aware role masks this is now a rare per-cell rescue
        // for geometric-ambiguity / dynamic-recustomisation pairs.
        // K=64 escalation runs only for src/dst indices that have at
        // least one INF cell.
        //
        // #415: skip the fallback entirely when a minutes bound is in effect.
        // A MAX cell under a bound is overwhelmingly "beyond the time bound"
        // (legitimately excluded), not a snap gap — rescuing every one with
        // an UNBOUNDED P2P would do large wasted work and then be masked away
        // below anyway. Bounded matrices trade the rare in-bound snap-gap
        // rescue for correctness + speed; /table POST keeps the full rescue
        // for the high-fidelity, typically-smaller request shape.
        if !bounded && matrix.contains(&u32::MAX) {
            use rayon::prelude::*;
            let query = super::query::CchQuery::new(&mode_data);

            let mut work: Vec<(usize, usize)> = Vec::new();
            // #580: selection by POSITION, matching the lookups below.
            let mut needed_src = vec![false; valid_origin.len()];
            let mut needed_dst = vec![false; valid_dst.len()];
            for (i, _) in valid_origin.iter().enumerate() {
                for (j, _) in valid_dst.iter().enumerate() {
                    if matrix[i * n_valid_dst + j] == u32::MAX {
                        // #538: out-of-radius cells are pruned at emit —
                        // never burn an unbounded P2P rescuing one.
                        if let Some(nm) = &neighbor_mask
                            && nm[valid_origin[i]]
                                .binary_search(&(valid_dst[j] as u32))
                                .is_err()
                        {
                            continue;
                        }
                        work.push((i, j));
                        needed_src[i] = true;
                        needed_dst[j] = true;
                    }
                }
            }
            // Lazy K=64 snap for only the failing src/dst endpoints.
            let src_kbest_ranks = kbest_ranks_by_position(
                state,
                &mode_data,
                mode,
                &params.origins,
                &valid_origin,
                &needed_src,
                SnapRole::Src,
            );
            let dst_kbest_ranks = kbest_ranks_by_position(
                state,
                &mode_data,
                mode,
                &params.destinations,
                &valid_dst,
                &needed_dst,
                SnapRole::Dst,
            );

            let patches: Vec<(usize, usize, u32)> = work
                .par_iter()
                .filter_map(|&(i, j)| {
                    let src_ranks = src_kbest_ranks[i].as_deref().unwrap_or_default();
                    let dst_ranks = dst_kbest_ranks[j].as_deref().unwrap_or_default();
                    super::snap_kbest::p2p_with_kbest_fallback(
                        &query,
                        src_ranks,
                        dst_ranks,
                        super::snap_kbest::DEFAULT_MAX_FALLBACK_COMBOS,
                    )
                    .map(|(_, _, r)| (i, j, r.distance))
                })
                .collect();
            for (i, j, dist) in patches {
                matrix[i * n_valid_dst + j] = dist;
            }
        }

        // #415: exact-output mask. The bounded join can leave a non-minimal
        // value > threshold for an out-of-bound pair; null both channels
        // there so the emitted set is exactly the unbounded matrix filtered
        // to ≤ threshold.
        if bounded {
            for c in 0..matrix.len() {
                if matrix[c] > threshold {
                    matrix[c] = u32::MAX;
                    if let Some(lm) = lat_matrix_opt.as_mut() {
                        lm[c] = u32::MAX;
                    }
                }
            }
        }

        // #372: if the K-best fallback patched any cells above, the
        // lat_matrix is now stale for those cells — they were updated
        // from a per-pair P2P, not the bucket-M2M. For now we keep the
        // 2-channel lat values for cells that bucket-M2M reached, and
        // emit u32::MAX in `distance_m` for the rescued cells (whose
        // `dur_ms` came from p2p_with_kbest_fallback). The Flight
        // schema callers already treat u32::MAX as "no distance".
        let schema = Arc::new(matrix_schema());
        // The bound is already masked into BOTH channels above, so this emit
        // is unbounded (`u32::MAX`); a fully-dropped sparse request still owes
        // the client one (empty) batch with the schema, hence the fallback.
        let batch = build_matrix_batch(
            &matrix,
            lat_matrix_opt.as_deref(),
            &valid_origin,
            &valid_dst,
            u32::MAX,
            neighbor_mask.as_ref().map(|v| v.as_slice()),
            schema.clone(),
            params.sparse,
        )?
        .unwrap_or_else(|| RecordBatch::new_empty(schema));
        let _ = &mut lat_matrix_opt; // silence unused-mut if later refactored

        // Single synchronous batch — built with `?` above, so it is either
        // complete or the RPC already errored. done = true.
        Ok((
            Box::pin(stream::once(async move { Ok(batch) })),
            Arc::new(AtomicBool::new(true)),
        ))
    } else {
        // ---- LARGE MATRIX: PHAST tiling, streamed ----
        let (tx, rx) = tokio::sync::mpsc::channel::<std::result::Result<RecordBatch, Status>>(8);
        let done = Arc::new(AtomicBool::new(false)); // #533: all-tiles-emitted flag
        let plan_cell_bg = plan_cell.clone(); // #594: per-tile plan, folded

        let up_adj = mode_data.up_adj_flat.clone();
        let down_rev = mode_data.down_rev_flat.clone();
        // #534: length-along-time flats so the STREAMED (>1M) path computes
        // distance_m too — previously it was duration-only and emitted
        // distance_m = u32::MAX on every row, which large-request clients
        // misread as an unreachability sentinel and dropped whole tiles. Small
        // and large requests must return the SAME columns.
        let up_lat = mode_data.up_adj_flat_len_along_time.clone();
        let dn_lat = mode_data.down_rev_flat_len_along_time.clone();
        // #526/#534: PHAST context (forward-down time + length flats) so the
        // streamed path can run the SAME shape-aware 2-channel router as the
        // small branch — PHAST for lopsided tiles (n_src ≤ n_tgt), bucket
        // otherwise — instead of always the bucket. Both compute distance_m.
        let down_adj = mode_data.down_adj_flat.clone();
        let down_len = mode_data.down_len_flat().cloned();
        let schema = Arc::new(matrix_schema());
        let neighbor_mask_bg = neighbor_mask.clone();
        let sparse = params.sparse; // #532

        // #509: the streamed path calls the seeded engine per source tile —
        // identical semantics to the small branch, S×T engine cells.
        let tgt_seedsets = Arc::new(tgt_seedsets);

        let src_tile_size = 1000usize.min(n_origin).max(1);

        // #655: the tiles run on the request's lanes (its own pool when the
        // memory granted fewer than the shared pool's workers).
        let pool_bg = pool.clone();
        spawn_stream_producer("matrix", tx, done.clone(), move |tx| {
            crate::server::mem::with_pool(&pool_bg, move || {
                // #611: how the tile loop ended, when it did not run to the end.
                let mut early: Option<ProducerEnd> = None;
                let src_blocks: Vec<(usize, usize)> = (0..n_origin)
                    .step_by(src_tile_size)
                    .map(|s| (s, (s + src_tile_size).min(n_origin)))
                    .collect();

                // #534: iterate source blocks SEQUENTIALLY. The seeded engine
                // (`table_bucket_parallel_seeded_bounded`) is already internally
                // parallel over the whole rayon pool, so one large request still
                // uses every worker; a sequential outer loop removes the NESTED
                // rayon (outer par_iter over blocks + inner par_iter in the engine)
                // whose completed tiles could block global workers on the bounded
                // channel and whose nested scheduling was the hardest-to-reason
                // surface under saturation. It also keeps each block's
                // `PrefixSumBuckets` L3-resident one block at a time.
                for &(src_start, src_end) in &src_blocks {
                    let mut block_seedsets: Vec<Vec<(u32, u32, u32, bool)>> = Vec::new();
                    let mut block_src_orig = Vec::new();
                    for (vi, &oi) in valid_origin.iter().enumerate() {
                        if oi >= src_start && oi < src_end {
                            block_seedsets.push(src_seedsets[vi].clone());
                            block_src_orig.push(oi);
                        }
                    }

                    if block_seedsets.is_empty() {
                        continue;
                    }

                    let n_blk_src = block_src_orig.len();
                    let n_blk_dst = valid_dst.len();

                    // #509/#415: seeded engine per source tile, bounded at the time
                    // threshold (u32::MAX = unbounded).
                    //
                    // #534: a block with valid source AND target seeds over a
                    // connected road graph MUST produce at least one meet.
                    // `join_operations == 0` — a whole tile of u32::MAX with
                    // non-empty seeds — is the silent-corruption signature (OK
                    // status, complete grid, valid trailer, zero routable pairs),
                    // NEVER legitimate on the streamed path (>1M-cell tiles). It has
                    // been TRANSIENT in prod (the same tile routes standalone), so
                    // rather than dump the failure on the client we RE-RUN the tile
                    // in place first — this self-heals the transient case with no
                    // client cooperation. Only if it STILL yields zero joins after
                    // the retries do we fail closed with a retryable status.
                    const MAX_TILE_RETRIES: usize = 2;
                    let mut attempt = 0usize;
                    let (tile_matrix, tile_lat, st) = loop {
                        // #534/#526: shape-aware 2-channel router when the
                        // length-along-time flats are loaded — populates distance_m
                        // AND picks PHAST vs bucket per tile (same as the small
                        // branch), so large and small requests return the same
                        // columns and lopsided large tiles get PHAST. Falls back to
                        // duration-only bucket on containers without cch.lat
                        // (distance_m stays u32::MAX, pre-#372).
                        let (m, lat_opt, s) = match (up_lat.as_ref(), dn_lat.as_ref()) {
                            (Some(ul), Some(dl)) => {
                                let phast_ctx =
                                    down_len.as_ref().map(|dl_len| (&down_adj, dl_len, mode));
                                let (t, l, s) =
                                    crate::matrix::bucket_ch::table_seeded_bounded_routed_2ch(
                                        n_nodes,
                                        &up_adj,
                                        &down_rev,
                                        ul,
                                        dl,
                                        phast_ctx,
                                        &block_seedsets,
                                        &tgt_seedsets,
                                        threshold,
                                    );
                                (t, Some(l), s)
                            }
                            _ => {
                                let (t, s) =
                                    crate::matrix::bucket_ch::table_bucket_parallel_seeded_bounded(
                                        n_nodes,
                                        &up_adj,
                                        &down_rev,
                                        &block_seedsets,
                                        &tgt_seedsets,
                                        threshold,
                                    );
                                (t, None, s)
                            }
                        };
                        // #534: algorithm-agnostic corruption signature — the WHOLE
                        // tile came back u32::MAX (every source→target unreachable)
                        // with non-empty seeds. `join_operations` is bucket-only (0
                        // on the PHAST path), so we key on the durations themselves.
                        let tile_all_max = m.iter().all(|&v| v == u32::MAX);
                        if !tile_all_max || tgt_seedsets.is_empty() || attempt >= MAX_TILE_RETRIES {
                            break (m, lat_opt, s);
                        }
                        attempt += 1;
                        // #534 monitoring: alert on the rate of this counter.
                        metrics::counter!("butterfly_matrix_zero_join_total", "outcome" => "retry")
                            .increment(1);
                        tracing::warn!(
                            attempt,
                            n_block_sources = n_blk_src,
                            n_targets = n_blk_dst,
                            forward_visited = s.forward_visited,
                            bucket_items = s.bucket_items,
                            backward_visited = s.backward_visited,
                            join_operations = s.join_operations,
                            "matrix tile came back 100% unreachable with valid seeds — retrying in place (#534)"
                        );
                    };

                    // #594: fold this tile's plan in. Tiles that disagree (the last
                    // tile is shorter, so its shape can route differently) report
                    // `mixed` — never whichever tile finished last.
                    plan_cell_bg.record(st.plan);

                    if !tgt_seedsets.is_empty() && tile_matrix.iter().all(|&v| v == u32::MAX) {
                        // Persistent after retries — fail closed (retryable) rather
                        // than emit a corrupt all-sentinel grid under a valid trailer.
                        tracing::error!(
                            retries = attempt,
                            n_block_sources = n_blk_src,
                            n_targets = n_blk_dst,
                            forward_visited = st.forward_visited,
                            bucket_items = st.bucket_items,
                            backward_visited = st.backward_visited,
                            join_operations = st.join_operations,
                            threshold,
                            "matrix tile STILL 100% unreachable after retries — internal invariant violation (#534); failing the RPC instead of emitting a corrupt all-sentinel grid"
                        );
                        metrics::counter!("butterfly_matrix_zero_join_total", "outcome" => "failed")
                        .increment(1);
                        let _ = tx.blocking_send(Err(Status::resource_exhausted(
                        "matrix tile produced no routable pairs despite valid seeds — likely resource pressure; retry (#534)",
                    )));
                        early = Some(ProducerEnd::Failed("tile produced no routable pairs"));
                        break;
                    }
                    if attempt > 0 {
                        metrics::counter!("butterfly_matrix_zero_join_total", "outcome" => "self_healed")
                        .increment(1);
                        tracing::info!(
                            attempt,
                            join_operations = st.join_operations,
                            "matrix tile self-healed on retry (#534)"
                        );
                    }
                    tracing::debug!(
                        n_block_sources = n_blk_src,
                        n_targets = n_blk_dst,
                        forward_visited = st.forward_visited,
                        bucket_items = st.bucket_items,
                        backward_visited = st.backward_visited,
                        join_operations = st.join_operations,
                        "matrix tile #534 telemetry"
                    );

                    let batch = match build_matrix_batch(
                        &tile_matrix,
                        tile_lat.as_deref(),
                        &block_src_orig,
                        &valid_dst,
                        threshold,
                        neighbor_mask_bg.as_deref().map(|v| v.as_slice()),
                        schema.clone(),
                        sparse,
                    ) {
                        // #532: a sparse tile with no surviving cell emits zero rows
                        // — don't stream an empty batch. Dense always yields Some.
                        Ok(None) => continue,
                        Ok(Some(b)) => b,
                        Err(e) => {
                            let _ = tx.blocking_send(Err(e));
                            early = Some(ProducerEnd::Failed("arrow batch build"));
                            break;
                        }
                    };

                    if tx.blocking_send(Ok(batch)).is_err() {
                        early = Some(ProducerEnd::ClientGone);
                        break;
                    }
                }

                // #533: complete ONLY if every tile was emitted without a client
                // disconnect, a tile error, or the #534 fail-closed guard tripping.
                // A panic is caught by the helper, which logs it and leaves the
                // flag unset, so the consumer turns the clean channel-close into a
                // non-OK error instead of a silent OK-with-missing-tiles.
                early.unwrap_or(ProducerEnd::Complete)
            })
        });

        let stream = tokio_stream::wrappers::ReceiverStream::new(rx);
        Ok((Box::pin(stream), done))
    }
}

// =============================================================================
// Route batch endpoint
// =============================================================================

#[derive(Deserialize, Clone)]
#[serde(deny_unknown_fields)]
struct RouteBatchParams {
    pairs: Vec<[f64; 4]>, // [origin_lon, origin_lat, destination_lon, destination_lat]
    /// Named bands (2026-09-03): "bands" → typical, best, worst passes, `band` column.
    #[serde(default)]
    uncertainty: Option<String>,
    /// #482: optional DISTANCE prune (meters). When set, only pairs whose
    /// distance-metric shortest route is `<= max_meters` emit a row; the
    /// rest are DROPPED. The bounded CCH search early-terminates at the
    /// ball, so over-bound pairs are also cheaper to compute. Unbounded
    /// (absent) behaves exactly as before. There is intentionally no
    /// `max_seconds` companion — distance is the only bound the reporting
    /// use case (drive-distance catchment) needs, and adding a time bound
    /// would force a second metric query per pair for no consumer.
    ///
    /// `deny_unknown_fields` (above) is also part of #482: today the
    /// action silently accepts `max_km`, `prune_max_km`, `radius_km`,
    /// `zzz`, … with no effect — a footgun the ticket calls out. Unknown
    /// params now error instead of being ignored.
    #[serde(default)]
    max_meters: Option<f64>,
}

/// #273: in-place WKB encoder — appends bytes to `out`. Clears `out`
/// first so callers can reuse the same buffer across pairs.
fn encode_linestring_wkb_into(points: &[Point], out: &mut Vec<u8>) {
    out.clear();
    let n = points.len();
    out.reserve(1 + 4 + 4 + n * 16);

    out.push(1u8); // little-endian
    let _ = out.write_all(&2u32.to_le_bytes()); // LineString type
    let _ = out.write_all(&(n as u32).to_le_bytes());
    for p in points {
        let _ = out.write_all(&p.lon.to_le_bytes());
        let _ = out.write_all(&p.lat.to_le_bytes());
    }
}

/// #273 per-worker scratch buffers. Reused across pairs in the same
/// `std::thread::scope` worker. Each pair calls `compute_route_pair`
/// passing `&mut RouteScratch`; the buffers are cleared at the start
/// of each call. The final WKB is moved out via `std::mem::replace`
/// (handed off to the Arrow `BinaryBuilder`) and the slot is replaced
/// with `Vec::with_capacity(prev_capacity)` so the next pair's encode
/// reuses the allocation. (#301 review: `mem::take` would leave
/// `Vec::new()` with zero capacity, forcing a fresh allocation per
/// pair and defeating the scratch reuse this struct exists for.)
#[derive(Default)]
struct RouteScratch {
    rank_path: Vec<u32>,
    ebg_path: Vec<u32>,
    points: Vec<Point>,
    wkb: Vec<u8>,
}

/// Per-pair output for the route_batch parallel loop. One row per
/// (source, destination) pair. Named fields — the previous tuple alias
/// indexed by position (`r.6` for WKB) was brittle.
struct RoutePairRow {
    /// #482: index of this pair in the input `pairs` array. In bounded
    /// mode, over-bound pairs are dropped (no row), so this is the only
    /// way to map a sparse output back to the request.
    pair_idx: u32,
    origin_lon: f64,
    origin_lat: f64,
    destination_lon: f64,
    destination_lat: f64,
    /// `None` in bounded mode (distance-only query, no time). `Some` in
    /// the unbounded path (full time-optimal route).
    duration_s: Option<f32>,
    distance_m: f32,
    /// `None` in bounded mode (no path geometry computed). `Some` in the
    /// unbounded path.
    wkb: Option<Vec<u8>>,
}

/// #580/#604: one pair's resolved route — the CCH result plus everything a
/// caller needs to bill it exactly like `/route` does.
///
/// `end_clip` is `Some((src_frac, dst_frac))` only on the phantom-seeded fast
/// path, which is the one tier that charges partial first/last edges into the
/// duration. The escalation tiers commit to a whole directed edge per
/// endpoint, so they clip nothing — the same rule `/route` follows.
struct PairRoute {
    src_rank: u32,
    dst_rank: u32,
    result: super::query::QueryResult,
    end_clip: Option<(f64, f64)>,
    /// #605: `Some` when both endpoints snapped onto the SAME directed edge
    /// and the destination lies ahead — the answer is a partial traversal of
    /// that one edge. `result` then describes the same thing as a one-edge
    /// path (so the rank-path surfaces need no special case), and this field
    /// carries the exact billing `/route` serves: the partial duration, the
    /// partial distance and the sub-arc between the two snaps.
    direct: Option<super::phantom::DirectMove>,
}

/// #580: how one surface drives a single (src,dst) pair through the CCH.
///
/// `route_batch` (bounded and unbounded) and `edges_batch` all snap both
/// endpoints, run the query and escalate on a miss. They carried a private
/// copy of all three tiers and differed only in these knobs — plus what they
/// do with the result, which is the `emit` closure of [`drive_pair`].
struct PairPlan<'a> {
    /// Bumped once per pair whose phantom-seeded fast path missed and had to
    /// escalate. `route_batch` logs the rate per chunk (#275-bench);
    /// `edges_batch` does not instrument it.
    fallback_count: Option<&'a std::sync::atomic::AtomicU64>,
    /// Try the direct K=1 snap + query before paying the K=64 collect.
    /// `edges_batch` does (#438: it also feeds the grouped path's precomputed
    /// ranks); `route_batch` does not, and enabling it there would change
    /// which of several equal-cost geometries a phantom-miss pair returns.
    k1_shortcut: bool,
    /// Cap on (source × destination) candidate combinations in the K=64
    /// escalation. #601: [`super::snap_kbest::DEFAULT_MAX_FALLBACK_COMBOS`]
    /// on EVERY surface — the knob is kept on the plan because the plan is
    /// where a future surface would have to argue for a different value, in
    /// the open, rather than in its own escalation loop.
    max_combos: usize,
}

/// `edges_batch`'s plan: K=1 shortcut, the shared escalation cap, no
/// instrumentation.
///
/// #601: this surface used to cap the escalation at 16 combinations while
/// every other surface used 400, so a pair `edges_batch` reported unreachable
/// could be routed by `/route` on the same graph in the same process. It now
/// uses the shared value.
///
/// Measured on Belgium before raising it (2026-09-04): the cap is
/// unreachable by construction. `build_role_masks` (state.rs) admits a
/// SOURCE candidate only if it can reach the largest SCC and a DESTINATION
/// candidate only if it is reachable from it, so any combo of a non-empty
/// source list with a non-empty destination list is connected and the very
/// first one succeeds; a pair with an empty list on either side returns
/// `None` before the loop starts. Empirically: 41 400 random pairs (inland,
/// across the sea, and outside the extract) produced zero verdict difference
/// between the two caps, and a 241 827-point 500 m lattice over the whole
/// extract contained no point that snaps to a road within 5 km yet is
/// unreachable. Raising the cap therefore costs nothing measurable, and
/// closing the disagreement is free.
const EDGES_PAIR_PLAN: PairPlan<'static> = PairPlan {
    fallback_count: None,
    k1_shortcut: true,
    max_combos: super::snap_kbest::DEFAULT_MAX_FALLBACK_COMBOS,
};

/// `route_batch`'s plan (bounded and unbounded alike): no K=1 shortcut, the
/// org-wide 400-combo escalation, fallback rate instrumented.
fn route_pair_plan(fallback_count: &std::sync::atomic::AtomicU64) -> PairPlan<'_> {
    PairPlan {
        fallback_count: Some(fallback_count),
        k1_shortcut: false,
        max_combos: super::snap_kbest::DEFAULT_MAX_FALLBACK_COMBOS,
    }
}

/// #502/#506/#509: the phantom-seeded fast path — both directed twins of up
/// to 3 near-equidistant physical edges per endpoint with exact partial
/// costs, one seeded query. Replaces the K=1 single-directed-edge commitment
/// that caused 4× fwd/rev asymmetry on long rural chains, and is what makes
/// `/route`, `route_batch` and `edges_batch` return the SAME route for a pair.
///
/// `None` ⇒ an endpoint had no phantom, or the seeded query did not connect;
/// the caller escalates.
///
/// #604: also returns the `(src_frac, dst_frac)` end clip, the same pair of
/// fractions `/route` derives, so the caller can bill the partial first and
/// last edges in distance and geometry too — not just in the duration the
/// seeded query already charged exactly.
///
/// #605: and the same-edge direct-move recovery, via the shared
/// [`super::phantom::resolve_phantom_pair`]. Without it this surface answered
/// the seeded query alone, which cannot see a move inside one edge, so short
/// pairs whose two snaps share an edge came back as a loop around the block —
/// a different route from `/route` on the same request.
fn phantom_pair(
    state: &ServerState,
    mode_data: &super::state::ModeData,
    mode: Mode,
    query: &CchQuery<'_>,
    pair: &[f64; 4],
) -> Option<PairRoute> {
    use super::types::SnapRole;
    let (slon, slat, dlon, dlat) = (pair[0], pair[1], pair[2], pair[3]);
    // #585: one `phantom_for` per endpoint — snap candidates + build, once.
    let sp = super::phantom::phantom_for(state, mode_data, mode, slon, slat, SnapRole::Src, None)?;
    let dp = super::phantom::phantom_for(state, mode_data, mode, dlon, dlat, SnapRole::Dst, None)?;
    Some(
        match super::phantom::resolve_phantom_pair(state, mode_data, query, &sp, &dp, false)? {
            super::phantom::PhantomPair::Direct(dm) => PairRoute {
                src_rank: dm.rank,
                dst_rank: dm.rank,
                // The one-edge path, so `edges_batch` and the flow surfaces
                // unpack it like any other route.
                result: super::query::QueryResult {
                    distance: dm.cost_s,
                    meeting_node: dm.rank,
                    forward_parent: Vec::new(),
                    backward_parent: Vec::new(),
                },
                end_clip: Some((dm.f_src, dm.f_dst)),
                direct: Some(dm),
            },
            super::phantom::PhantomPair::Network {
                src_rank,
                dst_rank,
                result,
                end_clip,
            } => PairRoute {
                src_rank,
                dst_rank,
                result,
                end_clip: Some(end_clip),
                direct: None,
            },
        },
    )
}

/// #580: ONE per-pair routing core. Phantom-seeded fast path
/// ([`phantom_pair`]); on a miss, the plan's optional K=1 shortcut; then the
/// K=64 + combo escalation ([`escalate_route`]). `None` ⇒ unreachable.
///
/// Reads only `&state` + `&mode_data`; safe to call from many worker threads
/// in parallel (`CchQueryState` is thread-local, so the bidirectional search
/// never contends).
fn route_pair(
    state: &ServerState,
    mode_data: &super::state::ModeData,
    mode: Mode,
    query: &CchQuery<'_>,
    pair: &[f64; 4],
    plan: &PairPlan<'_>,
) -> Option<PairRoute> {
    if let Some(hit) = phantom_pair(state, mode_data, mode, query, pair) {
        return Some(hit);
    }
    // #275-bench: the phantom fast path missed.
    if let Some(c) = plan.fallback_count {
        c.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }
    if plan.k1_shortcut {
        use super::types::SnapRole;
        let (slon, slat, dlon, dlat) = (pair[0], pair[1], pair[2], pair[3]);
        let src_role = SnapRole::Src.role_filter(mode_data);
        let dst_role = SnapRole::Dst.role_filter(mode_data);
        if let (Some(src_id), Some(dst_id)) = (
            state
                .snap_index
                .snap_filtered_role(slon, slat, mode.0, None, src_role),
            state
                .snap_index
                .snap_filtered_role(dlon, dlat, mode.0, None, dst_role),
        ) && let (Some(s), Some(d)) = (
            mode_data.orig_to_rank.get(src_id as usize).copied(),
            mode_data.orig_to_rank.get(dst_id as usize).copied(),
        ) && s != u32::MAX
            && d != u32::MAX
            && let Some(r) = query.query(s, d)
        {
            return Some(PairRoute {
                src_rank: s,
                dst_rank: d,
                result: r,
                end_clip: None,
                direct: None,
            });
        }
    }
    escalate_route(state, mode_data, mode, query, pair, plan.max_combos)
}

/// #580: [`route_pair`] plus the ONE thing the surfaces actually differ on —
/// what they build out of a successful `QueryResult`. `route_batch` encodes a
/// WKB route (or just its length, under `max_meters`); `edges_batch` unpacks
/// per-edge OSM rows. `None` ⇒ the pair did not route, and `emit` never ran.
fn drive_pair<R>(
    state: &ServerState,
    mode_data: &super::state::ModeData,
    mode: Mode,
    query: &CchQuery<'_>,
    pair: &[f64; 4],
    plan: &PairPlan<'_>,
    emit: impl FnOnce(&PairRoute) -> R,
) -> Option<R> {
    route_pair(state, mode_data, mode, query, pair, plan).map(|r| emit(&r))
}

/// Compute a single pair's `(duration, distance, WKB linestring)`.
///
/// #580: [`drive_pair`] under [`route_pair_plan`] — the phantom-seeded fast
/// path, then the K=64 + (i+j)-combo escalation — with `build_route_output`
/// as the emit. Skipping the K=64 tax on the hot path is what took Belgium
/// from 5.79 ms/pair to roughly 0.5 ms/pair.
#[allow(clippy::too_many_arguments)]
fn compute_route_pair(
    state: &ServerState,
    mode_data: &super::state::ModeData,
    mode: Mode,
    query: &CchQuery<'_>,
    slon: f64,
    slat: f64,
    dlon: f64,
    dlat: f64,
    fallback_count: &std::sync::atomic::AtomicU64,
    scratch: &mut RouteScratch,
) -> Option<(f32, f32, Vec<u8>)> {
    drive_pair(
        state,
        mode_data,
        mode,
        query,
        &[slon, slat, dlon, dlat],
        &route_pair_plan(fallback_count),
        |pr| build_route_output(state, mode_data, pr, scratch),
    )
}

/// Common output builder for a successful CCH P2P result. Returns
/// (duration_s, distance_m, WKB linestring). #273: uses `scratch` for
/// rank_path / ebg_path / points / wkb buffers — clears them on entry
/// and hands ownership of the final WKB to the caller via
/// `std::mem::replace` (the slot is replaced with a same-capacity
/// `Vec`, preserving the allocation for the next call's encode).
/// #487: unpack the route + compute its distance (meters) WITHOUT encoding
/// WKB. Leaves the geometry points in `scratch.points`. This is the exact
/// same distance metric `build_route_output` returns (it now calls this),
/// so the `max_meters` prune is a true drop-in on the unbounded
/// `route_batch` distance — no metric shift, unlike the dropped
/// distance-optimal approach.
/// #604: clips the partial first/last edges out of BOTH the distance and the
/// geometry points, via the same [`super::geometry::clip_route_ends`] body
/// `/route` uses — the duration was already exact. Before, this surface
/// reported whole first and last edges, so the same pair got a longer
/// distance on Flight than on `/route`.
/// #605: a same-edge direct move is billed from the move itself, not from an
/// unpacked path — the same two numbers and the same sub-arc `/route` serves,
/// so the two surfaces answer a shared-snap pair identically.
fn build_route_distance(
    state: &ServerState,
    mode_data: &super::state::ModeData,
    pr: &PairRoute,
    scratch: &mut RouteScratch,
) -> f32 {
    if let Some(dm) = pr.direct {
        dm.points_into(&state.ebg_nodes, &state.edge_geom, &mut scratch.points);
        return dm.distance_m as f32;
    }
    let raw = super::geometry::build_route_points_into(
        &mode_data.cch_topo,
        &mode_data.cch_weights,
        &mode_data.filtered_to_original,
        &state.ebg_nodes,
        &state.edge_geom,
        &pr.result.forward_parent,
        &pr.result.backward_parent,
        pr.src_rank,
        &mut scratch.rank_path,
        &mut scratch.ebg_path,
        &mut scratch.points,
    );
    super::geometry::clip_route_ends(
        &state.ebg_nodes,
        &scratch.ebg_path,
        &mut scratch.points,
        raw,
        pr.end_clip,
    ) as f32
}

fn build_route_output(
    state: &ServerState,
    mode_data: &super::state::ModeData,
    pr: &PairRoute,
    scratch: &mut RouteScratch,
) -> (f32, f32, Vec<u8>) {
    // #297: result.distance is now seconds (v2 CCH weights).
    let duration_s = pr.result.distance as f64;
    let _ = pr.dst_rank; // unpack derives the path from forward+backward parents

    // distance + geometry points (scratch.points filled, ends clipped).
    let distance_m = build_route_distance(state, mode_data, pr, scratch);

    encode_linestring_wkb_into(&scratch.points, &mut scratch.wkb);
    // #301: `mem::take` leaves `Vec::new()` behind (zero capacity),
    // forcing a fresh allocation on the next pair and defeating the
    // scratch-buffer reuse this struct exists for. Instead replace
    // with a same-capacity Vec — the returned WKB still owns its
    // bytes, and the scratch slot stays sized for the next pair so
    // subsequent encodes reuse the allocation.
    let cap = scratch.wkb.capacity();
    let wkb = std::mem::replace(&mut scratch.wkb, Vec::with_capacity(cap));

    (duration_s as f32, distance_m, wkb)
}

/// #487: compute the TIME-optimal route's distance (meters) and keep the
/// pair only if it is `<= max_m`, else `None` (over-bound or unreachable
/// → dropped, no row). This is the SAME metric the unbounded `route_batch`
/// returns in `distance_m`, so the prune is a true drop-in (no
/// re-validation), and it uses the fast time CCH — not the distance metric
/// (the dropped #482 approach was ~12x slower AND a different metric, #487).
///
/// #580: the SAME [`drive_pair`] and the SAME [`route_pair_plan`] as the
/// unbounded path, so bounded and unbounded `route_batch` cannot disagree on
/// which route a pair gets (and therefore on the distance the bound prunes).
/// The bound lives in the EMIT, not in the driver: escalation is triggered by
/// the query failing, never by a route merely exceeding the bound. An
/// over-bound pair whose endpoints snapped fine is dropped after one time
/// query, which is the whole point of a prune — the original #482 code
/// escalated on over-bound and made the pruned pairs the SLOWEST (the 12x).
#[allow(clippy::too_many_arguments)]
fn compute_route_distance_bounded(
    state: &ServerState,
    mode_data: &super::state::ModeData,
    mode: Mode,
    query: &CchQuery<'_>,
    slon: f64,
    slat: f64,
    dlon: f64,
    dlat: f64,
    max_m: u32,
    fallback_count: &std::sync::atomic::AtomicU64,
    scratch: &mut RouteScratch,
) -> Option<f32> {
    let bound = max_m as f32;
    drive_pair(
        state,
        mode_data,
        mode,
        query,
        &[slon, slat, dlon, dlat],
        &route_pair_plan(fallback_count),
        |pr| {
            let dist = build_route_distance(state, mode_data, pr, scratch);
            (dist <= bound).then_some(dist)
        },
    )
    .flatten()
}

fn route_batch_worker_threads(n_pairs: usize) -> usize {
    if n_pairs < 512 {
        return 1;
    }

    // Cap at logical CPU count: even if BUTTERFLY_ROUTE_BATCH_THREADS
    // is set above available_parallelism, oversubscribing hurts
    // latency/throughput. Default to min(available, 8) when env unset.
    let max_threads = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(4);
    let default_threads = max_threads.min(8);
    let configured = std::env::var("BUTTERFLY_ROUTE_BATCH_THREADS")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .filter(|&v| v > 0)
        .unwrap_or(default_threads);
    configured
        .min(max_threads)
        .min(n_pairs.div_ceil(128))
        .max(1)
}

/// Per-record-batch pair count. Each emitted Arrow `RecordBatch` carries
/// at most this many `(src, dst, dur, dist, wkb)` rows.
///
/// Sized for the gRPC `max_encoding_message_size` of 64 MiB. Default 1000:
///   - Belgium WKB avg ~6-7 KiB → 1000 pairs ≈ 6-7 MiB per batch
///   - Transcontinental WKB ~50 KiB → 1000 pairs ≈ 50 MiB, still under cap
///   - Fixed-size columns (src/dst/dur/dist = 32 bytes/row) negligible
///
/// PR #294/#295 review (#TBD follow-up): a byte-aware adaptive flusher
/// that splits a chunk into multiple RecordBatches when accumulated WKB
/// exceeds a soft cap (e.g. 32 MiB) is the proper correctness fix.
/// Tracking that as a separate change so this PR's perf claims stay
/// reviewable.
///
/// Override via `BUTTERFLY_ROUTE_BATCH_SIZE` if you know your WKB sizes
/// fit in a higher cap, or set it lower for very long routes.
fn route_batch_batch_size() -> usize {
    std::env::var("BUTTERFLY_ROUTE_BATCH_SIZE")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .filter(|&v| v > 0)
        .unwrap_or(1_000)
}

/// Convert a `compute_route_pair` result into a `RoutePairRow`,
/// filling NaN + empty WKB on failure (snap miss, unreachable).
#[inline]
fn row_of(
    pair_idx: u32,
    slon: f64,
    slat: f64,
    dlon: f64,
    dlat: f64,
    result: Option<(f32, f32, Vec<u8>)>,
) -> RoutePairRow {
    // Unbounded path: duration + geometry always populated (`Some`), and
    // EVERY pair emits a row — a snap miss / unreachable pair becomes a
    // NaN-distance row with empty (but non-null) WKB, preserving the
    // pre-#482 wire shape exactly (modulo the new leading pair_idx column).
    match result {
        Some((dur, dist, wkb)) => RoutePairRow {
            pair_idx,
            origin_lon: slon,
            origin_lat: slat,
            destination_lon: dlon,
            destination_lat: dlat,
            duration_s: Some(dur),
            distance_m: dist,
            wkb: Some(wkb),
        },
        None => RoutePairRow {
            pair_idx,
            origin_lon: slon,
            origin_lat: slat,
            destination_lon: dlon,
            destination_lat: dlat,
            duration_s: Some(f32::NAN),
            distance_m: f32::NAN,
            wkb: Some(Vec::new()),
        },
    }
}

/// Outcome of building + sending an Arrow `RecordBatch`. The variants
/// distinguish a clean send (`Sent`) from an Arrow build failure
/// (`ArrowError`, already forwarded as `Status::internal` on `tx` —
/// caller bails) from a client disconnect (`Disconnected`).
///
/// PR #318 Copilot review: the previous `bool` return collapsed the
/// Arrow-error and disconnect paths; call sites then logged
/// disconnects when an Arrow error actually fired, which was
/// misleading.
enum EmitOutcome {
    Sent,
    Disconnected,
    ArrowError,
}

/// Build + send an Arrow `RecordBatch` from a fully-computed chunk of
/// `RoutePairRow`s.
fn emit_route_batch(
    tx: &tokio::sync::mpsc::Sender<std::result::Result<RecordBatch, Status>>,
    schema: &Arc<arrow::datatypes::Schema>,
    n: usize,
    results: Vec<RoutePairRow>,
) -> EmitOutcome {
    let mut pair_idx_arr = UInt32Builder::with_capacity(n);
    let mut origin_lon_arr = Float64Builder::with_capacity(n);
    let mut origin_lat_arr = Float64Builder::with_capacity(n);
    let mut destination_lon_arr = Float64Builder::with_capacity(n);
    let mut destination_lat_arr = Float64Builder::with_capacity(n);
    let mut dur_arr = Float32Builder::with_capacity(n);
    let mut dist_arr = Float32Builder::with_capacity(n);
    // #482: `wkb` is now `Option<Vec<u8>>` (null in bounded mode).
    let geom_bytes = results
        .iter()
        .map(|r| r.wkb.as_ref().map_or(0, |w| w.len()))
        .sum();
    let mut geom_arr = BinaryBuilder::with_capacity(n, geom_bytes);

    for row in results {
        pair_idx_arr.append_value(row.pair_idx);
        origin_lon_arr.append_value(row.origin_lon);
        origin_lat_arr.append_value(row.origin_lat);
        destination_lon_arr.append_value(row.destination_lon);
        destination_lat_arr.append_value(row.destination_lat);
        // #482: duration + geometry are nullable (null in bounded mode).
        dur_arr.append_option(row.duration_s);
        dist_arr.append_value(row.distance_m);
        geom_arr.append_option(row.wkb.as_deref());
    }

    let batch = match RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(pair_idx_arr.finish()) as ArrayRef,
            Arc::new(origin_lon_arr.finish()),
            Arc::new(origin_lat_arr.finish()),
            Arc::new(destination_lon_arr.finish()),
            Arc::new(destination_lat_arr.finish()),
            Arc::new(dur_arr.finish()),
            Arc::new(dist_arr.finish()),
            Arc::new(geom_arr.finish()),
        ],
    ) {
        Ok(b) => b,
        Err(e) => {
            // PR #322 review: if the receiver is already gone, the
            // outcome is really a disconnect — don't claim ArrowError
            // for a status that never reached the client.
            if tx
                .blocking_send(Err(Status::internal(format!("Arrow: {}", e))))
                .is_err()
            {
                return EmitOutcome::Disconnected;
            }
            return EmitOutcome::ArrowError;
        }
    };

    if tx.blocking_send(Ok(batch)).is_ok() {
        EmitOutcome::Sent
    } else {
        EmitOutcome::Disconnected
    }
}

/// #290: persistent worker pool. Spawns `n_workers` threads ONCE at
/// the start of the request so each thread initialises its
/// thread-local `CchQueryState` + per-worker `RouteScratch` exactly
/// once (the previous loop re-spawned per chunk, paying ~80 MB TLS
/// init each time on Belgium).
/// #611: `tx` is a BORROW. The producer must not be able to close the channel,
/// because the completeness flag is published by [`spawn_stream_producer`]
/// after this returns — passing the `Sender` by value here is what made the
/// flag arrive after end-of-stream on ~20 % of loaded calls.
fn do_route_batch_blocking(
    state: Arc<ServerState>,
    mode: Mode,
    params: RouteBatchParams,
    tx: &BatchTx,
) -> ProducerEnd {
    let mode_data = state.get_mode(mode);
    let schema = Arc::new(route_batch_schema());
    let batch_size = route_batch_batch_size();
    let total_pairs = params.pairs.len();
    let n_workers = route_batch_worker_threads(total_pairs);

    // #482: distance bound (meters → u32). `None` means the unbounded
    // path (full time-optimal route + geometry, every pair emits a row).
    // The dispatcher already validated `> 0` and finite, so this rounds
    // cleanly; the `clamp(0.0, u32::MAX)` is belt-and-suspenders.
    let max_m: Option<u32> = params
        .max_meters
        .map(|m| m.round().clamp(0.0, u32::MAX as f64) as u32);

    // Small-batch fast path: no pool overhead for tiny calls.
    if n_workers == 1 {
        let query = CchQuery::new(&mode_data);
        let mut scratch = RouteScratch::default();
        for (chunk_idx, chunk) in params.pairs.chunks(batch_size).enumerate() {
            // #482: global input index of this chunk's first pair.
            let base = chunk_idx * batch_size;
            // #275-bench: per-chunk counter incremented by
            // `compute_route_pair` each time the K=1 fast path misses
            // and escalates to the K=64 + (i+j)-combo fallback.
            let fallback_count = std::sync::atomic::AtomicU64::new(0);
            let fb = &fallback_count;
            let results: Vec<RoutePairRow> = chunk
                .iter()
                .enumerate()
                .filter_map(|(i, pair)| {
                    let pair_idx = (base + i) as u32;
                    let (slon, slat, dlon, dlat) = (pair[0], pair[1], pair[2], pair[3]);
                    match max_m {
                        // Bounded (#487): keep the pair only if the
                        // TIME-optimal route's distance is <= max_m; emit a
                        // distance-only row. Over-bound / unreachable → drop.
                        Some(m) => compute_route_distance_bounded(
                            &state,
                            &mode_data,
                            mode,
                            &query,
                            slon,
                            slat,
                            dlon,
                            dlat,
                            m,
                            fb,
                            &mut scratch,
                        )
                        .map(|dist| RoutePairRow {
                            pair_idx,
                            origin_lon: slon,
                            origin_lat: slat,
                            destination_lon: dlon,
                            destination_lat: dlat,
                            duration_s: None,
                            distance_m: dist,
                            wkb: None,
                        }),
                        // Unbounded: full route, every pair emits a row.
                        _ => {
                            let r = compute_route_pair(
                                &state,
                                &mode_data,
                                mode,
                                &query,
                                slon,
                                slat,
                                dlon,
                                dlat,
                                fb,
                                &mut scratch,
                            );
                            Some(row_of(pair_idx, slon, slat, dlon, dlat, r))
                        }
                    }
                })
                .collect();
            let n = results.len();
            // Bounded mode can drop every pair in a chunk — skip empty
            // RecordBatches (an empty batch is valid Arrow but pointless
            // wire traffic).
            if n == 0 {
                continue;
            }
            let fb_count = fallback_count.load(std::sync::atomic::Ordering::Relaxed);
            // #315 Copilot review: drop to DEBUG so production
            // /route_batch traffic doesn't spam logs (this is bench
            // instrumentation, not request audit).
            tracing::debug!(
                n_pairs = n,
                fallback = fb_count,
                fallback_pct = (fb_count as f64) * 100.0 / (n.max(1) as f64),
                "route_batch chunk fallback rate"
            );
            match emit_route_batch(tx, &schema, n, results) {
                EmitOutcome::Sent => {}
                EmitOutcome::Disconnected => return ProducerEnd::ClientGone,
                // emit_route_batch already forwarded the Status on tx.
                EmitOutcome::ArrowError => return ProducerEnd::Failed("arrow batch build"),
            }
        }
        return ProducerEnd::Complete;
    }

    // Multi-worker: persistent pool. #293 review feedback addressed:
    //   1. Per-worker sync_channel + round-robin dispatch (was
    //      Arc<Mutex<Receiver>>, which serialised all worker recvs
    //      through one lock — defeated parallelism).
    //   2. catch_unwind in each worker so a panic between recv and
    //      send sends a poison Done back instead of deadlocking the
    //      coordinator on done_rx.recv().
    //   3. Early returns close all work channels before returning so
    //      workers exit cleanly via recv() → Err; no scope-join deadlock.
    // #318 Copilot review: slot is `usize` so unusually large batch
    // sizes (BUTTERFLY_ROUTE_BATCH_SIZE > u32::MAX) can't truncate and
    // out-of-bounds index when writing back to `slots`.
    #[derive(Clone, Copy)]
    struct Work {
        slot: usize,
        /// #482: global index in the input `pairs` array. Distinct from
        /// `slot`, which is only this pair's position WITHIN its chunk
        /// (used to reorder results before emit). `pair_idx` is what the
        /// caller maps rows back by, and is the only handle on a sparse
        /// (bounded-mode) output.
        pair_idx: u32,
        slon: f64,
        slat: f64,
        dlon: f64,
        dlat: f64,
    }
    enum DoneKind {
        /// #482: `None` means the pair was DROPPED (over-bound in bounded
        /// mode). `Some` carries the emitted row.
        Row(Option<RoutePairRow>),
        WorkerPanic(String),
    }
    struct Done {
        slot: usize,
        kind: DoneKind,
    }

    // Shared fallback counter across the whole call so workers and
    // coordinator can quantify K=1 fast-path miss rate.
    let fallback_count = Arc::new(std::sync::atomic::AtomicU64::new(0));

    // Per-worker channels for true MPMC dispatch without a shared lock.
    let mut work_txs: Vec<std::sync::mpsc::SyncSender<Work>> = Vec::with_capacity(n_workers);
    let mut work_rxs: Vec<std::sync::mpsc::Receiver<Work>> = Vec::with_capacity(n_workers);
    for _ in 0..n_workers {
        let (wtx, wrx) = std::sync::mpsc::sync_channel::<Work>(32);
        work_txs.push(wtx);
        work_rxs.push(wrx);
    }
    let (done_tx, done_rx) = std::sync::mpsc::channel::<Done>();

    let join_result: std::thread::Result<ProducerEnd> = std::thread::scope(|scope| {
        let mut handles = Vec::with_capacity(n_workers);
        for rx in work_rxs.into_iter() {
            let state = Arc::clone(&state);
            let done_tx = done_tx.clone();
            let fallback_count = Arc::clone(&fallback_count);
            handles.push(scope.spawn(move || {
                let mode_data = state.get_mode(mode);
                let query = CchQuery::new(&mode_data);
                let mut scratch = RouteScratch::default();
                let fb = fallback_count.as_ref();
                while let Ok(work) = rx.recv() {
                    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        match max_m {
                            // Bounded (#487): keep the pair only if the
                            // TIME-optimal route's distance is <= max_m.
                            // Over-bound / unreachable → drop.
                            Some(m) => compute_route_distance_bounded(
                                &state,
                                &mode_data,
                                mode,
                                &query,
                                work.slon,
                                work.slat,
                                work.dlon,
                                work.dlat,
                                m,
                                fb,
                                &mut scratch,
                            )
                            .map(|dist| RoutePairRow {
                                pair_idx: work.pair_idx,
                                origin_lon: work.slon,
                                origin_lat: work.slat,
                                destination_lon: work.dlon,
                                destination_lat: work.dlat,
                                duration_s: None,
                                distance_m: dist,
                                wkb: None,
                            }),
                            // Unbounded: full route, every pair emits a row.
                            _ => {
                                let r = compute_route_pair(
                                    &state,
                                    &mode_data,
                                    mode,
                                    &query,
                                    work.slon,
                                    work.slat,
                                    work.dlon,
                                    work.dlat,
                                    fb,
                                    &mut scratch,
                                );
                                Some(row_of(
                                    work.pair_idx,
                                    work.slon,
                                    work.slat,
                                    work.dlon,
                                    work.dlat,
                                    r,
                                ))
                            }
                        }
                    }));
                    let kind = match result {
                        Ok(row) => DoneKind::Row(row),
                        Err(panic_payload) => {
                            let msg = panic_payload
                                .downcast_ref::<String>()
                                .cloned()
                                .or_else(|| {
                                    panic_payload
                                        .downcast_ref::<&'static str>()
                                        .map(|s| s.to_string())
                                })
                                .unwrap_or_else(|| "<non-string panic>".to_string());
                            DoneKind::WorkerPanic(msg)
                        }
                    };
                    if done_tx
                        .send(Done {
                            slot: work.slot,
                            kind,
                        })
                        .is_err()
                    {
                        return;
                    }
                }
            }));
        }
        drop(done_tx);

        let mut next_worker = 0usize;
        let mut first_panic_msg: Option<String> = None;
        // #611: how the chunk loop ended when it did NOT run to the end. The
        // helper turns this into the completeness flag and one server-side log
        // line naming the reason.
        let mut early: Option<ProducerEnd> = None;

        'chunks: for (chunk_idx, chunk) in params.pairs.chunks(batch_size).enumerate() {
            let n = chunk.len();
            // #482: global input index of this chunk's first pair.
            let base = chunk_idx * batch_size;
            let fb_before = fallback_count.load(std::sync::atomic::Ordering::Relaxed);
            for (i, pair) in chunk.iter().enumerate() {
                let work = Work {
                    slot: i,
                    pair_idx: (base + i) as u32,
                    slon: pair[0],
                    slat: pair[1],
                    dlon: pair[2],
                    dlat: pair[3],
                };
                if work_txs[next_worker].send(work).is_err() {
                    let _ = tx.blocking_send(Err(Status::internal(
                        "route_batch workers exited unexpectedly",
                    )));
                    early = Some(ProducerEnd::Failed("workers exited unexpectedly"));
                    break 'chunks;
                }
                next_worker = (next_worker + 1) % n_workers;
            }
            // #482: outer Option = "slot filled" (every dispatched pair
            // gets a Done back), inner Option = "row present" vs "dropped
            // (over-bound)". `slot` is the within-chunk position so the
            // emitted rows keep input order after flattening.
            let mut slots: Vec<Option<Option<RoutePairRow>>> = (0..n).map(|_| None).collect();
            let mut received = 0usize;
            while received < n {
                match done_rx.recv() {
                    Ok(d) => {
                        received += 1;
                        match d.kind {
                            DoneKind::Row(row) => slots[d.slot] = Some(row),
                            DoneKind::WorkerPanic(msg) => {
                                if first_panic_msg.is_none() {
                                    first_panic_msg = Some(msg);
                                }
                                slots[d.slot] = Some(Some(RoutePairRow {
                                    pair_idx: (base + d.slot) as u32,
                                    origin_lon: f64::NAN,
                                    origin_lat: f64::NAN,
                                    destination_lon: f64::NAN,
                                    destination_lat: f64::NAN,
                                    duration_s: Some(f32::NAN),
                                    distance_m: f32::NAN,
                                    wkb: Some(Vec::new()),
                                }));
                            }
                        }
                    }
                    Err(_) => {
                        let _ = tx.blocking_send(Err(Status::internal(
                            "route_batch result channel closed early",
                        )));
                        early = Some(ProducerEnd::Failed("result channel closed early"));
                        break 'chunks;
                    }
                }
            }
            if first_panic_msg.is_some() {
                break 'chunks;
            }
            // Flatten: drop slots that resolved to `None` (over-bound,
            // bounded mode). Order preserved by `slot`.
            let results: Vec<RoutePairRow> = slots
                .into_iter()
                .filter_map(|s| s.expect("slot filled"))
                .collect();
            let emit_n = results.len();
            // Bounded mode can drop every pair in a chunk — skip empty
            // RecordBatches.
            if emit_n == 0 {
                continue;
            }
            let fb_chunk = fallback_count.load(std::sync::atomic::Ordering::Relaxed) - fb_before;
            // #315 Copilot review: drop to DEBUG so production logs
            // aren't spammed by bench instrumentation.
            tracing::debug!(
                n_pairs = n,
                fallback = fb_chunk,
                fallback_pct = (fb_chunk as f64) * 100.0 / (n.max(1) as f64),
                "route_batch chunk fallback rate"
            );
            match emit_route_batch(tx, &schema, emit_n, results) {
                EmitOutcome::Sent => {}
                EmitOutcome::Disconnected => {
                    early = Some(ProducerEnd::ClientGone);
                    break 'chunks;
                }
                EmitOutcome::ArrowError => {
                    // emit_route_batch already forwarded the error
                    // status on tx — record the reason, don't double-send.
                    early = Some(ProducerEnd::Failed("arrow batch build"));
                    break 'chunks;
                }
            }
        }

        // Close all work channels BEFORE joining so workers exit
        // cleanly via recv → Err. Without this, an early break would
        // leave work_txs open and scope.join would deadlock.
        work_txs.clear();
        for h in handles {
            h.join()?;
        }

        if let Some(msg) = first_panic_msg {
            let _ = tx.blocking_send(Err(Status::internal(format!(
                "route_batch worker panicked: {}",
                msg
            ))));
            return Ok(ProducerEnd::Failed("worker panicked"));
        }
        Ok(early.unwrap_or(ProducerEnd::Complete))
    });

    match join_result {
        Ok(end) => end,
        Err(panic_payload) => {
            let msg = panic_payload
                .downcast_ref::<String>()
                .cloned()
                .or_else(|| {
                    panic_payload
                        .downcast_ref::<&'static str>()
                        .map(|s| s.to_string())
                })
                .unwrap_or_else(|| "<non-string panic>".to_string());
            let _ = tx.blocking_send(Err(Status::internal(format!(
                "route_batch worker panicked: {}",
                msg
            ))));
            ProducerEnd::Failed("worker panicked")
        }
    }
}

fn do_route_batch(
    state: &Arc<ServerState>,
    mode: Mode,
    params: RouteBatchParams,
) -> std::result::Result<(BatchStream, Arc<AtomicBool>), Status> {
    if params.pairs.is_empty() {
        let schema = Arc::new(route_batch_schema());
        let empty = RecordBatch::new_empty(schema);
        // #533: synchronous, complete by construction — done = true.
        return Ok((
            Box::pin(stream::once(async move { Ok(empty) })),
            Arc::new(AtomicBool::new(true)),
        ));
    }

    let state = Arc::clone(state);
    let (tx, rx) = tokio::sync::mpsc::channel::<std::result::Result<RecordBatch, Status>>(8);
    let done = Arc::new(AtomicBool::new(false)); // #533: full-completion flag

    // #611: the helper publishes `done` BEFORE it drops the sender, so the
    // trailer cannot read a stale `false` after end-of-stream, and it logs the
    // reason (panic / client gone / error) when the stream is not complete.
    spawn_stream_producer("route_batch", tx, done.clone(), move |tx| {
        do_route_batch_blocking(state, mode, params, tx)
    });

    let stream = tokio_stream::wrappers::ReceiverStream::new(rx);
    Ok((Box::pin(stream), done))
}

// =============================================================================
// Isochrone endpoint
// =============================================================================

#[derive(Deserialize, Clone)]
#[serde(deny_unknown_fields)] // #548: a stale/mistyped field must fail loud, not be ignored
struct IsochroneParams {
    /// #624: a BATCH is Flight, a single query is REST. `origins` is the
    /// batch (`[[lon, lat], …]`, up to `MAX_BULK_ORIGINS`); the single
    /// `lon`/`lat` form is kept as the batch of one. Rows carry
    /// `origin_idx`; an origin that cannot be snapped yields one row per
    /// contour with a NULL polygon — never a silent drop.
    #[serde(default)]
    origins: Option<Vec<[f64; 2]>>,
    #[serde(default)]
    lon: Option<f64>,
    #[serde(default)]
    lat: Option<f64>,
    /// Time thresholds in seconds. Exactly one of `intervals` /
    /// `intervals_m` must be given (#612).
    #[serde(default)]
    intervals: Option<Vec<u32>>,
    /// Isodistance thresholds in METRES — road length accumulated along the
    /// time-shortest path, the same metres the `matrix` action reports
    /// (#612).
    #[serde(default)]
    intervals_m: Option<Vec<u32>>,
    #[serde(default = "default_direction")]
    direction: String,
    /// Exclude road types: comma-separated list of "toll", "ferry",
    /// "motorway" — the same spelling, the same weight plan and the same
    /// answer as REST `/isochrone?exclude=` (#613).
    #[serde(default)]
    exclude: Option<String>,
    /// Avoid polygon(s) as JSON: `[[lon,lat],...]` or `[[[lon,lat],...],...]`
    /// — the same spelling, the same weight plan and the same answer as REST
    /// `/isochrone?avoid_polygons=` (#613).
    #[serde(default)]
    avoid_polygons: Option<String>,
    /// Named bands (2026-09-03): "bands" → typical, best, worst polygons, `band` column.
    #[serde(default)]
    uncertainty: Option<String>,
}

fn default_direction() -> String {
    "depart".to_string()
}

impl IsochroneParams {
    /// The batch: `origins`, or `lon`/`lat` as a batch of one — exactly one
    /// of the two forms, validated coordinate by coordinate (#624).
    fn origins(&self) -> std::result::Result<Vec<[f64; 2]>, Status> {
        let origins = match (&self.origins, self.lon, self.lat) {
            (Some(o), None, None) => o.clone(),
            (None, Some(lon), Some(lat)) => vec![[lon, lat]],
            _ => {
                return Err(Status::invalid_argument(
                    "give either `origins` ([[lon, lat], …]) or a single `lon`/`lat`",
                ));
            }
        };
        if origins.is_empty() {
            return Err(Status::invalid_argument("origins cannot be empty"));
        }
        if origins.len() > super::isochrone_handler::MAX_BULK_ORIGINS {
            return Err(Status::invalid_argument(format!(
                "too many origins: {} exceeds maximum of {}",
                origins.len(),
                super::isochrone_handler::MAX_BULK_ORIGINS
            )));
        }
        for (i, &[lon, lat]) in origins.iter().enumerate() {
            validate_coord(lon, lat, &format!("origin[{i}]"))?;
        }
        Ok(origins)
    }
}

fn do_isochrone(
    state: &Arc<ServerState>,
    mode: Mode,
    params: IsochroneParams,
) -> std::result::Result<(BatchStream, Arc<AtomicBool>), Status> {
    // #560: same contract as `do_matrix` / `do_route_batch` — the returned
    // `done` flag is what lets the do_get wrapper append the #533
    // completeness trailer (or fail non-OK). The whole result is one batch
    // materialised BEFORE the stream exists, so completion is decided here.
    // ONE threshold parser for every isochrone surface (#612): the same
    // metric families, the same bounds, the same refusals REST answers with.
    let to_csv = |v: &Option<Vec<u32>>| {
        v.as_ref()
            .map(|xs| xs.iter().map(u32::to_string).collect::<Vec<_>>().join(","))
    };
    let requested = parse_requested_contours(
        None,
        to_csv(&params.intervals).as_deref(),
        None,
        to_csv(&params.intervals_m).as_deref(),
        &FLIGHT_SPELLING,
    )
    .map_err(Status::invalid_argument)?;

    let mode_data = state.get_mode(mode);
    let mode_name = &state.mode_names[mode.index()];
    let is_reverse = params.direction.to_lowercase() == "arrive";

    // #613: `exclude` / `avoid_polygons`, resolved by THE shared plan
    // (#566) — the same parsers, the same avoid-over-exclude priority, the
    // same cache and the same refusals REST `/isochrone` answers. Both
    // parse errors are properties of the request, hence invalid_argument.
    let exclude_mask =
        super::exclude::parse_exclude_option(&params.exclude).map_err(Status::invalid_argument)?;
    let avoid_json = super::avoid::parse_avoid_option(&params.avoid_polygons)
        .map_err(Status::invalid_argument)?;
    // A COLD recustomization is seconds to a bounded ~70 s (#606); this
    // whole function already runs on the blocking pool (do_get wraps it in
    // `spawn_blocking`, `chain_bands` starts each band pass the same way),
    // so it never lands on a runtime worker — the #539 failure mode.
    let weight_plan =
        super::avoid::resolve_weights(state, &mode_data, mode, exclude_mask, avoid_json.as_deref())
            .map_err(Status::invalid_argument)?;

    // #613: the mask follows the SAME plan as the weights. It used to be
    // `None` here while REST passed its plan's mask — inert only as long as
    // no exclusion existed on this transport, which is exactly what the
    // fields above add.
    let snap_mask: &[u64] = &weight_plan.snap_mask;
    // Recustomized flats (avoid > exclude), spelled exactly as REST spells
    // them. `Some` also selects the legacy single seed inside the core:
    // phantom partial costs assume base weights.
    let flats = weight_plan.weights().map(|w| IsochroneFlats {
        up: &w.time_up_flat,
        down_fwd: &w.time_down_fwd_flat,
        down_rev: &w.time_down_flat,
    });

    // THE pipeline (#549): snap (directional role, #197) -> phantom center
    // seeds (#506) -> seeded PHAST -> per-interval depart frontier ->
    // topology. Shared verbatim with REST /isochrone, bands, the bulk
    // endpoint and the catchment hull.
    let origins = params.origins()?;
    let thresholds = &requested.values[..];
    let snap_err = |e: IsochroneSnapError| match e {
        IsochroneSnapError::NoSnap => Status::not_found("Could not snap to road network"),
        IsochroneSnapError::NotAccessible => {
            Status::not_found("Snapped node not accessible for this mode")
        }
        other => Status::invalid_argument(isochrone_error_message(other)),
    };
    // THE pipeline (#549), one origin per rayon task — the same call REST
    // /isochrone and /isochrone/bulk make, so the bytes cannot differ.
    let per_origin: Vec<std::result::Result<Vec<Vec<u8>>, IsochroneSnapError>> = origins
        .par_iter()
        .map(|&[lon, lat]| {
            let field = isochrone_polygons(
                state,
                &mode_data,
                mode,
                &IsochroneQuery {
                    metric: requested.metric,
                    lon,
                    lat,
                    thresholds,
                    reverse: is_reverse,
                    mode_name,
                    snap_mask: Some(snap_mask),
                    flats,
                    include_network: false,
                },
            )?;
            Ok(field
                .topologies
                .into_iter()
                .map(|topology| {
                    encode_polygon_wkb(&ContourResult::from_topology(topology)).unwrap_or_default()
                })
                .collect())
        })
        .collect();
    // The single form keeps its contract: an origin that cannot be snapped
    // is the call's error. A batch reports it as NULL rows for that origin.
    if origins.len() == 1
        && let Err(e) = per_origin[0]
    {
        return Err(snap_err(e));
    }

    let schema = Arc::new(isochrone_schema());
    let n = requested.values.len();
    let rows = n * origins.len();
    // The threshold is echoed in its own unit; the other column is all-null.
    let (secs_one, metres_one): (Vec<Option<u32>>, Vec<Option<u32>>) = match requested.metric {
        ThresholdMetric::Time => (
            requested.values.iter().copied().map(Some).collect(),
            vec![None; n],
        ),
        ThresholdMetric::LengthAlongTime => (
            vec![None; n],
            requested.values.iter().copied().map(Some).collect(),
        ),
    };
    let mut origin_idx: Vec<u32> = Vec::with_capacity(rows);
    let mut secs: Vec<Option<u32>> = Vec::with_capacity(rows);
    let mut metres: Vec<Option<u32>> = Vec::with_capacity(rows);
    let mut wkb_builder = BinaryBuilder::with_capacity(rows, 0);
    for (idx, res) in per_origin.iter().enumerate() {
        for k in 0..n {
            origin_idx.push(idx as u32);
            secs.push(secs_one[k]);
            metres.push(metres_one[k]);
            match res {
                Ok(wkbs) => wkb_builder.append_value(&wkbs[k]),
                Err(_) => wkb_builder.append_null(),
            }
        }
    }

    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(UInt32Array::from(origin_idx)) as ArrayRef,
            Arc::new(UInt32Array::from(secs)),
            Arc::new(UInt32Array::from(metres)),
            Arc::new(wkb_builder.finish()),
        ],
    )
    .map_err(|e| Status::internal(format!("Arrow error: {}", e)))?;

    Ok((
        Box::pin(stream::once(async move { Ok(batch) })),
        Arc::new(AtomicBool::new(true)),
    ))
}

// =============================================================================
// edges_batch endpoint (#125)
// =============================================================================

/// Parameters for the `edges_batch` Flight action. MVP accepts the
/// flat `pairs` shape (same as `route_batch`). The source-batched
/// `queries` shape from the ticket is a follow-up that depends on a
/// predecessor-tracking batched PHAST variant.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)] // #548
pub struct EdgesBatchParams {
    pub pairs: Vec<[f64; 4]>, // [origin_lon, origin_lat, destination_lon, destination_lat]
}

/// One unpacked edge row for `edges_batch` (one per EBG node in a path).
pub struct EdgeRow {
    pub edge_seq: u32,
    pub osm_from: i64,
    pub osm_to: i64,
    pub dur_ms: u32,
    pub dist_m: u32,
}

/// Per-pair result: the query index plus its unpacked edge rows.
/// `rows.is_empty()` ⇒ unreachable (the caller emits one all-null edge row).
pub struct PairEdges {
    pub query_idx: u32,
    pub rows: Vec<EdgeRow>,
    /// #468: the OPTIMIZED CCH metric (`QueryResult::distance` /
    /// `TreePath::distance`) for this pair; `None` ⇒ unreachable. Bench /
    /// internal only — the searches optimize CCH weights while the row
    /// `dur_ms` values come from post-unpack `node_weights`, so equal-CCH-cost
    /// ties can legitimately differ in summed row durations. The equivalence
    /// oracle asserts on THIS field. NOT part of the `edges_batch` wire
    /// schema; the Arrow emission never reads it.
    pub cch_distance: Option<u32>,
}

/// Compute the unpacked edge sequence for a single (src,dst) pair.
///
/// #436: factored out of `do_edges_batch` so the chunk loop can fan it
/// across rayon workers. #580: [`drive_pair`] under [`EDGES_PAIR_PLAN`] with
/// [`emit_pair_rows`] as the emit — the same three routing tiers
/// `route_batch` runs, differing only in the plan's two named knobs.
/// `CchQuery::new` is free (just references + a thread-local scratch reused
/// across pairs on the same worker), so constructing it per pair carries no
/// allocation.
pub(crate) fn edges_for_pair(
    state: &ServerState,
    mode_data: &super::state::ModeData,
    mode: Mode,
    query: &super::query::CchQuery<'_>,
    query_idx: u32,
    pair: &[f64; 4],
) -> PairEdges {
    drive_pair(
        state,
        mode_data,
        mode,
        query,
        pair,
        &EDGES_PAIR_PLAN,
        |pr| {
            emit_pair_rows(
                state,
                mode_data,
                pr.src_rank,
                pr.dst_rank,
                &pr.result,
                query_idx,
            )
        },
    )
    .unwrap_or(PairEdges {
        query_idx,
        rows: Vec::new(),
        cch_distance: None,
    })
}

/// #460: the routing core of [`edges_for_pair`] WITHOUT row emission,
/// returning the raw `(src_rank, dst_rank, QueryResult)` so flow accumulation
/// can fold ranks instead of materialized rows. `None` ⇒ unreachable.
pub(crate) fn route_for_pair(
    state: &ServerState,
    mode_data: &super::state::ModeData,
    mode: Mode,
    query: &super::query::CchQuery<'_>,
    pair: &[f64; 4],
) -> Option<(u32, u32, super::query::QueryResult)> {
    route_pair(state, mode_data, mode, query, pair, &EDGES_PAIR_PLAN)
        .map(|pr| (pr.src_rank, pr.dst_rank, pr.result))
}

/// #438: K=64 + combo escalation for a pair the cheaper tiers could not
/// connect. Snaps both ends to 64 candidates and tries the closest-sum-first
/// combos, capped at `max_combos` ([`PairPlan::max_combos`]). Routing only
/// (#460 split — callers emit rows via [`emit_pair_rows`] or fold ranks);
/// `None` ⇒ unreachable.
///
/// Split out of the per-pair path so the source-grouped driver
/// (`process_per_pair_work`) can escalate WITHOUT re-doing the K=1 snap+query
/// it already attempted with the precomputed ranks (#438-review: avoids the
/// redundant K=1 work that made the all-singleton workload regress).
fn escalate_route(
    state: &ServerState,
    mode_data: &super::state::ModeData,
    mode: Mode,
    query: &super::query::CchQuery<'_>,
    pair: &[f64; 4],
    max_combos: usize,
) -> Option<PairRoute> {
    use super::types::SnapRole;
    let (slon, slat, dlon, dlat) = (pair[0], pair[1], pair[2], pair[3]);
    use super::snap_kbest::SNAP_K;
    // Rescues fast-path misses, including pairs whose closest snap had a
    // u32::MAX rank (not in this mode's CCH) — K=64 looks further out for a
    // contracted node.
    let src_snap = super::snap_kbest::snap_k_pair_role(
        state,
        mode_data,
        mode,
        slon,
        slat,
        SnapRole::Src,
        None,
        SNAP_K,
    );
    let dst_snap = super::snap_kbest::snap_k_pair_role(
        state,
        mode_data,
        mode,
        dlon,
        dlat,
        SnapRole::Dst,
        None,
        SNAP_K,
    );
    if src_snap.ranks.is_empty() || dst_snap.ranks.is_empty() {
        return None;
    }
    // Whole-edge endpoints: the K-best tiers commit to one directed edge per
    // end, so there is no partial to clip (`/route` does the same).
    super::snap_kbest::p2p_with_kbest_fallback(query, &src_snap.ranks, &dst_snap.ranks, max_combos)
        .map(|(src_rank, dst_rank, result)| PairRoute {
            src_rank,
            dst_rank,
            result,
            end_clip: None,
            direct: None,
        })
}

/// #438: shared unpack + per-edge row emit. Used by BOTH the per-pair
/// `edges_for_pair` and the source-grouped path, so the row contract
/// (osm_from/to, dur_ms, dist_m, edge_seq) is byte-identical regardless of
/// how the `QueryResult` was produced.
///
/// Unpacks the CCH result to the full EBG rank sequence, then maps each rank
/// → original EBG node id and emits one row per node. Each EBG node is a
/// directed NBG edge (tail → head), so osm_node_from = osm(tail),
/// osm_node_to = osm(head); consecutive rows satisfy osm_to[i] == osm_from[i+1].
fn emit_pair_rows(
    state: &ServerState,
    mode_data: &super::state::ModeData,
    src_rank: u32,
    dst_rank: u32,
    result: &super::query::QueryResult,
    query_idx: u32,
) -> PairEdges {
    let rank_path = super::unpack::unpack_path(
        &mode_data.cch_topo,
        &mode_data.cch_weights,
        &result.forward_parent,
        &result.backward_parent,
        src_rank,
        dst_rank,
        result.meeting_node,
    );

    let mut rows = Vec::with_capacity(rank_path.len());
    for (edge_seq, &rank) in rank_path.iter().enumerate() {
        let filt_id = mode_data.cch_topo.rank_to_filtered[rank as usize];
        let ebg_id = mode_data.filtered_to_original[filt_id as usize];
        let node = &state.ebg_nodes.nodes[ebg_id as usize];
        let osm_from = state
            .nbg_node_to_osm
            .get(node.tail_nbg as usize)
            .copied()
            .unwrap_or(0);
        let osm_to = state
            .nbg_node_to_osm
            .get(node.head_nbg as usize)
            .copied()
            .unwrap_or(0);
        // node_weights is per-EBG-node travel time in seconds → ms.
        let dur_ms = mode_data
            .node_weights
            .get(ebg_id as usize)
            .copied()
            .unwrap_or(0)
            .saturating_mul(1000);
        rows.push(EdgeRow {
            edge_seq: edge_seq as u32,
            osm_from,
            osm_to,
            dur_ms,
            dist_m: node.length_m,
        });
    }
    PairEdges {
        query_idx,
        rows,
        cch_distance: Some(result.distance),
    }
}

/// #438: resolve a coordinate to its K=1 (closest, role-filtered) CCH rank —
/// the same fast-path snap `edges_for_pair` uses. Returns `None` when the
/// closest role-valid node is not in this mode's contracted graph (the case
/// that today triggers the K=64 escalation). Used to GROUP pairs by source
/// rank so one forward search can be shared across a source's targets.
fn resolve_k1_rank(
    state: &ServerState,
    mode_data: &super::state::ModeData,
    mode: Mode,
    lon: f64,
    lat: f64,
    role: super::types::SnapRole,
) -> Option<u32> {
    let role_filter = role.role_filter(mode_data);
    let id = state
        .snap_index
        .snap_filtered_role(lon, lat, mode.0, None, role_filter)?;
    let rank = mode_data.orig_to_rank.get(id as usize).copied()?;
    if rank == u32::MAX { None } else { Some(rank) }
}

/// #438: one target of a source group: its original flat `query_idx`, the raw
/// coords (for the per-pair escalation fallback), and its K=1 destination rank
/// (`None` ⇒ the K=1 dst snap missed → must fall back to per-pair).
pub(crate) struct GroupedTarget {
    pub(crate) query_idx: u32,
    pub(crate) pair: [f64; 4],
    pub(crate) dst_rank: Option<u32>,
}

/// #438: process one source group — settle the forward CCH search ONCE for
/// `src_rank`, then for each target do only the (cheaper) backward search +
/// meeting + unpack. This is where the ~30× forward-recompute is amortised.
///
/// Targets that the shared K=1 forward can't serve (K=1 dst missed, or no path
/// via the K=1 src) fall back to the full per-pair `edges_for_pair` (K=64 + 16
/// combos) — but those fallbacks call `query.query()`, which bumps the forward
/// epoch and ERASES the frozen tree, so they MUST run AFTER all shared-forward
/// targets of the group. Output distances are identical to per-pair; equal-cost
/// paths may differ on ties (both are valid time-shortest paths).
fn process_source_group(
    state: &ServerState,
    mode_data: &super::state::ModeData,
    mode: Mode,
    src_rank: u32,
    targets: &[GroupedTarget],
) -> Vec<PairEdges> {
    let query = super::query::CchQuery::new(mode_data);

    let mut out = Vec::with_capacity(targets.len());
    let mut fallbacks: Vec<&GroupedTarget> = Vec::new();
    // #438: settle + ALL per-target meets under ONE thread-local borrow
    // (per-call EvictableCell ceremony was ~26% of profile samples).
    query.with_meet_group(src_rank, |g| {
        for t in targets {
            match t.dst_rank {
                Some(dst_rank) => match g.meet(dst_rank) {
                    Some(result) => {
                        out.push(emit_pair_rows(
                            state,
                            mode_data,
                            src_rank,
                            dst_rank,
                            &result,
                            t.query_idx,
                        ));
                    }
                    None => fallbacks.push(t),
                },
                None => fallbacks.push(t),
            }
        }
    });
    // Fallbacks LAST — they destroy the frozen forward via query.query().
    for t in fallbacks {
        out.push(edges_for_pair(
            state,
            mode_data,
            mode,
            &query,
            t.query_idx,
            &t.pair,
        ));
    }
    out
}

/// #438: a pair handled OUTSIDE a shared-forward group — either a singleton
/// source (K=1 resolved but only 1 target, so no forward-sharing benefit) or a
/// K=1-source-miss (needs K=64 escalation). Carries any already-resolved K=1
/// ranks so `process_per_pair_work` can skip the redundant snap.
pub(crate) struct PerPairWork {
    pub(crate) query_idx: u32,
    pair: [f64; 4],
    /// K=1 source rank, if it resolved (singleton); `None` ⇒ K=1 src missed.
    src_rank: Option<u32>,
    /// K=1 destination rank, if it resolved.
    dst_rank: Option<u32>,
}

/// #438: process one per-pair work item. When BOTH K=1 ranks are already
/// resolved (the singleton case), try the direct K=1 query — skipping the
/// redundant snap that `edges_for_pair` would otherwise repeat (the #438-review
/// double-snap fix). Anything that misses (no precomputed ranks, or the K=1
/// query doesn't connect) falls through to the full per-pair `edges_for_pair`
/// (K=1 snap + K=64 + 16-combo escalation), byte-identical to today.
pub(crate) fn process_per_pair_work(
    state: &ServerState,
    mode_data: &super::state::ModeData,
    mode: Mode,
    query: &super::query::CchQuery<'_>,
    work: &PerPairWork,
) -> PairEdges {
    match route_per_pair_work(state, mode_data, mode, query, work) {
        Some((src_rank, dst_rank, result)) => emit_pair_rows(
            state,
            mode_data,
            src_rank,
            dst_rank,
            &result,
            work.query_idx,
        ),
        None => PairEdges {
            query_idx: work.query_idx,
            rows: Vec::new(),
            cch_distance: None,
        },
    }
}

/// #460: routing core of [`process_per_pair_work`] WITHOUT row emission —
/// carried-K=1-ranks query, then K=64 escalation. `None` ⇒ unreachable.
pub(crate) fn route_per_pair_work(
    state: &ServerState,
    mode_data: &super::state::ModeData,
    mode: Mode,
    query: &super::query::CchQuery<'_>,
    work: &PerPairWork,
) -> Option<(u32, u32, super::query::QueryResult)> {
    if let (Some(src_rank), Some(dst_rank)) = (work.src_rank, work.dst_rank)
        && let Some(result) = query.query(src_rank, dst_rank)
    {
        return Some((src_rank, dst_rank, result));
    }
    // No precomputed ranks (the #506 phantom flow) or the K=1 query didn't
    // connect → the full per-pair path: phantom-seeded query first, then
    // legacy K=1 + K=64 escalation.
    route_for_pair(state, mode_data, mode, query, &work.pair)
}

/// #438: resolve each pair's K=1 source/dest rank and partition into
/// `(multi_target_groups, per_pair)`:
/// - sources with **≥2** targets become a shared-forward GROUP (the win);
/// - sources with exactly **1** target, and pairs whose K=1 SOURCE snap missed
///   (need K=64 escalation), go to the per-pair list.
///
/// The singleton split is the #438-review MAJOR fix: a 1-target source can't
/// amortise the forward-settle-to-exhaustion, so routing it per-pair preserves
/// the early-terminated bidirectional cost and avoids a regression on
/// distinct-pair (1 target/source) workloads.
#[allow(clippy::type_complexity)]
pub(crate) fn group_pairs(
    state: &ServerState,
    mode_data: &super::state::ModeData,
    mode: Mode,
    pairs: &[[f64; 4]],
    parallel: bool,
) -> (Vec<(u32, Vec<GroupedTarget>)>, Vec<PerPairWork>) {
    use super::types::SnapRole;

    // Resolve K=1 src/dst ranks for every pair FIRST — embarrassingly parallel,
    // and on a zero-sharing (all-singleton) workload ~half the total work, so
    // running it sequentially before the parallel process phase was an Amdahl
    // bottleneck (#438-review perf cliff). Parallelise it when the batch is
    // parallel; the cheap HashMap grouping afterwards stays sequential.
    let resolve = |idx: usize, pair: &[f64; 4]| {
        let s = resolve_k1_rank(state, mode_data, mode, pair[0], pair[1], SnapRole::Src);
        let d = resolve_k1_rank(state, mode_data, mode, pair[2], pair[3], SnapRole::Dst);
        (idx as u32, *pair, s, d)
    };
    let resolved: Vec<(u32, [f64; 4], Option<u32>, Option<u32>)> = if parallel {
        pairs
            .par_iter()
            .enumerate()
            .map(|(idx, pair)| resolve(idx, pair))
            .collect()
    } else {
        pairs
            .iter()
            .enumerate()
            .map(|(idx, pair)| resolve(idx, pair))
            .collect()
    };

    let mut groups: std::collections::HashMap<u32, Vec<GroupedTarget>> =
        std::collections::HashMap::new();
    let mut per_pair: Vec<PerPairWork> = Vec::new();
    for (query_idx, pair, src, dst) in resolved {
        match src {
            Some(src_rank) => {
                groups.entry(src_rank).or_default().push(GroupedTarget {
                    query_idx,
                    pair,
                    dst_rank: dst,
                });
            }
            // K=1 source miss → per-pair with no precomputed ranks (full snap).
            None => per_pair.push(PerPairWork {
                query_idx,
                pair,
                src_rank: None,
                dst_rank: None,
            }),
        }
    }
    // Singleton groups don't amortise the shared forward → run them per-pair,
    // but CARRY the already-resolved K=1 ranks so the per-pair path skips the
    // redundant snap (#438-review double-snap fix).
    let mut multi: Vec<(u32, Vec<GroupedTarget>)> = Vec::with_capacity(groups.len());
    for (src_rank, targets) in groups {
        if targets.len() >= 2 {
            multi.push((src_rank, targets));
        } else {
            for t in targets {
                per_pair.push(PerPairWork {
                    query_idx: t.query_idx,
                    pair: t.pair,
                    src_rank: Some(src_rank),
                    dst_rank: t.dst_rank,
                });
            }
        }
    }
    // Deterministic work order (Copilot review): HashMap iteration order is
    // random per run; sorting keeps the streamed batch order stable without
    // affecting results (each batch is internally sorted by query_idx already).
    multi.sort_unstable_by_key(|(src_rank, _)| *src_rank);
    per_pair.sort_unstable_by_key(|w| w.query_idx);
    (multi, per_pair)
}

/// #438: resolve + source-group + process every pair into per-pair edge lists,
/// sorted by `query_idx`. The OSRM-gap fix — the forward CCH search depends only
/// on the SOURCE, so pairs are grouped by their resolved K=1 source rank and
/// share ONE forward settle across the source's targets ([`process_source_group`]);
/// singletons + K=1-source-misses run per-pair ([`process_per_pair_work`]).
/// `parallel` fans the resolve, the groups, and the per-pair work across rayon.
///
/// Shared by [`do_edges_batch`] (which streams the result in chunks) and the
/// equivalence test / bench. Returns the SAME `PairEdges` shape as the per-pair
/// path; min-cost distance is identical, equal-cost paths may differ on ties.
pub fn compute_edges_grouped(
    state: &ServerState,
    mode_data: &super::state::ModeData,
    mode: Mode,
    pairs: &[[f64; 4]],
    parallel: bool,
) -> Vec<PairEdges> {
    let (group_vec, per_pair_work) = group_pairs(state, mode_data, mode, pairs, parallel);

    // Source GROUPS are the parallel unit (one shared forward settle per rayon
    // task); per-pair work runs individually. flat_map keeps each group's
    // settle_forward + its targets on a single thread so the frozen forward
    // tree (thread-local) is valid for the whole group.
    let mut per_pair: Vec<PairEdges> = if parallel {
        let mut v: Vec<PairEdges> = group_vec
            .par_iter()
            .flat_map(|(src_rank, targets)| {
                process_source_group(state, mode_data, mode, *src_rank, targets)
            })
            .collect();
        let from_per_pair: Vec<PairEdges> = per_pair_work
            .par_iter()
            .map(|w| {
                let query = super::query::CchQuery::new(mode_data);
                process_per_pair_work(state, mode_data, mode, &query, w)
            })
            .collect();
        v.extend(from_per_pair);
        v
    } else {
        let mut v: Vec<PairEdges> = Vec::with_capacity(pairs.len());
        for (src_rank, targets) in &group_vec {
            v.extend(process_source_group(
                state, mode_data, mode, *src_rank, targets,
            ));
        }
        let query = super::query::CchQuery::new(mode_data);
        for w in &per_pair_work {
            v.push(process_per_pair_work(state, mode_data, mode, &query, w));
        }
        v
    };
    per_pair.sort_unstable_by_key(|p| p.query_idx);
    per_pair
}

/// #438: the pre-grouping per-pair path (each pair an independent bidirectional
/// CCH query). Kept as the equivalence oracle + bench baseline.
pub fn compute_edges_flat(
    state: &ServerState,
    mode_data: &super::state::ModeData,
    mode: Mode,
    pairs: &[[f64; 4]],
    parallel: bool,
) -> Vec<PairEdges> {
    let mut per_pair: Vec<PairEdges> = if parallel {
        pairs
            .par_iter()
            .enumerate()
            .map(|(i, pair)| {
                let query = super::query::CchQuery::new(mode_data);
                edges_for_pair(state, mode_data, mode, &query, i as u32, pair)
            })
            .collect()
    } else {
        let query = super::query::CchQuery::new(mode_data);
        pairs
            .iter()
            .enumerate()
            .map(|(i, pair)| edges_for_pair(state, mode_data, mode, &query, i as u32, pair))
            .collect()
    };
    per_pair.sort_unstable_by_key(|p| p.query_idx);
    per_pair
}

/// #438 Phase 1: per-source predecessor-tracking PHAST TREE. One bounded tree
/// settle per source replaces the per-target backward searches entirely — each
/// target's path is a backtrack + the existing shortcut unpack
/// ([`crate::range::tree_phast`]).
///
/// Bounding: the threshold per source group is `max great-circle distance to
/// any of its targets × DETOUR / SPEED_FLOOR` (a duration metric has no
/// principled geometric bound — codex's #1 risk). Targets the bounded tree
/// misses are retried once at 4× the bound, then fall back to the per-pair
/// path. The equivalence oracle (reachability + total duration identical)
/// gates correctness; retry rate is the number to watch in the bench.
pub fn compute_edges_tree(
    state: &ServerState,
    mode_data: &super::state::ModeData,
    mode: Mode,
    pairs: &[[f64; 4]],
    parallel: bool,
) -> Vec<PairEdges> {
    let (group_vec, per_pair_work) = group_pairs(state, mode_data, mode, pairs, parallel);

    // Locality batching: CCH ranks come from nested dissection, so
    // rank-adjacent sources are spatially close. Sorting groups by source
    // rank before chunking keeps each K-lane batch's union selection tight
    // (an arrival-order batch can mix sources from different cities, and
    // every lane then pays the scan over the union's full ancestry).
    let mut group_refs: Vec<&(u32, Vec<GroupedTarget>)> = group_vec.iter().collect();
    group_refs.sort_unstable_by_key(|(src, _)| *src);
    let batches: Vec<Vec<&(u32, Vec<GroupedTarget>)>> = group_refs
        .chunks(crate::range::tree_phast::TREE_LANES)
        .map(|c| c.to_vec())
        .collect();
    let mut per_pair: Vec<PairEdges> = if parallel {
        let mut v: Vec<PairEdges> = batches
            .par_iter()
            .flat_map(|batch| process_tree_batch(state, mode_data, mode, batch.as_slice()))
            .collect();
        let from_per_pair: Vec<PairEdges> = per_pair_work
            .par_iter()
            .map(|w| {
                let query = super::query::CchQuery::new(mode_data);
                process_per_pair_work(state, mode_data, mode, &query, w)
            })
            .collect();
        v.extend(from_per_pair);
        v
    } else {
        let mut v: Vec<PairEdges> = Vec::with_capacity(pairs.len());
        for batch in &batches {
            v.extend(process_tree_batch(state, mode_data, mode, batch.as_slice()));
        }
        let query = super::query::CchQuery::new(mode_data);
        for w in &per_pair_work {
            v.push(process_per_pair_work(state, mode_data, mode, &query, w));
        }
        v
    };
    per_pair.sort_unstable_by_key(|p| p.query_idx);
    per_pair
}

/// #438 K-lane: process up to TREE_LANES source groups per task — one union
/// selection + ONE restricted scan shared by all lanes (the scan was 73% of
/// tree CPU). Per lane: backtrack its targets off the UP-tree snapshot
/// taken at settle time (no resweep — PR #461).
/// Misses fall back to the per-pair path (separate scratch, safe after the
/// lane work).
fn process_tree_batch(
    state: &ServerState,
    mode_data: &super::state::ModeData,
    mode: Mode,
    batch: &[&(u32, Vec<GroupedTarget>)],
) -> Vec<PairEdges> {
    use crate::range::tree_phast::{TreeSettle, tree_lane_backtrack, tree_settle_restricted_batch};
    let sources: Vec<u32> = batch.iter().map(|(s, _)| *s).collect();
    let union_targets: Vec<u32> = batch
        .iter()
        .flat_map(|(_, ts)| ts.iter().filter_map(|t| t.dst_rank))
        .collect();
    let n_pairs: usize = batch.iter().map(|(_, ts)| ts.len()).sum();
    let mut out = Vec::with_capacity(n_pairs);
    let mut fallbacks: Vec<&GroupedTarget> = Vec::new();

    let settled = !union_targets.is_empty()
        && tree_settle_restricted_batch(
            &mode_data.cch_topo,
            &mode_data.cch_weights,
            &mode_data.down_rev_flat,
            &sources,
            &union_targets,
        ) == TreeSettle::Ok;

    for (k, (src_rank, targets)) in batch.iter().enumerate() {
        for t in targets {
            let hit = if settled {
                t.dst_rank
                    .and_then(|dst| tree_lane_backtrack(&mode_data.cch_topo, k, *src_rank, dst))
            } else {
                None
            };
            match (hit, t.dst_rank) {
                (Some(tp), Some(dst_rank)) => {
                    let result = super::query::QueryResult {
                        distance: tp.distance,
                        meeting_node: tp.apex,
                        forward_parent: tp.forward_parent,
                        backward_parent: tp.backward_parent,
                    };
                    out.push(emit_pair_rows(
                        state,
                        mode_data,
                        *src_rank,
                        dst_rank,
                        &result,
                        t.query_idx,
                    ));
                }
                _ => fallbacks.push(t),
            }
        }
    }
    let query = super::query::CchQuery::new(mode_data);
    for t in fallbacks {
        out.push(edges_for_pair(
            state,
            mode_data,
            mode,
            &query,
            t.query_idx,
            &t.pair,
        ));
    }
    out
}

/// #462: pick the dispatch result of the FIRST pair whose endpoints both
/// snap into a region. One unsnappable pair must not poison the batch:
/// `NoRegion` pairs are skipped here and emit the documented all-null
/// unreachable row downstream — their per-pair snap against the picked
/// region misses the same way the region dispatch did (both are bounded
/// by `MAX_SNAP_DISTANCE_M`). `InvalidMode` and `CrossRegion` keep their
/// request-level semantics: the former is a caller typo on the whole
/// request (and fires on the first pair regardless of snapping), the
/// latter marks a genuinely cross-region workload (#336 follow-up) that
/// silently emitting nulls would hide.
///
/// Returns `Ok(None)` when EVERY pair fails to snap into any region —
/// the caller emits the all-null row for all pairs instead of erroring.
///
/// Generic over the dispatch closure so the skip/stop decision table is
/// unit-testable without a loaded `RegionsState`.
fn first_dispatchable_pair<T>(
    pairs: &[[f64; 4]],
    mut dispatch: impl FnMut(&[f64; 4]) -> std::result::Result<T, super::regions::DispatchError>,
) -> std::result::Result<Option<T>, Status> {
    for pair in pairs {
        match dispatch(pair) {
            Ok(hit) => return Ok(Some(hit)),
            Err(super::regions::DispatchError::NoRegion { .. }) => continue,
            Err(e) => return Err(dispatch_to_status(e)),
        }
    }
    Ok(None)
}

/// #462: one all-null unreachable row per pair, chunked into row-bounded
/// RecordBatches. Used when NO pair in an `edges_batch` request could be
/// dispatched to any region (e.g. every coordinate outside coverage):
/// the per-pair contract from [`edges_batch_schema`] ("unreachable pairs
/// emit a single row with the edge columns null") applies to the whole
/// batch instead of failing the request.
fn all_null_edges_batches(n_pairs: usize) -> Vec<std::result::Result<RecordBatch, Status>> {
    let schema = Arc::new(edges_batch_schema());
    const ROWS_PER_BATCH: usize = 20_000;
    let mut batches = Vec::with_capacity(n_pairs.div_ceil(ROWS_PER_BATCH));
    let mut start = 0usize;
    while start < n_pairs {
        let end = (start + ROWS_PER_BATCH).min(n_pairs);
        let n = end - start;
        let mut query_idx_b = UInt32Builder::with_capacity(n);
        let mut target_idx_b = UInt32Builder::with_capacity(n);
        let mut edge_seq_b = UInt32Builder::with_capacity(n);
        let mut osm_from_b = Int64Builder::with_capacity(n);
        let mut osm_to_b = Int64Builder::with_capacity(n);
        let mut dur_ms_b = UInt32Builder::with_capacity(n);
        let mut dist_m_b = UInt32Builder::with_capacity(n);
        for query_idx in start..end {
            query_idx_b.append_value(query_idx as u32);
            target_idx_b.append_value(0);
            edge_seq_b.append_null();
            osm_from_b.append_null();
            osm_to_b.append_null();
            dur_ms_b.append_null();
            dist_m_b.append_null();
        }
        batches.push(
            RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(query_idx_b.finish()) as ArrayRef,
                    Arc::new(target_idx_b.finish()),
                    Arc::new(edge_seq_b.finish()),
                    Arc::new(osm_from_b.finish()),
                    Arc::new(osm_to_b.finish()),
                    Arc::new(dur_ms_b.finish()),
                    Arc::new(dist_m_b.finish()),
                ],
            )
            .map_err(|e| Status::internal(format!("edges_batch all-null Arrow build: {e}"))),
        );
        start = end;
    }
    batches
}

pub fn do_edges_batch(
    state: &Arc<ServerState>,
    mode: Mode,
    params: EdgesBatchParams,
    pool: Option<Arc<rayon::ThreadPool>>,
) -> std::result::Result<(BatchStream, Arc<AtomicBool>), Status> {
    if params.pairs.is_empty() {
        let schema = Arc::new(edges_batch_schema());
        let empty = RecordBatch::new_empty(schema);
        // #533: synchronous, complete by construction — done = true.
        return Ok((
            Box::pin(stream::once(async move { Ok(empty) })),
            Arc::new(AtomicBool::new(true)),
        ));
    }
    if params.pairs.len() > 500_000 {
        return Err(Status::invalid_argument(
            "max 500,000 pairs per edges_batch request",
        ));
    }
    for (i, pair) in params.pairs.iter().enumerate() {
        validate_coord(pair[0], pair[1], &format!("pair[{i}].src"))?;
        validate_coord(pair[2], pair[3], &format!("pair[{i}].dst"))?;
    }

    let state = Arc::clone(state);
    let (tx, rx) = tokio::sync::mpsc::channel::<std::result::Result<RecordBatch, Status>>(8);
    let done = Arc::new(AtomicBool::new(false)); // #533: all-chunks-emitted flag

    // #655: the pairs run on the request's lanes.
    let pool_bg = pool.clone();
    spawn_stream_producer("edges_batch", tx, done.clone(), move |tx| {
        crate::server::mem::with_pool(&pool_bg, move || {
            let mode_data = state.get_mode(mode);
            let schema = Arc::new(edges_batch_schema());
            const MIN_PARALLEL_PAIRS: usize = 256;
            let parallel = params.pairs.len() >= MIN_PARALLEL_PAIRS;

            // #438: partition into multi-target source GROUPS (shared forward) +
            // per-pair pairs (singletons + K=1-src misses), then process + STREAM in
            // work-chunks of ~CHUNK_PAIRS. Chunked streaming keeps resident memory
            // bounded to one chunk even at the 500k-pair cap — the #438-review
            // BLOCKER fix: we no longer materialise EVERY pair's edge rows before
            // emitting (which was unbounded by the pair cap for long routes).
            // #506: the #438 group/tree machinery keys on single K=1 ranks and
            // would emit the pre-phantom detour paths. Route ALL pairs through
            // the phantom-seeded per-pair path until a seeded meet-group lands
            // (correctness > the shared-forward win; tracked on #506).
            let group_vec: Vec<(u32, Vec<GroupedTarget>)> = Vec::new();
            let per_pair_work: Vec<PerPairWork> = params
                .pairs
                .iter()
                .enumerate()
                .map(|(i, &pair)| PerPairWork {
                    query_idx: i as u32,
                    pair,
                    src_rank: None,
                    dst_rank: None,
                })
                .collect();
            let _ = group_pairs;
            // Work-chunk size in PAIRS. Bounds peak ≈ CHUNK_PAIRS × path_len × 32B
            // (~2 MB typical, ~200 MB worst-case long routes) vs unbounded before.
            const CHUNK_PAIRS: usize = 2048;
            const ROWS_PER_BATCH: usize = 20_000;

            // Build + stream row-bounded RecordBatches from one work-chunk's results
            // (sorted by query_idx). Returns the reason to stop (client disconnect
            // / Arrow error), `None` to carry on. `per_pair` is dropped after emit,
            // freeing the chunk's rows before the next chunk is computed.
            let emit = |mut per_pair: Vec<PairEdges>| -> Option<ProducerEnd> {
                per_pair.sort_unstable_by_key(|p| p.query_idx);
                let mut idx = 0usize;
                while idx < per_pair.len() {
                    let mut end = idx;
                    let mut rows_in_batch = 0usize;
                    while end < per_pair.len() && rows_in_batch < ROWS_PER_BATCH {
                        rows_in_batch += per_pair[end].rows.len().max(1);
                        end += 1;
                    }
                    let mut query_idx_b = UInt32Builder::with_capacity(rows_in_batch);
                    let mut target_idx_b = UInt32Builder::with_capacity(rows_in_batch);
                    let mut edge_seq_b = UInt32Builder::with_capacity(rows_in_batch);
                    let mut osm_from_b = Int64Builder::with_capacity(rows_in_batch);
                    let mut osm_to_b = Int64Builder::with_capacity(rows_in_batch);
                    let mut dur_ms_b = UInt32Builder::with_capacity(rows_in_batch);
                    let mut dist_m_b = UInt32Builder::with_capacity(rows_in_batch);

                    for pe in &per_pair[idx..end] {
                        if pe.rows.is_empty() {
                            query_idx_b.append_value(pe.query_idx);
                            target_idx_b.append_value(0);
                            edge_seq_b.append_null();
                            osm_from_b.append_null();
                            osm_to_b.append_null();
                            dur_ms_b.append_null();
                            dist_m_b.append_null();
                        } else {
                            for row in &pe.rows {
                                query_idx_b.append_value(pe.query_idx);
                                target_idx_b.append_value(0);
                                edge_seq_b.append_value(row.edge_seq);
                                osm_from_b.append_value(row.osm_from);
                                osm_to_b.append_value(row.osm_to);
                                dur_ms_b.append_value(row.dur_ms);
                                dist_m_b.append_value(row.dist_m);
                            }
                        }
                    }
                    idx = end;

                    let batch = match RecordBatch::try_new(
                        schema.clone(),
                        vec![
                            Arc::new(query_idx_b.finish()) as ArrayRef,
                            Arc::new(target_idx_b.finish()),
                            Arc::new(edge_seq_b.finish()),
                            Arc::new(osm_from_b.finish()),
                            Arc::new(osm_to_b.finish()),
                            Arc::new(dur_ms_b.finish()),
                            Arc::new(dist_m_b.finish()),
                        ],
                    ) {
                        Ok(b) => b,
                        Err(e) => {
                            let _ = tx.blocking_send(Err(Status::internal(format!(
                                "edges_batch Arrow build: {e}"
                            ))));
                            return Some(ProducerEnd::Failed("arrow batch build"));
                        }
                    };
                    if tx.blocking_send(Ok(batch)).is_err() {
                        return Some(ProducerEnd::ClientGone);
                    }
                }
                None
            };

            // Phase A: multi-target groups, chunked by accumulated target count so
            // each chunk holds ~CHUNK_PAIRS pairs. flat_map keeps each group's
            // each group's settle (K-lane tree — the adaptive dispatch is retired) +
            // its targets on one rayon thread (thread-local state stays valid).
            let mut gi = 0usize;
            while gi < group_vec.len() {
                let mut pairs_in_chunk = 0usize;
                let mut gj = gi;
                while gj < group_vec.len() && pairs_in_chunk < CHUNK_PAIRS {
                    pairs_in_chunk += group_vec[gj].1.len();
                    gj += 1;
                }
                let chunk = &group_vec[gi..gj];
                gi = gj;
                // #438: every group rides the K-lane tree — post-interleave/
                // snapshot/locality the tree beats the grouped path on BOTH
                // workload shapes (B 2.55×, C 1.40× vs grouped, oracle green),
                // so the old 15 km adaptive dispatch is retired. Rank-sort for
                // locality (ND ranks are spatially coherent → tight unions).
                let mut group_refs: Vec<&(u32, Vec<GroupedTarget>)> = chunk.iter().collect();
                group_refs.sort_unstable_by_key(|(src, _)| *src);
                let batches: Vec<Vec<&(u32, Vec<GroupedTarget>)>> = group_refs
                    .chunks(crate::range::tree_phast::TREE_LANES)
                    .map(|c| c.to_vec())
                    .collect();
                let per_pair: Vec<PairEdges> = if parallel {
                    batches
                        .par_iter()
                        .flat_map_iter(|b| process_tree_batch(&state, &mode_data, mode, b))
                        .collect()
                } else {
                    batches
                        .iter()
                        .flat_map(|b| process_tree_batch(&state, &mode_data, mode, b))
                        .collect()
                };
                if let Some(end) = emit(per_pair) {
                    return end;
                }
            }

            // Phase B: per-pair work (singletons with cached ranks + K=1-src
            // misses), chunked.
            for chunk in per_pair_work.chunks(CHUNK_PAIRS) {
                let per_pair: Vec<PairEdges> = if parallel {
                    chunk
                        .par_iter()
                        .map(|w| {
                            let query = super::query::CchQuery::new(&mode_data);
                            process_per_pair_work(&state, &mode_data, mode, &query, w)
                        })
                        .collect()
                } else {
                    let query = super::query::CchQuery::new(&mode_data);
                    chunk
                        .iter()
                        .map(|w| process_per_pair_work(&state, &mode_data, mode, &query, w))
                        .collect()
                };
                if let Some(end) = emit(per_pair) {
                    return end;
                }
            }

            // #533: both phases emitted without a client disconnect or Arrow error.
            // A panic in the rayon region is caught by the helper, which logs it
            // and leaves `done` false so the consumer turns the clean channel-close
            // into a non-OK error.
            ProducerEnd::Complete
        })
    });

    let stream = tokio_stream::wrappers::ReceiverStream::new(rx);
    Ok((Box::pin(stream), done))
}

// =============================================================================
// transit_bulk endpoint (#119)
// =============================================================================

/// Parameters for the `transit_bulk` Flight action. Mirror the JSON
/// shape of `TransitBulkRequest` from the Axum REST endpoint so REST
/// and Flight clients share the same request schema.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)] // #548
pub struct TransitBulkParams {
    pub queries: Vec<super::transit_handler::TransitRequest>,
    /// Optional batch defaults — applied to any query that omits the
    /// field. Same semantics as `TransitBulkRequest`.
    #[serde(default)]
    pub max_walk_m: Option<u32>,
    #[serde(default)]
    pub access_mode: Option<String>,
    #[serde(default)]
    pub egress_mode: Option<String>,
}

pub fn do_transit_bulk(
    state: &Arc<ServerState>,
    params: TransitBulkParams,
) -> std::result::Result<(BatchStream, Arc<AtomicBool>), Status> {
    if state.transit.is_none() {
        return Err(Status::failed_precondition(
            super::transit_unavailable_reason(super::transit_enabled()),
        ));
    }
    if params.queries.is_empty() {
        let schema = Arc::new(transit_bulk_schema());
        let empty = RecordBatch::new_empty(schema);
        // #533: synchronous, complete by construction — done = true.
        return Ok((
            Box::pin(stream::once(async move { Ok(empty) })),
            Arc::new(AtomicBool::new(true)),
        ));
    }
    // Soft cap: 500k queries — Flight streaming has no URL-length
    // bottleneck so we can go larger than the JSON `/transit/bulk`
    // limit (100k).
    if params.queries.len() > 500_000 {
        return Err(Status::invalid_argument(
            "max 500,000 queries per transit_bulk request",
        ));
    }

    let state = Arc::clone(state);
    let (tx, rx) = tokio::sync::mpsc::channel::<std::result::Result<RecordBatch, Status>>(8);
    let done = Arc::new(AtomicBool::new(false)); // #533: all-chunks-emitted flag

    spawn_stream_producer("transit_bulk", tx, done.clone(), move |tx| {
        // Apply per-batch defaults to every query that omits the field.
        let mut queries = params.queries;
        let batch_max_walk_m = params.max_walk_m;
        let batch_access_mode = params.access_mode.clone();
        let batch_egress_mode = params.egress_mode.clone();
        for q in &mut queries {
            if q.max_walk_m.is_none() && batch_max_walk_m.is_some() {
                q.max_walk_m = batch_max_walk_m;
            }
            if q.access_mode.is_none() && batch_access_mode.is_some() {
                q.access_mode = batch_access_mode.clone();
            }
            if q.egress_mode.is_none() && batch_egress_mode.is_some() {
                q.egress_mode = batch_egress_mode.clone();
            }
        }

        let schema = Arc::new(transit_bulk_schema());
        // Chunk size: 1024 rows per RecordBatch is the sweet spot for
        // Arrow streaming — small enough for low latency-to-first-byte
        // on slow networks, large enough to amortise per-batch
        // serialisation overhead.
        const CHUNK: usize = 1024;

        // Indexed parallel evaluation: every query keeps its position
        // so the output rows are stable across Rayon thread reordering.
        // Process one CHUNK at a time so we can stream RecordBatches
        // incrementally instead of waiting for the whole batch.
        for (chunk_start, chunk) in queries
            .chunks(CHUNK)
            .enumerate()
            .map(|(ci, c)| (ci * CHUNK, c))
        {
            // Per-query results in original order. Each entry is
            // either Ok(response) or Err((http_status, error_msg)).
            // #624: the origin-grouped batch engine (one access leg per
            // origin group) that the removed REST bulk ran — now the
            // action's own path, not a per-query loop.
            let chunk_results: Vec<
                std::result::Result<super::transit_handler::TransitResponse, (u16, String)>,
            > = super::transit_handler::run_bulk(state.as_ref(), chunk)
                .into_iter()
                .map(|r| match r {
                    super::transit_handler::TransitBulkResult::Ok { journey } => Ok(*journey),
                    super::transit_handler::TransitBulkResult::Err { status, error } => {
                        Err((status, error))
                    }
                })
                .collect();

            let n = chunk_results.len();
            let mut query_idx_b = UInt32Builder::with_capacity(n);
            let mut status_b = StringBuilder::with_capacity(n, n * 4);
            let mut http_status_b = UInt16Builder::with_capacity(n);
            let mut error_b = StringBuilder::with_capacity(n, n * 16);
            let mut origin_lon_b = Float64Builder::with_capacity(n);
            let mut origin_lat_b = Float64Builder::with_capacity(n);
            let mut destination_lon_b = Float64Builder::with_capacity(n);
            let mut destination_lat_b = Float64Builder::with_capacity(n);
            let mut depart_b = StringBuilder::with_capacity(n, n * 8);
            let mut arrival_b = StringBuilder::with_capacity(n, n * 8);
            let mut total_dur_b = UInt32Builder::with_capacity(n);
            let mut access_mode_b = StringBuilder::with_capacity(n, n * 8);
            let mut egress_mode_b = StringBuilder::with_capacity(n, n * 8);
            let mut legs_json_b = StringBuilder::with_capacity(n, n * 256);

            for (i, result) in chunk_results.iter().enumerate() {
                let qi = (chunk_start + i) as u32;
                let req = &chunk[i];
                query_idx_b.append_value(qi);
                origin_lon_b.append_value(req.origin_lon);
                origin_lat_b.append_value(req.origin_lat);
                destination_lon_b.append_value(req.destination_lon);
                destination_lat_b.append_value(req.destination_lat);
                match result {
                    Ok(resp) => {
                        status_b.append_value("ok");
                        http_status_b.append_value(200);
                        error_b.append_null();
                        depart_b.append_value(&resp.depart_time);
                        arrival_b.append_value(&resp.arrival_time);
                        total_dur_b.append_value(resp.total_duration_s);
                        access_mode_b.append_value(&resp.access_mode);
                        egress_mode_b.append_value(&resp.egress_mode);
                        // Serialize just the `legs` field — the
                        // metadata columns above already carry the
                        // top-level response fields. Falling back to
                        // an empty array on a (theoretically
                        // impossible) serde error so the row stays
                        // emit-able.
                        match serde_json::to_string(&resp.legs) {
                            Ok(s) => legs_json_b.append_value(&s),
                            Err(_) => legs_json_b.append_value("[]"),
                        }
                    }
                    Err((sc, msg)) => {
                        status_b.append_value("err");
                        http_status_b.append_value(*sc);
                        error_b.append_value(msg);
                        depart_b.append_null();
                        arrival_b.append_null();
                        total_dur_b.append_null();
                        access_mode_b.append_null();
                        egress_mode_b.append_null();
                        legs_json_b.append_null();
                    }
                }
            }

            let batch = match RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(query_idx_b.finish()) as ArrayRef,
                    Arc::new(status_b.finish()),
                    Arc::new(http_status_b.finish()),
                    Arc::new(error_b.finish()),
                    Arc::new(origin_lon_b.finish()),
                    Arc::new(origin_lat_b.finish()),
                    Arc::new(destination_lon_b.finish()),
                    Arc::new(destination_lat_b.finish()),
                    Arc::new(depart_b.finish()),
                    Arc::new(arrival_b.finish()),
                    Arc::new(total_dur_b.finish()),
                    Arc::new(access_mode_b.finish()),
                    Arc::new(egress_mode_b.finish()),
                    Arc::new(legs_json_b.finish()),
                ],
            ) {
                Ok(b) => b,
                Err(e) => {
                    let _ = tx.blocking_send(Err(Status::internal(format!(
                        "transit_bulk Arrow build: {e}"
                    ))));
                    return ProducerEnd::Failed("arrow batch build");
                }
            };

            if tx.blocking_send(Ok(batch)).is_err() {
                return ProducerEnd::ClientGone;
            }
        }

        // #533: every chunk emitted without a client disconnect or Arrow error.
        // A panic in the rayon region is caught by the helper, which logs it
        // and leaves `done` false so the consumer turns the clean channel-close
        // into a non-OK error.
        ProducerEnd::Complete
    });

    let stream = tokio_stream::wrappers::ReceiverStream::new(rx);
    Ok((Box::pin(stream), done))
}

// =============================================================================
// Helper: encode RecordBatch stream to FlightData stream
// =============================================================================

type FlightDataStream =
    Pin<Box<dyn futures::Stream<Item = std::result::Result<FlightData, Status>> + Send>>;

fn batches_to_flight_data(schema: SchemaRef, batch_stream: BatchStream) -> FlightDataStream {
    let flight_stream = FlightDataEncoderBuilder::new().with_schema(schema).build(
        batch_stream.map(|r| r.map_err(|e| arrow_flight::error::FlightError::Tonic(Box::new(e)))),
    );

    Box::pin(flight_stream.map(|item| {
        item.map_err(|e| match e {
            arrow_flight::error::FlightError::Tonic(s) => *s,
            other => Status::internal(other.to_string()),
        })
    }))
}

/// #533: count rows flowing through a `do_get` batch stream so the completeness
/// trailer can report the exact total.
fn count_rows_into(batch_stream: BatchStream, rows: Arc<AtomicU64>) -> BatchStream {
    Box::pin(batch_stream.map(move |r| {
        if let Ok(b) = &r {
            rows.fetch_add(b.num_rows() as u64, Ordering::Relaxed);
        }
        r
    }))
}

/// Every `do_get` action name the dispatch recognises. ONE table: the
/// unknown-action error lists it, and `flight_completeness_tests` reads the
/// dispatch SOURCE to assert that this table is exactly the set of arms and
/// that every arm encodes through [`completed_flight_stream`] — so a new
/// action cannot ship without the #533 completeness trailer (#560:
/// `isochrone` did exactly that).
const DO_GET_ACTIONS: &[&str] = &[
    "matrix",
    "route_batch",
    "isochrone",
    "transit_bulk",
    "edges_batch",
];

/// #533/#532: encode a `do_get` batch stream, then append a deterministic
/// completeness signal so clients can fail loud on truncation. Shared by
/// EVERY do_get action ([`DO_GET_ACTIONS`]) — every streamed do_get action
/// runs its producer in a `spawn_blocking` + rayon region feeding an mpsc
/// channel, where a panic drops the sender and the receiver reads the clean
/// channel-close as a normal gRPC-OK end-of-stream (silent data loss).
///
/// After the encoded stream drains:
/// - if `done` is set (the producer emitted everything), append ONE trailing
///   FlightData with empty body and `app_metadata` =
///   `{"complete":true,"total_rows":N<extra>}`;
/// - if `done` is NOT set (panic / abort / early close), append a non-OK error
///   and log the refusal, with `action` naming the stream (#611).
///
/// `done` is read only AFTER the batch stream has ended, i.e. after every
/// sender has dropped. [`spawn_stream_producer`] publishes the flag before it
/// drops its sender, so this read cannot be a false negative — the shape #611
/// measured at 17-35 % of `route_batch` calls on a loaded host.
///
/// A gRPC-OK stream missing the trailer is impossible. `extra` injects extra
/// JSON key/values verbatim (e.g. the matrix `,"contract":"dense"`), `""` for
/// none. Why the trailer and not just the error: it also lets a client
/// distinguish a legitimately-empty response (`total_rows:0, complete:true`)
/// from a truncated one, which matters once radius/sparse pruning removes the
/// `rows == expected` check (#532).
///
/// `plan` (#594) is the matrix action's chosen-plan cell: when the producer
/// recorded one, the trailer gains `"plan":"bucket"|"phast_fwd"|"phast_rev"|
/// "mixed"` — the branch the engine actually took, not a re-derivation. The
/// cell is read AFTER the stream drains, so the streamed (tiled) producer has
/// folded every tile's plan into it by then.
fn completed_flight_stream(
    action: &'static str,
    schema: SchemaRef,
    batch_stream: BatchStream,
    done: Arc<AtomicBool>,
    extra: &'static str,
    plan: Option<Arc<PlanCell>>,
) -> FlightDataStream {
    let rows = Arc::new(AtomicU64::new(0));
    let counted = count_rows_into(batch_stream, rows.clone());
    let encoded = batches_to_flight_data(schema, counted);

    let trailer = futures::stream::once(async move {
        if done.load(Ordering::Acquire) {
            let n = rows.load(Ordering::Relaxed);
            let plan = plan
                .and_then(|c| c.get())
                .map(|p| format!(",\"plan\":\"{}\"", p.as_str()))
                .unwrap_or_default();
            let json = format!("{{\"complete\":true,\"total_rows\":{n}{extra}{plan}}}");
            Ok(FlightData {
                app_metadata: json.into_bytes().into(),
                ..Default::default()
            })
        } else {
            // #611: a refusal used to be invisible on the server — the client
            // saw the error and the logs said nothing at all, on 20 % of
            // loaded calls, because nothing had actually been truncated: the
            // producer had emitted every row and simply had not published its
            // flag yet. That false negative is gone (the flag is published
            // before the channel closes), so a refusal now always means the
            // producer really did not finish — and it logs the reason itself
            // just above this line ([`spawn_stream_producer`]). No producer
            // line at all means it never reached the end: killed, aborted, or
            // its task dropped.
            tracing::error!(
                action,
                rows = rows.load(Ordering::Relaxed),
                "flight stream refused: the producer did not signal completion \
                 — see the producer's reason above (#533/#611)"
            );
            Err(Status::internal(
                "flight stream truncated before completion — retry (#533)",
            ))
        }
    });

    Box::pin(encoded.chain(trailer))
}

/// Encode an Arrow Schema to IPC bytes for SchemaResult
fn schema_to_ipc_bytes(schema: &Schema) -> std::result::Result<Bytes, Status> {
    let mut buf = Vec::new();
    {
        let schema_ref = Arc::new(schema.clone());
        let mut writer = StreamWriter::try_new(&mut buf, &schema_ref)
            .map_err(|e| Status::internal(format!("IPC write error: {}", e)))?;
        writer
            .finish()
            .map_err(|e| Status::internal(format!("IPC finish error: {}", e)))?;
    }
    Ok(Bytes::from(buf))
}

// =============================================================================
// Catchment via DoExchange
// =============================================================================

fn catchment_schema() -> Schema {
    super::catchment::catchment_arrow_schema()
}

/// Process a catchment DoExchange request.
///
/// Input: flat denormalized Arrow table (store_id, store_lon, store_lat, client_lon, client_lat).
/// Output: per-store × per-percentile polygon results.
/// #460 `edges_flow` DoExchange: weighted OD pairs in, accumulated
/// per-edge flow out. Input columns: `src_lon, src_lat, dst_lon, dst_lat`
/// (f64, required), `weight` (f64, optional — default 1.0), `group`
/// (u32, optional — default 0), `attr_weights` (FixedSizeList<f64, k>,
/// optional, k <= [`MAX_FLOW_ATTRS`]: k further weights on the same path).
/// Output: [`edges_flow_schema`] rows ([`edges_flow_attrs_schema`] with
/// attributes) sorted by `(group, osm_node_from, osm_node_to)`, then one
/// empty FlightData whose `app_metadata` is the JSON conservation summary.
async fn do_exchange_edges_flow(
    state: Arc<ServerState>,
    mode: Mode,
    batches: &[RecordBatch],
) -> std::result::Result<
    Response<Pin<Box<dyn futures::Stream<Item = std::result::Result<FlightData, Status>> + Send>>>,
    Status,
> {
    // #631: 2 000 000 used to be allowed; one such exchange holds ~7 M output
    // rows plus the per-pair work, and a run of 87 of them took a 78 GB node
    // down. The bound is a memory bound: chunk the input, same total work.
    const MAX_FLOW_PAIRS: usize = 500_000;

    let mut pairs: Vec<[f64; 4]> = Vec::new();
    let mut weights: Vec<f64> = Vec::new();
    let mut groups: Vec<u32> = Vec::new();
    let attr_k = flow_attr_k(batches)?;
    let mut attr_values: Vec<f64> = Vec::new();

    for batch in batches {
        let f64_col = |name: &str| -> std::result::Result<&Float64Array, Status> {
            batch
                .column_by_name(name)
                .ok_or_else(|| Status::invalid_argument(format!("missing '{name}'")))?
                .as_any()
                .downcast_ref::<Float64Array>()
                .ok_or_else(|| Status::invalid_argument(format!("{name} must be f64")))
        };
        let slon = f64_col("src_lon")?;
        let slat = f64_col("src_lat")?;
        let dlon = f64_col("dst_lon")?;
        let dlat = f64_col("dst_lat")?;
        // weight / group are optional with documented defaults.
        let weight = match batch.column_by_name("weight") {
            Some(c) => Some(
                c.as_any()
                    .downcast_ref::<Float64Array>()
                    .ok_or_else(|| Status::invalid_argument("weight must be f64"))?,
            ),
            None => None,
        };
        let group = match batch.column_by_name("group") {
            Some(c) => Some(
                c.as_any()
                    .downcast_ref::<arrow::array::UInt32Array>()
                    .ok_or_else(|| Status::invalid_argument("group must be u32"))?,
            ),
            None => None,
        };

        // Null handling (Copilot review on #463): coordinate columns must
        // be null-free (Arrow `.value()` on a null slot returns garbage);
        // a null weight/group falls back to its documented default.
        for (name, arr) in [
            ("src_lon", slon),
            ("src_lat", slat),
            ("dst_lon", dlon),
            ("dst_lat", dlat),
        ] {
            if arr.null_count() > 0 {
                return Err(Status::invalid_argument(format!(
                    "{name} must not contain nulls ({} null rows)",
                    arr.null_count()
                )));
            }
        }
        for i in 0..batch.num_rows() {
            let pair = [slon.value(i), slat.value(i), dlon.value(i), dlat.value(i)];
            validate_coord(pair[0], pair[1], &format!("row[{i}].src"))?;
            validate_coord(pair[2], pair[3], &format!("row[{i}].dst"))?;
            let w = match weight {
                Some(a) if !a.is_null(i) => a.value(i),
                _ => 1.0,
            };
            if !w.is_finite() || w < 0.0 {
                return Err(Status::invalid_argument(format!(
                    "row[{i}].weight must be finite and >= 0 (got {w})"
                )));
            }
            pairs.push(pair);
            weights.push(w);
            groups.push(match group {
                Some(a) if !a.is_null(i) => a.value(i),
                _ => 0,
            });
        }
        if pairs.len() > MAX_FLOW_PAIRS {
            return Err(Status::invalid_argument(format!(
                "max {MAX_FLOW_PAIRS} pairs per edges_flow request — chunk the input into \
                 several exchanges (same total work, bounded server memory; #631)"
            )));
        }
        if let Some(k) = attr_k {
            append_attr_weights(batch, k, &mut attr_values)?;
        }
    }
    let attrs = super::flow::AttrWeights::new(attr_k.unwrap_or(0), attr_values);
    if pairs.is_empty() {
        return Err(Status::invalid_argument("no input rows"));
    }

    let schema = Arc::new(match attr_k {
        Some(k) => edges_flow_attrs_schema(k),
        None => edges_flow_schema(),
    });
    let (tx, rx) = tokio::sync::mpsc::channel::<std::result::Result<RecordBatch, Status>>(32);
    let (sum_tx, sum_rx) = tokio::sync::oneshot::channel::<String>();

    let schema_clone = schema.clone();
    // #631: ONE heavy exchange at a time per process. A second concurrent
    // national run would double the resident memory; it waits here instead
    // (the permit is released when the compute ends, before the stream
    // drains). Waiting is logged so an operator sees the queue.
    // #655: the tree lanes this exchange will allocate must fit the RSS
    // budget; refused cleanly (RESOURCE_EXHAUSTED / UNAVAILABLE) otherwise.
    let mem_admitted = {
        let n_nodes = state.get_mode(mode).cch_topo.n_nodes as usize;
        crate::server::mem::admit(
            crate::server::mem::Need::edges(
                pairs.len(),
                crate::server::mem::lanes(pairs.len()),
                n_nodes,
            )
            .with_flow_attrs(pairs.len(), attrs.k(), n_nodes),
        )
        .map_err(|r| r.into_status())?
    };
    let mem_permit = mem_admitted.permit;
    let mem_pool = mem_admitted.pool;
    let permit = {
        let t0 = std::time::Instant::now();
        let permit = HEAVY_EXCHANGE
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| Status::internal("heavy-exchange semaphore closed"))?;
        if t0.elapsed().as_millis() > 100 {
            tracing::info!(
                waited_s = t0.elapsed().as_secs_f64(),
                n_pairs = pairs.len(),
                "edges_flow waited for another heavy exchange to finish (#631)"
            );
        }
        permit
    };
    tokio::task::spawn_blocking(move || {
        let _permit = permit;
        let _mem_permit = mem_permit;
        let start = std::time::Instant::now();
        let n_pairs = pairs.len();
        let mode_data = state.get_mode(mode);
        let out = crate::server::mem::with_pool(&mem_pool, || {
            super::flow::compute_edges_flow_attrs(
                &state, &mode_data, mode, &pairs, &weights, &groups, &attrs, true,
            )
        });
        drop(attrs);
        let (rows, summary) = (&out.rows, &out.summary);
        tracing::info!(
            n_pairs,
            n_attrs = attr_k.unwrap_or(0),
            n_rows = rows.len(),
            n_unreachable = summary.n_unreachable,
            total_weight_in = summary.total_weight_in,
            total_weight_assigned = summary.total_weight_assigned,
            elapsed_s = start.elapsed().as_secs_f64(),
            "do_exchange edges_flow"
        );

        // Same bytes per batch whatever the row width (28 B + 8 B per attribute).
        let rows_per_batch = 65_536 * 28 / (28 + 8 * attr_k.unwrap_or(0));
        for (ci, chunk) in rows.chunks(rows_per_batch).enumerate() {
            let mut g_b = UInt32Builder::with_capacity(chunk.len());
            let mut from_b = Int64Builder::with_capacity(chunk.len());
            let mut to_b = Int64Builder::with_capacity(chunk.len());
            let mut flow_b = Float64Builder::with_capacity(chunk.len());
            for r in chunk {
                g_b.append_value(r.group);
                from_b.append_value(r.osm_from);
                to_b.append_value(r.osm_to);
                flow_b.append_value(r.flow);
            }
            let mut columns: Vec<ArrayRef> = vec![
                Arc::new(g_b.finish()),
                Arc::new(from_b.finish()),
                Arc::new(to_b.finish()),
                Arc::new(flow_b.finish()),
            ];
            if let Some(k) = attr_k {
                let first = ci * rows_per_batch;
                let mut flat: Vec<f64> = Vec::with_capacity(chunk.len() * k);
                for i in first..first + chunk.len() {
                    flat.extend_from_slice(out.attrs(i));
                }
                columns.push(Arc::new(FixedSizeListArray::new(
                    attr_item_field(),
                    k as i32,
                    Arc::new(Float64Array::from(flat)),
                    None,
                )));
            }
            let batch = RecordBatch::try_new(schema_clone.clone(), columns)
                .map_err(|e| Status::internal(format!("batch build error: {e}")));
            if tx.blocking_send(batch).is_err() {
                return; // client went away — cooperative cancel
            }
        }
        // #533: `complete:true` makes the summary the completeness signal —
        // it is sent ONLY here, after every chunk streamed successfully. A
        // panic earlier unwinds the closure, drops `sum_tx` unsent, and the
        // consumer below turns that into a non-OK error.
        let attr_json = if attr_k.is_some() {
            format!(
                r#","attr_weight_in":{:?},"attr_weight_assigned":{:?}"#,
                out.attr_weight_in, out.attr_weight_assigned
            )
        } else {
            String::new()
        };
        let summary_json = format!(
            r#"{{"complete":true,"n_pairs":{},"n_unreachable":{},"total_weight_in":{},"total_weight_assigned":{}{attr_json}}}"#,
            summary.n_pairs,
            summary.n_unreachable,
            summary.total_weight_in,
            summary.total_weight_assigned
        );
        let _ = sum_tx.send(summary_json);
    });

    let batch_stream: BatchStream = Box::pin(tokio_stream::wrappers::ReceiverStream::new(rx));
    let flight_stream = batches_to_flight_data(schema, batch_stream);
    // #533: trailing completeness/summary message (empty body, JSON
    // app_metadata) — OR a non-OK error if the producer died before sending
    // the summary (sum_tx dropped ⇒ RecvError), so a truncated edges_flow can
    // never be mistaken for a complete one.
    let trailer = futures::stream::once(async move {
        match sum_rx.await {
            Ok(json) => Ok(FlightData {
                app_metadata: json.into_bytes().into(),
                ..Default::default()
            }),
            Err(_) => {
                // #611: never refuse a stream silently.
                tracing::error!(
                    action = "edges_flow",
                    "flight stream refused: producer never sent its summary (#533/#611)"
                );
                Err(Status::internal(
                    "edges_flow stream truncated before completion — retry (#533)",
                ))
            }
        }
    });
    Ok(Response::new(Box::pin(flight_stream.chain(trailer))))
}

/// Most attributes one `edges_flow` request may carry: every touched edge
/// holds `8 * k` bytes, so this is a memory bound like the pair cap.
const MAX_FLOW_ATTRS: usize = 128;

/// Width of the optional `attr_weights` column; all batches must agree.
fn flow_attr_k(batches: &[RecordBatch]) -> std::result::Result<Option<usize>, Status> {
    let mut width: Option<Option<usize>> = None;
    for batch in batches {
        let k = match batch.column_by_name("attr_weights").map(|c| c.data_type()) {
            None => None,
            Some(DataType::FixedSizeList(item, k)) if *item.data_type() == DataType::Float64 => {
                let k = usize::try_from(*k).unwrap_or(0);
                if !(1..=MAX_FLOW_ATTRS).contains(&k) {
                    return Err(Status::invalid_argument(format!(
                        "attr_weights must hold 1 to {MAX_FLOW_ATTRS} values per row (got {k})"
                    )));
                }
                Some(k)
            }
            Some(other) => {
                return Err(Status::invalid_argument(format!(
                    "attr_weights must be FixedSizeList<f64, k> (got {other})"
                )));
            }
        };
        if *width.get_or_insert(k) != k {
            return Err(Status::invalid_argument(
                "attr_weights must have the same width in every batch",
            ));
        }
    }
    Ok(width.flatten())
}

/// Append the `attr_weights` rows of `batch` (row-major). Nulls have no
/// default here: a missing attribute vector is a client bug.
fn append_attr_weights(
    batch: &RecordBatch,
    k: usize,
    out: &mut Vec<f64>,
) -> std::result::Result<(), Status> {
    let list = batch
        .column_by_name("attr_weights")
        .and_then(|c| c.as_any().downcast_ref::<FixedSizeListArray>())
        .ok_or_else(|| Status::invalid_argument("attr_weights must be FixedSizeList<f64, k>"))?;
    let items = list
        .values()
        .as_any()
        .downcast_ref::<Float64Array>()
        .ok_or_else(|| Status::invalid_argument("attr_weights must hold f64"))?;
    if list.null_count() > 0 || items.null_count() > 0 {
        return Err(Status::invalid_argument(
            "attr_weights must not contain nulls",
        ));
    }
    if let Some(at) = items
        .values()
        .iter()
        .position(|w| !w.is_finite() || *w < 0.0)
    {
        return Err(Status::invalid_argument(format!(
            "row[{}].attr_weights[{}] must be finite and >= 0 (got {})",
            at / k,
            at % k,
            items.value(at)
        )));
    }
    out.extend_from_slice(items.values());
    Ok(())
}

async fn do_exchange_catchment(
    state: Arc<ServerState>,
    mode: Mode,
    params: super::catchment::CatchmentExchangeParams,
    batches: &[RecordBatch],
) -> std::result::Result<
    Response<Pin<Box<dyn futures::Stream<Item = std::result::Result<FlightData, Status>> + Send>>>,
    Status,
> {
    // Extract columns from all batches
    let mut store_ids_all: Vec<String> = Vec::new();
    let mut store_lons_all: Vec<f64> = Vec::new();
    let mut store_lats_all: Vec<f64> = Vec::new();
    let mut client_lons_all: Vec<f64> = Vec::new();
    let mut client_lats_all: Vec<f64> = Vec::new();

    for batch in batches {
        let sid = batch
            .column_by_name("store_id")
            .ok_or_else(|| Status::invalid_argument("missing 'store_id'"))?
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| Status::invalid_argument("store_id must be utf8"))?;
        let slon = batch
            .column_by_name("store_lon")
            .ok_or_else(|| Status::invalid_argument("missing 'store_lon'"))?
            .as_any()
            .downcast_ref::<Float64Array>()
            .ok_or_else(|| Status::invalid_argument("store_lon must be f64"))?;
        let slat = batch
            .column_by_name("store_lat")
            .ok_or_else(|| Status::invalid_argument("missing 'store_lat'"))?
            .as_any()
            .downcast_ref::<Float64Array>()
            .ok_or_else(|| Status::invalid_argument("store_lat must be f64"))?;
        let clon = batch
            .column_by_name("client_lon")
            .ok_or_else(|| Status::invalid_argument("missing 'client_lon'"))?
            .as_any()
            .downcast_ref::<Float64Array>()
            .ok_or_else(|| Status::invalid_argument("client_lon must be f64"))?;
        let clat = batch
            .column_by_name("client_lat")
            .ok_or_else(|| Status::invalid_argument("missing 'client_lat'"))?
            .as_any()
            .downcast_ref::<Float64Array>()
            .ok_or_else(|| Status::invalid_argument("client_lat must be f64"))?;

        for i in 0..batch.num_rows() {
            store_ids_all.push(sid.value(i).to_string());
            store_lons_all.push(slon.value(i));
            store_lats_all.push(slat.value(i));
            client_lons_all.push(clon.value(i));
            client_lats_all.push(clat.value(i));
        }
    }

    let total_links = store_ids_all.len();

    // Group by store_id -> (store_lon, store_lat, Vec<(client_lon, client_lat)>)
    type StoreEntry = (f64, f64, Vec<(f64, f64)>);
    let mut store_map: std::collections::HashMap<String, StoreEntry> =
        std::collections::HashMap::new();
    for i in 0..total_links {
        let entry = store_map.entry(store_ids_all[i].clone()).or_insert((
            store_lons_all[i],
            store_lats_all[i],
            Vec::new(),
        ));
        entry.2.push((client_lons_all[i], client_lats_all[i]));
    }

    type StoreRecord = (String, f64, f64, Vec<(f64, f64)>);
    let mut store_list: Vec<StoreRecord> = store_map
        .into_iter()
        .map(|(id, (lon, lat, clients))| (id, lon, lat, clients))
        .collect();
    store_list.sort_by(|a, b| a.0.cmp(&b.0)); // deterministic order by store_id
    let n_stores = store_list.len();
    // #655: one PHAST lane per worker the catchment reaches; refused
    // cleanly when it cannot fit, the permit lives as long as the stream.
    let mem_admitted = {
        let n_nodes = state.get_mode(mode).cch_topo.n_nodes as usize;
        crate::server::mem::admit(crate::server::mem::Need::isochrone(
            n_stores,
            crate::server::mem::lanes(n_stores),
            n_nodes,
        ))
        .map_err(|r| r.into_status())?
    };
    let mem_permit = mem_admitted.permit;
    let mem_pool = mem_admitted.pool;

    let schema = Arc::new(catchment_schema());
    let (tx, rx) = tokio::sync::mpsc::channel::<std::result::Result<RecordBatch, Status>>(32);
    let done = Arc::new(AtomicBool::new(false)); // #533: completion flag

    // #596: the wire params split the same way they do on REST — a pre-matrix
    // Euclidean filter and post-matrix hull parameters.
    let radius_param = params.radius();
    let hull_params = params.hull_params();

    let schema_clone = schema.clone();
    spawn_stream_producer("catchment", tx, done.clone(), move |tx| {
        crate::server::mem::with_pool(&mem_pool, move || {
            let start = std::time::Instant::now();
            tracing::info!(
                n_stores = n_stores,
                total_links = total_links,
                "do_exchange catchment"
            );

            let mode_data = state.get_mode(mode);
            let n_nodes = mode_data.cch_topo.n_nodes as usize;

            // Process stores sequentially (each does a Bucket M2M + catchment)
            let mut store_idx_b = UInt32Builder::new();
            let mut store_id_b = StringBuilder::new();
            let mut pct_b = Float32Builder::new();
            let mut thresh_b = Float32Builder::new();
            let mut covered_b = UInt32Builder::new();
            let mut total_b = UInt32Builder::new();
            let mut wkb_b = BinaryBuilder::new();

            for (si, (sid, slon, slat, client_coords)) in store_list.iter().enumerate() {
                if client_coords.is_empty() {
                    continue;
                }
                let store_coord = (*slon, *slat);

                // Lazy snap (#368 pattern): K=1 primary upfront for store
                // and all clients; K=64 escalation lives in the INF-cell
                // fallback below.
                use super::snap_kbest::SNAP_K;
                let store_rank = match super::snap_kbest::snap_primary_role(
                    &state,
                    &mode_data,
                    mode,
                    *slon,
                    *slat,
                    super::types::SnapRole::Src,
                    None,
                ) {
                    Some((_, r)) => r,
                    None => continue,
                };

                // #596: the same Euclidean pre-filter REST has always applied.
                // Clients beyond the radius are excluded from this store's matrix
                // and catchment entirely — including from `clients_total`.
                // `Auto` is p95 over THIS store's own client list — the Flight
                // input table carries one list per store.
                let radius_m =
                    super::catchment::effective_radius_m(store_coord, client_coords, &radius_param);

                let mut client_ranks: Vec<u32> = Vec::with_capacity(client_coords.len());
                let mut client_valid: Vec<usize> = Vec::with_capacity(client_coords.len());
                for (ci, &(clon, clat)) in client_coords.iter().enumerate() {
                    if !super::catchment::within_radius(store_coord, (clon, clat), radius_m) {
                        continue;
                    }
                    if let Some((_, r)) = super::snap_kbest::snap_primary_role(
                        &state,
                        &mode_data,
                        mode,
                        clon,
                        clat,
                        super::types::SnapRole::Dst,
                        None,
                    ) {
                        client_ranks.push(r);
                        client_valid.push(ci);
                    }
                }

                if client_ranks.is_empty() {
                    continue;
                }

                // 1-to-N matrix
                let (mut matrix, _stats) = table_bucket_full_flat(
                    n_nodes,
                    &mode_data.up_adj_flat,
                    &mode_data.down_rev_flat,
                    &[store_rank],
                    &client_ranks,
                );

                // Per-cell K-best fallback for INF cells (mirrors /table POST).
                // K=64 escalation runs only for client indices whose 1-to-N
                // cell came back u32::MAX.
                if matrix.contains(&u32::MAX) {
                    use rayon::prelude::*;
                    let query = super::query::CchQuery::new(&mode_data);
                    let store_kbest = super::snap_kbest::snap_k_pair_role(
                        &state,
                        &mode_data,
                        mode,
                        *slon,
                        *slat,
                        super::types::SnapRole::Src,
                        None,
                        SNAP_K,
                    );
                    let failing: Vec<usize> = (0..client_valid.len())
                        .filter(|&ti| matrix[ti] == u32::MAX)
                        .collect();
                    let client_kbest: Vec<(usize, Vec<u32>)> = failing
                        .par_iter()
                        .map(|&ti| {
                            let ci = client_valid[ti];
                            let (clon, clat) = client_coords[ci];
                            let snap = super::snap_kbest::snap_k_pair_role(
                                &state,
                                &mode_data,
                                mode,
                                clon,
                                clat,
                                super::types::SnapRole::Dst,
                                None,
                                SNAP_K,
                            );
                            (ti, snap.ranks)
                        })
                        .collect();
                    let patches: Vec<(usize, u32)> = client_kbest
                        .par_iter()
                        .filter_map(|(ti, dst_ranks)| {
                            super::snap_kbest::p2p_with_kbest_fallback(
                                &query,
                                &store_kbest.ranks,
                                dst_ranks,
                                super::snap_kbest::DEFAULT_MAX_FALLBACK_COMBOS,
                            )
                            .map(|(_, _, r)| (*ti, r.distance))
                        })
                        .collect();
                    for (ti, dist) in patches {
                        matrix[ti] = dist;
                    }
                }

                let mut clients_with_dt: Vec<super::catchment::Client> = Vec::new();
                for (ti, &ci) in client_valid.iter().enumerate() {
                    let d = matrix[ti];
                    if d != u32::MAX {
                        // d is already seconds (post-#297).
                        let duration_s = d as f32;
                        clients_with_dt.push(super::catchment::Client {
                            lon: client_coords[ci].0,
                            lat: client_coords[ci].1,
                            duration_s,
                        });
                    }
                }

                let mut catch_results = super::catchment::compute_catchment(
                    &state,
                    mode,
                    store_coord,
                    &clients_with_dt,
                    &hull_params,
                );

                for r in &mut catch_results {
                    r.store_idx = si as u32;
                }

                for r in &catch_results {
                    store_idx_b.append_value(r.store_idx);
                    store_id_b.append_value(sid);
                    pct_b.append_value(r.percentile);
                    thresh_b.append_value(r.threshold_s);
                    covered_b.append_value(r.clients_covered);
                    total_b.append_value(r.clients_total);
                    wkb_b.append_value(&r.polygon_wkb);
                }
            }

            if store_idx_b.len() > 0 {
                match RecordBatch::try_new(
                    schema_clone,
                    vec![
                        Arc::new(store_idx_b.finish()),
                        Arc::new(store_id_b.finish()),
                        Arc::new(pct_b.finish()),
                        Arc::new(thresh_b.finish()),
                        Arc::new(covered_b.finish()),
                        Arc::new(total_b.finish()),
                        Arc::new(wkb_b.finish()),
                    ],
                ) {
                    Ok(batch) => {
                        let _ = tx.blocking_send(Ok(batch));
                    }
                    Err(e) => {
                        // #533: don't silently drop the result on an Arrow build
                        // failure — send the error and leave `done` false.
                        let _ = tx.blocking_send(Err(Status::internal(format!(
                            "catchment Arrow build: {e}"
                        ))));
                        return ProducerEnd::Failed("arrow batch build");
                    }
                }
            }

            tracing::info!(
                elapsed_s = start.elapsed().as_secs_f64(),
                "do_exchange catchment done"
            );
            // #533: all results emitted. A panic during computation is caught by
            // the helper, which logs it and leaves `done` false → the consumer
            // emits a non-OK error.
            ProducerEnd::Complete
        })
    });

    let batch_stream: BatchStream = Box::pin(tokio_stream::wrappers::ReceiverStream::new(rx));
    // #533: completeness trailer or non-OK error on truncation.
    let flight_stream = completed_flight_stream("catchment", schema, batch_stream, done, "", None);
    let flight_stream = {
        use futures::StreamExt as _;
        Box::pin(flight_stream.map(move |x| {
            let _keep = &mem_permit;
            x
        }))
    };
    Ok(Response::new(flight_stream))
}

// =============================================================================
// FlightService trait implementation
// =============================================================================

#[tonic::async_trait]
impl FlightService for ButterflyFlight {
    type HandshakeStream =
        Pin<Box<dyn futures::Stream<Item = std::result::Result<HandshakeResponse, Status>> + Send>>;
    type ListFlightsStream =
        Pin<Box<dyn futures::Stream<Item = std::result::Result<FlightInfo, Status>> + Send>>;
    type DoGetStream = FlightDataStream;
    type DoPutStream =
        Pin<Box<dyn futures::Stream<Item = std::result::Result<PutResult, Status>> + Send>>;
    type DoExchangeStream =
        Pin<Box<dyn futures::Stream<Item = std::result::Result<FlightData, Status>> + Send>>;
    type DoActionStream =
        Pin<Box<dyn futures::Stream<Item = std::result::Result<FlightResult, Status>> + Send>>;
    type ListActionsStream =
        Pin<Box<dyn futures::Stream<Item = std::result::Result<ActionType, Status>> + Send>>;

    async fn do_get(
        &self,
        request: Request<Ticket>,
    ) -> std::result::Result<Response<Self::DoGetStream>, Status> {
        // #539: engine compute must NEVER run on a tokio runtime worker — a
        // burst of concurrent do_get calls used to block every worker and
        // starve /health into liveness kills (observed: /health unanswered
        // for >5 min under a saturating matrix benchmark; the orchestrator
        // then killed the healthy process, exit 137). Each action's (sync,
        // possibly seconds-long) do_* body runs on the blocking pool; the
        // streamed variants inside already spawn their producers, which is
        // harmless under this wrapper.
        async fn off_runtime<T: Send + 'static>(
            f: impl FnOnce() -> std::result::Result<T, Status> + Send + 'static,
        ) -> std::result::Result<T, Status> {
            tokio::task::spawn_blocking(f)
                .await
                .map_err(|e| Status::internal(format!("compute task failed: {e}")))?
        }

        let ticket = request.into_inner();
        let parsed = parse_ticket(&ticket)?;

        // #336: per-action region dispatch. Each coordinate-bearing
        // action snaps an input point to pick the region; transit_bulk
        // is single-state today (blocked on #334) and continues to use
        // the primary state until multi-region transit lands.
        match parsed.action.as_str() {
            "matrix" => {
                let params: MatrixParams =
                    serde_json::from_str(&parsed.params_json).map_err(|e| {
                        Status::invalid_argument(format!("Invalid matrix params: {}", e))
                    })?;

                validate_matrix_params(&params)?;

                // Snap the first (source, destination) pair. If both
                // sides snap to the same region we proceed; otherwise
                // the dispatcher returns CrossRegion → 9 (FAILED_PRECONDITION).
                let [s_lon, s_lat] = params.origins[0];
                let [d_lon, d_lat] = params.destinations[0];
                let state = self
                    .dispatch_for_pair(s_lon, s_lat, d_lon, d_lat, &parsed.profile)?
                    .state;
                let mode = resolve_mode(&parsed.profile, &state)?;
                // #655: refuse what cannot fit instead of being OOM-killed; the
                // permit lives as long as the stream it admitted.
                let admitted = {
                    let n_nodes = state.get_mode(mode).cch_topo.n_nodes as usize;
                    crate::server::mem::admit(crate::server::mem::Need::matrix(
                        params.origins.len(),
                        params.destinations.len(),
                        crate::server::mem::lanes(
                            params.origins.len().max(params.destinations.len()),
                        ),
                        n_nodes,
                        true,
                    ))
                    .map_err(|r| r.into_status())?
                };
                let permit = admitted.permit;
                let pool = admitted.pool;

                let sparse = params.sparse; // #532: labels the completeness trailer
                // #533/#532: append a completeness trailer (or a non-OK error on
                // truncation) so clients can fail loud instead of silently
                // accepting a partial/empty-OK grid.
                let extra = if sparse {
                    ",\"contract\":\"sparse\""
                } else {
                    ",\"contract\":\"dense\""
                };
                // #594: the producer records the plan it ran here; the trailer
                // reads it once the stream has drained.
                let plan_cell = Arc::new(PlanCell::default());
                let bands =
                    band_plan(&state, &parsed.profile, mode, params.uncertainty.as_deref())?;
                let (schema, batch_stream, done) = if let Some(bands) = bands {
                    let done_all = Arc::new(AtomicBool::new(false));
                    let st = state.clone();
                    let pc = plan_cell.clone();
                    let run: Arc<BandRun> = Arc::new(move |m| {
                        crate::server::mem::with_pool(&pool, || {
                            do_matrix(&st, m, params.clone(), &pc, pool.clone())
                        })
                    });
                    (
                        Arc::new(banded_schema(matrix_schema())),
                        chain_bands(bands, run, done_all.clone()),
                        done_all,
                    )
                } else {
                    let pc = plan_cell.clone();
                    let (bs, done) = off_runtime(move || {
                        crate::server::mem::with_pool(&pool, || {
                            do_matrix(&state, mode, params, &pc, pool.clone())
                        })
                    })
                    .await?;
                    (Arc::new(matrix_schema()), bs, done)
                };
                let flight_stream = completed_flight_stream(
                    "matrix",
                    schema,
                    batch_stream,
                    done,
                    extra,
                    Some(plan_cell),
                );
                let flight_stream = {
                    use futures::StreamExt as _;
                    Box::pin(flight_stream.map(move |x| {
                        let _keep = &permit;
                        x
                    }))
                };
                Ok(Response::new(flight_stream))
            }
            "route_batch" => {
                let params: RouteBatchParams =
                    serde_json::from_str(&parsed.params_json).map_err(|e| {
                        Status::invalid_argument(format!("Invalid route_batch params: {}", e))
                    })?;

                if params.pairs.is_empty() {
                    return Err(Status::invalid_argument("pairs must not be empty"));
                }
                if params.pairs.len() > 100_000 {
                    return Err(Status::invalid_argument("max 100,000 pairs per request"));
                }
                // #482: validate the distance bound up front — a negative,
                // zero, or NaN/inf `max_meters` is a client error, not a
                // silently-clamped value (the old silent-ignore behaviour
                // is exactly what the ticket flags).
                if let Some(m) = params.max_meters
                    && (!m.is_finite() || m <= 0.0)
                {
                    return Err(Status::invalid_argument(
                        "max_meters must be a finite number > 0",
                    ));
                }
                for (i, pair) in params.pairs.iter().enumerate() {
                    validate_coord(pair[0], pair[1], &format!("pair[{}].src", i))?;
                    validate_coord(pair[2], pair[3], &format!("pair[{}].dst", i))?;
                }

                // First pair picks the region; subsequent pairs sharing
                // that region run within it. Mixed-region pairs are
                // rejected up front by dispatch_for_pair on the FIRST
                // pair; per-pair cross-region in a multi-pair batch is
                // a known follow-up (see #336).
                let p0 = params.pairs[0];
                let state = self
                    .dispatch_for_pair(p0[0], p0[1], p0[2], p0[3], &parsed.profile)?
                    .state;
                let mode = resolve_mode(&parsed.profile, &state)?;
                // #655: refuse what cannot fit instead of being OOM-killed; the
                // permit lives as long as the stream it admitted.
                let permit = {
                    let n_nodes = state.get_mode(mode).cch_topo.n_nodes as usize;
                    crate::server::mem::admit(crate::server::mem::Need::route_batch(
                        params.pairs.len(),
                        route_batch_worker_threads(params.pairs.len()),
                        n_nodes,
                    ))
                    .map_err(|r| r.into_status())?
                    .permit
                };

                let plan = band_plan(&state, &parsed.profile, mode, params.uncertainty.as_deref())?;
                let (schema, batch_stream, done) = if let Some(plan) = plan {
                    let done_all = Arc::new(AtomicBool::new(false));
                    let st = state.clone();
                    let run: Arc<BandRun> =
                        Arc::new(move |m| do_route_batch(&st, m, params.clone()));
                    (
                        Arc::new(banded_schema(route_batch_schema())),
                        chain_bands(plan, run, done_all.clone()),
                        done_all,
                    )
                } else {
                    let (bs, done) =
                        off_runtime(move || do_route_batch(&state, mode, params)).await?;
                    (Arc::new(route_batch_schema()), bs, done)
                };
                // #533: completeness trailer or non-OK error on truncation.
                let flight_stream =
                    completed_flight_stream("route_batch", schema, batch_stream, done, "", None);
                let flight_stream = {
                    use futures::StreamExt as _;
                    Box::pin(flight_stream.map(move |x| {
                        let _keep = &permit;
                        x
                    }))
                };
                Ok(Response::new(flight_stream))
            }
            "isochrone" => {
                let params: IsochroneParams =
                    serde_json::from_str(&parsed.params_json).map_err(|e| {
                        Status::invalid_argument(format!("Invalid isochrone params: {}", e))
                    })?;
                let origins = params.origins()?;
                // #613: bands are hidden best/worst CAR weight sets, and an
                // exclusion recustomizes THIS request's weights — nothing
                // recustomizes the band sets to match. The same refusal
                // REST `/isochrone` answers, at the same point in the order.
                if params.uncertainty.as_deref() == Some("bands")
                    && (params.exclude.is_some() || params.avoid_polygons.is_some())
                {
                    return Err(Status::invalid_argument(
                        "uncertainty=bands is car-only and incompatible with avoid_polygons/exclude",
                    ));
                }

                // Every origin of a batch must snap to the same region —
                // the rule REST /isochrone/bulk applies (#91).
                let state = QueryContext::from_points(
                    &self.regions,
                    origins.iter().map(|&[lon, lat]| (lon, lat)),
                    &parsed.profile,
                )
                .map_err(dispatch_to_status)?
                .state;
                let mode = resolve_mode(&parsed.profile, &state)?;
                // #655: refuse what cannot fit instead of being OOM-killed; the
                // permit lives as long as the stream it admitted.
                let admitted = {
                    let n_nodes = state.get_mode(mode).cch_topo.n_nodes as usize;
                    crate::server::mem::admit(crate::server::mem::Need::isochrone(
                        origins.len(),
                        crate::server::mem::lanes(origins.len()),
                        n_nodes,
                    ))
                    .map_err(|r| r.into_status())?
                };
                let permit = admitted.permit;
                let pool = admitted.pool;

                let plan = band_plan(&state, &parsed.profile, mode, params.uncertainty.as_deref())?;
                let (schema, batch_stream, done) = if let Some(plan) = plan {
                    let done_all = Arc::new(AtomicBool::new(false));
                    let st = state.clone();
                    // One line: `the_action_is_only_ever_called_off_the_runtime`
                    // reads the call's own line.
                    #[rustfmt::skip]
                    let run: Arc<BandRun> = Arc::new(move |m| with_pool(&pool, || do_isochrone(&st, m, params.clone())));
                    (
                        Arc::new(banded_schema(isochrone_schema())),
                        chain_bands(plan, run, done_all.clone()),
                        done_all,
                    )
                } else {
                    let (bs, done) = off_runtime(move || {
                        crate::server::mem::with_pool(&pool, || do_isochrone(&state, mode, params))
                    })
                    .await?;
                    (Arc::new(isochrone_schema()), bs, done)
                };
                // #533/#560: completeness trailer or non-OK error on truncation —
                // isochrone was the one do_get action still shipping without it.
                // No plan cell: the matrix action is the only one whose result
                // comes from the shape-aware router (#594).
                let flight_stream =
                    completed_flight_stream("isochrone", schema, batch_stream, done, "", None);
                let flight_stream = {
                    use futures::StreamExt as _;
                    Box::pin(flight_stream.map(move |x| {
                        let _keep = &permit;
                        x
                    }))
                };
                Ok(Response::new(flight_stream))
            }
            "transit_bulk" => {
                // The transit_bulk action ignores the `profile` part of
                // the ticket — every query carries its own
                // `access_mode`/`egress_mode`. Transit in multi-region
                // mode is blocked on #334 (subsystem not loaded across
                // regions); for now continue to dispatch on the primary
                // and let `do_transit_bulk` return FailedPrecondition if
                // transit isn't loaded.
                let state = self.state();
                let params: TransitBulkParams =
                    serde_json::from_str(&parsed.params_json).map_err(|e| {
                        Status::invalid_argument(format!("Invalid transit_bulk params: {}", e))
                    })?;
                let (batch_stream, done) =
                    off_runtime(move || do_transit_bulk(&state, params)).await?;
                let schema = Arc::new(transit_bulk_schema());
                // #533: completeness trailer or non-OK error on truncation.
                let flight_stream =
                    completed_flight_stream("transit_bulk", schema, batch_stream, done, "", None);
                Ok(Response::new(flight_stream))
            }
            "edges_batch" => {
                let params: EdgesBatchParams =
                    serde_json::from_str(&parsed.params_json).map_err(|e| {
                        Status::invalid_argument(format!("Invalid edges_batch params: {}", e))
                    })?;
                if params.pairs.is_empty() {
                    return Err(Status::invalid_argument("pairs must not be empty"));
                }
                for (i, pair) in params.pairs.iter().enumerate() {
                    validate_coord(pair[0], pair[1], &format!("pair[{}].src", i))?;
                    validate_coord(pair[2], pair[3], &format!("pair[{}].dst", i))?;
                }
                // #462: one unsnappable pair must not fail the other
                // 499,999. The region is picked by the FIRST pair that
                // dispatches; pairs that snap into no region fall through
                // to do_edges_batch, where their per-pair snap miss emits
                // the documented all-null unreachable row.
                let dispatched = first_dispatchable_pair(&params.pairs, |p| {
                    QueryContext::from_pair(&self.regions, p[0], p[1], p[2], p[3], &parsed.profile)
                })?;
                let Some(ctx) = dispatched else {
                    // No pair snapped into any region: every pair is
                    // unreachable. Same per-pair contract, applied to the
                    // whole batch instead of a request-level error.
                    let schema = Arc::new(edges_batch_schema());
                    let batch_stream: BatchStream =
                        Box::pin(stream::iter(all_null_edges_batches(params.pairs.len())));
                    // #533: fully materialised, complete by construction.
                    let flight_stream = completed_flight_stream(
                        "edges_batch",
                        schema,
                        batch_stream,
                        Arc::new(AtomicBool::new(true)),
                        "",
                        None,
                    );
                    return Ok(Response::new(flight_stream));
                };
                let state = ctx.state;
                let mode = resolve_mode(&parsed.profile, &state)?;
                // #655: refuse what cannot fit instead of being OOM-killed; the
                // permit lives as long as the stream it admitted.
                let admitted = {
                    let n_nodes = state.get_mode(mode).cch_topo.n_nodes as usize;
                    crate::server::mem::admit(crate::server::mem::Need::edges(
                        params.pairs.len(),
                        crate::server::mem::lanes(params.pairs.len()),
                        n_nodes,
                    ))
                    .map_err(|r| r.into_status())?
                };
                let permit = admitted.permit;
                let pool = admitted.pool;

                let (batch_stream, done) = off_runtime(move || {
                    crate::server::mem::with_pool(&pool, || {
                        do_edges_batch(&state, mode, params, pool.clone())
                    })
                })
                .await?;
                let schema = Arc::new(edges_batch_schema());
                // #533: completeness trailer or non-OK error on truncation.
                let flight_stream =
                    completed_flight_stream("edges_batch", schema, batch_stream, done, "", None);
                let flight_stream = {
                    use futures::StreamExt as _;
                    Box::pin(flight_stream.map(move |x| {
                        let _keep = &permit;
                        x
                    }))
                };
                Ok(Response::new(flight_stream))
            }
            other => Err(Status::invalid_argument(format!(
                "Unknown action '{}'. Available: {}",
                other,
                DO_GET_ACTIONS.join(", ")
            ))),
        }
    }

    async fn get_flight_info(
        &self,
        request: Request<FlightDescriptor>,
    ) -> std::result::Result<Response<FlightInfo>, Status> {
        let descriptor = request.into_inner();
        let cmd = std::str::from_utf8(&descriptor.cmd)
            .map_err(|_| Status::invalid_argument("descriptor cmd must be UTF-8"))?;

        let schema = match cmd {
            "matrix" => matrix_schema(),
            "route_batch" => route_batch_schema(),
            "isochrone" => isochrone_schema(),
            "catchment" => catchment_schema(),
            "transit_bulk" => transit_bulk_schema(),
            "edges_batch" => edges_batch_schema(),
            "edges_flow" => edges_flow_schema(),
            other => {
                return Err(Status::invalid_argument(format!(
                    "Unknown action '{}'. Available: matrix, route_batch, isochrone, catchment, transit_bulk, edges_batch, edges_flow",
                    other
                )));
            }
        };

        let info = FlightInfo::new()
            .with_descriptor(descriptor)
            .try_with_schema(&schema)
            .map_err(|e| Status::internal(format!("Schema encoding error: {}", e)))?;

        Ok(Response::new(info))
    }

    async fn poll_flight_info(
        &self,
        _request: Request<FlightDescriptor>,
    ) -> std::result::Result<Response<PollInfo>, Status> {
        Err(Status::unimplemented("PollFlightInfo not supported"))
    }

    async fn get_schema(
        &self,
        request: Request<FlightDescriptor>,
    ) -> std::result::Result<Response<SchemaResult>, Status> {
        let descriptor = request.into_inner();
        let cmd = std::str::from_utf8(&descriptor.cmd)
            .map_err(|_| Status::invalid_argument("descriptor cmd must be UTF-8"))?;

        let schema = match cmd {
            "matrix" => matrix_schema(),
            "route_batch" => route_batch_schema(),
            "isochrone" => isochrone_schema(),
            "catchment" => catchment_schema(),
            "transit_bulk" => transit_bulk_schema(),
            "edges_batch" => edges_batch_schema(),
            "edges_flow" => edges_flow_schema(),
            other => {
                return Err(Status::invalid_argument(format!(
                    "Unknown action '{}'. Available: matrix, route_batch, isochrone, catchment, transit_bulk, edges_batch, edges_flow",
                    other
                )));
            }
        };

        let schema_bytes = schema_to_ipc_bytes(&schema)?;
        Ok(Response::new(SchemaResult {
            schema: schema_bytes,
        }))
    }

    async fn list_actions(
        &self,
        _request: Request<Empty>,
    ) -> std::result::Result<Response<Self::ListActionsStream>, Status> {
        let actions = vec![
            ActionType {
                r#type: "matrix".into(),
                description: "Distance/duration matrix. Ticket: matrix:<profile>:{\"sources\":[[lon,lat],...],\"destinations\":[[lon,lat],...]}".into(),
            },
            ActionType {
                r#type: "route_batch".into(),
                description: "Batch P2P routing with WKB geometry. Ticket: route_batch:<profile>:{\"pairs\":[[origin_lon,origin_lat,destination_lon,destination_lat],...], \"max_meters\": optional}. Every row carries pair_idx = its index in the input pairs array. Without max_meters: one row per pair (full time-optimal route, duration_s + geometry_wkb populated). With max_meters: a DISTANCE prune — pairs whose shortest road distance exceeds the bound are DROPPED (no row, gaps visible via pair_idx), the bounded search early-terminates, and emitted rows carry distance_m only (duration_s + geometry_wkb null). Unknown params are rejected (#482).".into(),
            },
            ActionType {
                r#type: "isochrone".into(),
                description: "Reachability polygons as WKB. Ticket: isochrone:<profile>:{\"lon\":4.35,\"lat\":50.85,\"intervals\":[300,600]}".into(),
            },
            ActionType {
                r#type: "catchment".into(),
                description: "Catchment areas via DoExchange. Input: (store_id:utf8, store_lon:f64, store_lat:f64, client_lon:f64, client_lat:f64). Descriptor cmd: catchment:<profile>:{\"percentiles\":[50,80],\"hull_shape\":\"isochrone\",\"remove_outliers\":true}".into(),
            },
            ActionType {
                r#type: "transit_bulk".into(),
                description: "Multimodal transit batch routing with Arrow IPC streaming (#119). Ticket: transit_bulk:<profile>:{\"queries\":[{\"origin_lon\":...,\"origin_lat\":...,\"destination_lon\":...,\"destination_lat\":...,\"depart\":\"08:00:00\",...},...]}. The profile is ignored — every query carries its own access_mode/egress_mode. Schema: query_idx, status, http_status, error, origin/dest lon/lat, depart_time, arrival_time, total_duration_s, access/egress_mode, legs_json (JSON-encoded leg array). Up to 500k queries per call.".into(),
            },
            ActionType {
                r#type: "edges_batch".into(),
                description: "Unnested per-edge path output for bulk flow analytics (#125). Ticket: edges_batch:<profile>:{\"pairs\":[[origin_lon,origin_lat,destination_lon,destination_lat],...]}. Unlike route_batch (which returns WKB polyline geometry), edges_batch emits one row per traversed EBG edge with columns: query_idx, target_idx, edge_seq, osm_node_from, osm_node_to, duration_ms, distance_m. Unreachable pairs emit a single row with null edge columns. Continuity invariant: consecutive rows within a query satisfy osm_node_to[i] == osm_node_from[i+1]. Up to 500k pairs per call.".into(),
            },
        ];

        let stream = stream::iter(actions.into_iter().map(Ok));
        Ok(Response::new(Box::pin(stream) as Self::ListActionsStream))
    }

    // ---- Unimplemented methods ----

    async fn handshake(
        &self,
        _request: Request<Streaming<HandshakeRequest>>,
    ) -> std::result::Result<Response<Self::HandshakeStream>, Status> {
        Err(Status::unimplemented("Handshake not supported"))
    }

    async fn list_flights(
        &self,
        _request: Request<Criteria>,
    ) -> std::result::Result<Response<Self::ListFlightsStream>, Status> {
        Err(Status::unimplemented("ListFlights not supported"))
    }

    async fn do_put(
        &self,
        _request: Request<Streaming<FlightData>>,
    ) -> std::result::Result<Response<Self::DoPutStream>, Status> {
        Err(Status::unimplemented("DoPut not supported"))
    }

    async fn do_exchange(
        &self,
        request: Request<Streaming<FlightData>>,
    ) -> std::result::Result<Response<Self::DoExchangeStream>, Status> {
        let mut stream = request.into_inner();

        // Collect all FlightData messages, extract descriptor from first
        let mut all_fds: Vec<FlightData> = Vec::new();
        let mut descriptor_cmd: Vec<u8> = Vec::new();

        while let Some(fd) = stream.message().await? {
            if descriptor_cmd.is_empty()
                && let Some(ref desc) = fd.flight_descriptor
            {
                descriptor_cmd = desc.cmd.to_vec();
            }
            all_fds.push(fd);
        }

        if descriptor_cmd.is_empty() {
            return Err(Status::invalid_argument(
                "first message must have flight_descriptor with cmd",
            ));
        }

        let cmd = std::str::from_utf8(&descriptor_cmd)
            .map_err(|_| Status::invalid_argument("cmd must be UTF-8"))?;

        // Parse: <action>:profile:params_json
        let parts: Vec<&str> = cmd.splitn(3, ':').collect();
        if parts.is_empty() || !matches!(parts[0], "catchment" | "edges_flow") {
            return Err(Status::invalid_argument(
                "do_exchange supports 'catchment:profile[:params_json]' and 'edges_flow:profile'",
            ));
        }
        let action = parts[0];
        let profile = parts.get(1).copied().unwrap_or("car");
        let params_json = parts.get(2).copied().unwrap_or("{}");

        // Decode FlightData into RecordBatches
        let ipc_messages: Vec<FlightData> = all_fds
            .into_iter()
            .filter(|fd| !fd.data_header.is_empty())
            .map(|mut fd| {
                fd.flight_descriptor = None;
                fd
            })
            .collect();

        let batches = arrow_flight::utils::flight_data_to_batches(&ipc_messages)
            .map_err(|e| Status::invalid_argument(format!("decode error: {}", e)))?;

        if batches.is_empty() {
            return Err(Status::invalid_argument("no data received"));
        }

        match action {
            "edges_flow" => {
                // #336: first src coordinate picks the region.
                let (lon, lat) = batches
                    .iter()
                    .find(|b| b.num_rows() > 0)
                    .and_then(|b| {
                        let lon = b
                            .column_by_name("src_lon")?
                            .as_any()
                            .downcast_ref::<Float64Array>()?;
                        let lat = b
                            .column_by_name("src_lat")?
                            .as_any()
                            .downcast_ref::<Float64Array>()?;
                        Some((lon.value(0), lat.value(0)))
                    })
                    .ok_or_else(|| {
                        Status::invalid_argument("need at least one row with (src_lon, src_lat)")
                    })?;
                let state = self.dispatch_for_point(lon, lat, profile)?.state;
                let mode = resolve_mode(profile, &state)?;
                do_exchange_edges_flow(state, mode, &batches).await
            }
            _ => {
                let cp = super::catchment::parse_exchange_params(params_json)
                    .map_err(Status::invalid_argument)?;

                // #336: snap the first store coordinate to pick the region.
                // Catchment input schema: (store_id, store_lon, store_lat,
                // client_lon, client_lat). Mixed-region inputs in a single
                // batch are a follow-up — for now the first row picks.
                let (store_lon, store_lat) = first_store_lonlat(&batches).ok_or_else(|| {
                    Status::invalid_argument(
                        "no rows in input batches — need at least one (store_lon, store_lat)",
                    )
                })?;
                let state = self
                    .dispatch_for_point(store_lon, store_lat, profile)?
                    .state;
                let mode = resolve_mode(profile, &state)?;

                do_exchange_catchment(state, mode, cp, &batches).await
            }
        }
    }

    async fn do_action(
        &self,
        _request: Request<Action>,
    ) -> std::result::Result<Response<Self::DoActionStream>, Status> {
        Err(Status::unimplemented(
            "DoAction not supported. Use DoGet with tickets.",
        ))
    }
}

#[cfg(test)]
mod edges_batch_null_row_tests {
    use super::{all_null_edges_batches, edges_batch_schema, first_dispatchable_pair};
    use crate::server::regions::{DispatchError, Endpoint};
    use arrow::array::{Array, Int64Array, UInt32Array};

    fn no_region(lon: f64, lat: f64) -> DispatchError {
        DispatchError::NoRegion {
            endpoint: Endpoint::Source,
            lon,
            lat,
            mode: "car".to_string(),
            tried: vec!["BE".to_string()],
        }
    }

    /// #462: the production failure shape — pair 0 unsnappable (geocoder
    /// sentinel deep in France), pair 1 fine. The scan must skip pair 0
    /// and pick pair 1's region instead of failing the request.
    #[test]
    fn skips_noregion_pair_and_picks_next() {
        let pairs = vec![
            [2.3059, 49.2942, 4.4025, 51.2194], // src ~100 km outside coverage
            [4.3517, 50.8503, 4.4025, 51.2194], // Brussels → Antwerp
        ];
        let mut calls = 0usize;
        let got = first_dispatchable_pair(&pairs, |p| {
            calls += 1;
            if p[0] < 3.0 {
                Err(no_region(p[0], p[1]))
            } else {
                Ok("region-of-pair-1")
            }
        })
        .expect("NoRegion on one pair must not error the request");
        assert_eq!(got, Some("region-of-pair-1"));
        assert_eq!(calls, 2, "scan stops at the first dispatchable pair");
    }

    /// #462: every pair unsnappable → `Ok(None)` (caller emits the
    /// all-null row for the whole batch), NOT a request-level error.
    #[test]
    fn all_noregion_returns_none() {
        let pairs = vec![[0.0, 0.0, 1.0, 1.0]; 3];
        let mut calls = 0usize;
        let got: Option<()> = first_dispatchable_pair(&pairs, |p| {
            calls += 1;
            Err(no_region(p[0], p[1]))
        })
        .expect("all-NoRegion must not error");
        assert_eq!(got, None);
        assert_eq!(calls, 3, "every pair gets a dispatch attempt");
    }

    /// CrossRegion keeps its request-level semantics (the #336
    /// follow-up): silently null-rowing a genuinely cross-region pair
    /// would hide a capability gap, not a bad coordinate.
    #[test]
    fn cross_region_stays_request_level() {
        let pairs = vec![[0.0, 0.0, 1.0, 1.0], [4.35, 50.85, 6.13, 49.61]];
        let err = first_dispatchable_pair::<()>(&pairs, |p| {
            if p[0] < 1.0 {
                Err(no_region(p[0], p[1]))
            } else {
                Err(DispatchError::CrossRegion {
                    src_region: "BE".to_string(),
                    dst_region: "LU".to_string(),
                })
            }
        })
        .expect_err("cross-region must stay a request-level error");
        assert_eq!(err.code(), tonic::Code::FailedPrecondition);
    }

    /// InvalidMode keeps its request-level semantics — a profile typo
    /// applies to the whole request, never to a single pair.
    #[test]
    fn invalid_mode_stays_request_level() {
        let pairs = vec![[4.35, 50.85, 4.40, 51.22]];
        let err = first_dispatchable_pair::<()>(&pairs, |_| {
            Err(DispatchError::InvalidMode {
                mode: "cra".to_string(),
                available: vec!["car".to_string()],
            })
        })
        .expect_err("invalid mode must stay a request-level error");
        assert_eq!(err.code(), tonic::Code::InvalidArgument);
    }

    /// #462: the all-null fallback batch has exactly the documented
    /// unreachable-row shape — one row per pair, `query_idx` dense,
    /// `target_idx` 0, every edge column null.
    #[test]
    fn all_null_batches_shape() {
        let batches = all_null_edges_batches(5);
        assert_eq!(batches.len(), 1);
        let batch = batches.into_iter().next().unwrap().expect("arrow build");
        assert_eq!(batch.schema().as_ref(), &edges_batch_schema());
        assert_eq!(batch.num_rows(), 5);

        let query_idx = batch
            .column(0)
            .as_any()
            .downcast_ref::<UInt32Array>()
            .unwrap();
        let target_idx = batch
            .column(1)
            .as_any()
            .downcast_ref::<UInt32Array>()
            .unwrap();
        assert_eq!(query_idx.null_count(), 0);
        assert_eq!(target_idx.null_count(), 0);
        for i in 0..5 {
            assert_eq!(query_idx.value(i), i as u32);
            assert_eq!(target_idx.value(i), 0);
        }
        // Every edge column is all-null: the `edge_seq IS NULL` filter
        // documented on the schema matches every row.
        for (col, name) in [(2, "edge_seq"), (5, "duration_ms"), (6, "distance_m")] {
            let arr = batch
                .column(col)
                .as_any()
                .downcast_ref::<UInt32Array>()
                .unwrap();
            assert_eq!(arr.null_count(), 5, "{name} must be all-null");
        }
        for (col, name) in [(3, "osm_node_from"), (4, "osm_node_to")] {
            let arr = batch
                .column(col)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            assert_eq!(arr.null_count(), 5, "{name} must be all-null");
        }
    }

    /// #462: chunking — rows are bounded per RecordBatch and `query_idx`
    /// stays dense across batch boundaries; zero pairs build zero batches.
    #[test]
    fn all_null_batches_chunking() {
        assert!(all_null_edges_batches(0).is_empty());

        let batches = all_null_edges_batches(20_001);
        assert_eq!(batches.len(), 2);
        let sizes: Vec<usize> = batches
            .iter()
            .map(|b| b.as_ref().expect("arrow build").num_rows())
            .collect();
        assert_eq!(sizes, vec![20_000, 1]);
        let second = batches[1].as_ref().expect("arrow build");
        let query_idx = second
            .column(0)
            .as_any()
            .downcast_ref::<UInt32Array>()
            .unwrap();
        assert_eq!(query_idx.value(0), 20_000, "query_idx dense across chunks");
    }
}

#[cfg(test)]
mod edges_flow_attr_tests {
    use super::{MAX_FLOW_ATTRS, append_attr_weights, edges_flow_attrs_schema, flow_attr_k};
    use arrow::array::{ArrayRef, FixedSizeListArray, Float64Array, RecordBatch};
    use arrow::datatypes::{DataType, Field};
    use std::sync::Arc;

    fn batch(k: i32, values: Vec<f64>) -> RecordBatch {
        let col: ArrayRef = Arc::new(FixedSizeListArray::new(
            Arc::new(Field::new("item", DataType::Float64, true)),
            k,
            Arc::new(Float64Array::from(values)),
            None,
        ));
        RecordBatch::try_from_iter([("attr_weights", col)]).unwrap()
    }

    fn without_attrs() -> RecordBatch {
        let col: ArrayRef = Arc::new(Float64Array::from(vec![1.0]));
        RecordBatch::try_from_iter([("weight", col)]).unwrap()
    }

    #[test]
    fn attr_width_is_optional_bounded_and_the_same_in_every_batch() {
        assert_eq!(flow_attr_k(&[without_attrs()]).unwrap(), None);
        let b = batch(2, vec![1.0, 2.0]);
        assert_eq!(flow_attr_k(&[b.clone(), b.clone()]).unwrap(), Some(2));
        assert!(flow_attr_k(&[b.clone(), batch(3, vec![0.0; 3])]).is_err());
        assert!(flow_attr_k(&[b, without_attrs()]).is_err());
        let wide = MAX_FLOW_ATTRS + 1;
        assert!(flow_attr_k(&[batch(wide as i32, vec![0.0; wide])]).is_err());
        let col: ArrayRef = Arc::new(Float64Array::from(vec![1.0]));
        let scalar = RecordBatch::try_from_iter([("attr_weights", col)]).unwrap();
        assert!(flow_attr_k(&[scalar]).is_err());
    }

    #[test]
    fn attr_rows_are_read_in_order_even_from_a_sliced_batch() {
        let b = batch(2, vec![1.0, 2.0, 3.0, 4.0, 5.0, 6.0]);
        let mut out = Vec::new();
        append_attr_weights(&b, 2, &mut out).unwrap();
        append_attr_weights(&b.slice(1, 1), 2, &mut out).unwrap();
        assert_eq!(out, [1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 3.0, 4.0]);
    }

    #[test]
    fn a_bad_attr_weight_is_refused_with_its_position() {
        for bad in [-1.0, f64::NAN, f64::INFINITY] {
            let e = append_attr_weights(&batch(2, vec![0.0, 1.0, 2.0, bad]), 2, &mut Vec::new())
                .unwrap_err();
            assert!(e.message().contains("row[1].attr_weights[1]"), "{e}");
        }
    }

    #[test]
    fn attrs_schema_only_appends_a_column() {
        let base = super::edges_flow_schema();
        let with = edges_flow_attrs_schema(66);
        assert_eq!(with.fields()[..4], base.fields()[..]);
        assert_eq!(with.field(4).name(), "attr_flows");
    }
}

#[cfg(test)]
mod dispatch_status_tests {
    use super::dispatch_to_status;
    use crate::server::regions::{DispatchError, Endpoint};

    /// #577: the Flight surface of the mixed-region rejection. Every
    /// coordinate-bearing action reaches it through
    /// `QueryContext::from_point` / `from_pair`, which hand the
    /// `DispatchError` back untouched — so this status and this wording
    /// are what a cross-region Flight request still gets. Byte-exact on
    /// purpose: the REST side answers 501 with different wording, and
    /// the two must not converge by accident.
    #[test]
    fn cross_region_rejection_wording_is_frozen_on_flight() {
        let status = dispatch_to_status(DispatchError::CrossRegion {
            src_region: "BE".to_string(),
            dst_region: "LU".to_string(),
        });
        assert_eq!(status.code(), tonic::Code::FailedPrecondition);
        assert_eq!(
            status.message(),
            "request spans regions BE \u{2192} LU; cross-region Flight not yet implemented (#336 follow-up)"
        );
    }

    /// The other dispatch failures keep their Flight codes: an
    /// unsnappable coordinate is NotFound, a bad profile is
    /// InvalidArgument, an empty coordinate list is InvalidArgument.
    #[test]
    fn other_dispatch_errors_keep_their_flight_codes() {
        let not_found = dispatch_to_status(DispatchError::NoRegion {
            endpoint: Endpoint::Source,
            lon: 0.0,
            lat: 0.0,
            mode: "car".to_string(),
            tried: vec!["BE".to_string()],
        });
        assert_eq!(not_found.code(), tonic::Code::NotFound);
        assert_eq!(
            not_found.message(),
            "No road found within snap distance for source (0, 0) mode=car"
        );

        let invalid = dispatch_to_status(DispatchError::InvalidMode {
            mode: "cra".to_string(),
            available: vec!["car".to_string()],
        });
        assert_eq!(invalid.code(), tonic::Code::InvalidArgument);
        assert_eq!(
            invalid.message(),
            "Invalid mode 'cra'. Available across loaded regions: car."
        );

        let empty = dispatch_to_status(DispatchError::Empty);
        assert_eq!(empty.code(), tonic::Code::InvalidArgument);
        assert_eq!(empty.message(), "no coordinates supplied to dispatcher");
    }
}

#[cfg(test)]
mod edges_batch_grouping_tests {
    use super::{compute_edges_flat, compute_edges_grouped};
    use crate::model::types::Mode;
    use crate::server::state::{LoadOptions, ServerState};
    use std::path::PathBuf;

    /// #438: equivalence oracle — the source-GROUPED edges path must produce
    /// the SAME result as the per-pair FLAT path: identical reachability and
    /// identical per-pair CCH distance (the optimised metric, #468). Equal-cost
    /// ties may pick a different (still-shortest) edge sequence — so byte-
    /// identity is asserted as a high rate, not 100%, and the summed row
    /// durations (post-unpack `node_weights` basis) are NOT asserted at all:
    /// equal-CCH-cost alternatives legitimately differ on them (#468).
    ///
    /// Skipped unless `BT_EDGES_CONTAINER` points at a Belgium `.butterfly`
    /// (the step4-7 CCH is large and not committed). Run with:
    /// ```text
    /// BT_EDGES_CONTAINER=/path/belgium.butterfly \
    ///   cargo test -p butterfly-route edges_grouped_matches_flat -- --nocapture
    /// ```
    #[test]
    fn edges_grouped_matches_flat() {
        let Some(path) = std::env::var("BT_EDGES_CONTAINER").ok().map(PathBuf::from) else {
            eprintln!(
                "skipping edges_grouped_matches_flat: set BT_EDGES_CONTAINER to a Belgium .butterfly"
            );
            return;
        };

        let state = ServerState::load_from_container_with_options(
            &path,
            Some(&["car".to_string()]),
            &LoadOptions {
                eager_verify: false,
                warmup_on_boot: false,
                lock_container: false,
            },
        )
        .expect("load container");
        let mode_idx = *state.mode_lookup.get("car").expect("car mode loaded");
        let mode = Mode(mode_idx);
        let mode_data = state.get_mode(mode);

        // Source-sharing workload: 60 sources × 25 nearby targets, plus a few
        // deliberate edge cases (source==target, a non-contiguous interleave).
        let mut rng_state: u64 = 0x9E3779B97F4A7C15;
        let mut next = || {
            rng_state ^= rng_state << 13;
            rng_state ^= rng_state >> 7;
            rng_state ^= rng_state << 17;
            rng_state
        };
        let unit = |r: u64| (r as f64) / (u64::MAX as f64);
        let mut pairs: Vec<[f64; 4]> = Vec::new();
        for _ in 0..60 {
            let slon = 2.6 + unit(next()) * 3.7;
            let slat = 49.6 + unit(next()) * 1.8;
            for _ in 0..25 {
                let dlon = (slon + (unit(next()) - 0.5) * 0.5).clamp(2.55, 6.40);
                let dlat = (slat + (unit(next()) - 0.5) * 0.5).clamp(49.50, 51.50);
                pairs.push([slon, slat, dlon, dlat]);
            }
            // source==target edge case for this source.
            pairs.push([slon, slat, slon, slat]);
        }

        for parallel in [false, true] {
            let flat = compute_edges_flat(&state, &mode_data, mode, &pairs, parallel);
            let grouped = compute_edges_grouped(&state, &mode_data, mode, &pairs, parallel);
            assert_eq!(flat.len(), pairs.len());
            assert_eq!(grouped.len(), pairs.len());

            let mut byte_identical = 0usize;
            for (f, g) in flat.iter().zip(grouped.iter()) {
                assert_eq!(
                    f.query_idx, g.query_idx,
                    "query_idx order (parallel={parallel})"
                );
                assert_eq!(
                    f.rows.is_empty(),
                    g.rows.is_empty(),
                    "reachability for query_idx {} (parallel={parallel})",
                    f.query_idx
                );
                // #468: assert on the OPTIMIZED metric (CCH distance), not the
                // post-unpack node_weights row sum — ties differ on the latter.
                assert_eq!(
                    f.cch_distance, g.cch_distance,
                    "CCH distance for query_idx {} (parallel={parallel})",
                    f.query_idx
                );
                let same = f.rows.len() == g.rows.len()
                    && f.rows.iter().zip(g.rows.iter()).all(|(a, b)| {
                        a.edge_seq == b.edge_seq
                            && a.osm_from == b.osm_from
                            && a.osm_to == b.osm_to
                            && a.dur_ms == b.dur_ms
                            && a.dist_m == b.dist_m
                    });
                if same {
                    byte_identical += 1;
                }
            }
            let rate = byte_identical as f64 / pairs.len() as f64;
            eprintln!(
                "edges_grouped_matches_flat parallel={parallel}: byte-identical {byte_identical}/{} ({:.2}%)",
                pairs.len(),
                rate * 100.0
            );
            // Reachability + CCH distance are exact (asserted above). Edge
            // sequences match for all but rare equal-cost ties.
            assert!(
                rate > 0.95,
                "byte-identity {:.2}% too low (parallel={parallel}) — ties should be rare",
                rate * 100.0
            );
        }
    }
}

/// #580: the per-pair driver. `route_batch` (bounded and unbounded) and
/// `edges_batch` used to carry a private copy of the phantom-seeded fast
/// path and the K=64 escalation — four copies of the first, three of the
/// second — and a divergence in any one of them meant two surfaces
/// answering differently for the same pair. They are now one
/// [`drive_pair`] shaped by a named [`PairPlan`]; these tests pin both the
/// single body and the two plans, so a re-divergence fails here.
#[cfg(test)]
mod pair_driver_tests {
    use super::{EDGES_PAIR_PLAN, route_pair_plan};

    /// The ENGINE half of this file — everything before the first test
    /// module. The scans below look for call sites in shipped code, and the
    /// tests themselves quote those call sites verbatim.
    fn engine_source() -> &'static str {
        engine_half(include_str!("flight.rs"))
    }

    /// Everything in a module before its first test module — the shipped
    /// half. Scanning the whole file would match the quoted call sites in
    /// the tests themselves.
    fn engine_half(src: &str) -> &str {
        match src.find("\n#[cfg(test)]\n") {
            Some(end) => &src[..end],
            None => src,
        }
    }

    /// The phantom tier (#502/#506/#509 seeded query + #605 same-edge
    /// recovery) exists EXACTLY ONCE in the whole engine, in
    /// `phantom::resolve_phantom_pair`. It is the reason `/route`,
    /// `route_batch` and `edges_batch` return the same route for the same
    /// pair; hand-copies of it are how they drifted apart before — #605 was a
    /// copy that had the seeded query but not the same-edge recovery, so a
    /// short pair whose two snaps shared an edge got a different, worse route
    /// on the batch surface. Read from the source, so the next copy fails
    /// here rather than in production traffic nobody diffs.
    #[test]
    fn one_phantom_tier_in_the_whole_engine() {
        for (name, src) in [
            ("flight.rs", engine_source()),
            ("route.rs", engine_half(include_str!("route.rs"))),
        ] {
            let calls = src.matches("query_seeded(").count();
            assert_eq!(
                calls, 0,
                "{name} must reach the phantom tier through \
                 phantom::resolve_phantom_pair, not its own query_seeded call; \
                 found {calls}"
            );
        }
        let phantom = engine_half(include_str!("phantom.rs"));
        assert_eq!(
            phantom.matches("query.query_seeded(").count(),
            1,
            "the seeded pair query lives in resolve_phantom_pair alone"
        );
        assert_eq!(
            phantom.matches("\npub fn direct_move(").count(),
            1,
            "the same-edge recovery lives in direct_move alone (#605)"
        );
    }

    /// Every per-pair surface enters through [`drive_pair`]. Read from the
    /// source: a surface that re-rolls snap → query → escalate privately
    /// would compile and pass every other test while silently answering
    /// differently from its siblings.
    #[test]
    fn every_pair_surface_goes_through_drive_pair() {
        let src = engine_source();
        for (name, sig) in [
            ("compute_route_pair", "\nfn compute_route_pair("),
            (
                "compute_route_distance_bounded",
                "\nfn compute_route_distance_bounded(",
            ),
            ("edges_for_pair", "\npub(crate) fn edges_for_pair("),
        ] {
            let at = src
                .find(sig)
                .unwrap_or_else(|| panic!("{name} present in flight.rs"));
            // The function body ends at the next top-level `}` on column 0.
            let body_end = at + src[at..].find("\n}\n").expect("function body closes");
            let body = &src[at..body_end];
            assert!(
                body.contains("drive_pair("),
                "{name} must route through drive_pair (#580), not a private copy"
            );
            assert!(
                !body.contains("query_seeded(") && !body.contains("p2p_with_kbest_fallback("),
                "{name} re-rolls a routing tier instead of using the shared driver"
            );
        }
    }

    /// The two plans differ ONLY where they are documented to. `route_batch`
    /// carries the fallback-rate counter and no K=1 shortcut; `edges_batch`
    /// carries the shortcut and no counter.
    #[test]
    fn the_two_plans_differ_only_where_documented() {
        let counter = std::sync::atomic::AtomicU64::new(0);
        let route = route_pair_plan(&counter);
        assert!(route.fallback_count.is_some(), "route_batch instruments");
        assert!(EDGES_PAIR_PLAN.fallback_count.is_none(), "edges does not");
        assert!(!route.k1_shortcut, "route_batch has no K=1 shortcut");
        const { assert!(EDGES_PAIR_PLAN.k1_shortcut, "edges_batch has one (#438)") };
    }

    /// #548 set the escalation cap to 400 on every surface so two of them
    /// could not disagree on whether a pair is routable at all. #601 brought
    /// `edges_batch` — the last surface outside that — in line. Pinned: a
    /// surface that reintroduces a private cap can report a pair unreachable
    /// that `/route` routes, on the same graph in the same process.
    #[test]
    fn every_surface_shares_one_escalation_cap() {
        let counter = std::sync::atomic::AtomicU64::new(0);
        assert_eq!(
            route_pair_plan(&counter).max_combos,
            super::super::snap_kbest::DEFAULT_MAX_FALLBACK_COMBOS
        );
        assert_eq!(
            EDGES_PAIR_PLAN.max_combos,
            super::super::snap_kbest::DEFAULT_MAX_FALLBACK_COMBOS,
            "edges_batch must not carry a narrower cap than /route (#601)"
        );
    }
}

#[cfg(test)]
mod route_batch_prune_tests {
    use super::{MatrixParams, RouteBatchParams, route_batch_schema, validate_matrix_params};
    use arrow::datatypes::DataType;

    /// #482: the route_batch schema gained a leading `pair_idx` column and
    /// made `duration_s` / `geometry_wkb` nullable (null in bounded mode).
    /// `distance_m` stays non-null. Column ORDER is load-bearing — the
    /// emit builders push in this exact order, and clients index by
    /// position.
    #[test]
    fn schema_has_pair_idx_and_nullable_duration_geometry() {
        let schema = route_batch_schema();
        let fields = schema.fields();
        assert_eq!(fields.len(), 8, "pair_idx prepended to the 7 prior cols");

        // pair_idx: FIRST, UInt32, non-null.
        let pair_idx = &fields[0];
        assert_eq!(pair_idx.name(), "pair_idx");
        assert_eq!(pair_idx.data_type(), &DataType::UInt32);
        assert!(!pair_idx.is_nullable(), "pair_idx must never be null");

        // Coords stay non-null Float64 in cols 1..=4.
        for (i, name) in [
            "origin_lon",
            "origin_lat",
            "destination_lon",
            "destination_lat",
        ]
        .iter()
        .enumerate()
        {
            let f = &fields[i + 1];
            assert_eq!(f.name(), name);
            assert_eq!(f.data_type(), &DataType::Float64);
            assert!(!f.is_nullable(), "{name} must stay non-null");
        }

        // duration_s: now NULLABLE Float32 (null in bounded mode).
        let dur = &fields[5];
        assert_eq!(dur.name(), "duration_s");
        assert_eq!(dur.data_type(), &DataType::Float32);
        assert!(dur.is_nullable(), "duration_s must be nullable (#482)");

        // distance_m: stays NON-null Float32.
        let dist = &fields[6];
        assert_eq!(dist.name(), "distance_m");
        assert_eq!(dist.data_type(), &DataType::Float32);
        assert!(!dist.is_nullable(), "distance_m stays non-null");

        // geometry_wkb: now NULLABLE Binary (null in bounded mode).
        let geom = &fields[7];
        assert_eq!(geom.name(), "geometry_wkb");
        assert_eq!(geom.data_type(), &DataType::Binary);
        assert!(geom.is_nullable(), "geometry_wkb must be nullable (#482)");
    }

    /// #482: `max_meters` defaults to `None` (unbounded) when absent, so
    /// every pre-existing caller keeps the old full-route behaviour.
    #[test]
    fn max_meters_defaults_to_none() {
        let json = r#"{"pairs":[[4.35,50.85,4.40,51.22]]}"#;
        let p: RouteBatchParams = serde_json::from_str(json).expect("parse without max_meters");
        assert!(p.max_meters.is_none());
        assert_eq!(p.pairs.len(), 1);
    }

    /// #482: `max_meters` parses when present.
    #[test]
    fn max_meters_parses_when_present() {
        let json = r#"{"pairs":[[4.35,50.85,4.40,51.22]],"max_meters":3000}"#;
        let p: RouteBatchParams = serde_json::from_str(json).expect("parse with max_meters");
        assert_eq!(p.max_meters, Some(3000.0));
    }

    /// #540: the Flight `matrix` action had no size ceiling at all — a
    /// request with millions of coordinates was accepted and started
    /// snapping. It is now refused before the first snap, and the refusal
    /// states the limit.
    #[test]
    fn matrix_params_over_the_endpoint_ceiling_are_refused() {
        use crate::server::types::MAX_MATRIX_ENDPOINTS;
        let coords = |n: usize| vec![[4.35f64, 50.85f64]; n];
        let params = |o: usize, d: usize| MatrixParams {
            origins: coords(o),
            destinations: coords(d),
            uncertainty: None,
            radius_km: None,
            max_minutes: None,
            sparse: false,
        };

        validate_matrix_params(&params(4, 4)).expect("an ordinary matrix is accepted");

        for (o, d) in [(MAX_MATRIX_ENDPOINTS + 1, 1), (1, MAX_MATRIX_ENDPOINTS + 1)] {
            let err = validate_matrix_params(&params(o, d))
                .expect_err("over the endpoint ceiling must be refused");
            assert_eq!(err.code(), tonic::Code::InvalidArgument);
            assert!(
                err.message().contains(&MAX_MATRIX_ENDPOINTS.to_string()),
                "the refusal must state the limit, got: {}",
                err.message()
            );
        }

        // Still empty-checked, and still coordinate-checked.
        assert_eq!(
            validate_matrix_params(&params(0, 1)).unwrap_err().code(),
            tonic::Code::InvalidArgument
        );
        let mut bad = params(2, 2);
        bad.destinations[1] = [4.35, 950.0];
        let err = validate_matrix_params(&bad).expect_err("an off-globe latitude is refused");
        assert!(
            err.message().contains("dest[1]"),
            "the refusal must name the offending coordinate, got: {}",
            err.message()
        );
    }

    /// #482: `deny_unknown_fields` — the ticket's core complaint is that
    /// today `max_km`, `prune_max_km`, `radius_km`, `zzz`, … are accepted
    /// with NO effect. They must now error instead of being ignored.
    #[test]
    fn unknown_fields_are_rejected() {
        for json in [
            r#"{"pairs":[[4.35,50.85,4.40,51.22]],"max_km":3}"#,
            r#"{"pairs":[[4.35,50.85,4.40,51.22]],"prune_max_km":3}"#,
            r#"{"pairs":[[4.35,50.85,4.40,51.22]],"radius_km":3}"#,
            r#"{"pairs":[[4.35,50.85,4.40,51.22]],"max_minutes":5}"#,
            r#"{"pairs":[[4.35,50.85,4.40,51.22]],"zzz":1}"#,
        ] {
            assert!(
                serde_json::from_str::<RouteBatchParams>(json).is_err(),
                "unknown-field params must be rejected, not silently ignored: {json}"
            );
        }
    }
}

/// #532: sparse matrix output — sentinel cells (radius-pruned, beyond a time
/// bound, or unreachable) are omitted entirely instead of being emitted as
/// `u32::MAX` rows. Full invariant battery for BOTH emit paths: the small-
/// matrix branch (whole grid, unbounded at emit) and the streamed tiled
/// branch (one source block, bound applied at emit). Every invariant the sparse
/// contract makes is pinned here so a regression breaks a named test.
///
/// #580: both paths are now the SAME `build_matrix_batch` body, shaped by the
/// two call-site helpers below (`emit_small` / `emit_tile`) — the cross-path
/// agreement tests therefore pin the two SHAPINGS, and the column contract
/// itself can no longer drift.
#[cfg(test)]
mod matrix_sparse_tests {
    use super::{build_matrix_batch, matrix_schema};
    use arrow::array::{Array, UInt32Array};
    use arrow::record_batch::RecordBatch;
    use std::sync::Arc;

    const MAX: u32 = u32::MAX;

    fn schema() -> Arc<arrow::datatypes::Schema> {
        Arc::new(matrix_schema())
    }

    // (source_idx, target_idx, duration_ms, distance_m) for every row.
    fn rows(b: &RecordBatch) -> Vec<(u32, u32, u32, u32)> {
        let c = |i: usize| b.column(i).as_any().downcast_ref::<UInt32Array>().unwrap();
        let (s, t, du, di) = (c(0), c(1), c(2), c(3));
        (0..b.num_rows())
            .map(|i| (s.value(i), t.value(i), du.value(i), di.value(i)))
            .collect()
    }

    /// The SMALL branch's call site, verbatim: the whole valid grid, no bound
    /// at emit (its `max_minutes` mask already ran over both channels), and an
    /// empty batch — never "nothing" — when sparse drops every cell.
    fn emit_small(
        m: &[u32],
        lat: Option<&[u32]>,
        vs: &[usize],
        vd: &[usize],
        mask: Option<&[Vec<u32>]>,
        sparse: bool,
    ) -> RecordBatch {
        build_matrix_batch(m, lat, vs, vd, MAX, mask, schema(), sparse)
            .unwrap()
            .unwrap_or_else(|| RecordBatch::new_empty(schema()))
    }

    /// The TILED branch's call site, verbatim: one source block, the time
    /// bound applied at emit, and `None` (stream nothing) when no cell
    /// survives.
    #[allow(clippy::too_many_arguments)]
    fn emit_tile(
        m: &[u32],
        lat: Option<&[u32]>,
        src: &[usize],
        dst: &[usize],
        threshold: u32,
        mask: Option<&[Vec<u32>]>,
        sparse: bool,
    ) -> Option<RecordBatch> {
        build_matrix_batch(m, lat, src, dst, threshold, mask, schema(), sparse).unwrap()
    }

    // ============================ small path ============================
    // The small branch's shaping (`emit_small`). Fixture: originals src {0,1} × dst {0,1,2}, so the
    // valid index vectors are contiguous here (index-preservation gets its own
    // non-contiguous fixture below). Row-major matrix[si*3 + di]:
    //   src0: [100, MAX, 300]     src1: [MAX, 200, 250]
    // mask: origin0 keeps {0,2}, origin1 keeps {1}. Surviving cells:
    //   (0,0)=100  (0,2)=300  (1,1)=200. (0,1) unreachable; (1,0)/(1,2) pruned.
    fn small_fixture() -> (Vec<u32>, Vec<usize>, Vec<usize>, Vec<Vec<u32>>) {
        (
            vec![100, MAX, 300, MAX, 200, 250],
            vec![0, 1],
            vec![0, 1, 2],
            vec![vec![0, 2], vec![1]],
        )
    }

    fn build_small(lat: Option<&[u32]>, mask: Option<&[Vec<u32>]>, sparse: bool) -> RecordBatch {
        let (m, vs, vd, _default_mask) = small_fixture();
        emit_small(&m, lat, &vs, &vd, mask, sparse)
    }

    /// I1 — dense emits the full valid grid (n_valid_src × n_valid_dst), with
    /// exactly the sentinel cells present as u32::MAX rows.
    #[test]
    fn small_dense_full_grid() {
        let (_, _, _, mask) = small_fixture();
        let b = build_small(None, Some(&mask), false);
        assert_eq!(b.num_rows(), 6);
        let sentinels = rows(&b).iter().filter(|r| r.2 == MAX).count();
        assert_eq!(sentinels, 3, "pruned + unreachable cells stay as sentinels");
    }

    /// I2 — sparse == dense minus sentinels: same surviving (src,tgt) set and
    /// identical durations. dur_ms = seconds × 1000.
    #[test]
    fn small_sparse_equals_dense_minus_sentinels() {
        let (_, _, _, mask) = small_fixture();
        let b = build_small(None, Some(&mask), true);
        let mut got: Vec<_> = rows(&b).iter().map(|r| (r.0, r.1, r.2)).collect();
        got.sort();
        assert_eq!(got, vec![(0, 0, 100_000), (0, 2, 300_000), (1, 1, 200_000)]);
    }

    /// I3 — sparse row count equals the number of non-sentinel dense cells,
    /// and NO surviving row carries a sentinel duration.
    #[test]
    fn small_sparse_count_and_no_sentinels() {
        let (_, _, _, mask) = small_fixture();
        let dense = build_small(None, Some(&mask), false);
        let sparse = build_small(None, Some(&mask), true);
        let dense_real = rows(&dense).iter().filter(|r| r.2 != MAX).count();
        assert_eq!(sparse.num_rows(), dense_real);
        assert!(rows(&sparse).iter().all(|r| r.2 != MAX));
    }

    /// I4 — the sparse predicate keys on DURATION only. With no lat matrix,
    /// every reachable row has distance_m = MAX yet must still be emitted;
    /// otherwise old containers without cch.lat would emit an empty matrix.
    #[test]
    fn small_sparse_keeps_reachable_with_unknown_distance() {
        let (_, _, _, mask) = small_fixture();
        let b = build_small(None, Some(&mask), true);
        assert_eq!(b.num_rows(), 3);
        assert!(
            rows(&b).iter().all(|r| r.3 == MAX),
            "distance unknown, row kept"
        );
    }

    /// I5 — when a lat matrix IS present, surviving rows carry its real
    /// distance and dense/sparse agree cell-for-cell on distance_m.
    #[test]
    fn small_distance_preserved_with_lat() {
        // lat aligned with the matrix: real distances on the reachable cells.
        let lat = vec![1100, MAX, 3300, MAX, 2200, 2500];
        let (_, _, _, mask) = small_fixture();
        let sparse = build_small(Some(&lat), Some(&mask), true);
        let mut got: Vec<_> = rows(&sparse).iter().map(|r| (r.0, r.1, r.3)).collect();
        got.sort();
        assert_eq!(got, vec![(0, 0, 1100), (0, 2, 3300), (1, 1, 2200)]);
    }

    /// I6 — with no radius mask, sparse drops ONLY genuinely unreachable cells
    /// (matrix == MAX). Every reachable cell survives.
    #[test]
    fn small_no_mask_drops_only_unreachable() {
        // matrix has exactly one MAX (unreachable) cell at (1,0).
        let sparse = build_small(None, None, true);
        // reachable cells: (0,0)=100 (0,1)=MAX? no — with no mask the matrix's
        // own MAX at index 1 (0,1) and index 3 (1,0) are the only sentinels.
        let got: std::collections::BTreeSet<_> = rows(&sparse).iter().map(|r| (r.0, r.1)).collect();
        let expect: std::collections::BTreeSet<_> =
            [(0, 0), (0, 2), (1, 1), (1, 2)].into_iter().collect();
        assert_eq!(got, expect, "only the two matrix-MAX cells are dropped");
        assert!(rows(&sparse).iter().all(|r| r.2 != MAX));
    }

    /// I7 — sparse over an all-sentinel input is a valid EMPTY batch (0 rows,
    /// correct schema), not an error.
    #[test]
    fn small_all_sentinels_empty_batch() {
        let m = vec![MAX; 6];
        let vs = vec![0usize, 1];
        let vd = vec![0usize, 1, 2];
        let b = emit_small(&m, None, &vs, &vd, None, true);
        assert_eq!(b.num_rows(), 0);
        assert_eq!(b.schema().as_ref(), &matrix_schema());
    }

    /// I8 — when nothing is a sentinel (no mask, all reachable), sparse is
    /// identical to dense: sparse is a pure subset that degenerates to dense.
    #[test]
    fn small_no_sentinels_sparse_equals_dense() {
        let m = vec![10, 20, 30, 40, 50, 60];
        let vs = vec![0usize, 1];
        let vd = vec![0usize, 1, 2];
        let dense = emit_small(&m, None, &vs, &vd, None, false);
        let sparse = emit_small(&m, None, &vs, &vd, None, true);
        assert_eq!(rows(&dense), rows(&sparse));
        assert_eq!(sparse.num_rows(), 6);
    }

    /// I9 — emitted source_idx/target_idx are the ORIGINAL input positions, not
    /// compacted tile offsets. Uses NON-CONTIGUOUS valid index vectors so a
    /// bug that emitted enumerate() positions would show up.
    #[test]
    fn small_original_indices_preserved() {
        // valid originals: src {2,5}, dst {1,4}. matrix 2×2 row-major.
        let m = vec![70, MAX, MAX, 90];
        let vs = vec![2usize, 5];
        let vd = vec![1usize, 4];
        let b = emit_small(&m, None, &vs, &vd, None, true);
        let mut got: Vec<_> = rows(&b).iter().map(|r| (r.0, r.1, r.2)).collect();
        got.sort();
        // (2,1)=70 and (5,4)=90 survive; the two MAX cells drop.
        assert_eq!(got, vec![(2, 1, 70_000), (5, 4, 90_000)]);
    }

    /// I10 — MatrixParams.sparse defaults to false and parses true.
    #[test]
    fn small_param_defaults_false() {
        let j = r#"{"origins":[[4.35,50.85]],"destinations":[[4.40,51.22]]}"#;
        assert!(
            !serde_json::from_str::<super::MatrixParams>(j)
                .unwrap()
                .sparse
        );
        let j2 = r#"{"origins":[[4.35,50.85]],"destinations":[[4.40,51.22]],"sparse":true}"#;
        assert!(
            serde_json::from_str::<super::MatrixParams>(j2)
                .unwrap()
                .sparse
        );
    }

    // ========================== streaming path ==========================
    // The tiled branch's shaping (`emit_tile`, returns Option). Fixture:
    // block_src_orig {0,3} (NON-contiguous) × valid_dst {1,2,4}. tile row-major
    // 2×3 in seconds:
    //   src0: [50, MAX, 300]      src3: [MAX, 120, 999]
    // threshold=500 (so 999 is beyond the bound). mask (indexed by orig src):
    //   [0]→{1,2,4}  [3]→{2,4}. Surviving: (0,1)=50 (0,4)=300 (3,2)=120.
    //   (0,2) unreachable; (3,1) pruned; (3,4) beyond bound.
    const TILE_THR: u32 = 500;
    fn tile_fixture() -> (Vec<u32>, Vec<usize>, Vec<usize>, Vec<Vec<u32>>) {
        (
            vec![50, MAX, 300, MAX, 120, 999],
            vec![0, 3],
            vec![1, 2, 4],
            vec![vec![1, 2, 4], vec![], vec![], vec![2, 4]],
        )
    }

    /// T1 — dense tile is the full block grid; distance_m is always MAX (the
    /// tiled path is duration-only) and it NEVER returns None.
    #[test]
    fn tile_dense_full_grid_distance_max() {
        let (m, src, dst, mask) = tile_fixture();
        let b = emit_tile(&m, None, &src, &dst, TILE_THR, Some(&mask), false)
            .expect("dense tile is never None");
        assert_eq!(b.num_rows(), 6);
        assert!(
            rows(&b).iter().all(|r| r.3 == MAX),
            "tile path emits no distance"
        );
        assert_eq!(rows(&b).iter().filter(|r| r.2 == MAX).count(), 3);
    }

    /// T2 — sparse tile == dense minus sentinels: surviving set + durations,
    /// no sentinel leaks, original (non-contiguous) src indices preserved.
    #[test]
    fn tile_sparse_equals_dense_minus_sentinels() {
        let (m, src, dst, mask) = tile_fixture();
        let b =
            emit_tile(&m, None, &src, &dst, TILE_THR, Some(&mask), true).expect("3 cells survive");
        let mut got: Vec<_> = rows(&b).iter().map(|r| (r.0, r.1, r.2)).collect();
        got.sort();
        assert_eq!(got, vec![(0, 1, 50_000), (0, 4, 300_000), (3, 2, 120_000)]);
        assert!(rows(&b).iter().all(|r| r.2 != MAX));
    }

    /// T3 — the time bound alone creates sentinels: with threshold raised above
    /// 999 and no mask, the (3,4)=999 cell that was dropped now survives.
    #[test]
    fn tile_threshold_bound_gates_cells() {
        let (m, src, dst, _mask) = tile_fixture();
        // Unbounded, no mask: every non-MAX matrix cell survives.
        let b = emit_tile(&m, None, &src, &dst, MAX, None, true).unwrap();
        let got: std::collections::BTreeSet<_> = rows(&b).iter().map(|r| (r.0, r.1)).collect();
        // matrix MAX only at (0,2) and (3,1); everything else (incl. 999) is in.
        let expect: std::collections::BTreeSet<_> =
            [(0, 1), (0, 4), (3, 2), (3, 4)].into_iter().collect();
        assert_eq!(got, expect);
        // Now bound at 500: (3,4)=999 drops back out.
        let b2 = emit_tile(&m, None, &src, &dst, 500, None, true).unwrap();
        assert!(rows(&b2).iter().all(|r| !(r.0 == 3 && r.1 == 4)));
    }

    /// T4 — the radius mask prunes independently of reachability: (3,1) has a
    /// real time (MAX in the fixture, but prove pruning with a reachable cell).
    #[test]
    fn tile_radius_mask_prunes_reachable() {
        // src {0} × dst {1,2}; both reachable, but mask allows only dst 2.
        let m = vec![40, 80];
        let b = emit_tile(&m, None, &[0], &[1, 2], MAX, Some(&[vec![2u32]]), true).unwrap();
        let got: Vec<_> = rows(&b).iter().map(|r| (r.0, r.1, r.2)).collect();
        assert_eq!(
            got,
            vec![(0, 2, 80_000)],
            "dst 1 pruned by radius despite being reachable"
        );
    }

    /// T5 — a sparse tile where every cell is a sentinel returns Ok(None) so
    /// the streamer skips an empty batch entirely.
    #[test]
    fn tile_sparse_all_sentinels_is_none() {
        let m = vec![MAX; 4];
        let none = emit_tile(&m, None, &[0, 1], &[0, 1], MAX, None, true);
        assert!(none.is_none(), "all-sentinel sparse tile must be None");
        // pruned-to-empty also yields None.
        let m2 = vec![10, 20];
        let none2 = emit_tile(&m2, None, &[0], &[0, 1], MAX, Some(&[vec![]]), true);
        assert!(none2.is_none(), "fully-pruned sparse tile must be None");
    }

    /// T6 — dense NEVER returns None, even when every cell is a sentinel: the
    /// dense contract is the full grid with u32::MAX rows.
    #[test]
    fn tile_dense_all_sentinels_is_some() {
        let m = vec![MAX; 4];
        let b =
            emit_tile(&m, None, &[0, 1], &[0, 1], MAX, None, false).expect("dense is always Some");
        assert_eq!(b.num_rows(), 4);
        assert!(rows(&b).iter().all(|r| r.2 == MAX && r.3 == MAX));
    }

    /// T7 — the two emit paths agree: for the SAME logical inputs, the small
    /// path and the tile path produce the same surviving (src,tgt,dur) set
    /// (tile has no distance, so compare duration only). Guards against the two
    /// copies of the predicate drifting apart.
    #[test]
    fn small_and_tile_agree_on_survivors() {
        // src {0,1} × dst {0,1,2}, reuse the small fixture's matrix + mask.
        let (m, vs, vd, mask) = small_fixture();
        let small = emit_small(&m, None, &vs, &vd, Some(&mask), true);
        let tile = emit_tile(&m, None, &vs, &vd, MAX, Some(&mask), true).unwrap();
        let key = |b: &RecordBatch| {
            let mut v: Vec<_> = rows(b).iter().map(|r| (r.0, r.1, r.2)).collect();
            v.sort();
            v
        };
        assert_eq!(
            key(&small),
            key(&tile),
            "both emit paths agree on survivors"
        );
    }

    /// #534: the streamed tile path emits the length-along-time distance in
    /// `distance_m` when a lat matrix is supplied — it must NOT emit a
    /// column-wide u32::MAX while durations are real. That mismatch (durations
    /// computed, distance_m silently MAX on 100% of rows) is exactly what large-
    /// request clients misread as unreachable and dropped whole tiles over.
    #[test]
    fn tile_emits_lat_as_distance_when_present() {
        // src {0} × dst {0,1}: both reachable; lat carries real metres.
        let time = vec![50u32, 100];
        let lat = vec![700u32, 1400];
        let b = emit_tile(&time, Some(&lat), &[0], &[0, 1], MAX, None, false).unwrap();
        let got: Vec<_> = rows(&b).iter().map(|r| (r.1, r.2, r.3)).collect();
        // (target, duration_ms, distance_m): duration = s×1000, distance = lat.
        assert_eq!(got, vec![(0, 50_000, 700), (1, 100_000, 1400)]);
        assert!(
            rows(&b).iter().all(|r| r.3 != MAX),
            "reachable cells must carry a real distance, never a silent MAX (#534)"
        );
    }

    /// #534 companion: WITHOUT a lat matrix (old container, no cch.lat) distance
    /// is legitimately u32::MAX — the fix must not fabricate a distance.
    #[test]
    fn tile_distance_max_without_lat() {
        let time = vec![50u32, 100];
        let b = emit_tile(&time, None, &[0], &[0, 1], MAX, None, false).unwrap();
        assert!(rows(&b).iter().all(|r| r.3 == MAX));
    }

    /// CROSS-PATH LOCK (#534): the small-matrix emit (`emit_small`) and
    /// the streamed tile emit (`emit_tile`) must produce
    /// BYTE-IDENTICAL rows — source, target, duration AND distance — for the
    /// same time+lat matrices. This is exactly the invariant #534 broke: the
    /// tile path hardcoded distance_m = u32::MAX while the small path emitted
    /// the real lat distance. Whenever either emit path is touched, this fails
    /// if they diverge on ANY column, distance included.
    #[test]
    fn small_and_tile_emit_agree_on_all_columns_incl_distance() {
        // src {0,1} × dst {0,1,2}; time + lat, one unreachable + no mask.
        let time = vec![100, MAX, 300, MAX, 200, 250];
        let lat = vec![1100, MAX, 3300, MAX, 2200, 2500];
        let vs = vec![0usize, 1];
        let vd = vec![0usize, 1, 2];
        for sparse in [false, true] {
            let small = emit_small(&time, Some(&lat), &vs, &vd, None, sparse);
            let tile = emit_tile(&time, Some(&lat), &vs, &vd, MAX, None, sparse).unwrap();
            let key = |b: &RecordBatch| {
                let mut v = rows(b);
                v.sort();
                v
            };
            assert_eq!(
                key(&small),
                key(&tile),
                "small and tile emit must agree on ALL columns (dur+dist), sparse={sparse} (#534)"
            );
            // and the distance really is the lat value, not a sentinel.
            assert!(
                rows(&tile).iter().any(|r| r.3 != MAX),
                "tile must emit real distances from lat"
            );
        }
    }

    /// #580 STRUCTURAL LOCK: the small branch and the tiled branch emit the
    /// IDENTICAL Arrow schema — same field count, names, data types and
    /// nullability, in the same order — and it is `matrix_schema()`. Before
    /// #580 this was a comment plus a values-only cross-path test; a builder
    /// that dropped or renamed a column on one path only would have shipped.
    /// Asserted for dense AND sparse, with and without a lat matrix, since
    /// those are the axes on which the two emits used to differ.
    #[test]
    fn small_and_tile_emit_identical_schema() {
        let time = vec![100, MAX, 300, MAX, 200, 250];
        let lat = vec![1100, MAX, 3300, MAX, 2200, 2500];
        let vs = vec![0usize, 1];
        let vd = vec![0usize, 1, 2];
        for sparse in [false, true] {
            for lat_opt in [None, Some(lat.as_slice())] {
                let small = emit_small(&time, lat_opt, &vs, &vd, None, sparse);
                let tile = emit_tile(&time, lat_opt, &vs, &vd, MAX, None, sparse)
                    .expect("cells survive in this fixture");
                assert_eq!(
                    small.schema(),
                    tile.schema(),
                    "small and tile must emit the same schema (sparse={sparse}, lat={})",
                    lat_opt.is_some()
                );
                assert_eq!(small.schema().as_ref(), &matrix_schema());
                assert_eq!(small.num_columns(), tile.num_columns());
                for (a, b) in small
                    .schema()
                    .fields()
                    .iter()
                    .zip(tile.schema().fields().iter())
                {
                    assert_eq!(
                        (a.name(), a.data_type(), a.is_nullable()),
                        (b.name(), b.data_type(), b.is_nullable())
                    );
                }
            }
        }
    }
}

/// #533/#532: NO streamed Flight do_get action (matrix, route_batch,
/// isochrone, edges_batch, transit_bulk) may terminate gRPC-OK with an
/// incomplete stream.
/// The shared `completed_flight_stream` appends a deterministic completeness
/// trailer when the producer signalled `done`, and a non-OK error when it did
/// not (panic / abort / early close). These tests drive the FlightData stream
/// end-to-end. `extra` is the per-action trailer suffix — `,"contract":"…"` for
/// matrix, `""` for edges_batch / transit_bulk / route_batch.
#[cfg(test)]
mod flight_completeness_tests {
    use super::{
        BatchStream, DO_GET_ACTIONS, MatrixPlan, ProducerEnd, completed_flight_stream,
        matrix_schema, spawn_stream_producer,
    };
    use arrow::array::{ArrayRef, UInt32Array};
    use arrow::record_batch::RecordBatch;
    use arrow_flight::FlightData;
    use futures::StreamExt;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    const DENSE: &str = ",\"contract\":\"dense\"";
    const SPARSE: &str = ",\"contract\":\"sparse\"";
    const NONE: &str = ""; // edges_batch / transit_bulk / route_batch

    fn batch(n: usize) -> RecordBatch {
        let col = || Arc::new(UInt32Array::from(vec![0u32; n])) as ArrayRef;
        RecordBatch::try_new(Arc::new(matrix_schema()), vec![col(), col(), col(), col()]).unwrap()
    }

    fn drive(
        batches: Vec<RecordBatch>,
        done: bool,
        extra: &'static str,
    ) -> Vec<std::result::Result<FlightData, tonic::Status>> {
        drive_with_plan(batches, done, extra, None)
    }

    fn drive_with_plan(
        batches: Vec<RecordBatch>,
        done: bool,
        extra: &'static str,
        plan: Option<Arc<super::PlanCell>>,
    ) -> Vec<std::result::Result<FlightData, tonic::Status>> {
        let bs: BatchStream =
            Box::pin(futures::stream::iter(batches).map(Ok::<RecordBatch, tonic::Status>));
        let stream = completed_flight_stream(
            "matrix",
            Arc::new(matrix_schema()),
            bs,
            Arc::new(AtomicBool::new(done)),
            extra,
            plan,
        );
        futures::executor::block_on(stream.collect())
    }

    fn trailer_meta(items: &[std::result::Result<FlightData, tonic::Status>]) -> String {
        let last = items.last().unwrap().as_ref().unwrap();
        String::from_utf8(last.app_metadata.to_vec()).unwrap()
    }

    /// A completed stream carries NO error and ends with a trailer whose
    /// app_metadata reports the exact row count and complete:true.
    #[test]
    fn complete_appends_trailer_with_row_count() {
        let items = drive(vec![batch(3), batch(2)], true, DENSE);
        assert!(
            items.iter().all(|i| i.is_ok()),
            "a complete stream must carry no error"
        );
        let meta = trailer_meta(&items);
        assert!(meta.contains("\"complete\":true"), "meta: {meta}");
        assert!(meta.contains("\"total_rows\":5"), "meta: {meta}");
        assert!(meta.contains("\"contract\":\"dense\""), "meta: {meta}");
    }

    /// #533: a truncated stream (producer never signalled done) ends with a
    /// non-OK Internal error — never a clean OK — and never emits a
    /// completeness trailer that a client could mistake for success. Holds for
    /// EVERY action (extra-agnostic).
    #[test]
    fn truncated_yields_non_ok_error() {
        for extra in [DENSE, SPARSE, NONE] {
            let items = drive(vec![batch(3)], false, extra);
            let err = items
                .last()
                .unwrap()
                .as_ref()
                .expect_err("truncated stream must end in an error");
            assert_eq!(err.code(), tonic::Code::Internal);
            assert!(
                err.message().contains("truncated"),
                "msg: {}",
                err.message()
            );
            // No "complete" trailer leaked among the OK items.
            assert!(
                items
                    .iter()
                    .filter_map(|i| i.as_ref().ok())
                    .all(|f| !String::from_utf8_lossy(&f.app_metadata).contains("complete")),
                "a truncated stream must not emit a completeness trailer"
            );
        }
    }

    /// #532: an empty-but-COMPLETE sparse response (nothing within radius) is
    /// distinguishable from a truncation — the trailer is present with
    /// total_rows:0, complete:true, whereas a truncation errors.
    #[test]
    fn sparse_empty_complete_is_not_truncation() {
        let items = drive(vec![], true, SPARSE);
        assert!(items.iter().all(|i| i.is_ok()));
        let meta = trailer_meta(&items);
        assert!(meta.contains("\"complete\":true"), "meta: {meta}");
        assert!(meta.contains("\"total_rows\":0"), "meta: {meta}");
        assert!(meta.contains("\"contract\":\"sparse\""), "meta: {meta}");
    }

    /// The trailer row count is the SUM across all emitted batches, so a
    /// client can cross-check it against the rows it actually decoded.
    #[test]
    fn trailer_row_count_sums_all_batches() {
        let items = drive(vec![batch(10), batch(1), batch(4)], true, SPARSE);
        assert!(trailer_meta(&items).contains("\"total_rows\":15"));
    }

    /// The non-matrix actions (edges_batch / transit_bulk / route_batch) carry
    /// the SAME completeness contract with NO `contract` field: a complete
    /// stream ends with `{complete:true,total_rows:N}` and nothing else.
    #[test]
    fn non_matrix_actions_trailer_has_no_contract() {
        let items = drive(vec![batch(7)], true, NONE);
        assert!(items.iter().all(|i| i.is_ok()));
        let meta = trailer_meta(&items);
        assert!(meta.contains("\"complete\":true"), "meta: {meta}");
        assert!(meta.contains("\"total_rows\":7"), "meta: {meta}");
        assert!(!meta.contains("contract"), "no contract field: {meta}");
        // #594: no plan cell (only the matrix action has one) → no plan key.
        assert!(!meta.contains("plan"), "no plan field: {meta}");
    }

    /// #594: the matrix trailer reports the plan the producer RECORDED, and
    /// the JSON stays parseable alongside the `contract` field. Tiles that
    /// disagree report `mixed` — the fold, not the last writer.
    #[test]
    fn trailer_reports_the_recorded_plan() {
        for (recorded, want) in [
            (vec![MatrixPlan::PhastFwd], "phast_fwd"),
            (vec![MatrixPlan::PhastRev], "phast_rev"),
            (vec![MatrixPlan::Bucket, MatrixPlan::Bucket], "bucket"),
            (vec![MatrixPlan::PhastFwd, MatrixPlan::Bucket], "mixed"),
        ] {
            let cell = Arc::new(super::PlanCell::default());
            for p in &recorded {
                cell.record(*p);
            }
            let items = drive_with_plan(vec![batch(3)], true, DENSE, Some(cell));
            let meta = trailer_meta(&items);
            let v: serde_json::Value = serde_json::from_str(&meta).expect("trailer is JSON");
            assert_eq!(v["plan"], want, "meta: {meta}");
            assert_eq!(v["contract"], "dense", "meta: {meta}");
            assert_eq!(v["total_rows"], 3, "meta: {meta}");
        }
    }

    /// #594: a plan cell nothing recorded into emits NO plan key — the client
    /// sees "not reported", never a fabricated default.
    #[test]
    fn trailer_omits_an_unrecorded_plan() {
        let items = drive_with_plan(
            vec![batch(1)],
            true,
            DENSE,
            Some(Arc::new(super::PlanCell::default())),
        );
        let meta = trailer_meta(&items);
        assert!(!meta.contains("plan"), "meta: {meta}");
    }

    /// Trailer JSON is well-formed for every action variant (parses back).
    #[test]
    fn trailer_is_valid_json() {
        for extra in [DENSE, SPARSE, NONE] {
            let items = drive(vec![batch(2)], true, extra);
            let meta = trailer_meta(&items);
            let v: serde_json::Value =
                serde_json::from_str(&meta).unwrap_or_else(|_| panic!("bad JSON: {meta}"));
            assert_eq!(v["complete"], true);
            assert_eq!(v["total_rows"], 2);
        }
    }

    /// #611: drive one producer end-to-end through the real helper and the
    /// real trailer, exactly as `do_get` does. Returns the trailer's
    /// app_metadata, or the refusal message.
    async fn drive_producer<F>(body: F) -> std::result::Result<String, String>
    where
        F: FnOnce(&super::BatchTx) -> ProducerEnd + Send + 'static,
    {
        let (tx, rx) =
            tokio::sync::mpsc::channel::<std::result::Result<RecordBatch, tonic::Status>>(8);
        let done = Arc::new(AtomicBool::new(false));
        spawn_stream_producer("test", tx, done.clone(), body);
        let bs: BatchStream = Box::pin(tokio_stream::wrappers::ReceiverStream::new(rx));
        let items: Vec<_> =
            completed_flight_stream("test", Arc::new(matrix_schema()), bs, done, NONE, None)
                .collect()
                .await;
        match items
            .last()
            .expect("the stream always ends with a trailer arm")
        {
            Ok(f) => Ok(String::from_utf8(f.app_metadata.to_vec()).unwrap()),
            Err(s) => Err(s.message().to_string()),
        }
    }

    /// #611: end-of-stream IMPLIES the completion flag is published.
    ///
    /// The producer runs on the blocking pool and the trailer is polled on a
    /// runtime worker: the flag is written and read from different threads,
    /// and the consumer reaches the trailer the instant the channel closes.
    /// `route_batch` used to close that channel BEFORE storing the flag (it
    /// passed its `Sender` by value into the producer body), so a loaded host
    /// let the worker read a stale `false` on 17-35 % of calls — every row
    /// emitted, every one of them refused.
    ///
    /// The helper's ordering makes that unrepresentable, so this passes
    /// deterministically. It also BITES: with the store moved back after the
    /// drop, it failed inside the first 10 of its 200 rounds on 3 runs out of
    /// 3. Two ingredients are load-bearing — the spinners (a runqueue with no
    /// idle CPU) and the burn inside the producer, which is what earns the
    /// producer thread the vruntime that gets it preempted by the very task
    /// its channel-close wakes. Drop either and the old order sails through.
    /// Never weaken this into a retry.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn completion_is_published_before_the_channel_closes() {
        // Deliberate contention: the race only shows when the producer thread
        // can be descheduled between closing the channel and publishing.
        let stop = Arc::new(AtomicBool::new(false));
        let spinners: Vec<_> = (0..64)
            .map(|_| {
                let stop = stop.clone();
                std::thread::spawn(move || {
                    let mut x = 0u64;
                    while !stop.load(Ordering::Relaxed) {
                        x = x.wrapping_mul(6364136223846793005).wrapping_add(1);
                        std::hint::black_box(x);
                    }
                })
            })
            .collect();

        for round in 0..200 {
            let meta = drive_producer(|tx| {
                // Burn like a real producer does: a thread that has just used
                // its slice is the one the scheduler preempts at the wake-up
                // its own channel-close triggers.
                let t0 = std::time::Instant::now();
                let mut x = 0u64;
                while t0.elapsed() < std::time::Duration::from_micros(500) {
                    x = x.wrapping_mul(6364136223846793005).wrapping_add(1);
                    std::hint::black_box(x);
                }
                tx.blocking_send(Ok(batch(3)))
                    .expect("consumer is alive in this test");
                ProducerEnd::Complete
            })
            .await
            .unwrap_or_else(|e| panic!("round {round}: complete producer refused: {e}"));
            assert!(meta.contains("\"complete\":true"), "round {round}: {meta}");
            assert!(meta.contains("\"total_rows\":3"), "round {round}: {meta}");
        }

        stop.store(true, Ordering::Relaxed);
        for s in spinners {
            s.join().unwrap();
        }
    }

    /// #611: a producer that stops early is still refused — the fix publishes
    /// the flag in time, it never publishes a flag the producer did not earn.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_incomplete_producer_is_still_refused() {
        for end in [ProducerEnd::ClientGone, ProducerEnd::Failed("test failure")] {
            let err = drive_producer(move |tx| {
                tx.blocking_send(Ok(batch(1))).unwrap();
                end
            })
            .await
            .expect_err("an incomplete producer must not get a completeness trailer");
            assert!(err.contains("truncated"), "msg: {err}");
        }
    }

    /// #611: a panicking producer is caught, logged, and leaves the stream
    /// refused — never a clean OK, and never an invisible failure. (The panic
    /// message on stderr during this test is the point.)
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_panicking_producer_is_refused() {
        let err = drive_producer(|tx| {
            tx.blocking_send(Ok(batch(2))).unwrap();
            panic!("producer blew up");
        })
        .await
        .expect_err("a panicking producer must not get a completeness trailer");
        assert!(err.contains("truncated"), "msg: {err}");
    }

    /// #611: the completion flag is set in exactly ONE place — inside
    /// [`spawn_stream_producer`], which drops the sender after it. A producer
    /// that hand-rolls its own `spawn_blocking` + store puts the ordering back
    /// in play (that IS the bug), so it must fail here.
    #[test]
    fn only_the_shared_helper_publishes_completion() {
        let all = include_str!("flight.rs");
        // Server code only — the test modules below build their own flags.
        let src = &all[..all
            .find("\n#[cfg(test)]\n")
            .expect("test modules follow the server")];
        let helper = src
            .find("fn spawn_stream_producer<F>(")
            .expect("the shared producer helper is present");
        let helper_end = helper
            + src[helper..]
                .find("\n// ====")
                .expect("the helper is followed by a section banner");

        for (at, _) in src.match_indices("store(true, Ordering::Release)") {
            assert!(
                at > helper && at < helper_end,
                "a completion flag is published outside spawn_stream_producer \
                 (byte {at}) — the sender may then close first (#611)"
            );
        }
        // And every streamed producer goes through it: one call site per
        // producer flag. (`done_all`, the banded chain's flag, is set by
        // `chain_bands` in the same task that polls the trailer — no channel
        // between writer and reader, so no ordering to get wrong.)
        assert_eq!(
            src.matches("spawn_stream_producer(").count(),
            src.matches("let done = Arc::new(AtomicBool::new(false))")
                .count(),
            "every producer completion flag must be published by the helper (#611)"
        );
    }

    /// #560: the do_get dispatch and [`DO_GET_ACTIONS`] are ONE table, and
    /// every arm encodes through `completed_flight_stream`. Both facts are
    /// read from the dispatch SOURCE, so adding an action (or hand-rolling
    /// `batches_to_flight_data` in one) fails here instead of silently
    /// shipping a stream that ends gRPC-OK when truncated — the exact
    /// regression `isochrone` carried.
    #[test]
    fn every_do_get_arm_is_listed_and_uses_completed_flight_stream() {
        let src = include_str!("flight.rs");
        let start = src
            .find("    async fn do_get(")
            .expect("do_get dispatch present in flight.rs");
        let end = start
            + src[start..]
                .find("    async fn get_flight_info(")
                .expect("do_get is followed by get_flight_info");
        let body = &src[start..end];

        // Every dispatch arm, in source order: a line `            "name" => {`.
        let arms: Vec<(&str, usize)> = body
            .match_indices("\n            \"")
            .filter_map(|(i, _)| {
                let rest = &body[i + 14..];
                let name_end = rest.find('"')?;
                let name = &rest[..name_end];
                rest[name_end + 1..]
                    .starts_with(" => {")
                    .then_some((name, i))
            })
            .collect();

        let names: Vec<&str> = arms.iter().map(|(n, _)| *n).collect();
        assert_eq!(
            names, DO_GET_ACTIONS,
            "do_get dispatch arms and DO_GET_ACTIONS must be the same table"
        );

        for (idx, (name, at)) in arms.iter().enumerate() {
            let arm_end = arms.get(idx + 1).map_or(body.len(), |(_, next)| *next);
            let arm = &body[*at..arm_end];
            assert!(
                arm.contains("completed_flight_stream("),
                "do_get arm '{name}' does not go through completed_flight_stream (#533/#560)"
            );
            assert!(
                !arm.contains("batches_to_flight_data("),
                "do_get arm '{name}' encodes with the raw batches_to_flight_data — no trailer"
            );
        }
    }
}

/// #613: `exclude` / `avoid_polygons` are honoured on BOTH isochrone
/// transports, through the ONE weight plan (#566) — and the snap mask
/// follows that same plan on both, which is the asymmetry #613 found
/// latent. These tests read the SERVER SOURCE, so a future edit that
/// re-forks either surface fails here rather than shipping two transports
/// that quietly answer different polygons.
#[cfg(test)]
mod isochrone_options_tests {
    use super::IsochroneParams;

    /// The body of `do_isochrone`, from its signature to the next section
    /// banner.
    fn do_isochrone_src() -> &'static str {
        let src = include_str!("flight.rs");
        let at = src
            .find("fn do_isochrone(")
            .expect("the isochrone action handler is present");
        let end = at
            + src[at..]
                .find("\n// ====")
                .expect("a section banner follows");
        &src[at..end]
    }

    /// #624: `origins` is the batch, `lon`/`lat` the batch of one — never
    /// both, never neither, never empty, never past the shared cap.
    #[test]
    fn the_action_takes_a_batch_of_origins_or_one_point() {
        let one: IsochroneParams =
            serde_json::from_str(r#"{"lon":4.35,"lat":50.85,"intervals":[600]}"#).unwrap();
        assert_eq!(one.origins().unwrap(), vec![[4.35, 50.85]]);
        let many: IsochroneParams = serde_json::from_str(
            r#"{"origins":[[4.35,50.85],[4.40,50.86]],"intervals":[300,600]}"#,
        )
        .unwrap();
        assert_eq!(many.origins().unwrap().len(), 2);
        for bad in [
            r#"{"origins":[[4.35,50.85]],"lon":4.35,"lat":50.85,"intervals":[600]}"#,
            r#"{"lon":4.35,"intervals":[600]}"#,
            r#"{"intervals":[600]}"#,
            r#"{"origins":[],"intervals":[600]}"#,
            r#"{"origins":[[4.35,95.0]],"intervals":[600]}"#,
        ] {
            let p: IsochroneParams = serde_json::from_str(bad).unwrap();
            assert!(p.origins().is_err(), "{bad} must be refused");
        }
        let too_many = format!(
            r#"{{"origins":{},"intervals":[600]}}"#,
            serde_json::to_string(&vec![
                [4.35f64, 50.85];
                super::super::isochrone_handler::MAX_BULK_ORIGINS + 1
            ])
            .unwrap()
        );
        let p: IsochroneParams = serde_json::from_str(&too_many).unwrap();
        assert!(p.origins().is_err(), "past the shared cap");
    }

    #[test]
    fn the_action_takes_exclude_and_avoid_polygons() {
        let p: IsochroneParams = serde_json::from_str(
            r#"{"lon":4.35,"lat":50.85,"intervals":[600],
                "exclude":"motorway,toll",
                "avoid_polygons":"[[[4.3,50.8],[4.4,50.8],[4.4,50.9]]]"}"#,
        )
        .expect("both options parse");
        assert_eq!(p.exclude.as_deref(), Some("motorway,toll"));
        assert!(p.avoid_polygons.is_some());
        // Absent stays absent: the default answer is not opted into.
        let plain: IsochroneParams =
            serde_json::from_str(r#"{"lon":4.35,"lat":50.85,"intervals":[600]}"#).unwrap();
        assert!(plain.exclude.is_none() && plain.avoid_polygons.is_none());
    }

    /// #548: adding two fields must not open the door to every other one.
    #[test]
    fn an_unknown_field_is_still_refused() {
        let e = match serde_json::from_str::<IsochroneParams>(
            r#"{"lon":4.35,"lat":50.85,"intervals":[600],"excludes":"motorway"}"#,
        ) {
            Ok(_) => panic!("a mistyped field must fail loud (#548)"),
            Err(e) => e,
        };
        assert!(
            e.to_string().contains("excludes"),
            "the refusal must name the field: {e}"
        );
    }

    /// The machine action resolves through `avoid::resolve_weights` and
    /// uses what it returns — the plan's mask AND the plan's weights.
    #[test]
    fn the_action_routes_through_the_shared_weight_plan() {
        let body = do_isochrone_src();
        assert!(
            body.contains("super::avoid::resolve_weights("),
            "the isochrone action must resolve its options through the shared plan (#566/#613)"
        );
        assert!(
            body.contains("snap_mask: Some(snap_mask)"),
            "the action must pass the PLAN's snap mask into the shared pipeline (#613)"
        );
        assert!(
            !body.contains("snap_mask: None"),
            "an unfiltered snap mask cannot honour an exclusion (#613)"
        );
        assert!(
            !body.contains("flats: None"),
            "the action must run on the plan's recustomized flats (#613)"
        );
        // Not a second plumbing: no mask is built here, the plan builds it.
        for forked in ["build_exclude_mask", "build_avoid_mask", "AvoidEntry"] {
            assert!(
                !body.contains(forked),
                "`{forked}` in the isochrone action means the plan was copied, not shared (#613)"
            );
        }
    }

    /// Every surface spells the recustomized flats the SAME way. Two
    /// constructions exist (REST single, Flight action — the REST bulk went
    /// in #624); if they ever disagree about which flat feeds which
    /// direction, one transport answers a different polygon under an
    /// exclusion and nothing says so.
    #[test]
    fn every_surface_spells_the_recustomized_flats_identically() {
        fn blocks(src: &str) -> Vec<String> {
            // Server code only — this test names the literal it looks for.
            let src = &src[..src.find("\n#[cfg(test)]\n").unwrap_or(src.len())];
            let mut out = Vec::new();
            for (at, _) in src.match_indices("IsochroneFlats {") {
                let rest = &src[at..];
                let end = rest.find("})").expect("a flats literal closes") + 1;
                out.push(rest[..end].split_whitespace().collect::<Vec<_>>().join(" "));
            }
            out
        }
        let mut all = blocks(include_str!("flight.rs"));
        all.extend(blocks(include_str!("isochrone_handler.rs")));
        assert_eq!(
            all.len(),
            2,
            "expected the two surfaces' flats literals, found {}: {all:?}",
            all.len()
        );
        assert!(
            all.windows(2).all(|w| w[0] == w[1]),
            "the surfaces spell the recustomized flats differently: {all:?}"
        );
    }

    /// #539: a cold exclusion recustomization is seconds to ~70 s, so it
    /// must never run on a runtime worker. Every call into `do_isochrone`
    /// is already on the blocking pool — the plain path through
    /// `off_runtime` (a `spawn_blocking`), the banded path through
    /// `chain_bands`, which starts each pass with `spawn_blocking`.
    #[test]
    fn the_action_is_only_ever_called_off_the_runtime() {
        let src = include_str!("flight.rs");
        let server = &src[..src
            .find("\n#[cfg(test)]\n")
            .expect("test modules follow the server")];
        let calls: Vec<&str> = server
            .match_indices("do_isochrone(")
            .map(|(at, _)| {
                let from = server[..at].rfind('\n').map_or(0, |n| n + 1);
                server[from..at].trim()
            })
            .filter(|prefix| *prefix != "fn")
            .collect();
        assert_eq!(calls.len(), 2, "call sites changed: {calls:?}");
        for c in &calls {
            assert!(
                // the plain path: spawn_blocking, awaited by do_get
                c.contains("off_runtime(move ||")
                    // the banded path: the BandRun closure, which chain_bands
                    // starts with spawn_blocking for every pass
                    || c.contains("Arc<BandRun> = Arc::new(move |m|")
                    // #655: the request-scoped pool wrapper, entered only
                    // from those two closures (the lines above it).
                    || c.contains("with_pool(&pool, ||"),
                "an isochrone call site left the blocking pool (#539): {c:?}"
            );
        }
    }
}
