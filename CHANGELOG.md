# Butterfly-OSM Ecosystem Changelog

All notable changes to the butterfly-osm ecosystem will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

For butterfly-dl's own changes, see [dl/CHANGELOG.md](./dl/CHANGELOG.md).
Deployments go by git commit, not by crate version: the crates are no longer
published, and `[Unreleased]` below holds everything since 2.0.0.

## [Unreleased]

### Removed
- `Dockerfile.tools`, its generator `scripts/gen-dockerfile-tools.sh` and the two CI steps that checked and built it. The shim was deprecated in #573 and kept for one release; build the tools image with `docker build --target tools .`. CI builds one image less.

### Added
- Flight `edges_flow`: optional input column `attr_weights` (`FixedSizeList<f64, k>`, k ≤ 128), k further weights per pair accumulated along the same path. The output gains `attr_flows` (`FixedSizeList<f64, k>`) and the summary `attr_weight_in` / `attr_weight_assigned`. It replaces one `group` per origin followed by a client-side Σ flow(origin, edge) × share(origin, attribute): same numbers, one row per edge instead of one per (origin, edge). A request without the column is served as before.
- `export-edges --nodes <out.parquet>`: the container's node table, `(id i64, lat f64, lon f64)` sorted by id, one row per OSM node id a route, `edges_batch` or `edges_flow` row can carry (every vertex of a per-edge OSM id chain, plus each edge's NBG endpoints), at the position the container itself holds. A consumer locates the router's edges with the graph's own coordinates instead of joining a separately extracted, differently dated OSM node table (where nodes deleted upstream or outside its region come back without a position). An id seen again at another position is counted and the first kept.

### Fixed
- serve: the REST startup lines name the address actually bound (`0.0.0.0:<port>`), logged after the bind succeeds; they said `127.0.0.1` while the server listened on every interface.
- profiles: `junction=roundabout` / `junction=circular` ways are one-way when they carry no `oneway` tag (OSM defines them as one-way), for every motor model that respects `oneway` (car, bus, motorcycle, scooter, truck; new model key `oneway.implied_oneway_junctions`). An explicit `oneway` value (`no`, `-1`, ...) still wins; foot and bike are unchanged. Belgium: 13,854 car-routable roundabout ways go from two-way to forward one-way, nothing else changes in the car way attributes. On a car-only Belgium build, a 200 × 200 matrix sample changes on 33.6 % of the cells, median +3 s (+0.1 %), max +23 s, none faster, none unreachable; routing a roundabout segment against its direction is now longer on 119 of 150 sampled segments (median +9 s / +60 m) instead of driving the wrong way.
- serve: memory admission that cannot be outrun by a burst (#661). The budget is checked against UNRECLAIMABLE memory (`RssAnon + VmLck`) instead of `VmRSS`, which counted the clean file pages of the mmapped container (refusals with real headroom, while anon growth went unseen); the RSS poller uses the same reading. Admission is bounded by a hard cap on heavy requests in flight (`BUTTERFLY_MAX_HEAVY`, default 8) on top of the byte estimate, and REST `/table` queues for a free slot (`BUTTERFLY_ADMISSION_WAIT_MS`, default 15 s; at most `BUTTERFLY_ADMISSION_QUEUE`, default 128, waiting) before `503` + `Retry-After`; a request that can never fit above the boot floor gets `413` with how to split or bound it. An avoid-polygon recustomization (a full weight set) is admitted the same way (`503` when busy, was unbounded). `/health` is outside the API concurrency limit, so a queue of heavy requests cannot starve the probes. New gauges: `butterfly_admission_{in_flight,waiting,reserved_bytes,budget_bytes,baseline_bytes}`, `butterfly_process_unreclaimable_bytes`, counter `butterfly_admission_refused_total{reason}`.
- deps: arrow, arrow-flight and parquet 58 -> 60.1.0. parquet 60 no longer depends on the `thrift` crate, which removes thrift 0.17.0 (RUSTSEC-2026-0435, unbounded allocation in the binary protocol `read_bytes`, fixed in 0.23.0) from the dependency tree. No API change.
- serve: an `edge_speeds.parquet` not stamped for the loaded graph is refused at boot instead of silently calibrating the fraction of edges whose OSM node pairs survive (measured: about a third of the directed edges instead of ~94 %). The table's KV stamp (`graph_<key>`, `gate=passed`) is compared with the identity file named by `BUTTERFLY_GRAPH_IDENTITY_FILE` (keys `BUTTERFLY_SPEEDS_STAMP_KEYS`, default `pbf_sha,lu_pbf_sha`); `/health` reports `speeds`, `speeds_detail`, `speeds_matched_fraction`; the post-deploy gate gains `speeds_stamp`. `BUTTERFLY_SPEEDS_STAMP_CHECK=off` skips the check.
- serve: memory bounds derived from the cgroup limit, not the host (#655). The rayon pool is sized by a scratch budget (`min(cores − 2, budget / largest per-lane state)`, `BUTTERFLY_SCRATCH_BUDGET_GB`, default 30 % of the RSS budget), the RSS budget defaults to 80 % of the cgroup limit, idle query scratch is evicted when over budget, the runtime's worker and blocking pools are bounded (`BUTTERFLY_TOKIO_WORKERS`, `BUTTERFLY_BLOCKING_THREADS`), and a matrix / isochrone batch / route batch / edges batch / edges_flow that cannot fit is refused — REST 413, or 503 + `Retry-After` while other heavy work runs; Flight `RESOURCE_EXHAUSTED` / `UNAVAILABLE` — instead of OOM-killing the process (a 1054² foot matrix on a 96-thread host allocated 94 lanes of scratch and killed a 64 GiB pod).
- **step1-ingest keeps one object per id, the newest version (#652).** The
  `osmium merge` of two extracts taken on different days carries every border
  object edited in between once per version; step1 sorted by id only, so both
  copies reached `nodes.sa` / `ways.raw` / `relations.raw`, the step1 lock let
  them through and step2 failed on `way_attrs not sorted: <id> follows <id>`
  (a duplicated node id would have broken the `nodes.sa` binary search
  silently). The three passes now sort by `(id, version, content)` and keep
  the last copy of each id; the traffic-signal set follows the surviving node
  version; the step1 lock refuses a non-strictly-increasing id in the three
  files. A single extract is unchanged. Unit test on a hand-encoded two-date
  PBF (a moved node that lost its signal, a way at v8 and v9, a restriction
  that changed).

### Changed
- **No more crates.io releases.** `butterfly-common` and `butterfly-dl` stay at
  2.0.0 there (June 2025; a final 2.0.1 carries this notice in its README);
  `butterfly-route` was never published. The toolkit is distributed from
  GitHub (tags, releases) and as container images; every crate carries
  `publish = false`.

### Added
- **`butterfly-gate` (#646)**: the post-deploy correctness gate as one static
  Rust binary (feature `gate`), replacing the Python gate step by step. Same
  CLI, same 36 checks, same output contract (`[PASS]/[FAIL]/[SKIP]` lines,
  `GATE: PASS|FAIL (s)`, exit code); the sampling checks draw the same
  points as the Python gate through a bit-exact port of CPython's
  `random.Random` (MT19937, `uniform`, `shuffle`, `sample`). Parity on a
  live server: 307 identical verdict lines, in a third of the wall time.
  CI builds it, checks its 36-gate registry and runs its offline unit
  tests. The deploy tooling runs it from the tools image; `bench/
  postdeploy_gate.py` and its unit tests are deleted.

### Added
- **Boot steps with their own cost (#641)**: with `--rss-checkpoints`, the
  mode, shared and exclude-flag loads emit one `RSS_STEP` line per structure
  (`dt_s`, `d_anon_kb`, `d_file_kb`), and the end of boot logs what the
  eager per-section CRC walks cost (`boot CRC verification cost`). First
  step of the boot-under-5-s epic (#640).

### Changed
- **`rust-toolchain.toml` pins 1.95.0**, the toolchain CI runs; a
  workstation's newer `stable` (1.99 deprecates `fetch_update`) no longer
  fails the workspace's deny(warnings) locally while CI is green.

### Fixed
- **REST compute off the runtime (#635)**: `/isochrone` (PHAST field, rayon
  contour, band passes), `/nearest` (k-best snap) and `/transit` (access
  CCH + RAPTOR + egress) now run their synchronous compute through
  `block_in_place`, like `/table` and `/catchment` already did. Under a
  saturated compute pool a rayon call waits for capacity; that wait no
  longer holds a tokio worker (the #539 rule).

### Added
- **Residency on `/metrics` (#636)**: `butterfly_route_process_rss_bytes`
  (+ `_anon_bytes`, `_file_bytes` — the file-backed part is the mmapped
  container's resident pages) and the cumulative
  `butterfly_route_process_major_faults` / `_minor_faults`, sampled on
  scrape. A rising major-fault count under load means the node is evicting
  served sections of the container.
- **`serve --lock-container` (#636)**: after boot, `mlock` every page of
  the container that the load did not release, so memory pressure on a
  shared node cannot evict the snap index, geometry or EBG and re-fault
  them from disk. The resident set becomes a floor;
  `butterfly_route_container_locked_bytes` says how much. The boot fails
  loudly when `RLIMIT_MEMLOCK` (or `CAP_IPC_LOCK`) does not allow it.

### 2026-10-06 — A national `edges_flow` run can no longer take the server down (#631)

On 2026-10-06 staging served 87 `edges_flow` exchanges of 2 000 000 pairs
(a national traffic assignment); the exchanges drifted from 51 s to 492 s as the
78 GB node ran out of memory, `/health` was not served for five minutes and
the liveness probe killed the engine (16 min of cold boot).

- `edges_flow` deposits each per-pair fallback path as it is routed (a rayon
  fold) instead of collecting every unpacked path first: peak memory is
  O(threads), not O(pairs).
- The pairs bound is **500 000 per exchange** (was 2 000 000); the refusal
  says to chunk. One heavy exchange runs at a time per process; a second one
  waits (logged).
- The rayon pool leaves two cores to the async runtime unless
  `RAYON_NUM_THREADS` is set, so an all-core job cannot starve `/health`.
- Gate `edges_flow_storm`: `/health` polled every second during a
  60 000-pair exchange must answer under 1 s; the bound is asserted.

### 2026-09-28 — STIB NeTEx-EPIP: the relocated multi-file publication is read in place; a missing feed fails the build (#628)

The national access point moved the STIB timetable from one 689 MB XML
(last dated 2025-05-11) to a zip refreshed daily — `stops.xml`, `common.xml`
and one `line-gr:stibmivb:<n>.xml` per line, 94 files, 1.3 GB of XML, 94 110
ServiceJourneys — and the old URL answered 404 for weeks while the build
went on without Brussels.

- `butterfly-dl`: a `[[netex_epip]]` URL ending in `.zip` lands at
  `transit/netex/<id>.zip`; a failed transit feed now fails the fetch
  (`--allow-missing-feeds` restores the old survivable exit).
- `netex_epip`: a zip is streamed part by part into ONE parse state
  (stops → common → lines); StopPlace / Quay centroids are read
  (WGS84) and a bare `<ScheduledStopPoint/>` takes its position from the
  assigned Quay or StopPlace, so the new shape resolves every stop
  without `<gml:pos>`. The single-file shape still loads.
- `transit::load_from_disk`: a configured feed that is neither on disk nor
  declared in `[[excluded_feeds]]` is an error
  (`BUTTERFLY_TRANSIT_ALLOW_MISSING=1` to override).
- Gate `transit_feeds`: when `/health` says transit is loaded, every
  declared Belgian operator is in the loaded set and none is missing.

### 2026-09-28 — Deploying without a speeds table: `/health.bands`, the gate skips by name what it has no input for

The fleet's per-edge speeds table and the reference trip sets were derived
from a licensed provider's data; that licence ended on 2026-09-28 and the
artefacts were retired with it. The engine already booted without
`edge_speeds.parquet` (clean base car, `uncertainty=bands` → 400); the gate
did not: its refs-dependent gates FAILED by name and every band probe
FAILED on the 400.

- `GET /health` gains `bands: bool` — `true` only when the staged speeds
  table carries best/worst columns. The plan is declared, not guessed.
- `bench/postdeploy_gate.py`: `bands`, `ground_truth_duration`,
  `ground_truth_distance` and `route_choice` print `[SKIP]` with the reason
  when `BUTTERFLY_REFS_DIR` is unset (`RefsRetired`); a set path that is not
  a directory is still a FAIL (`RefsUnavailable`, #589). Band probes (the
  bands gate, the Flight completeness band pass, the reference-trip routing)
  follow `/health.bands` — read once — and skip when it is `false`. An engine
  that does not report the field is taken as serving the bands, so an older
  engine's probes fail loudly rather than skip.
- `GET /route` gains `annotations=classes`: per route edge, the exclusion
  classes it carries (`toll`, `ferry`, `motorway`; the flags `exclude=` masks
  from). `gate_exclude_motorway` now asserts the exact invariant — the
  excluded route carries NO edge of the excluded class, and under
  `motorway,toll,ferry` none of the three — instead of inferring "motorway"
  from speed >= 100 km/h, a proxy that held only on the calibrated car (the
  base car annotates the N4 `trunk` at 120 km/h above 100 km/h too, and the
  ratio failed while the exclusion was exact). Two speed-proxy thresholds
  are gone from the table.
- Nothing else is loosened: every other gate runs and must PASS.

### 2026-09-17 — A batch is Flight, a single query is REST: the `isochrone` action takes a batch; REST `/transit/bulk` is gone (#624, #625)

The rule was implicit and violated twice: the Flight `isochrone` action took
ONE origin while REST carried `POST /isochrone/bulk`, and REST carried
`POST /transit/bulk` although Flight had `transit_bulk`. #625 measured what
the REST bulk cost: 44 007 origins at 5 and 10 minutes took 76 s through the
bulk path against 63 s through 44 007 single calls, because a one-threshold
bulk runs two full passes for two contours.

- Flight `isochrone` takes `origins: [[lon, lat], …]` (up to 10 000, the
  cap shared with the REST bulk) with several `intervals` / `intervals_m`,
  computed in ONE pass per origin, one rayon task per origin, through the
  very pipeline `GET /isochrone` runs. Rows are `(origin_idx, interval_s |
  interval_m, polygon_wkb)`, ordered by origin then contour; an origin that
  cannot be snapped yields NULL polygons for every contour — never a
  silent drop. The single `lon`/`lat` form is the batch of one and keeps
  its error contract. Gate `flight_isochrone_batch`: batch ≡ N single
  Flight calls ≡ REST `/isochrone` ≡ REST `/isochrone/bulk`, byte for
  byte, plus the NULL-row rule.
- REST `POST /transit/bulk` removed (`REMOVED_PATHS`; docs say so). Its
  batch is the Flight `transit_bulk` action.
- REST `POST /isochrone/bulk` removed the same way — its last consumer had
  already moved to single calls (gondola, 2026-09-17), so nothing was left
  on it. The 600 s / 256 MiB streaming tier of the Axum router went with it.

### 2026-09-16 — An isodistance is exact where its truth is defined: the field's shell, the latest cut time, length-proportional cuts (#620)

Two directed twins run every two-way segment, and an isodistance (length
along the TIME-shortest path) must decide, per physical segment, which side
each point is reached from — the faster arrival — and whether THAT side's
length is within budget. Measured before this change on the freshly built
Belgium+Luxembourg graph: served road points 18.7 km along their
time-shortest path for a 5 km query, 1453/1500 depart and 1481/1500 arrive
probes within budget. Three defects, found by tracing the engine's own
numbers (`BUTTERFLY_ISO_TRACE=lon,lat,radius_m` logs every entry near a
point: twin, weights, entries, fragment) rather than by inference from
`/table`:

1. **The twin that decides the cut was filtered away.** Both 2-channel
   PHAST surfaces returned only the states whose length was within budget.
   The twin that matters is the one entered FAST by a LONG road — its length
   past the budget, its time ahead of the other side — so the reach model
   never saw it and drew the other side whole. The seeded PHAST now hands
   over every label it wrote (`ScanLabels`): the nodes within the bound,
   exact, and the shell beyond it, exact whenever the node is entered before
   the bound (its last hierarchy arc costs at least its own weight). The
   depart bound is the latest CUT time over pass 1's labels — a partial edge
   is a shell node of the length gate — not the latest whole head; the
   arrive mirror applies the same bound to its full scan. The entries
   builder is a map over the labels; the predecessor scan is gone.
   Invariants: the shell is never below the unbounded truth and exact within
   the bound (random graphs); a twin entered after the last whole head but
   before the last cut is labelled; the flipped node keeps its exact
   `(2, 1010)` label past the budget.
2. **Arrive labels were normalised by the wrong shift** — metres subtracted
   from seconds, clamping the near-snap twins to 0 s.
3. **A partial polyline was cut at a share of its VERTEX COUNT.** Every
   reach model hands over a share of the edge's cost or length; vertices are
   dense on bends and sparse on straights. Traced: a 17-vertex 1 007 m edge
   cut at 0.596 (600 m, its two arrivals' meeting point) was served to its
   11th vertex, 664 m in; a 21-vertex edge cut at the 701 m budget was
   served 895 m in. Time isochrone frontiers took the same cut. Now
   equirectangular metres along the polyline.

**Speed.** Exactness asks for one thing: the twins that can contest a
drawn prefix must be labelled, so the depart field's bound is the latest
CONTESTING twin entry (`t_cut(s) − (len − x)·w_t(s')/len`; a one-way
segment adds nothing) rather than the latest whole head. Everything else
was kept at cost: both 2-channel surfaces hand the reach model the scan's
labels IN PLACE (`ScanLabels::get` by rank) — the states within budget are
the served field, the states entered within budget are entries, their
twins are read by rank, and a state whose length label is past
`budget + longest edge` is skipped on one compare; the arrive mirror needs
no bound and no second sweep. Carrying every label out and hashing it had
cost 1.6× at 5 km and 2.6× at 20 km on the way to this.

**What the truth is.** `/table` seeds every physical edge within
max(d_min + 20 m, 1.2 d_min) of a coordinate and reports the fastest, so
for a point on a junction or beside a parallel road it answers for a
DIFFERENT, longer road. The gate's isodistance truth now probes endpoints
AND midpoints of the served polylines and judges only the points `/nearest`
snaps unambiguously to that road — zero exceptions there; the ambiguous
share is reported, not judged, because its truth does not exist.
Two refinements found live on staging (#622): a candidate is the served road by
EDGE IDENTITY (`edge_length_m` of the nearest sample), not by position — a
junction's other edges are sampled at the very vertex our polyline starts
on; and a saturated list of 8 samples within the slack is ambiguous, since
the phantom ranks a junction's edges with its own role filter. Traced: the
served road exact at 721 s / 3 721 m, `/table` 720 s / 5 364 m via another
edge of the junction, confirmed by `/route` and the time isochrone.

### 2026-09-16 — The exclude masks clients use are warm before the server listens; the gate's avoid polygon sits under the scratch threshold (#615)

A cold `exclude=motorway` is a from-scratch customization of the whole
hierarchy: the mask seeds far more base edges than `SCRATCH_SEED_THRESHOLD`
(20 835 on Belgium+Luxembourg), so `recustomize_weights` takes the scratch
shape and pays step 8 twice — time and distance, concurrently — plus six flat
adjacencies. Measured: ~60 s on a 24-core build host and 287 s on the 10-core
Haswell that serves staging (204 s for `motorway,toll,ferry`). Until now that
cost landed on the FIRST request that asked — and on every deploy gate, whose
120 s client timeout therefore failed on a cold pod and passed on a warm one.
Same code, same data, same host; the only variable was whether someone had
asked before.

`?mode=car` already refused to listen before its uncertainty bands were built.
The exclude masks clients actually use get the same treatment:
`BUTTERFLY_WARM_EXCLUDES` (default `motorway;motorway,toll,ferry`, `off` for
dev iteration, a typo is a boot error) recustomizes them through the very
path a request takes — single flight, cache, insert — so the bytes a warm
request gets are, by construction, the bytes a cold one would have computed.
`/health` gains `exclude_warm`. Cost stated: ~1.5 GB of resident memory per
mask and two recustomizations more at boot, paid once by the operator
instead of once by a client.

Avoid polygons are open-ended and cannot be warmed. The gate's Flight==REST
isochrone check sent a 6 km square over eastern Brussels — 29 754 seeds, the
scratch shape, 210 s on staging, a timeout on every cold run. What that gate
proves is that both transports serve the same bytes for the same avoid
request; the shape choice and scratch==incremental equality are unit-tested
in the engine. It now sends a ~1 km square, incremental in seconds on any
host. The scratch cost itself — 712 s for a 6 km bike polygon on the build
host, twelve times car — is #615.

Measured after: first `exclude=motorway` after a restart answers in 10 ms
(was 60 s); the staging gate passes from cold in 299 s with `exclude_motorway`
at 0.7 s (was 291 s) and `isodistance_truth` at 13.9 s (was a timeout).

### 2026-09-16 — `/transit` says why it is unavailable: disabled by flag, or directory missing (#614)

Started with `--transit off`, `GET /transit` answered "transit subsystem is
not loaded (no transit/ directory)" while a populated `transit/` sat on the
volume next to the container. The message named the one cause that was not
the case. All four sites — two REST handlers, the region-scoped one and the
Flight action — now name the flag when the subsystem is disabled and the
directory when it is enabled but nothing loaded; `/health` gains a one-word
`transit` status (`loaded`, `not_loaded`, `disabled`) where `transit_feeds`
was null for the last two alike.

### 2026-09-16 — CI: the guard self-test must never touch the real repository; pull-request jobs could never pass the guard

`git -C "$dir"` only sets the working directory. git exports `GIT_DIR` into
every hook it runs from a linked worktree, so a push from a worktree ran
`scripts/test-check-upstream-clean.sh` through the pre-push hook and every
fixture command landed on the engine's main checkout: `core.bare=true`,
`main` deleted, `feature` and `lonely` created, two fixture commits on the
developer's branch. The self-test now unsets the `GIT_*` variables first,
refuses to continue unless the git dir it just created is the one it will act
on, and case 5 rebuilds the incident against a decoy repository. The hook
unsets the same variables before the CI steps.

Separately, since #592 the guard refuses success without a resolvable commit
range — right — but `actions/checkout` defaults to depth 1, so every
pull-request job found no `origin/main` and every PR's CI was red by
construction while pushes to main stayed green. The checkout fetches the full
history and the guard uses `origin/$GITHUB_BASE_REF` as the precise base.

### 2026-09-15 — The machine isochrone can exclude roads and avoid areas, and both transports answer the same bytes (#613)

`GET /isochrone` has honoured `exclude` and `avoid_polygons` all along, and
since #606 it honours them all the way down instead of only at the seeds. The
Flight `isochrone` action carried NEITHER field, so a caller on that transport
could not ask for a motorway-free, toll-free, ferry-free or area-avoiding
reachability zone at all. Nothing named the difference — the machine transport
was simply poorer. It did at least fail loud rather than answering a silently
complete polygon, because #548 made the action refuse unknown fields.

Found while replaying the #614 equality proof between the two transports: 978
wire-byte comparisons, zero differences, and one asymmetry the comparison could
not have caught because no request could reach it.

**One weight plan, not two.** Both options go through the plan unified in #566:
the same two parsers, the same avoid-over-exclude priority (the avoid
recustomization already folds the exclude flags into its own weights), the same
per-mode-and-mask cache, the same refusals. The action gained ten lines that ask
the plan for a mask and for flats; the plan is the same object `/route`,
`/table`, `/trip`, `/match` and both REST isochrone surfaces already use.

**The snap mask follows the same plan, which is the half that would have bitten
silently.** REST passed its plan's mask into the shared contour pipeline and the
machine action passed none. That was inert while no exclusion could exist on
that transport — measured across those 978 comparisons, not assumed — and it
stops being inert on the first request this change makes possible: an excluded
motorway would have been excluded from the weights and still offered to the
snap. One plan now decides both, so they cannot disagree.

`uncertainty=bands` with either option is refused in the same words and at the
same point in the order as REST: the bands are hidden best/worst car weight
sets and nothing recustomizes them to match one request's exclusion. A distance
threshold with either option was already refused by the shared core (#612) and
now gets that refusal on both transports.

**Cost and where it runs.** A cold recustomization is expensive by nature —
#606 measured and bounded the exclude masks — and it must never land on a tokio
worker (#539). It does not: every call into the action is already on the
blocking pool, `spawn_blocking` on the plain path and `chain_bands` starting
each band pass the same way. It is cached per mode and mask, so the second
caller pays nothing.

**Proof.** Same shape as #614's: the web surface's binary polygon
(`Accept: application/octet-stream`) against the machine action's `polygon_wkb`
column, on the same request. Car, depart, 900 s, Brussels:

| | REST | Flight | |
|---|---|---|---|
| no option | 1469 B | 1469 B | identical |
| `exclude=motorway` | 1501 B | 1501 B | identical, and different from the no-option answer |
| `avoid_polygons` | 1485 B | 1485 B | identical, and different from the no-option answer |

The "different from the no-option answer" column is not decoration: byte
equality between two transports that both ignored the option would pass just as
cleanly.

**The default answer did not move.** The 1800-case corpus — 30 origins × 3 modes
× both directions × five distance thresholds, two multi-contour sets and three
time thresholds, none of them carrying an exclusion — digests to `0f15369b`,
the same digest it has had since before #612. Adding an option moved nothing
that did not ask for it.

`gate_isochrone_transports_agree` locks this in the post-deploy gate, in the
shape `gate_route_batch_agrees_with_route` established for routes: two
transports, one request, asserted byte equality, plus the assertion that the
option actually moves the polygon. First run, on Belgium: 94 checks, 0 failures
over 54 paired requests — three origins, both directions, three option sets,
single and multi-contour, thresholds either side of the contour stage's
parallelism threshold, 18 symmetric refusals of a distance threshold, and each
option moving the polygon in 12/12, 12/12 and 10/12 cases. Five unit tests, four of them reading the
server source, fail if either surface is ever re-forked: the action must resolve
through `resolve_weights` and build no mask of its own, it must pass the plan's
mask and the plan's flats, the three surfaces must spell the recustomized flats
identically, and neither call site may run on the runtime.

### 2026-09-15 — The contour pipeline, which every isochrone shares, is 4.5x faster (#614)

Once #613 bounded the isodistance field, the field stopped being the cost. One
timer split in two said where it had gone instead: `stamp_time_us` was timing
two different jobs — projecting every polyline vertex to Mercator, `tan()` then
`ln()`, and the Bresenham rasterisation — and together they were 31 ms of a
46 ms polygon stage. Nothing here is specific to a distance threshold. The
polygon stage is shared by `/isochrone`, `/isochrone/bulk`, the Flight
`isochrone` action and the catchment hull, in both directions, so all of them
gain.

**Three changes, each proven on its own before the next was started.**

*Project and stamp in parallel, and stop computing four dead corners.* The
bounding-box fold accumulated six values and only the low corner was ever read;
the other four were four `min`/`max` per vertex, over a million vertices,
feeding nothing. Then both steps fan out over rayon. Below
`PARALLEL_STAMP_MIN_SEGMENTS` they stay sequential, because
`POST /isochrone/bulk` already runs one origin per worker and a bulk job's
parallelism belongs across origins rather than nested inside each one — and
because the two paths are bit-identical by construction, that constant is a
pure cost decision and can be retuned on measurements alone.

*Find the boundary starts a row at a time.* `find_all_boundary_starts` is
O(AREA) where the tracing it feeds is O(perimeter), and it asked
`map.get_cell()` up to four times per SET cell — a HashMap probe each. The
neighbour of a cell is a neighbouring BIT, so the four probes become four
shifts over a 64-cell row and the only lookups left are the four adjacent
tiles, per TILE. The per-cell priority chain (north, else west, else east, else
south) is preserved exactly, as masks. 3418 → 295 µs on a 59-tile field.

*Drop the per-point stamp pass.* Bresenham stamps both endpoint cells of every
window and the windows cover every point, so that pass could only re-set bits
already set. Worth ~15 % of the stamp and honestly below the noise floor of an
end-to-end measurement; kept because it is strictly less work for identical
output, in six lines.

**Why any of this is allowed to reorder work.** The pipeline's output is a
function of the SET of stamped bits and nothing else: #431 already sorted the
boundary starts precisely because HashMap iteration order is process-random,
and every morphology step reads only its input and writes a fresh map. So
per-worker maps merged by bit-OR, and starts emitted grouped by edge rather
than by cell, cannot change a served byte. Exact, not approximately equal.

**The pipeline** (Belgium, car, Brussels, 20 km, microseconds):

    before:  project 12663  stamp 19414  morph 265  boundary 13484  simplify 403  = 46.2 ms
    after:   project  2281  stamp  2587  morph 284  boundary  4664  simplify 405  = 10.2 ms

**Whole request**, against the pre-#614 baseline, interleaved min-of-9 on a
shared host at load 5.6:

| | before | after | |
|---|---|---|---|
| `time_s=1800` depart | 34.70 ms | **22.40 ms** | 1.55× |
| `distance_m=20000` depart | 122.74 ms | **87.61 ms** | 1.40× |
| `distance_m=10000` depart | 76.67 ms | **54.46 ms** | 1.41× |
| `distance_m=5000` depart | 20.67 ms | **14.39 ms** | 1.44× |
| `distance_m=1000` depart | 1.33 ms | **1.00 ms** | 1.33× |
| `distance_m=20000` arrive | 145.87 ms | **105.38 ms** | 1.38× |
| `time_s=1800` arrive | 54.48 ms | **46.64 ms** | 1.17× |

Arrive gains as much as depart, and time isochrones as much as distance ones.

**Geometry unchanged, three times over.** The 1800-case corpus — 30 origins ×
3 modes × both directions × five distance thresholds, two multi-contour sets
and three time thresholds — digests to `0f15369b` after each of the three
commits, 1800/1800 identical every time. That is the same digest the corpus had
before #612, so the chain is unbroken across this whole series of changes.

**Where the cost is now.** Nothing in the polygon stage dominates any more: the
ring TRACE (4.7 ms at 20 km) and the stamp (2.6 ms) are the two comparable
items, with projection just behind. The remaining large-threshold cost is the
`/isochrone` response itself and, on a distance threshold, the second field
pass — whose size is set by the answer's own slowest node (#613).


### 2026-09-15 — The isodistance field is bounded, and the answer is unchanged (#613)

#612 shipped the isodistance running its reachability field over the WHOLE
hierarchy — ~75 ms on Belgium at any threshold, against 0.7-6 ms for a time
isochrone of the same shape. It said so rather than hiding it, and left the two
exact escapes it had been given written up on the kernel. This is the first of
them, and the bound it needs turns out not to have to be guessed, iterated
towards, or read off a new weight set.

**Why the field could not be bounded.** The answer is length accumulated along
the TIME-shortest path, the metres `/route` and `/table` report for the same
pair — which is what makes the matrix an independent truth for the polygon.
Length is therefore a value the time search CARRIES, never one it may steer by:
skip the relaxations out of a node whose carried length is already over budget
and a node downstream is labelled from a slower parent, so its time is
over-estimated and its metres are the metres of a path the engine would never
drive.

**What survives that, and it is enough.** The corruption has exactly one shape.
Every node whose TRUE length-along-time is within budget keeps its EXACT label
under the gate — the lexicographic (time, then length) optimum is
prefix-optimal and length only grows along a path, so every node on such a
node's own optimal path is itself within budget and none of that path's arcs is
ever skipped. And the nodes the gated pass wrongly reports carry an
OVER-estimated time, never an under-estimated one, because every label it can
hold is the cost of a real path. So the largest time it reports bounds the time
of every admissible node, and a second, ordinary time-bounded pass at that
bound is exact for everything it settles and settles everything admissible.
Filter it on length and the result is the unbounded scan's, rank for rank and
label for label.

**Measured (Belgium, car, Brussels, warm, REST wall, interleaved min-of-9):**

| `distance_m` depart | before | after |
|---|---|---|
| 1000 | 79.7 ms | **1.35 ms** (59×) |
| 2000 | 81.0 ms | **3.40 ms** (24×) |
| 5000 | 95.1 ms | **20.7 ms** (4.6×) |
| 10000 | 129.2 ms | **76.2 ms** (1.7×) |
| 20000 | 153.9 ms | **120.7 ms** (1.3×) |

`POST /isochrone/bulk`, 30 origins at 2 km: **258 ms → 8.5 ms**, byte-identical
WKB stream. The Flight `isochrone` action gets the same ratios with
byte-identical Arrow rows — one pipeline, so REST and Flight cannot drift.

**What still costs, stated plainly.** The bound is set by the answer's own
slowest node: a 10 km isodistance from Brussels contains a point 3669 s away,
so the second pass must cover a 3669 s ball, and no time bound can be tighter.
The new `isodistance two-pass bound` log line prints that bound next to the
largest time the answer actually contains — they are equal or within 1-2 % at
every origin and budget measured, so pass 1's false inclusions cost nothing and
there is no headroom in tightening `T`. The remaining majority of the 20 km
case is the polygon stage, which is shared with time isochrones and scales with
what is drawn. Seen the other way round: `distance_m=20000` costs 121 ms where
`time_s=4498` — the field it is obliged to compute — costs 510 ms.

**Arrive is unchanged, deliberately.** The reverse field PULLs over every rank
because there is no reverse-UP adjacency to PUSH along, and a PULL cannot
propagate block activation, so a bound saves the `improve` calls and nothing
else; two passes there would pay the full scan twice. That is a property of
`direction=arrive`, not of the metric — an arrive TIME isochrone pays the same
full scan at any threshold. The fix is a reverse-UP adjacency, which would
speed up every arrive query and costs a new per-mode flat; out of scope here
and written up where the next reader will look.

**Proved two ways.** The served geometry is unchanged over a 1800-case corpus —
30 origins x 3 modes x both directions x five distance thresholds, two
multi-contour sets and three time thresholds — digested on the contour list
(threshold, `reachable_edges`, ring coordinates) before and after: 1800/1800
identical, corpus digest `0f15369b`. And the adversarial case is in the suite,
not just in the argument: a node whose time-shortest path is the LONG fast one,
so its length-along-time is over budget although a short slow path to it is
not. One test asserts the gated pass alone would serve it — a lock, so nobody
deletes the second pass as dead weight — and one asserts the two-pass excludes
it, plus 40 deterministic pseudo-random rank-structured graphs x 6 budgets x
multi-seed origins asserting the bounded field IS the unbounded one filtered.


### 2026-09-14 — Input we cannot honour is refused; isodistance is back, on the metric that makes it consistent (#612)

**Two things, and the first is a defect.** `GET /isochrone?…&metric=distance`
answered `200` with a polygon byte-identical to the one without the parameter,
and an invented `?pouet=42` answered `200` too. Axum's bare `Query` drops a key
the request type has no field for, so a caller who mistyped a parameter — or
used one from an older build — got a confident answer to a question it had not
asked. Every REST surface had it, not just the isochrone; the machine-facing
Flight params had the same hole closed in #548.

Every REST request type now denies unknown fields, and two extractors,
`types::ValidatedQuery` / `types::ValidatedJson`, render the refusal as
`ErrorResponse` — the one documented error shape (#576) — naming the offending
key and listing what the endpoint does accept. Affected: `/route`, `/nearest`,
`/isochrone`, `/transit`, `/height` (query parameters) and `/isochrone/bulk`,
`/trip`, `/match`, `/catchment`, `/transit/bulk` (JSON bodies). `/table`
already denied unknown fields (#415) but answered axum's plain-text 422; it now
answers the documented 400 body like everything else.

**Isodistance, rebuilt on length-along-time.** `/isochrone?distance_m=5000` and
`?contours_m=5000,10000` are back, and so is `intervals_m` on the Flight
`isochrone` action — single threshold and multi-contour, same one-simple-polygon
guarantee, depart and arrive. #373 removed the old one for a good reason: it was
the only endpoint running its reachability search on the separate
distance-shortest CCH, so it reported reachability along a different geometric
path from every other endpoint. That objection does not apply here. An
isodistance is now **the set of points reachable within X metres of road length
accumulated along the TIME-shortest path** — the same path every other surface
routes, and the same metres `/route` and `/table` already report for the same
pair (`cch_weights_len_along_time`, #371/#372). The distance-shortest hierarchy
is not used, and must not be.

Because the metres are the matrix's metres, the matrix is the polygon's exact
truth: `gate_isodistance_truth` runs `gate_isochrone_reach_truth`'s check with
`annotations=distance` and a threshold in metres, both directions — the served
network is inside the budget, nothing inside the budget is left outside the
polygon, the WKB is one simple CCW polygon containing the snapped origin, and
the contours nest and are labelled in metres, never seconds.

A distance threshold is refused, never silently answered on the wrong metric,
with `exclude` / `avoid_polygons` (those recustomize the time weights for the
one request; nothing recustomizes the length-along-time channel to match) and
on a dataset built before those weights existed.

**`/table?annotations=distance` was still answering out of the distance-shortest
CCH.** Found while wiring the truth check. #371 required `/table`'s `distance`
to be the length along the time-shortest path, and the fix landed gated on
`want_duration && want_distance` — so the one request shape that asks for
distance ALONE fell through to the legacy branch. Measured on Belgium,
Brussels→Antwerp: 44 991 m with `annotations=distance` against 53 246 m with
`duration,distance`, and 53 245 m from `/route`. A 16 % divergence on the same
pair, decided by whether the caller also wanted to know how long it takes.
`distance` means the length of the path the engine would drive; it cannot depend
on that. The 2-channel engine now runs whenever distance is asked for.

**Also:** the seeded PHAST's seed initialisation applies the same
(time, then length) tie-break as its relaxation — two phantom seeds can land on
one rank, and taking the later one only when strictly faster kept the LONGER of
two equal-time partials.

**Cost.** An isodistance runs its reachability field over the whole hierarchy —
~75 ms on Belgium, independent of the threshold — where a time isochrone bounds
its field and costs 3-6 ms. (Superseded by #613, above: the first of the two
escapes below is implemented and the depart field is bounded.) Length is a value the time search CARRIES, never one
it may steer by: gating the sweep on it would label boundary nodes from a slower
parent and report the length of a path the engine would never drive. Two exact
ways to bound it anyway are written up on
`range/phast_seeded.rs::run_phast_seeded_2ch_by_len`, along with the
optimisation that was tried and measured not to pay (saturating the length
channel: 68 ms either way — the primary channel's random access is the wall).


### 2026-09-07 — The cost the search minimises is no longer the duration we report (#610)

**One array was doing two jobs.** The contracted hierarchy's TIME channel was
both the thing the search minimises and the number handed to the caller. That
is sound while a mode expresses only time, and it stops being sound the moment
a mode wants a *preference* — a dislike of forest tracks, a toll aversion, a
comfort term. Such a term changes the answer twice: the route improves, and the
reported duration becomes a number the speed provider never measured. The
second effect is the dangerous one, because the level anchor is fitted on
exactly those durations: a per-class preference baked into time comes back as a
global constant compensating it, which is the pattern #608/#609 had just
removed.

**The separation, in two functions.** A mode now has a `CostModel`, and the
whole idea rides on `customization::bottom_up_search_cost` (the cost model
chooses the weights the hierarchy is contracted on) and
`customization::time_along_cost` (the provider's pure time folded through the
apexes that cost elected). Both production callers — the pipeline's step 8 and
the serve-boot recustomizer — come through them, so there is exactly one answer
to "what does this mode minimise" and exactly one place a preference could ever
enter.

**Nothing moves while nothing has a preference.** `CostModel::TimeIsCost` is
deliberately not "a preference of zero": it *borrows* the time weights instead
of copying them, so the bottom-up call is the pre-#610 call on the same slice,
and `time_along_cost` returns `None`, because the searched channel already IS
the duration. Materialising a copy would add an array to every mode, a flat
adjacency behind every query and a pass to every customization, all holding
numbers equal by construction — numbers that can therefore only ever diverge by
accident.

**Proven, not asserted.** Two Belgium instances, `main` and the branch, on one
container, one host:

| surface | corpus | result |
|---|---|---|
| REST `/route` (+ annotations, steps, alternatives, exclude, bands, close pairs), `/nearest`, `/table` (10² to 100², 1×N, N×1, bounded, radius, foot, bike), `/isochrone` (depart, arrive, multi-contour, three modes), `/trip` | 1 061 requests, 12 149 369 bytes | one digest, `89e5aec6…6807c`, on both |
| WKB isochrone, `/isochrone/bulk`, `/catchment` (road + convex), `/match`, banded `/table` and `/trip`, and Arrow Flight `matrix` / `route_batch` / `edges_batch` / `isochrone` with their #533 completeness trailers | 99 cases | one digest, `925ae3b0…940c`, on both |
| the boot recustomizer's own output, cold from an empty cache | 3 sections × 244 548 342 B | same key, same sha256 |
| the pipeline's step 8, both binaries on one unpacked step5/6/7 tree | `cch.w` + `cch.d` + `cch.lat`, 739 403 388 B | same sha256 each; the lock differs only in timestamp, wall time and output path |

Every corpus point is drawn from a pool pre-snapped through `/nearest`, so a
snap failure can never be mistaken for a difference; the first corpus was
rebuilt for exactly that reason.

Step 8's own progress lines are NOT a comparison, and the run that shows it is
the control: the same binary, run twice on the same inputs, converges in 9
passes once and 10 the next, with the first pass counting 107 742 638 updates
and then 103 603 955 — and writes byte-identical files both times. The update
count of a parallel triangle relaxation is a scheduling artefact; the fixed
point is what is deterministic, and the fixed point is what is compared here.

**And it cost nothing.** Cold car customization at boot 39.575 s → 39.595 s
(+0.05 %). Steady-state resident memory 24.78 GB → 24.79 GB (`RssAnon` 16.24 →
16.25), `VmHWM` identical at 27.27 GB. Query latency, interleaved call by call
between the two instances and taken as a minimum of five: `/route` p50 ×1.013,
`/isochrone` p50 ×0.959, `/table` from 10² to 400² between ×0.933 and ×1.078 —
scatter around 1 in both directions, geometric mean 0.989. That is the expected
answer, because the query engine is not touched by this change at all: no file
under `server/query`, `matrix/`, `range/` or the handlers differs, and
`server/state.rs` gains only doc comments.

Two things could NOT be measured on the host of the day, whose load average
swung between 10 and 80 on other people's work, and are recorded as unmeasured
rather than reported as numbers: absolute query latency (a 10×10 matrix that
should take ~20 ms took 64 ms on both instances), and step-8 wall time (the
same binary spans 93.3 s to 149.8 s across three runs, which swamps the 93.3 vs
103.0 seen between the two). The interleaved *ratios* survive the load; the
absolute figures do not.

**The guard is the point of the ticket.** `cost::verify_reported_time_is_pure_time`
states the invariant executably — *the duration we report is the pure time of
the path the search chose* — by re-expanding every CCH edge top-down through
the elected middles with a memo and summing PURE per-edge times. That is a
different shape from the bottom-up rank-order fold the customization uses, so
it is a check and not an echo. It has teeth, and the tests prove it rather than
claim it: a derivation that folds the cost into the reported channel is
rejected, naming the charged edge and why an anchor would swallow it; a channel
folded through a previous customization's middles (the #528 failure class) is
rejected too, naming the shortcut whose apex swung.

**Four things the ticket asked to settle, settled.** A fourth channel is needed
under a preference and none of it is materialised today; the isochrone keeps
minimising *time*, because a twenty-minute budget is a question about time and
because `cost > T` would stop nothing; the preference belongs in the mode
profile, never in the speed table the anchor is fitted on; and a request may
*pick* one of a small closed set of pre-customized preferences, never invent
one, because contraction does not distribute over the parameter.

Step 8 and the boot recustomizer both refuse a mode that declares a preference
rather than serve an artifact whose durations came from the cost — their
contracts have three channels and no place for the fourth. The artifact is
#593; #610 is the derivation and the invariant that guards it.

Cache tag stays v9: the derivation does not change, and the identical cached
sections are the proof. A bump would have cost every deploy a pass that
reproduces the bytes it already has. The cost model reaches the key the moment
it stops being zero.

### 2026-09-06 — The calibration was landing, then being subtracted away (#608, #609)

**Where a row dies is now counted, per road class.** The boot
recustomization reported one number, `matched`, and `matched` counts an edge
that FOUND a row — not an edge that ends up SERVING one. Between the two sit
four different deaths, and #608 was diagnosed only because someone probed the
served weights from outside. `landing_census` makes the engine say it itself
at every cold boot: inaccessible / no OSM id / no row / matched (via the OSM
segment chain or via the junction pair) / **floored** — a value found and
then thrown away by the free-flow floor, which nothing was counting — plus
the median observed ratio and the median served ratio per class. The level
anchor is a uniform multiplier applied afterwards, so it cannot change their
ratio: `served / observed` at 1.00 means that class is replicated.

**The alignment is not where the loss is.** Belgium, typical column, an
observed table keyed to the container being served: 2 833 039 car-accessible
directed edges on the network, **2 830 619 matched (99.91 %)**, 2 420 with no
row (0.09 %), **0** with no OSM id. Both re-keying paths work — 1 197 926
edges resolve through their OSM id chain, 1 632 693 through the junction
pair — and neither can distort a value: every multi-segment edge in Belgium
(1 602 834 of them) matches no segment pair at all and falls through to its
junction pair, and every single-segment edge matches its one pair whole, so
the segment-average never runs on a partial set. A table keyed to a
DIFFERENT container is a different problem, an operational one, and it shows
up in this same census as `no_row` — a missing row serves an edge at
free-flow, which is why a class can read far faster than its own labels
without a single line of engine code being wrong.

**The loss was the turn subtraction.** A door-to-door measurement already
contains the junction delay the engine charges separately as a turn penalty,
so #481 subtracts that charge before setting the link weight and floors the
result at legal free-flow. What it subtracted was the MEAN penalty over every
successor of the edge — a number no traversal ever pays: it averages in the
u-turn (turn + 20 s) and every branch a shortest path declines. It routinely
exceeded the whole measured slowdown, and the floor then discarded that
edge's measurement outright and served it at free-flow, unmeasured. Measured:
27 991 edges floored, 70 689 s of measurement dropped, concentrated exactly
where route time is spent — 20.3 % of motorway links, 21.8 % of trunk links,
8.1 % of trunk, 5.1 % of motorway against 0.14 % of residential — and those
classes served 5-16 % faster than the table said.

So the subtraction is bounded to the charge every traversal NECESSARILY pays:
the **cheapest allowed continuation**. Still zero fitted parameters (it is
read off the engine's own turn table), and also the better estimate of what
is actually charged, since a shortest path leaves an edge by its cheapest
turn unless a dearer one pays for itself. The independent measurement agrees
on the magnitude: turn cost is 0.5 % of route duration at the median
(`bench/route_choice.py`), not the tens of percent the mean removed from
short edges.

| | before | after |
|---|---|---|
| edges floored | 27 991 (0.99 %) | **247 (0.01 %)** |
| measurement discarded | 70 689 s | **442 s** |
| motorway served / observed | 1.065 | **1.044** |
| motorway_link | 1.125 | **1.013** |
| trunk | 1.054 | **0.966** |
| trunk_link | 1.116 | **0.989** |

The free-flow floor stays — a car does not beat its own legal limit — but it
is no longer silent: `land_observed_ratio` returns what it clamps and the
census prints it per class. On the classes now reading just under 1.00 the
residual is the integer-second quantisation of short links, and it errs slow,
which is the direction the product asks for.

**The level.** Replicating the measurement instead of discarding it makes the
engine slower, so the global level anchor that had been standing in for the
loss shrinks toward 1.0. The artifact ships 1.052; the anchor its own
like-for-like level implies goes **1.029 → 1.013** (and by the producer's
documented rule, which deliberately aims 3 % slow, 1.060 → 1.043). The
like-for-like duration median moves 1.022 → 1.039, i.e. onto that 3 % target
rather than past it, and distance p50 is unchanged at 1.001.

**One gate check moves with the anchor, and it is the anchor that has to
move.** `gate_motorway_speed_floor` asserts a 50 km/h implied mean on
Brussels→Antwerp — a physical invariant against a hierarchy collapse, not a
level target. Served at the anchor the artifact currently ships (fitted
against the OLD landing) the corridor comes back at 49.85 km/h and that one
check FAILS; served at the anchor the fixed landing implies, by the
producer's own derivation, it is 50.32 km/h and the whole post-deploy gate
passes with the like-for-like median at 1.030 — the intended 3 % slow, to
the digit. No threshold was touched. An anchor measured against one landing
is not valid for another, so refreshing the artifact's anchor belongs with
this change.

**Route choice does not degrade.** The #545 divergent share is 0.186 →
**0.181** on the same 414 pairs (ceiling 0.25, untouched) and route length
p50 1.000 → 0.999 — the shift lands on urban arterials, which were the
classes being floored (`secondary` 7 581 floored edges → 11, `tertiary`
7 349 → 6), so Brussels-internal pairs slow by 5 % while the coast set moves
1 %.

Cache tag v8 → v9: the derivation changes, and a stale HIT would serve the
old weights.

### 2026-09-06 — Two promises on `/route` that did not hold (#606)

**`exclude=motorway` was close to a no-op.** Measured on five inter-city pairs
it moved the returned duration by at most 0.9 % and the share of route length
on fast links by under one point; on a short motorway hop it came back
0.3 % **quicker** with the option on, which is impossible for a strict
subgraph. Two candidate causes had to be separated — the exclusion not
reaching the edges, or the classification not matching what the route
traverses. It was the first, and the classification is right: `exclude=motorway`
keys on `highway_class` 1-2, i.e. `motorway` and `motorway_link` in the car
model's own schema.

`recompute_edge_weight` seeded EVERY CCH edge with its build-time relaxed
weight and then took the minimum over triangles. For a base edge that is its
own arc's cost and is correct. For a SHORTCUT it is a floor no exclusion can
raise: a shortcut summarising a corridor through an excluded arc kept the
corridor's weight and, having "not changed", never enqueued its own
dependents, so the propagation died one level above the seeds. Long routes
ride high-level shortcuts almost exclusively — which is exactly why the effect
was largest on the shortest hop. `avoid_polygons` recustomizes through the
same function and had the same hole.

A shortcut owns no arc: it is defined as the best two-hop through a
lower-ranked apex, so it is now recomputed from infinity and the triangle scan
IS its definition. Correcting the floor makes far more edges move, so the FIFO
became a min-heap on LEVEL = min(rank(source), rank(target)); every triangle
leg runs through an apex ranked strictly below both endpoints, so popping in
level order settles every leg before the edge that reads it — one
recomputation per touched edge, and the same fixed point a from-scratch
bottom-up customization reaches.

Belgium, same host, same artifact, before → after:

| pair | Δ duration before | Δ duration after | route length ≥ 90 km/h, excluded, before → after |
|---|---|---|---|
| Bxl→Antwerp (E19) | +0.7 % | **+90.4 %** | 63.5 % → **0.9 %** |
| Bxl→Liège (E40) | +0.1 % | +126.8 % | 83.5 % → 4.7 % |
| Bxl→Ghent (E40) | +0.0 % | +81.9 % | 70.2 % → 1.4 % |
| Antwerp→Liège (E313) | +0.1 % | +123.4 % | 89.5 % → 1.4 % |
| Bxl→Charleroi (A54) | +0.9 % | +27.6 % | 55.7 % → 5.5 % |
| Mechelen→Antwerp, 24.8 km | **−0.3 %** | +68.0 % | 52.3 % → 0.4 % |

The residual few per cent is genuine non-motorway expressway — the N4 to
Arlon is tagged `trunk` at 120 km/h and is correctly not excluded.

**The honest price is latency, and it is now bounded rather than reported.**
Correcting the floor makes the recustomization do the work it always should
have done, and that work is not small. It moved BOTH options, not just the
motorway one — `avoid_polygons` recustomizes through the same function, so a
street-sized polygon went from 1.0 s to 17.7 s and `exclude=motorway` from
1.0 s to 228.1 s. Neither of the old numbers was a baseline worth keeping:
they are what a recustomization costs when it stops one level above its seeds.

Measured on Belgium (car, 20-core, both metrics concurrent, same host, same
artifact), with `BUTTERFLY_EXCLUDE_SHAPE` forcing each shape in turn:

| mask | seeded CCH arcs | before | incremental | from scratch |
|---|---|---|---|---|
| ~900 m avoid polygon over central Brussels | 938 | 1.0 s | **17.7 s** | 68.6 s |
| `exclude=motorway` | 20 835 | 1.0 s | 228.1 s | **59.1 s** |

So neither shape is right for both ends, and the engine now picks per mask.
The incremental walk is bounded by what the mask reaches; the from-scratch
shape is the pipeline's own step 8 — `bottom_up_customize` then
`triangle_relax_parallel`, the SAME two functions, so there is one triangle
relaxation in the engine and the serve path cannot drift from the build — and
costs the same whatever the mask is, because every core works. Its cost even
FALLS as the mask widens (59 s for the class mask against 69 s for the
polygon: a wider mask converges in fewer passes).

`SCRATCH_SEED_THRESHOLD` is derived from those two points, not fitted to them.
The incremental cost runs 0.011-0.019 s per seeded arc, so the shapes cross
between ~3 200 and ~6 300 seeds; the threshold takes the conservative end
(3 500) so that the incremental path's own worst case (~66 s) sits at the
from-scratch cost. **No mask can then cost more than about 70 s**, and the
common street-sized polygon still pays 17.7 s rather than 68.6 s.
`both_recustomization_shapes_agree` asserts the two shapes return identical
weights on the lattice, so the switch can only change the cost, never the
answer.

**What the 120 s `TimeoutLayer` actually does: nothing, here.** A cold
`exclude=motorway` request measured 228.1 s and returned **HTTP 200**, not a
408. `tokio::time::timeout` can only elapse when it is polled, and it cannot
be polled while the inner handler is blocked inside its own `poll` — a
synchronous computation in an axum handler runs to completion whatever the
layer says. That is not a reason to relax: it means the request budget cannot
be enforced from the outside, so it has to be met by the work itself, which is
what the switch does. Two further changes make the cold path behave:

* `/route` deliberately has no `spawn_blocking` ("route computation is fast,
  <10 ms typical"). The cold recustomization now runs through
  `avoid::off_runtime` (`block_in_place`), which does not shorten it but hands
  the worker's other tasks to a sibling thread, so the rest of the server
  stays responsive while it runs (#539).
* Identical cold requests collapse. The exclude cache used to document
  duplicate concurrent computation as "benign racy semantics" — true at 1 s,
  false at a minute, and the realistic burst is the SAME mask arriving twice
  because a client gave up and retried. Both caches now single-flight on their
  own key: the first caller computes, the rest wait on its result.

**Precomputing the class masks at boot was measured and rejected.** They are a
closed set — seven non-empty combinations of toll/ferry/motorway — but each
weight set is ~1.5 GB resident (measured as the server's RSS step, not the
"5-8 GB" the cache comment used to guess) and costs ~60 s to build. Warming
all seven would add ~10 GB and ~7 minutes of boot **per mode**, i.e. ~31 GB
and ~21 minutes for car+bike+foot, on every deploy, for an option most traffic
never touches. Paying it once per `(mode, mask)` on first use, single-flighted,
is the better trade; an operator who needs first-call latency can warm the
masks deliberately.

**`annotations=nodes` returned internal graph ids.** The parameter is part of
the OSRM-parity set (P4) and OSRM's `nodes` annotation is OSM node ids;
`docs/api.md` never said otherwise, and the README contrasts it with
`edges_batch`'s "unnested OSM node ids" as if the two named the same thing. It
served the engine's EBG node ids, which are meaningless outside the process
and change on every artifact rebuild — which is why the investigation above
had to attribute road class through link speeds instead. It is a genuine
mismatch on a documented output, not a documentation error, so `nodes` now
returns **OSM node ids** (`i64`), in order of travel, one per OSM node the
route passes through. It is geometry-shaped, not per-edge like `duration` /
`distance` / `speed` — the same shape OSRM gives it — and `docs/api.md` now
says so.

**Guards.** `route/tests/synthetic_topology.rs` pins the mechanism with no
artifact: a lattice with a fast corridor row and a slow street grid, an
independent Dijkstra over the corridor-free graph as the truth, every routable
source × a spread of targets. Before the fix the exclusion returned 201 s
where the corridor-free shortest path costs 330 s and the served route still
ran down the corridor. `bench/postdeploy_gate.py` gains `gate_exclude_motorway`
over real geography: a restriction is never faster, the mask is monotone,
`/route` ≡ `/table` under the same mask (all three exact, no constants), and
the motorway corridor is actually left.

### 2026-09-06 — The batch route and `/route` answered short pairs differently (#605)

`/route` computed the same-physical-edge direct move and offered it against the
seeded query; Flight's per-pair driver ran the seeded query alone. That query
cannot see a move inside one edge — at the shared seed rank the two pure
phantom labels dominate every via-network label, and its pure-meet guard then
rejects the only meet there (the guard has to stay: a pure meet can also encode
an invalid BACKWARD same-edge move). So a short pair whose two snaps share an
edge came back from `route_batch` as a loop around the block, several minutes
slower than the same request on `/route`. Silent, and short pairs are common in
batch workloads.

**Measured on Belgium, 1 080 short pairs across car/foot/bike: 52 disagreed on
duration AND distance before, 0 after.** Post-deploy gate on the same instance:
30 disagreeing pairs → GATE FAIL before, 0/420 → GATE PASS after, with the
ground-truth duration p50 unchanged at 1.022.

The phantom tier now lives ONCE, in `phantom::resolve_phantom_pair` — seeded
query plus `direct_move`, cheapest wins — and `/route`, `route_batch`,
`edges_batch` and the band durations all enter through it. It replaced three
hand-copies of the direct move (`route_handler`, `band_p2p_duration`, and none
at all on Flight).

The served geometry of a direct move is now the sub-arc of the edge between the
two projections, interpolated from the fractions. It used to be the two SNAP
points, and the snap index answers with the nearest stored SAMPLE of an edge:
two query points metres apart routinely share one, which drew a zero-length
line under a 25 m distance. Every direct pair now draws its billed distance
within 0.3 % (measured, 65 pairs). `/route` also honours
`Accept: application/gpx+xml` on a direct move; it returned JSON regardless
before.

**Cost** (`route_batch`, 20 000 pairs, min of 9, same host):

| batch shape | before | after |
|---|---|---|
| realistic mixed (10 % short) | 6243 ms | 6251 ms |
| synthetic, every pair 20-300 m | 395 ms | 426 ms (+8 %, ~1.5 µs/pair) |

A build carrying all the plumbing but with the recovery disabled measures
398 ms on the synthetic shape, i.e. the per-pair seed scan costs nothing and
the price is paid only by the pairs the recovery actually rescues. Stated
rather than absorbed: the realistic batch is unchanged.

**Assertions, not measurements.** `synthetic_topology.rs` proves on its own
contracted lattice that the move is recovered at `(f_dst - f_src)·w`, that the
seeded query alone cannot find it (so the test cannot pass for the wrong
reason), that a destination behind the origin is the twin's move and never
0 s, and that the drawn road measures the billed distance.
`gate_route_batch_agrees_with_route` drives 140 short pairs per mode through
both surfaces and requires equal duration and distance at half-second / metre
resolution — and FAILS if the sample stops containing pairs that snap both ends
to one edge. A source-shape test pins that no file outside `phantom.rs` calls
`query_seeded` at all.

### 2026-09-04 — Three surfaces that disagreed, settled on measurements (#601 #602 #604)

Three tickets were left open earlier today because each needed a number only a
real graph can give. All three are now measured on Belgium and closed. Two
further defects turned up while measuring — one in the radius filter, one in
the radius compute bound — and are fixed here too.

**#601 — `edges_batch` capped the K-best escalation at 16 where every other
surface uses 400.** Raised to the shared value. The trade the ticket asked to
price turned out not to exist: `build_role_masks` admits a SOURCE candidate
only if it can reach the largest SCC and a DESTINATION candidate only if it is
reachable from it, so any combination of two non-empty candidate lists is
connected and the first one tried succeeds; a pair with an empty list on either
side returns before the loop. Measured before raising it — 41 400 random pairs
(inland, across the sea, and outside the extract) and a 241 827-point 500 m
lattice covering the whole extract: **zero** pairs where `edges_batch` and
`/route` disagreed, and **zero** points that snap to a road within 5 km yet are
unreachable (3 interior lattice cells were unreachable; none snapped). Batch
timings were unchanged either side of the change. The pin test now asserts the
two caps are EQUAL.

**#602 — `radius_km` on REST `/table` filtered the output, not the work.** The
bound-and-rescue is ported from the Flight matrix action, and both surfaces now
share one body for the mask (`build_radius_mask`), the compute bound
(`radius_compute_cap_s`) and the rescue (`rescue_radius_cut_cells`). Measured
on Belgium, interleaved min-of-7:

| shape | before | after |
|---|---|---|
| car 60×220, r=20 km | 1.00× | **1.31×** |
| car 200×200, r=15 km | 1.02× | **1.54×** |
| car 400×400, r=10 km | 1.03× | **2.39×** |
| foot 400×400, r=10 km | 1.02× | 0.98× |

Exactness proven against the unpruned result on the real graph, not a lattice:
a new `radius_exactness` gate runs the same pair set with and without a radius,
car and foot, and asserts every kept cell identical (duration AND distance)
with nothing inside the radius lost. 0 mismatches, 0 lost, at every shape.

**#604 — Flight `route_batch` clipped duration at the snapped endpoints but
reported distance and geometry for the whole first and last edges.** `/route`
clips all four. `clip_route_ends` is now one body called by both. Measured
disagreement before, `route_batch` minus `/route` distance, median over 120
pairs per bucket: car short **+101 m**, car medium +119 m, car long +207 m;
foot +219/+178/+198 m; bike +240/+185 m. After: **0.0 m** median and maximum in
every bucket except 5 pairs out of 1 080 where the two surfaces pick a
different route entirely (duration differs with the distance — `/route` has the
#510 ALT-label tier that `phantom_pair` does not; a separate matter). The
`max_meters` prune moved with it by construction: it compares against the same
`build_route_distance`.

**Found while measuring #602: the radius filter's longitude band dropped
in-radius pairs.** The band is a pre-filter in front of the exact haversine
check, and it was NARROWER than the check it guards — 111.32 km/deg is the
equatorial degree while the check uses the mean radius (111.195), and a
great-circle path spans more longitude than the parallel arc suggests. A pair
19 988.8 m apart was excluded from a 20 km radius because its 0.285678° of
longitude just exceeded the 0.285597° band. `lon_half_width_deg` now derives
the band from the haversine identity itself, off the same earth radius, always
an over-estimate; a randomised test sweeps latitudes and radii and asserts the
band and the exact check never disagree.

**Found while measuring #602: the compute bound is car-calibrated, and off-car
it cost 5×.** 180 s/km is a 1.8× detour at 36 km/h. Ten kilometres on foot is
over two hours of walking against a 45-minute cap, so the bound cut essentially
every in-radius cell and the rescue then ran one single-source sweep per
source. Measured on the Flight matrix, which has carried this since #538:
foot 400×400 with `radius_km=10` took **7 794 ms against 1 551 ms unpruned
(0.20×)**; car was 2.45× faster. The answers were right throughout; only the
cost was wrong. Rather than calibrate a speed per mode — a constant that would
be wrong again for the next profile — the rescue now notices: once more than a
quarter of the active sources need a rescue run, one batched re-sweep under the
caller's own bound replaces the per-source ones. Identical answer either way;
the bailout bounds cost, never accuracy. Foot is back to 0.95–0.98× on both
surfaces, car keeps 2.36–2.39×.

**#544's reach tolerance, measured and moved.** #544 fixed the arrive field but
deliberately left `reach_out_tol` at 0.95 T, because the knob is shared with
the depart direction and with the crumb filter's separate budget and nobody had
measured the real-data residual. Measured now, car, T = 600 s, 1 500 sampled
road points more than 150 m outside the polygon per direction:

- **arrive** — earliest reachable far point **1.0217 T**. Nothing outside the
  polygon is reachable within T at all: 0/1500 at every tolerance up to 1.00 T.
- **depart** — earliest **0.8867 T**, a single detached stub at Berloz, exactly
  the crumb the filter declines to draw; the next is 1.0133 T. So 1/1500 at
  0.99 T against a budget of 7.

The knob moves to **0.99 T** and stays ONE knob — the measurement says a split
per direction is not needed. Not raised to 1.00: the depart frontier needs its
own cell of headroom and the crumb filter keeps its separate 1.5 % budget in
`gate_isochrone_topology`.

**Gate:** `radius_exactness` added; `reach_out_tol` tightened 0.95 → 0.99;
`route_batch_max_meters` now floors its bound to whole metres, because the
engine rounds `max_meters` to whole metres and a fractional bound made the two
disagree about the single pair whose distance IS the median. Full suite PASS on
Belgium after the changes.


### 2026-09-04 — Arrive isochrones reach as far as they should (#544)

An arrive (`direction=arrive`) isochrone was seeded at `w(edge) − part_time`
with no shift. That is the destination convention (`shift − part_time`, the
caller subtracts the shift) plus one full seed-edge weight, so **every**
reverse label came out `w(snapped edge)` too large and the polygon served
the `T − w(snapped edge)` isochrone. On a rural snap onto a long fast edge
that is tens of seconds of missing road at the boundary — up to ~9 % of the
threshold.

- The arrive field now uses the SAME seeding as `/route` and the many-to-one
  matrix field (`PhantomEnd::query_seeds_and_shift`): one convention, no
  second copy. The pipeline bounds the field at `T + shift` and normalises
  every label by `− shift`, so a settled label means the same thing in both
  directions.
- `arrive_reach` is now the ONE named definition of the arrive direction's
  reach, the dual of `depart_frontier`. No predecessor scan and no
  reverse-UP adjacency: a depart label is an arrival at the HEAD, so the
  partial edges are UNREACHED successors (no labels — hence the scan), while
  an arrive label is the cost FROM the head to the snap, so every edge with a
  reachable point already HAS a label. The partial edges are the settled ones.
- Depart is untouched (shift 0, same stamp, same frontier).
- Proof, data-free: `arrive_reach` against a brute-force reference at every
  threshold on the six-edge synthetic hierarchy, and — on the synthetic
  lattice with a real steps 6/7/8 contraction — the arrive field against BOTH
  the many-to-one table and an independent reverse Dijkstra written in the
  test. Served-polygon coverage on a 400 m / 60 s lattice: **0.00 %** of the
  reachable network more than 150 m outside (0/292 at 300 s, 0/1348 at
  600 s), where the pre-fix field left **15.75 %** and **7.72 %** out, worst
  257 m. No over-reach: 0 unreachable points sit deeper than 150 m inside.

**The gate tolerance was deliberately NOT tightened**, and the next person to
re-measure on real data should be the one to do it. #544 proposed accepting at
`reach_out_tol` 0.99 T for arrive (it is 0.95 T today, one knob shared by both
directions). Two separate budgets meet there: this level defect, now fixed and
proven exact, and the deliberate crumb filter — detached reach under ~300 m is
not drawn, which `gate_isochrone_topology` budgets separately at 1.5 %. A
crumb that IS reachable at, say, 0.97 T and sits > 150 m outside would start
failing the reach gate under 0.99 T for a reason that has nothing to do with
#544. Tightening it without a Belgium measurement would fold one budget into
the other; **the arrive residual on real data was not re-measured here** (no
server boot). To close it: measure both directions at 0.99 T on Belgium, and
only then move the knob — or split it per direction if the crumb filter turns
out to be what binds.

### 2026-09-04 — One query context for the handlers that never cross a region (#577)

`RegionsState` was the axum state of a dozen handlers, but only `/route` and
`/match` ever *solve* a cross-region query. Every other surface opened with the
same prologue — start instant, `dispatch_*`, keep `(state, region_id)`, reject
mixed-region input — and closed by recording the per-region metric with that
instant. `QueryContext { state, region_id, region_idx, started }` is that
prologue once, built by `from_point` / `from_pair` / `from_points`, with
`record(endpoint)` as the epilogue.

Moved to the context: `/nearest`, `/isochrone`, `/isochrone/bulk`, `/table`,
`/trip`, `/catchment`, `/transit`, `/transit/bulk`, and the Flight actions
(`matrix`, `route_batch`, `isochrone`, `edges_batch`, both DoExchange entries).
`/route` and `/match` keep the multi-region state — they hand cross-region
input to the overlay coordinator instead of rejecting it — and so does
`/transit/bulk`, which confirms `queries[1..]` against every region's bbox and
now reads the winning index off the context.

The dispatcher's surface shrinks to its four entry points plus the
cross-region pair: `dispatch_single_id` / `dispatch_p2p_id` /
`dispatch_p2p_with_idx` collapse into `dispatch_single` / `dispatch_p2p`, both
returning `(state, region id, region index)` like `dispatch_many`.

Unchanged on purpose, and why:

- **Not an axum extractor.** Every handler validates something before
  dispatching, and the dispatch inputs differ per surface. An extractor would
  snap first and change which error a malformed request gets. The constructors
  are called exactly where the prologue sat.
- **Error text, status and evaluation order are byte-identical** on every
  surface. Two inline renderings became named functions so the wording is
  testable without a loaded container: `DispatchError::into_code_message_parts`
  (`/trip` and `/match` each open-coded it) and `/transit/bulk`'s
  `bulk_out_of_region` / `bulk_query_dispatch_error`.
- **`/metrics` label set is byte-identical.** `QueryContext::record` forwards
  verbatim to the same `record_query`, with the dispatcher's own region id and
  the same endpoint literal at every call site. Pinned by a capturing
  `metrics::Recorder` installed per-thread, including that endpoint labels
  outside `ENDPOINTS` (`isochrone_bulk`, `catchment`) still reach the exporter.

**If you read a latency graph:** two histograms shift by roughly a
microsecond. `/transit` and `/transit/bulk` used to take their start instant
before computing the access mode / before the batch-size checks; the context
takes it immediately before the dispatch. Same labels, same series — the
recorded value simply no longer includes that sliver of validation. Every other
endpoint's instant is taken at the same point as before.

### 2026-09-04 — Retire the baked traffic-variant loader (#599)

**Breaking for a legacy container: its baked traffic variants are no longer
served.** They were never part of the public profile set — Belgium ships ONE
public car profile — and no artifact that could carry one was found.

#582 removed everything that could WRITE a traffic profile (the step-8
`--traffic` bake, the offline fit subcommand, the sample profile). What
survived was the read half: a loader that discovered `<base>_<variant>` weight
sets in a container or a step8 tree, parsed the profile out of the sibling
provenance section, synthesised a `<base>_<variant>` mode, and served it under
`?traffic=<name>`. No build could produce that input, so the open question was
artifact compatibility, not dead code.

**The evidence.** Every `*.butterfly` container on the build host — six of
them, 2026-06-11 through 2026-08-31, spanning the oldest kept precompute and
the newest multi-region artifact — carries exactly 115 sections, four base
modes (`bike`, `car`, `car_nodir`, `foot`), and ZERO
`mode/<m>/_variant/<v>/...` or traffic-profile-provenance sections. The
variant shape is already absent from artifacts that predate the
one-public-car-profile decision. The loader has never had an input and, with
every producer gone, could not acquire one.

Removed:

- `crate::traffic` — the profile schema, parser and validation (535 lines).
- `customization::apply_traffic_to_node_weights_in_memory`, whose only caller
  was this loader.
- Container variant registration (`server/state/modes.rs`) and step8-tree
  variant discovery (`server/state.rs`).
- `Container::list_traffic_variants` and its use in the multi-region mode
  catalogue.
- `pack`'s scan for `cch.w.<mode>_<variant>.u32` + sibling `.traffic.json`,
  and both section emissions.
- `SectionKind::TrafficProfileJson` (`0x0008_0004`). The discriminant is left
  documented and unused so nobody reuses it.

Kept, deliberately:

- **`?traffic=<v>` still answers 400** rather than degrading into an ignored
  unknown query parameter. A caller who asked for variant weights must not be
  handed the base mode's silently. The message now says the parameter is
  retired.
- **`unpack` skips `mode/<m>/_variant/<v>/...`** instead of aborting on a
  section it can no longer map to a step file, so a legacy artifact stays
  extractable. Covered by `unpack_skips_a_legacy_traffic_variant_pair`.
- **A legacy container still opens.** The retired section kind now reads as
  `Unknown`, exactly like `shared/region_tiles` and `shared/manifest.json`
  already do; `inspect` lists it and the loader ignores it.
- **The `density_class` byte in `way_attrs` v2**, now with no consumer at all.
  Its module docs say so. Removing it is an on-disk format decision, not a
  cleanup.

**Unchanged:** the live speed recalibration path — the directed per-edge
`edge_speeds.parquet` contract, its `time_scale*` level anchors, the
best/typical/worst bands and the serve-boot recustomization that consumes
them. None of it went through the profile schema: `car_freeflow` and the band
weight sets are built in `server/state/recustomize.rs` from the edge table,
never from a variant section.
### 2026-09-04 — One REST error shape, one coordinate validator (#576)

**DEPRECATION — `/trip` and `/match` legacy `code` / `message` fields.**
Eight REST endpoints refused a request with `{"error": ...}`; `/trip` and
`/match` answered with an ad-hoc `{"code": "InvalidValue", "message": ...}`
body built by 35 inline `serde_json::json!` literals that no OpenAPI
component described. Both now build the same `ErrorResponse` as every other
endpoint.

Because that is breaking for a client reading `message`, it ships as a
window rather than a switch: **for this release those two endpoints emit
BOTH** — the documented `error` field AND the two legacy fields, carrying
the identical text and each call site's legacy `code` constant
(`InvalidValue`, `NoSegment`, `NoMatch`, `InternalError`):

```json
{ "error": "...", "code": "InvalidValue", "message": "..." }
```

**`code` and `message` are deprecated as of 2.1.0 and are REMOVED in
2.2.0.** Read `error` and the HTTP status. No other endpoint emits them —
they are `Option` fields skipped when unset, so the eight endpoints that
already served `{error}` are byte-identical to before. Status codes and
evaluation order did not move on any endpoint.

- **One validator.** `types::validate_coord` had three siblings: `/trip`'s
  inline bounds check, Flight's own copy (which refused in different words),
  and `parse_coordinates` in the elevation path (which checked latitude
  first). All four are now one function, so a coordinate `/route` calls
  out of range is out of range everywhere, in the same words. `/trip`'s
  byte-identical private `parse_mode` copy is gone too.
- **The document now says what is served.** `/trip`, `/isochrone/bulk` and
  `/catchment` documented a 400 with no body; `/transit` and `/transit/bulk`
  documented neither their 400 nor a body on the statuses they did list.
  All five name `ErrorResponse` now, `error` is published as the only
  required property, and the legacy pair is published as deprecated.
  `docs/api.md` gains the 501 row it was missing (mixed-region inputs were
  documented as 400 and have never been).
- **The mixed-region rejection.** `/trip` and `/match` render it through the
  shared `DispatchError::into_code_message_parts` (#577), which now returns
  an `ErrorResponse` carrying the window's three fields instead of a
  hand-built `{code, message}` value. The status and the message text it
  freezes are byte-identical; the two tests that pin them assert three
  fields, and say in their own comment that the count returns to one when
  the window closes.
- **Guards, worth more than the consolidation.** The router-versus-document
  parity test checked the path LIST only — which is exactly how the two
  shapes drifted. It now checks, per path, that every non-2xx response
  `$ref`s the one shared component and that every input-taking path
  documents a refusal at all; a companion test forbids any handler from
  naming the legacy JSON keys. On the live surface,
  `gate_all_endpoints_smoke` sends one deliberately invalid request per
  input-taking endpoint and asserts a 4xx carrying a non-empty `error`,
  with offline mirrors keeping the probe table equal to the mounted paths.

### 2026-09-04 — One matrix batch builder, one seed split, one pair driver (#580)

Three consolidations in `route/src/server/flight.rs`. No behaviour change on
any surface. The engine half of the file loses 74 code lines (3611 → 3537
non-comment, non-blank) and gains the doc comments that explain what is now
single, plus 5 tests: three invariants that survived only as comments now fail
a test instead.

- **One matrix batch builder.** The small (whole-grid) and streamed (tiled)
  matrix paths emitted the same four columns with the same sparse and
  radius-mask semantics, differing only in which index vector they walked and
  in the tiled copy hardcoding `distance_m = u32::MAX`. That divergence is not
  hypothetical — it shipped (#534) and large-request clients read whole tiles
  as unreachable; the fix at the time was a comment plus a values-only
  cross-path test. Both call sites now enter one body: the small branch hands
  it the whole valid grid with an unbounded threshold, the tiled branch one
  source block plus the bound. `small_and_tile_emit_identical_schema` asserts
  the two shapings emit the same field names, types, nullability and order,
  dense and sparse, with and without a lat matrix.
- **One seed split per role, K-best rescue by position.** The "walk the primary
  snaps, push what snapped into four parallel vectors" loop was written twice
  (origins, destinations), each copy CLONING the endpoint's phantom seed set
  although the snap vector is dead on the next line. The per-cell K=64 rescue
  was the same shape a third time and kept its answers in two
  `HashMap<usize, Vec<u32>>` keyed by original input index — so every cell of
  the fallback join hashed a `usize` and needed an `&empty` sentinel, while
  every lookup it ever did was by POSITION. Now `split_primary_snaps` (seeds
  moved, not cloned) and `kbest_ranks_by_position` (a position-indexed
  `Vec<Option<Vec<u32>>>`, selected by a `Vec<bool>`).
- **One per-pair driver.** `route_batch` unbounded, `route_batch` under
  `max_meters`, and `edges_batch` each carried a private copy of the whole
  per-pair stack: the phantom-seeded fast path three times, the K=64
  closest-sum-first escalation three times. That fast path is exactly what
  makes `/route`, `route_batch` and `edges_batch` agree on the route for a
  pair, and hand-copies of it are how they drifted apart before. Now
  `phantom_pair` + `escalate_route` (combo cap as an argument) run under a
  named `PairPlan`, and `drive_pair` hands the `QueryResult` to the one thing
  the surfaces actually differ on — a WKB route, that route's length under a
  bound, or per-edge OSM rows. Four guards pin it, including a source scan
  that the phantom-seeded query exists exactly once.
- **Two differences kept and named rather than traded away.** `edges_batch`
  tries a direct K=1 snap before the K=64 collect and `route_batch` does not
  (enabling it there would change which of several equal-cost geometries a
  phantom-miss pair returns); and `edges_batch` caps its escalation at 16
  combos where #548 set every other surface to 400 precisely so two surfaces
  could not disagree on whether a pair is routable at all. The second is a
  real residual disagreement — a pair `edges_batch` calls unreachable can be
  routable on `/route` — now a named constant with a compile-time assertion
  that it is the narrower one, instead of a literal buried in a third copy.
- **Not done: the shared-forward win the ticket expected.** #580 assumed
  `edges_batch` groups pairs by source and `route_batch` does not, so one
  driver would hand `route_batch` the #438 grouping. It does not: `do_edges_batch`
  builds an EMPTY group list and routes every pair through the per-pair path
  (`let _ = group_pairs;`), because #506 found the group machinery keys on
  single K=1 ranks and emits pre-phantom detour paths. The grouping is live
  only in `compute_edges_grouped`, i.e. the bench and the equivalence oracle.
  Unifying the drivers therefore gives `route_batch` no grouping; restoring it
  needs the seeded meet-group tracked on #506.

### 2026-09-04 — One atomic file per cached recustomization pass (#571)

The boot recustomization cache was ONE file grown by append, and nearly all
of its machinery existed only to make a concurrent or interrupted append
survivable: a frame scan, torn-tail truncation before every write, a
maximum-section bound, a key-seeded section CRC, and realignment on the
declared frame boundary after a bad parse.

- **One file per section**, `recustomize.car.edge.<key>.<base>.<id>.bin`,
  written to a scratch name and `rename`d into place. POSIX rename is atomic,
  so a reader sees a whole section or no file — a torn section is
  structurally impossible, and the five mechanisms above go with it (−230
  lines of framing). Superseded keys, their orphan scratch files and the
  pre-#571 append file are unlinked once per boot.
- **Every guard kept.** The payload CRC stays (rename says nothing about
  bit-rot on a network volume) and now covers the header too; `ensure_fits`
  stays and is strictly tighter, bounding allocations by the file's REAL size
  instead of a length the file declares about itself; the #552 storage width
  still round-trips; and the #563 rule that a section is served only to a
  pass whose base weights are byte-identical is now enforced by the file NAME
  *and* the CRC-covered header rather than by seeding the section checksum.
  Any problem reading a section still means "recompute", never a failure.
- **Two properties the append design made hard to test** are now unit tests:
  five writers racing on the same three sections all succeed and all read
  back (`concurrent_writers_do_not_make_each_other_recompute`), and a killed
  writer's half-file is never readable as a section and is swept when the key
  moves on (`an_interrupted_write_leaves_no_half_file`). The cold-boot ==
  warm-boot pipeline test, its cache-hit counter and the band-ordering test
  are unchanged.
- **Cache tag bumped** `recustomize-car-edge-v7` → `v8`: the key derivation
  changed shape, so the first boot after this change recomputes.

### 2026-09-04 — One weight plan for the six query surfaces (#566, #561)

`/route`, `/table`, `/trip`, `/isochrone`, `/isochrone/bulk` and `/match` each
carried a copy of the same four steps: compute (or cache-fetch) the
`avoid_polygons` recustomization, build the snap mask, pick the `exclude=`
weight set when avoid is absent, then re-derive the avoid-over-exclude priority
at every use site. Six copies, and they had drifted.

- **#566 — one `avoid::resolve_weights()`.** It returns a `WeightPlan` holding
  the four answers, and `WeightPlan::weights()` is the single place the
  priority rule (avoid wins, because its recustomization already folds the
  exclude flags in) lives. `build_avoid_mask` and `compute_avoid_weights` are
  now private to `avoid.rs` and `compute_avoid_weights_time_only` — a pure
  alias — is gone, so the compiler, not a reviewer, is what stops a seventh
  copy. 335 lines of handler for 229 in one place.
- **#561 — the 99 % path stops copying the edge bitset.** `WeightPlan.snap_mask`
  is `Cow::Borrowed(&mode_data.mask)` when neither option is present. `/table`
  and `/isochrone/bulk` cloned the whole mask on every request — one bit per
  EBG node, 80 639 words = **630 KiB** on Belgium's 5 160 848 — on the two
  highest-throughput REST surfaces, while `/route` already borrowed it. (The
  ticket estimated ~1.5 MB; measured against the artifact it is 630 KiB, and
  the 1.5 MB section is the snap index's own per-mode mask, not this one.)
- **Two divergences found between the copies, kept rather than traded away.**
  `/trip` and `/match` resolve their polygon with a bare `.ok()` inside
  `spawn_blocking`, so an avoid polygon that covers no edge degrades to a plain
  query there while the other four answer `400 no edges found inside avoid
  polygon(s)`; `resolve_weights_lenient_avoid()` keeps that and names it. And
  `/route` resolved its exclude weights ~400 lines below the mask, after
  several early returns, so a cold-cache recustomization never ran on those
  paths — the plan resolves them on FIRST USE (`OnceLock`), which keeps
  `/route` exactly as lazy as it was and makes the other five lazy too.
- **Guards.** `snap_mask_is_borrowed_only_when_no_option_filters_it` covers all
  four option combinations without the artifact;
  `weight_plan_borrows_the_mode_mask_on_the_common_path` asserts pointer
  identity with `mode_data.mask`; `every_surface_resolves_the_same_plan` drives
  the six surfaces as table rows across four parameter combinations; and
  `only_trip_and_match_ignore_an_unusable_avoid_polygon` pins the divergence
  above, error string included.

### 2026-09-04 — Build, images and the dependency graph (#565, #573, #574, #586)

Four KISS-audit tickets that all landed on the same surface: what it costs to
build this repo, and what ships in the images.

- **#565 — a failed dependency layer can no longer look green.** Both
  Dockerfiles pre-built dependencies with
  `cargo build --release … 2>/dev/null || true`. The `|| true` swallowed the
  failure, so a broken cache passed and only blew up later, in the real build,
  with a confusing error — or, worse, succeeded against stale deps. The
  dummy-source trick is gone entirely: BuildKit cache mounts over the cargo
  registry, the vendored checkouts and `target/` do the caching, and nothing
  swallows an error.
- **#573 — one multi-target `Dockerfile`.** A shared `builder` stage feeds a
  `tools` stage and a `runtime` stage; `runtime` is last, so a bare
  `docker build .` still produces the serving image and
  `docker build --target tools .` produces the pipeline image. Building both
  now compiles the workspace ONCE instead of twice. `Dockerfile.tools`
  survives one more release as a *generated* shim
  (`scripts/gen-dockerfile-tools.sh`, verified by CI) so external tooling that
  still passes `-f Dockerfile.tools` keeps working and cannot drift.
- **#573 — stripped release binary, without losing the backtrace.**
  `[profile.release] strip = "symbols"` takes `butterfly-route` from 55.6 MB
  to 48.0 MB and `butterfly-dl` from 12.6 MB to 10.3 MB. Panic location,
  panic message and anyhow context chains are unaffected — they are static
  string data, not symbols; only symbol NAMES in a `RUST_BACKTRACE` dump are,
  so `[profile.release-debug]` (same optimisation, symbols kept) is there when
  you need them. `--version` now exists on the CLI, because a stripped binary
  needs a way to say which build it is.
- **#573 — no `curl` in the serving image, and the healthcheck stays.** curl
  existed for exactly one reason: the Dockerfile `HEALTHCHECK`. It is replaced
  by `butterfly-route healthcheck [--url] [--timeout-secs]`, a
  dependency-free HTTP/1.1 probe over `TcpStream` that exits 0 on 2xx.
  `docker run`, Compose and Swarm keep the liveness signal they had;
  Kubernetes keeps ignoring it in favour of its own `httpGet` probe; libcurl
  and ~10 transitive libraries — and their CVE stream — leave the image.
- **#574 — the GTFS-RT protobuf toolchain is vendored, not built.**
  `gtfs-rt 0.5` dragged a whole second protobuf stack — prost 0.11,
  prost-derive, prost-types, prost-build, prettyplease 0.1, heck 0.4,
  itertools 0.10, petgraph, multimap, fixedbitset — alongside the prost 0.14
  already in the graph, and `prost-build` was the ONLY reason `protoc` was a
  build dependency (a CI step plus `protobuf-compiler` in both images). The
  bindings are now generated once with prost 0.14 and committed next to the
  `.proto` (`route/src/transit/gtfs_realtime.rs`, `scripts/gen-gtfs-rt.sh`).
  11 crates leave `Cargo.lock`, none join, and no protobuf compiler is needed
  to build anything. `prost` is now single-version in the graph; `syn 1.0`
  survives, but no longer for a protobuf reason — its one remaining consumer
  is `gtfs-structures 0.47 -> derivative 2.2`, which upstream dropped in
  gtfs-structures 0.49 (a separate bump, out of scope here). The guard is a
  round-trip test over a recorded
  `FeedMessage` fixture whose bytes were produced by the implementation being
  replaced — an independent witness of the wire format: it decodes every
  field and re-encodes byte-for-byte.
- **#586 — the raw correctness-sweep JSONL is out of the tree.** 8.7 MB of the
  9.5 MB `bench/` archive was three `results-*.jsonl` files every clone paid
  for forever. The summaries, the top-disagreement tables and `REPORT.md` are
  the conclusions and stay; `REPORT.md` now names the commit that holds the
  raw data, and the command to get it back.
### 2026-09-04 — A committed GTFS fixture unblocks the static-loader dependency bump (#598)

Every feed-backed transit test needs a real feed staged on disk, so on a bare
runner they all skip and nothing checked the GTFS static parse at all. That is
not a safety net, and it had a concrete cost: a dependency clean-up was ready
and could not be landed, because the same bump moves the hashing and archive
crates used inside the loader and nothing could prove the parse output was
unchanged.

- **`route/tests/fixtures/gtfs_mini/`** — an invented six-stop feed, plain CSV,
  parsed through the real loader in `route/tests/gtfs_static_parse.rs`. No
  artifact, no network, no licensed feed; the file runs in well under a second.
  It pins the cases the loader special-cases: id-sorted stop registration (the
  transfer-graph cache keys on `StopIdx`), a parent station with two platforms,
  `calendar_dates` deleting the weekday service and adding a never-scheduled one
  on the same date, stop-times written out of `stop_sequence` order, a trip
  running past 86400 s, missing arrival/departure fallbacks, a one-stop-time
  trip that must be dropped, trips re-sorted by first departure, empty route
  names with a `direction_id` headsign fallback, and a two-feed namespaced
  merge. Beyond the explicit assertions the compiled timetable is rendered
  canonically and pinned by digest. The fixture is also zipped at test time
  (stored entries, fixed timestamps ⇒ reproducible bytes) and parsed through the
  archive path, with the feed sha256 pinned — so swapping the archive or hashing
  crate underneath either reproduces exactly or fails loudly.
- **`gtfs-structures` 0.47 → 0.49** — validated on that fixture: zero source
  changes, identical timetable digest and identical feed sha256 either side of
  the bump. `derivative` is gone, so the GTFS static loader no longer pulls
  syn 1.0; the remaining syn 1.0 edge is the realtime protobuf chain
  (prost 0.11) alone. 0.50 is deliberately not taken — it swaps chrono for jiff
  in the public calendar types.

### 2026-09-04 — Post-deploy gate consolidation + CI runs the integration tests (#550, #555)

The gate (`bench/postdeploy_gate.py`) no longer passes by accident:

- **Fail-loud preflight**: pyarrow/pandas missing is a FAIL, not eleven silent
  `except ImportError: return True` skips; `--no-flight` is the explicit opt-out
  (Flight gates then print SKIP). An unreachable Flight endpoint is a FAIL too.
- **One `flight_client(base)`** (REST port + 1, `--flight-base` override) for
  every Flight gate — `gate_bands` used to derive the port by string-replacing
  a port number, so it silently probed the wrong instance.
- **One shared helper block** (haversine, point-in-ring, ring area, WKB
  polygon/multipolygon, polyline6, distance-to-ring); the dead `_pip` and the
  subset `_wkb_polygon_rings` are gone.
- **`iso_bundle(...)`** memoises each isochrone origin's WKB / JSON contours /
  `include=network` / GeoJSON / snap, shared by the five isochrone gates, and
  the reference trips are routed ONCE for both `gate_bands` and
  `gate_ground_truth`.
- **`gate_consistency` merged into one route≡table agreement gate** with a
  uniform and a close-pair sampler, both run on a 16-way thread pool; symmetry,
  graph-holes and one-way routability are parallel too.
- **Errors are counted, not skipped**: more than `max_errors` transport failures
  fails the gate (an HTTP 400/404 "no route" is counted separately).
- **One `THRESHOLDS` table** for every tolerance, and `--list-gates` prints the
  gate registry (CI smoke).
- Product rule unchanged: an isochrone is ONE simple polygon — no MultiPolygon,
  no holes.

CI (`.github/workflows/ci.yml`) and `scripts/hooks/pre-push` now run the SAME
step list, `scripts/ci-steps.sh`: `cargo test --workspace` (route/tests/*.rs ran
nowhere before) plus `py_compile` and `--list-gates` on the gate. Dead
benchmark scripts that posted to the streaming table endpoint, and a frozen
parity output file, were removed; the duplicated `geo` dev-dependency in
`route/Cargo.toml` (already a normal dependency, same version) was dropped.

### 2026-07-23 — Uncertainty bands: single car profile + opt-in Q1/Q3 (#521, dev)

ONE public car profile (the demand-weighted median). `uncertainty=bands` on
`/route`, `POST /table`, `GET /isochrone`, `POST /trip` adds diurnal TIME
quantiles (q25 optimistic / q75 pessimistic) computed on two HIDDEN weight
sets registered at boot from optional `speed_ratio_q25/q75` columns of
`edge_speeds.parquet` (same clean base, same #481 turn correction, same
#524 time_scale; slots absent from `mode_lookup`, so no `?mode=` reaches
them). Default responses are byte-identical to before — bands are an
explicit opt-in because they cost real compute (2 extra passes). `/route`
and `/trip` band numbers are full re-queries (the band's world may
legitimately reroute); isochrones return nested tagged contour features.
Validated on Belgium: 0 monotonicity violations over routes/table/trip,
optimistic ⊇ median ⊇ pessimistic isochrone nesting, full gate PASS with
defaults untouched. Dev-only until the diurnal uplift models fatten with
survey accumulation (band width is honest but narrow off-corridor —
uplift spatial-CV R² 0.37/0.25). Flight band columns: follow-up on #521.

### 2026-07-23 — Route geometry closure, engine-keyed calibration, global time_scale (#521–#524)

- **Foot/route consistency (#522/#523)**: `/route` now clips the polyline,
  per-edge annotations, and steps at BOTH phantom endpoints (previously only
  the origin side was clipped on seeded meets), and orients the first edge's
  geometry against the next edge's nearer endpoint. `distance_m` ≡ polyline
  length ≡ Σ annotations within 0.01 % over 46.5 km; near-identical foot
  pairs now return coherent 1.33–1.37 m/s speeds.
- **`export-edges` tool (#524)**: dumps the NBG edge list
  (`u_osm, v_osm, way_id, length_m`) and, with `--segments`, the raw OSM
  segment chains behind every directed edge (1:1 with served polyline
  vertices) — the engine-side half of an exact external-data alignment; the
  private speeds pipeline resolves its graph onto these segments (98.9 % of
  edges) and emits `edge_speeds.parquet` keyed to the engine by construction.
- **Global `time_scale` (#524)**: `edge_speeds.parquet` may carry a
  `time_scale` KV-metadata scalar; boot recustomization scales link weights
  AND turn penalties by it (forbidden-turn sentinels preserved), so a
  producer-measured end-to-end level anchor lands exactly in one step.
  Ratio-side anchoring only propagated ~55 % per pass (turns unscaled) and
  eroded rank correlation. Recustomize cache tags bumped to v3.
- **Post-deploy gate rewritten to invariants**: sentinel fixtures now check
  bounded detour vs crow-fly, plausible mean speed, and
  distance ≡ polyline ≡ Σ annotations — no measured-then-pasted constants
  anywhere; `edges_batch` sums are checked against the live `/route`.
- **Validation (Belgium, 1000 independently observed reference trips)**:
  duration p50 0.992 (was 1.020), corr 0.994 (was 0.963), MAPE 4.0 %
  (was 10.6 %); distance outliers 39 (max 80). Full gate PASS.

### 2026-07-17 — Phantom endpoints, close-pair correctness, in-engine seeded matrices (#502–#517)

The largest correctness campaign since the CCH landed, deployed fleet-wide
and locked in by a new post-deploy gate:

- **Phantom endpoints (#502/#503/#504–#508)**: snapping commits to BOTH
  directed twins of up to 3 near-equidistant physical edges with exact
  partial-edge costs, on every surface — `/route`, `/table`, Flight
  `matrix` (small + streamed), `route_batch` (unbounded + `max_meters`),
  `/trip`, REST + Flight isochrones (+ exact snapped contour anchor, #497),
  `/isochrone/bulk`, catchment, `edges_batch`. Kills 2–4× wrong-way
  detours on long rural edges; field-validated (Berloz/Heers/Robertville).
- **Close-pair correctness (#509/#510)**: fixed 0-second `/table` answers
  (12 % of close pairs), a legacy same-edge `/route` shortcut, secondary-
  candidate zero-cost conflation, and seed-label domination in the seeded
  bidirectional search (ALT-label meets).
- **In-engine multi-seed bucket M2M (#511)**: phantom seeds now initialise
  the engine directly (super-source forward, shift-trick backward,
  pure-meet guard with in-join same-edge directs). Replaces the API-layer
  expansion that cost 12–15× on matrices; measured at parity with the
  pre-phantom engine (1000×1000: 492 ms seeded vs 509 ms legacy).
- **edges_batch (#512)**: per-edge paths now match `/route` exactly
  (fixture sums 334 s → 163 s).
- **Turn-charge label correction (#515)**: boot recustomization subtracts
  the engine's own expected junction charge from observed door-to-door
  edge slowdowns (zero fitted parameters).
- **`GET /version` (#516)** and **post-deploy gate** (`bench/postdeploy_gate.py`,
  #505/#513/#517): ticket fixtures, fwd/rev symmetry, route==table,
  close-pair sweep, isochrone snapped-origin containment, edges_batch
  sums, and a 1 000-trip reference ground truth with independently
  observed travel times (dur p50 1.02, dist p50 1.004, thresholds
  ratcheted); `deploy.sh staging` refuses to promote on FAIL.
- **OSRM re-validation (post-phantom)**: tied at 200×200, 2.7× faster at
  500×500, 4.8× faster at 1000×1000 (same-host interleaved HTTP).


### 2026-06-10 — Traffic profiles: (highway_class × density) modifier matrix (#428)

Traffic profiles (`traffic/*.traffic.json`) may now carry an opt-in 2-D
`matrix` section refining the per-density speed-factor vector with
per-`(highway_class × density)` cells:

- **Schema**: `"matrix": {"<highway_class_code>": {"<density>": factor, ...}}`.
  Outer keys are the numeric `highway_class` codes stored per way in
  `way_attrs.<mode>.bin` (assigned by the build model's `highway_class`
  table — model-defined, so the code rather than a name is the exact value
  available at customization time). Rows may be partial: a missing
  `(highway, density)` cell falls back to the per-density `speed_factors`
  vector, which stays required and complete. Factors validated in
  `[0.1, 1.5]`; unknown keys, non-canonical codes, empty matrices/rows
  rejected. Vector-only profiles are unchanged and round-trip
  byte-for-byte (the `matrix` key is omitted when absent).
- **Application**: step 8 `--traffic` and the serve-boot car
  recustomization both resolve `factor_for_cell(highway, density)` —
  identical to the pre-#428 behavior when no matrix is present.
- **Calibration**: `calibrate-traffic --matrix` fits the matrix from the
  same observed table — per-cell sample-count-weighted median, same
  clamp band, cells emitted only above `--min-samples` (omitted cells
  fall back cell → density-marginal → global). Deterministic output.

Closed #371/#372 — the matrix endpoints (`/table`, `/trip`, Flight)
now report distance values that belong to the SAME path as the
duration, matching what `/route` reports for the same coordinate pair.
The fix combined a new on-disk weight (`cch.lat.<mode>.u32`,
length-along-time-shortest per CCH edge), a 2-channel bucket-M2M
algorithm, and a bound-pruned CAS loop on a packed `AtomicU64` for
the parallel backward join. Net effect: drivetime APIs are
semantically consistent AND faster than the broken legacy.

### Belgium /table 1000×1000 dur+dist (HTTP wall)

| state | latency | distance metric |
|---|---:|---|
| Pre-#372 legacy 2-pass | 549 ms | wrong (distance-shortest CCH, different geometric path) |
| **Shipped: 2-channel + target-owned local columns** | **379 ms** | **correct (matches /route to within 0.45 % u32 rounding)** |
| OSRM CH reference (HTTP wall) | 684 ms | — |

Butterfly is now **1.81× faster than OSRM** at 1000×1000 with the
correct drivetime distance metric.

### Correctness sweep (4 Belgium pairs)

| pair | /route distance | /table distance | gap |
|---|---:|---:|---:|
| Brussels–Antwerp | 57 693 m | 57 678 m | 0.026 % |
| Aalst–Charleroi | 161 545 m | 160 826 m | 0.45 % |
| Liège–Gent | 166 871 m | 166 861 m | 0.006 % |
| Bruges–Namur | 236 950 m | 236 909 m | 0.017 % |

All durations match EXACTLY. The residual u32 rounding gap comes
from `EbgNode.length_m` being u32-rounded vs `/route`'s polyline
geometry sum.

### Pipeline / on-disk

- step8 customize emits `cch.lat.<mode>.u32` alongside `cch.d.<mode>.u32`
  via the new `bottom_up_with_external_middles` helper — for each
  shortcut, sum the physical edge lengths along the time-optimal
  middle's two halves, recursive bottom-up using the post-relax time
  middles. Belgium car: +0.48 s in step8.
- pack.rs bundles `cch.lat.<mode>.u32` into the container as a new
  `CchWeightsLat = 0x0008_0003` section. Belgium container 12.87 GiB
  → **15.4 GiB** (+1.5 GiB for cch.lat across 3 modes).
- `ServerState.ModeData` gains `cch_weights_len_along_time:
  Option<CchWeights>` plus `up_adj_flat_len_along_time` /
  `down_rev_flat_len_along_time`. Old containers boot with `None`
  and fall through to the legacy 2-pass.

### Algorithm (matrix/bucket_ch.rs)

- `SearchState2` — `NodeEntry` + parallel `Vec<u32> lats`; `relax()`
  takes `(node, dist, lat)` and updates both when `dist` improves;
  `pop()` returns `(dist, lat, node)`.
- `Bucket2Entry` — 12 bytes `(dist, lat, source_idx)`. SoA layout
  proven slower for this access pattern than AoS; AoS-only.
- `PrefixSumBuckets2` — same prefix-sum stamping as the single-channel
  buckets, AoS-only.
- `forward_fill_buckets_flat_len_along_time` — reads time from
  `up_adj_flat.weights` and lat from `up_adj_flat_len_along_time.
  weights` at the same flat index. Same topology, parallel arrays.
- `backward_join_parallel_prefix_len_along_time` — per-cell update via
  **bound-pruned CAS loop** on packed `AtomicU64`:

  ```rust
  let mut cur = packed_matrix[cell].load(Relaxed);
  loop {
      let cur_time = (cur >> 32) as u32;
      if cur_time <= entry.dist { break; }            // can't improve via this entry
      let total_time = entry.dist.saturating_add(d);
      if total_time >= cur_time { break; }
      let next = ((total_time as u64) << 32) | total_lat as u64;
      match packed_matrix[cell].compare_exchange_weak(cur, next, Relaxed, Relaxed) {
          Ok(_) => break,
          Err(observed) => cur = observed,
      }
  }
  ```

  Unconditional `fetch_min` was the dominant cost on contended cells;
  load-and-check skips the locked RMW when the current value already
  beats this bucket's entry.

### Consumers

- `/table` and `/trip` dispatch to the 2-channel function when:
  duration+distance both requested, no exclude/avoid, AND
  `cch_weights_len_along_time` is loaded. Otherwise falls back to
  the legacy 2-pass single-channel path (distance-shortest CCH).
- Flight `route_batch` / `edges_batch` already correct (per-cell
  unpack from the time CCH); Flight `matrix` returns `u32::MAX` for
  distance (unchanged).

### Removed

- `/isochrone?distance_m=` parameter (PR #373). Was the only endpoint
  that ran PHAST on the separate distance-shortest CCH; reachability
  was reported for a path geometry different from every other
  endpoint. Requests now return 400.

### PRs

- #373 fix(isochrone): #371 remove `distance_m` (isodistance) parameter
- #377 feat(customize): #371/#372 emit `cch.lat.<mode>.u32` alongside `cch.d`
- #378 feat(state): #372 load `cch.lat.<mode>.u32` into `ModeData.cch_weights_len_along_time`
- #379 feat(pack): #372 bundle `cch.lat.<mode>.u32` into container as `CchWeightsLat` section
- #380 feat(state): #372 build `up_adj_flat_len_along_time` / `down_rev_flat_len_along_time` at boot
- #381 feat(matrix,table): #372 2-channel bucket-M2M (time + length-along-time)
- #383 perf(matrix): #372 target-owned local columns — eliminate `AtomicU64` in 2-channel backward

### Known follow-up

- `cch_weights_dist` and the dist flats are still loaded — the legacy
  2-pass fallback uses them when custom weights (exclude/avoid) are
  in play. Once the exclude/avoid recustomiser also computes
  length-along-time, drop the dist plumbing entirely.

### 2026-05-26 — Lazy snap escalation + isodistance removal

Closed the OSRM gap on the headline `/route` endpoint and pushed `/table`
ahead of OSRM on the HTTP wall, all by deferring the K=64 candidate
fetch in every snapping handler. Also removed isodistance from
`/isochrone` as part of the drivetime-distance-consistency cleanup
(#371). Six PRs landed in one day on top of the codec sprint below.

### Performance — lazy K=64 snap escalation across all snapping endpoints

The pre-patch pattern: every endpoint paid the K=64 candidate fetch
upfront for every source/destination (~2.14 ms each on Belgium per
the `iterate_rings` + linear-scan-update-best loop), even though
98.7% of pairs route on (0, 0) (#197 sweep). After: K=1 primary
upfront, K=64 escalation only for src/tgt indices that produce an
INF cell or where the primary CCH query returns None.

| endpoint | size | before | after | Δ |
|---|---|---:|---:|---:|
| `/route` Brussels→Antwerp HTTP wall | apples-to-apples | 12 ms p50 | **9 ms p50** | **−25%** |
| `/route` tail | 30-run max | 13 ms | **16 ms** | within noise |
| `/table` HTTP wall | 100×100 | 75 ms | **47 ms** | **−37%** |
| `/table` HTTP wall | 1000×1000 | ~740 ms | **549 ms** | **−26%** |
| OSRM CH `/table` HTTP wall reference | 1000×1000 | 684 ms | — | Butterfly is now **1.25× faster than OSRM** |

`/route` now ties OSRM at p50 (9 ms vs 9 ms apples-to-apples) and
beats it on the tail (16 ms vs OSRM 33 ms max).

### Added

- **butterfly-route**: `snap_kbest::snap_primary_role` helper
  (PR #375). K=1 primary with a valid CCH rank; transparently
  escalates to K=64 if the geometrically-closest candidate has
  `orig_to_rank == u32::MAX` (rare `role_filter` / `orig_to_rank`
  disagreement edge case). Used by `/route`, `/catchment`, Flight
  `matrix`, Flight `edges_batch`, Flight `catchment`.

### Changed

- **butterfly-route**: `/route` lazy snap escalation (PR #368).
  Snap K=1 primary first; only escalate to K=64 + #197 combo
  enumeration on primary CCH query failure (~1.3% of Belgium pairs).
  snap_src 2140 µs → 127 µs, snap_dst 717 µs → 23 µs, handler total
  6850 µs → 4180 µs.
- **butterfly-route**: `/table` lazy snap (PR #370). Same pattern,
  K=64 only for src/tgt indices that have at least one failed cell
  after bucket-M2M. Healthy 1000×1000 matrices snap K=64 for zero
  indices.
- **butterfly-route**: `/trip` lazy snap (PR #374). K=1 per waypoint
  upfront, K=64 only for waypoints whose row/column has an INF cell.
- **butterfly-route**: Flight `matrix` / `route_batch` / `edges_batch`
  + Flight `catchment` DoExchange + REST `/catchment` all share the
  same lazy pattern (PR #375).

### Removed

- **butterfly-route**: `/isochrone?distance_m=…` (isodistance) removed
  entirely (#371, PR #373). Isodistance was the only endpoint that
  ran PHAST on the separate distance-shortest CCH (`cch_weights_dist`),
  reporting reachability for a geometric path different from every
  other drivetime endpoint in the engine. Requests now return 400
  `Provide exactly one of: time_s or contours`. The `cch_weights_dist`
  storage stays for now — still consumed by `/table`, `/trip`, and
  Flight matrix endpoints; #372 tracks the 2-channel bucket-M2M
  migration that retires it from those endpoints too.

### Subsequently fixed (#372, see top of [Unreleased])

- The matrix endpoints' divergent distance metric (`/table`, `/trip`,
  Flight `matrix` / `route_batch` / `edges_batch` reporting from the
  separate distance-shortest CCH instead of length-along-time) was the
  reason the 2-channel bucket-M2M work in #372 shipped. With that
  work landed, all matrix endpoints now report distance consistent
  with `/route` within u32 rounding (≤ 0.45 % on the 4-pair Belgium
  sweep).

### Internal

- Clippy + fmt drift cleanup (PR #369). 21 files reformatted under
  edition-2024 rustfmt; 4 `needless_option_as_deref` warnings
  collapsed in `way_names_idx` test code.

### 2026-05-26 — Disk/RAM codec sprint

End-to-end disk + RAM reduction sweep landed across nine PRs. Belgium
packed container shrank from 16.06 GiB to 12.87 GiB (**−20%**) with
no query-latency regression. Cumulative Europe-scale projection at
10 regions: ~20-30 GiB on-disk savings.

### Added

- **butterfly-route**: Format v5 width-picked CCH middles (#352,
  PR #357). `cch.topo` packs `up_middle`/`down_middle` at u16/u24/u32
  depending on rank range. Belgium savings: 272 MB. `WeightArray`
  reuse keeps `u32::MAX` "no middle" sentinel semantics across all
  three widths.
- **butterfly-route**: zstd-compressed cold sections (#347, PR #358).
  `shared/way_names_idx` 19.81 → 6.61 MiB (67% saved) +
  `shared/snap_grid` 179 → 77 KiB (57% saved). Section-internal
  transparent magic-prefix sniff — pre-#347 containers load
  unchanged.
- **butterfly-route**: Split flat-adjacency format (#345, PR #360).
  Per-(mode × direction) `FlatTopo` section shared across time and
  dist metric variants; per-(mode × direction × metric) `FlatWeights`
  sections carry only the weight bytes. Saves ~1 GiB on Belgium.
  Pack-side topology divergence guard catches the unexpected case
  loudly.
- **butterfly-route**: Cold `CchMiddles` SectionKind (#359, PR #362).
  Pack splits `cch.topo` middles out into a dedicated cold section;
  server boot loads both, then `madvise(DONTNEED)` on the middles
  range after CRC walk. Matrix / isochrone / bucket-M2M never touch
  middles, so the kernel reclaims their pages and route-unpack pages
  them back on demand. Codex estimate: ~300-420 MB RSS per Belgium
  mode under 24-thread matrix load.
- **butterfly-route**: Transit_bulk preflight bbox-tier confirm
  (#343, PR #361). `RegionsState::confirm_in_region` replaces per-
  query full snap with bbox + tile check, falling back to full snap
  only for bbox-overlap zones. Projected 100k same-region batch:
  1 s → <50 ms.

### Changed

- **butterfly-route**: u32 offsets in flat adjacencies when n_edges
  fits u32 (#350, PR #355). Belgium-class containers gain another
  ~300 MB.
- **butterfly-route**: u24 absolute targets in flat adjacencies
  (#351, PR #356). Codex re-consult on rank-delta concluded absolute
  u24 is the right first step (rank-delta deferred — bench math
  showed it would regress on hot-loop edge reads). 652 MB saved on
  Belgium.
- **butterfly-route**: u16/u24 weights propagation to flats (#349,
  PR #354). 970 MB compressed across the four flat-adjacency
  variants on Belgium.
- **butterfly-route**: Auto-prune step1..step8 after pack (#344,
  PR #348). `pack` now defaults to deleting the per-step intermediate
  trees after CRC-verifying the packed container — typically 30-60%
  of a region's footprint. `--keep-intermediates` opts out for
  iterative dev.
- **butterfly-route**: Lean default pack drops `shared/nbg.csr`
  (#346, PR #353). Belgium container shrank by another ~190 MB; the
  per-edge geometry index in `shared/edge_geom_*` (#155) supplants
  the unused NBG CSR for serve-time geometry lookups.

### Tested

- Multi-region serve (BE + LU) verified end-to-end: 19/19 REST PASS,
  10/11 Flight PASS (only `transit_bulk` fails — transit subsystem
  not loaded, expected for a no-transit-feed setup).
- /route Brussels→Antwerp byte-identical across all 9 merges.
  12 ms p50 latency unchanged.
- Matrix bench 1000×1000 mean: 244.9 ms (was 249 ms pre-codec —
  noise-band but trending faster).
- e2e-isochrone bench: 4.11 ms mean / 11.5 ms p99 / 243 iso/sec
  single-threaded.
- 600 lib tests pass.

### Removed

- ~365 GB of stale build artifacts (geocode/nominatim docker volume,
  pre-codec Belgium snapshots, abandoned step experiments).

### Internal

- 0 clippy errors on butterfly-route — `chore(clippy)` sweep
  (PR #363, #364) collapses 13 lints into idiomatic forms with no
  behaviour change.

### 2026-05-23

### Added

- **butterfly-route**: Incremental `avoid_polygons` customization
  ([#240](https://github.com/butterfly-osm/butterfly-osm/issues/240),
  [#249](https://github.com/butterfly-osm/butterfly-osm/pull/249)). The
  recustomization pass now walks an explicit BFS frontier seeded from
  the edges that intersect the avoid polygons, instead of re-running a
  whole-graph triangle relaxation. A 1 km rural polygon on Belgium went
  from 37 s to ~780 ms end-to-end (47× speedup); the larger E19
  motorway-corridor polygon settles at 1.16 s. Cold `/route` requests
  that previously dominated the response now spend the bulk of their
  time in I/O and snap, not in customization.
- **butterfly-route**: LRU avoid-polygon cache with operational
  visibility ([#242](https://github.com/butterfly-osm/butterfly-osm/issues/242),
  [#243](https://github.com/butterfly-osm/butterfly-osm/issues/243),
  [#246](https://github.com/butterfly-osm/butterfly-osm/pull/246),
  [#247](https://github.com/butterfly-osm/butterfly-osm/pull/247)).
  Cache hit rate, entry count, and eviction counters are now surfaced
  on `GET /health` and exported as four Prometheus gauges on
  `GET /metrics`. Polygon inputs are canonicalized before hashing so
  semantically equivalent JSON inputs (rotation, whitespace, ring
  closure) collide on the same cache entry. Booth's algorithm
  ([#250](https://github.com/butterfly-osm/butterfly-osm/pull/250))
  replaces the quadratic rotation search used in the first cut of
  canonicalization.
- **belgium-latest container** ([#236](https://github.com/butterfly-osm/butterfly-osm/issues/236)):
  refreshed Belgium build deployed with 5.13M EBG nodes, 14.98M edges,
  769K named roads, and 4 modes (bike, car, foot, truck). Used as the
  reference dataset for every benchmark in this release.

### Changed

- **butterfly-route**: Avoid cache now returns `Arc<AvoidEntry>` rather
  than cloning the customized weight set per request
  ([#241](https://github.com/butterfly-osm/butterfly-osm/issues/241),
  [#245](https://github.com/butterfly-osm/butterfly-osm/pull/245)).
  `/table` warm-hit latency dropped from 366 ms to 22 ms, matching the
  baseline `/table` cost on un-avoided queries.
- **butterfly-route**: `POST /table/stream` now borrows the flat
  adjacency arrays from the cached `AvoidEntry` instead of cloning
  them ([#248](https://github.com/butterfly-osm/butterfly-osm/pull/248)).
  Eliminates a 100–200 MB per-request clone on Belgium-sized inputs;
  visible as a flat memory profile under sustained streaming load.

### Fixed

- **butterfly-route**: Matrix gap closed
  ([#197](https://github.com/butterfly-osm/butterfly-osm/issues/197),
  [#232](https://github.com/butterfly-osm/butterfly-osm/pull/232)).
  K-best snap and SCC-aware role masks are now applied at every snap
  site — `/route`, `/nearest`, `/table`, `/matrix`, `/isochrone`,
  `/trip`, and the Flight gRPC equivalents — instead of only `/route`.
  A 200-pair Belgium `/route` ↔ `/table` correlation sweep now reports
  100% agreement, up from a ~9% gap where `/table` would return
  unreachable for pairs `/route` resolved successfully.
- **butterfly-route**: Small-N matrix dispatch fast-path
  ([#191](https://github.com/butterfly-osm/butterfly-osm/issues/191),
  [#232](https://github.com/butterfly-osm/butterfly-osm/pull/232)).
  10×10 and 25×25 matrices no longer fall through to the bulk
  scheduler — rayon thread-dispatch overhead at those sizes outweighed
  the parallelism win.
- **butterfly-route**: Sparse triangle correctness for avoid polygons
  ([#235](https://github.com/butterfly-osm/butterfly-osm/issues/235),
  [#232](https://github.com/butterfly-osm/butterfly-osm/pull/232)).
  `/route` and `/table` durations now match exactly on avoided
  queries; the previous implementation had an 8% disagreement caused
  by the sparse pass touching a different node set than the dense
  baseline.
- **butterfly-route**: Stale unpacked geometry in serve-time triangle
  relaxation ([#239](https://github.com/butterfly-osm/butterfly-osm/issues/239),
  [#244](https://github.com/butterfly-osm/butterfly-osm/pull/244)).
  When the relax loop replaced a shortcut's middle node, the unpacking
  arrays still pointed at the original topology middle, producing
  polylines that crossed the avoid polygon even though the duration
  number was correct. `up_middle` and `down_middle` are now updated in
  lockstep with the weight.
- **butterfly-route**: Additional correctness and review fixes for
  the incremental avoid path
  ([#233](https://github.com/butterfly-osm/butterfly-osm/issues/233),
  [#234](https://github.com/butterfly-osm/butterfly-osm/issues/234),
  [#248](https://github.com/butterfly-osm/butterfly-osm/pull/248),
  [#251](https://github.com/butterfly-osm/butterfly-osm/pull/251),
  [#252](https://github.com/butterfly-osm/butterfly-osm/pull/252)).

### Removed

- **butterfly-geocode**: Crate shelved
  ([#253](https://github.com/butterfly-osm/butterfly-osm/issues/253),
  [#254](https://github.com/butterfly-osm/butterfly-osm/pull/254)).
  The full geocoder work tree is preserved under the git tag
  `geocode-shelved-2026-05-23` and can be restored at any time; it is
  removed from the workspace to keep CI and release artifacts focused
  on the routing engine.

### Documentation

- New top-level `docs/` directory with a quickstart guide, REST + gRPC
  API reference, deployment guide, architecture overview, and
  troubleshooting notes.
- README rewritten to reflect the current state of the workspace
  (route engine production-ready, geocoder shelved, downloader stable).
- Stale "sparse triangle" comments across `route/src/server/exclude.rs`
  and adjacent modules updated to "incremental BFS"
  ([#251](https://github.com/butterfly-osm/butterfly-osm/pull/251),
  [#252](https://github.com/butterfly-osm/butterfly-osm/pull/252)) so
  the code matches the algorithm that actually runs.

### Performance reference (Belgium, 2026-05-23)

- 10k×10k distance matrix: **18.3 s**, 1.8× faster than OSRM CH on the
  same dataset.
- 50k×50k Flight gRPC matrix: **9.61 min**, at parity with the
  historical `/table/stream` baseline and well outside what OSRM can
  serve at all (URL-length limits, no streaming).
- `/route` with `avoid_polygons`, warm cache hit: **11 ms**.
- `/route` with `avoid_polygons`, cold miss: **~780 ms** for a 1 km
  rural polygon (was 37 s); **1.16 s** for the E19 motorway corridor.
- `/table` with `avoid_polygons`, warm cache hit: **22 ms** (was
  366 ms before the `Arc<AvoidEntry>` return).

### 2026-04-14

### Changed

- **License**: relicensed from MIT to AGPL-3.0-or-later. See
  [#99](https://github.com/butterfly-osm/butterfly-osm/issues/99) for the
  full rationale. Every workspace crate (`butterfly-common`,
  `butterfly-dl`, `butterfly-route`) now ships under
  AGPL-3.0-or-later. Network-deployed forks must publish source per the
  AGPL §13 requirement. The `LICENSE` file now carries the canonical FSF
  AGPL-3.0 text byte-for-byte. `CONTRIBUTING.md` documents the
  submission-implies-agreement contributor grant.

### Removed
- **butterfly-route**: Experimental PHAST routing implementation and related routing tools
- **benchmarks/**: Deprecated benchmark infrastructure
- **scripts/**: Deprecated utility scripts
- **Planned tool scaffolds**: Removed placeholder directories for butterfly-shrink, butterfly-extract, and butterfly-serve to focus on core functionality first

### Changed
- **Workspace structure**: Simplified to focus on production-ready butterfly-dl and butterfly-common foundation
- **Development focus**: Concentrating on core data acquisition tools before expanding to additional planned tools

## [2.0.1] - 2026-10-13

### Changed
- Last crates.io release of `butterfly-common` and `butterfly-dl`, cut from the 2.0.0 base: the crate pages only carry a notice that no further releases are published there. Tag `v2.0.1`; nothing of the later engine work is in it.

## [2.0.0] - 2025-06-27

### 🌟 Major Milestone: Ecosystem Foundation

**Transformation from single-tool to ecosystem workspace**

### Added
- **🏗️ Workspace Architecture**: Multi-tool Rust workspace with shared components
- **📚 butterfly-common**: Shared library for error handling, geographic algorithms, and utilities
- **🤖 Automated Release Process**: Modern GitHub Actions with multi-platform builds (5 platforms)
- **🔒 Security**: Automatic checksums and integrity verification for all releases
- **📋 Tool Templates**: Standardized structure for future butterfly tools
- **🌍 Enhanced Geographic Intelligence**: Advanced fuzzy matching with semantic understanding
- **🎯 Project Roadmap**: Comprehensive development plan for ecosystem expansion
- **📊 CI Badge**: Added build status badge to README for transparency

### Changed
- **Repository Structure**: Organized as multi-tool workspace
- **Release Process**: Fully automated from tag push to published release (~4 minutes)
- **Performance**: Improved build times while maintaining runtime performance
- **Documentation**: Ecosystem-focused with tool-specific documentation

### Maintained
- **100% Backward Compatibility**: All v1.x APIs and CLI usage preserved
- **Performance**: Same runtime characteristics and memory efficiency
- **Features**: All existing functionality retained

### Performance
- **Build Efficiency**: Shared dependencies across tools
- **Release Speed**: 4-minute automated releases vs 30+ minute manual process
- **Platform Coverage**: 5 platforms (Linux x86_64/ARM64, macOS Intel/Apple Silicon, Windows x86_64)

---

## butterfly-dl Evolution (1.0.0 → 2.0.0)

*For detailed version history, see [butterfly-dl CHANGELOG](./tools/butterfly-dl/CHANGELOG.md)*

### Key Milestones

#### 🚀 **Performance Era** (1.4.x)
- Hurricane-fast downloads: **79% faster** than aria2, **3x faster** than curl
- Memory efficiency: **<1GB RAM** for any file size (including 81GB planet)
- Network resilience with intelligent retry and resume
- Beautiful progress displays with tqdm-style formatting

#### 🧠 **Intelligence Era** (1.2.x - 1.3.x)  
- Geographic-aware fuzzy matching: knows Belgium is in Europe, not Antarctica
- Dynamic source discovery from Geofabrik API
- Semantic error correction: "austrailia" → "australia-oceania" (not "austria")
- Real-time source updates, no hardcoded lists

#### 🏗️ **Architecture Era** (1.0.x - 1.1.x)
- Library + CLI architecture with C FFI bindings
- HTTP-only design for security and simplicity
- Smart connection scaling based on file size
- Comprehensive benchmarking against industry standards

#### 🛠️ **Foundation Era** (0.1.x)
- Multi-connection parallel downloads
- Docker-first development
- Convention over configuration approach
- Production-ready Geofabrik downloader

### Performance Achievements

| Metric | Achievement | Comparison |
|--------|-------------|------------|
| **Speed** | 14.07 MB/s | 79% faster than aria2 |
| **Memory** | <1GB fixed | 4-16x less than alternatives |
| **Reliability** | Smart resume | Network resilience with retry |
| **Intelligence** | Geographic fuzzy matching | Semantic understanding |

---

## Upcoming Tools

### 🔄 **Development Roadmap**

#### **Phase 2: Geometric Operations** 
- **butterfly-shrink**: Polygon-based extraction with GEOS integration
- Target: **10x faster** than osmium extract
- Memory limit: **<2GB** for planet-scale operations

#### **Phase 3: Data Transformation**
- **butterfly-extract**: Advanced filtering and transformation engine  
- Target: **5-10x faster** than osmosis
- Memory limit: **<1GB** for streaming operations

#### **Phase 4: High-Performance Serving**
- **butterfly-serve**: HTTP tile server with intelligent caching
- Target: **10-50x faster** QPS than existing solutions
- Memory limit: **<500MB** baseline + configurable caching

### 🎯 **Ecosystem Goals**

- **10x Performance**: Across all operations vs state-of-the-art
- **Minimal Memory**: Fixed memory usage regardless of data size  
- **Modern Architecture**: Rust's safety + async performance
- **Composable Design**: Unix philosophy applied to OSM processing

---

## Contributing

See [CONTRIBUTING.md](./CONTRIBUTING.md) for ecosystem development guidelines.

### Performance Standards
- All performance claims must be benchmarked
- Memory usage must be predictable and bounded
- Tools must compose via standard streams and formats

### Tool Development
- Each tool has a single, well-defined responsibility
- Shared functionality goes in butterfly-common
- Comprehensive test coverage including performance tests

---

**butterfly-osm** - Hurricane-fast OSM processing for the modern era.