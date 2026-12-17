# geofencing

Shared fence definitions and the foundation for Tuvok's geofencing service.
GCP PostgreSQL is the source of truth. Carter will maintain client fences;
political and operational fences share the catalog. The previous application's
files are preserved under `deprecated/` and are not imported by this service.

## Run on thror

Requires Python 3.12+, uv, and the sibling `tuvok-shared` checkout. Like
`onstar-integration`, this application uses FastAPI, shared Tuvok PostgreSQL
connections, SQL schema modules, repositories, and startup lifespan management.

```bash
cd /home/thror/repos/stage/geofencing
uv sync
uv run --env-file .env.staging uvicorn main:app --host 127.0.0.1 --port 10006 --reload
```

Configure `DB_HOST`, `DB_PORT`, `DB_NAME`, `DB_USER`, and `DB_PASSWORD` in
`.env.staging`. See `.env.example` for the non-secret connection settings.
Environment files are ignored by Git and excluded from Docker builds.

The existing telematics Cloud SQL proxy is documented at `10.9.0.19:15432`
for clients on thror; containers on durin's shared Docker network use
`telematics-proxy:5432`. These connect to the same Cloud SQL instance.
Use `DB_NAME=geofencing`. The proxy handles GCP authentication; application
connections use the database username/password. A separate GCP login is not
required by this initial application.

`GET /health` reports process health. `GET /ready` checks PostgreSQL connectivity.
OpenAPI documentation is at `http://127.0.0.1:10006/docs`.

## Startup and storage

Every boot connects to PostgreSQL and applies the schema inside a transaction,
with an advisory lock to serialize concurrent startups. Tables and indexes use
`CREATE ... IF NOT EXISTS`; revision functions and triggers are refreshed.
Startup fails if schema initialization fails, and the connection pool is closed.
Existing rows are preserved. Future changes to existing columns must include
explicit, repeatable `ALTER TABLE` statements in the schema modules.

The first boot enables PostGIS if it is missing, requiring an extension-capable
database account. Subsequent boots need ownership of the service's tables and
functions to apply schema updates. This matches the startup-managed schema
pattern in OnStar; the schema-owning login should not be shared with Carter.

`geofences` stores UUID IDs, names, descriptions, category (`client`, `political`,
or `operational`), optional external `client_id`, active status, revision numbers,
timestamps, and database actors. Client fences require a nonblank `client_id`.
Client IDs are text so Carter's identifier format is not assumed.

Geometry is WGS84 / SRID 4326, using longitude before latitude. Polygon fences
accept valid, nonempty Polygon or MultiPolygon geometries. Circle fences store
a Point center and a finite positive `radius_feet`. Shape consistency and
coordinate ranges are checked in PostgreSQL, with a GiST index on geometry.
Distance-based circle queries in SQL will need geographic distance calculations
(with `radius_feet * 0.3048` as meters), not
planar distances on longitude/latitude coordinates.

Every insert or update automatically records a complete definition in
`geofence_revisions`, including GeoJSON, through database triggers. IDs are
stable, updates increment the revision, and creation metadata is preserved.
Even a no-op UPDATE creates a new revision; membership hashes will be based on
fence IDs, not these edit revision numbers. The audit actor is the database
login, not a Carter employee identity. Retire fences with `active = FALSE`;
revision foreign keys prevent deleting fences that have history.

`GeofenceRepository` reads the active catalog, individual definitions, and
revision history. There are no fence-editing or calculation HTTP endpoints yet.
Carter identities, per-client write permissions, protected political fences,
and operational-fence writer permissions are not provisioned by startup.
Do not give Carter the schema owner's credentials. Restricted writer roles
and policies must be added before enabling Carter edits; such roles will also
need appropriate permissions for trigger-driven revision inserts.

## Geofence calculator

`calculator/` is a second service in this repository (container
`geofence-calculator`, port 10007). It reads every `tuvok-telemetry` message
with coordinates, works out which active fences contain them, and publishes one
`vehicle.geofence.membership` event per message to `TUVOK_GEOFENCE_TOPIC`. It
keeps no per-vehicle state: enter/exit transitions, boundary hysteresis and
durations belong to a later consumer of these events.

```bash
GEOFENCE_CALCULATOR_SUBSCRIPTION=geofence-calculator-staging \
  uv run --env-file .env.staging uvicorn calculator.main:app --host 127.0.0.1 --port 10007
```

| Setting | Default | |
|---|---|---|
| `TUVOK_GEOFENCE_TOPIC` | required | Topic for membership events (must exist). |
| `GOOGLE_PROJECT_ID` | | Needed when topic/subscription names are bare IDs. |
| `TELEMETRY_TOPIC` | `tuvok-telemetry` | |
| `GEOFENCE_CALCULATOR_SUBSCRIPTION` | `geofence-calculator` | Created at startup, filtered to `attributes:has_coordinates`, 1-day retention. Use a different name per environment. |
| `GEOFENCE_CALCULATOR_STREAMS` | `12` | Parallel Pub/Sub streams; see [Throughput](#throughput). |
| `GEOFENCE_MARGIN_FEET` | `300` | Edge distances and near fences are reported within this margin. |
| `GEOFENCE_CATALOG_REFRESH_SECONDS` | `30` | How often to check for added, edited or retired fences. |
| `GEOFENCE_CATALOG_STALE_SECONDS` | `300` | Health reports `catalog_stale` after refreshes fail this long. |
| `GEOFENCE_REPORT_SECONDS` | `60` | Interval for publish-failure and invalid-message warnings. |

It also uses the `DB_*` settings above; it only reads the catalog and never
applies the schema.

### Evaluation

The active fences are loaded into memory at startup (startup fails if they
cannot be read) and reloaded whenever the version of the active catalog (a hash
of every active fence ID and revision) changes. A fence that cannot be built is
logged and skipped, and counted in `/health`, rather than blocking the rest.

* **Inside** is decided in longitude/latitude, the same way PostGIS
  `ST_Intersects` decides it on the stored geometry: straight edges in
  longitude/latitude, holes are outside, and a point on an edge is inside.
* **Distances** are reported in feet, like Tuvok's other imperial units. They
  are computed in meters in a projection centred on each fence (edges
  densified to about 1 km first, so long straight edges keep their shape) and
  converted. Circles use the geodesic distance from their centre and the
  table's `radius_feet`.
* **Measuring in SQL:** `::geography` treats every edge as a great-circle arc,
  which on a 600 km edge along a parallel sits about 5.7 km from the line
  the map draws. Run `ST_Segmentize` before casting, e.g.
  `ST_Distance(ST_Segmentize(ST_Boundary(geom), 0.001)::geography, point::geography)`;
  measured that way, PostGIS and the calculator agree to within 8 cm.
* For speed, each fence also has an inner shape (shrunk by the margin) and an
  outer shape (grown by the margin). A point deep inside reports no distance; a
  point beyond the outer shape leaves the fence out; only points in the band
  between are measured. A fence narrower than twice the margin has no inner
  shape, so every point inside it reports its distance to the edge.

### Throughput

The Pub/Sub client confirms receipt of each response with a blocking call
before it reads the next one. Pub/Sub can send as little as one message per
response, as it appeared to for the December 2026 backlog, so a stream may handle
only one message per round trip: about 30 a second at 30 ms. With a single
stream the calculator fell a day behind while almost idle.

It therefore reads through `GEOFENCE_CALCULATOR_STREAMS` streams. Against a
simulated Pub/Sub with 30 ms calls and one message per response, 1, 8, 12 and
16 streams handled 30, 238, 313 and 242 messages a second: past about 12, the
streams compete for the CPU. Responses with several messages go faster.

All streams share one evaluation thread. Do not add more: evaluating the same
fences on two threads at once can crash the process.

### Membership events

```json
{
  "version": 2,
  "event_id": "…",
  "telemetry_event_id": "…",
  "vehicle_id": "…",
  "vin": "1FT…",
  "observed_at": 1764850000000,
  "published_at": 1764850000450,
  "coordinates": {"latitude": 39.7445, "longitude": -104.9890},
  "catalog_version": "3f1c…",
  "margin_feet": 300.0,
  "fences": [
    {"fence_id": "…", "name": "Lot A", "category": "client", "client_id": "123",
     "revision": 4, "distance_to_edge_feet": 135.2}
  ],
  "near_fences": [
    {"fence_id": "…", "name": "Lot B", "category": "client", "client_id": "123",
     "revision": 2, "distance_feet": 41.7}
  ]
}
```

* `observed_at` is when the coordinates were observed. Version 2 dropped
  `source` (the device that reported them): version 2 telemetry carries no
  devices. The calculator reads version 1 and version 2 telemetry.
* An event is published even when `fences` is empty; that is how a consumer
  sees a vehicle leave its last fence.
* "Is the vehicle in fence X" is answered by `fences` alone. `near_fences`
  exists only for ignoring GPS jitter at boundaries.
* `catalog_version` lets a consumer tell a vehicle moving from a fence being
  edited or retired.
* `event_id` is derived from `telemetry_event_id` and `catalog_version`, so a
  redelivered message evaluated against the same catalog repeats its
  `event_id`.
* Attributes: `event_type`, `schema_version`, `vehicle_id`, `vin`,
  `catalog_version`, plus `has_fences` and `has_near_fences` when those lists
  are not empty.
* The topic is internal. One event can list several clients' fences, so there
  are no `aud_<client>` attributes; client-facing events come from the
  downstream consumer.

### Delivery and health

Telemetry is acked only after its membership event is published and nacked
(redelivered) when publishing fails, so an outage of the output topic loses
nothing within the subscription's retention. Messages without valid coordinates
are acked and counted. Every `GEOFENCE_REPORT_SECONDS`, publish failures are
logged as a WARNING (ERROR when nothing was published), and invalid messages as
a WARNING.

`GET /health` returns `ok`, `catalog_stale` (catalog refreshes failing for
`GEOFENCE_CATALOG_STALE_SECONDS`; the last good catalog stays in use), or
`unavailable` with HTTP 503 when any Pub/Sub stream has stopped. It includes
the catalog version, fence and skipped-fence counts, load times, the last
refresh error and message counts.

`GET /metrics` serves Prometheus metrics for the dashboards in the
`tuvok-monitoring` repository. It needs no token, so don't route it publicly.

| Metric | Meaning |
| --- | --- |
| `geofence_calculator_messages_total{outcome}` | The `/health` message counts |
| `geofence_calculator_evaluation_seconds` | Time to handle one message. One thread does this, so it limits messages per second |
| `geofence_calculator_delay_seconds` | From `observed_at` to the membership event being published |
| `geofence_calculator_fences{state}` | Fences in use (`active`) and not enforced because they could not be built (`skipped`) |
| `geofence_calculator_catalog_checked_timestamp_seconds` | Last successful check for fence changes |

Fence edits reach a vehicle on its next reported coordinates. A vehicle that
reports rarely keeps its old membership until then.

## Tests

```bash
uv run pytest
```

Database tests are opt-in. They create and drop only randomly named test schemas
in the explicitly configured database, leaving application rows untouched.
Enable PostGIS by starting the application once before running these tests.

```bash
GEOFENCING_TEST_DATABASE=1 uv run --env-file .env.staging pytest
```

The Dockerfile uses the same additional build context as OnStar:

```bash
docker build --build-context tuvok-shared=../tuvok-shared -t geofencing:local .
```

`docker-compose.yaml` targets durin's existing proxy network and uses
`.env.production` by default (`GEOFENCING_ENV_FILE` can select another file).
It overrides the database host/port for the Docker network and exposes port
10006 on durin's private interface. Database environment files stay on the host.
No production containers are deployed by installing or starting this checkout.
The first deployment needs separate setup; subsequent replacements must use
durin's recovery-preserving `container-deploy` helper described in the parent
`AGENTS.md`.
