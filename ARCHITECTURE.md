# mqtt-exporter — Universal Metrics Pipeline

## Current State (v0.1.x)

A working single-binary MQTT → VictoriaMetrics exporter. Subscribes to configured MQTT topics,
parses JSON payloads, extracts fields per config, and pushes to VM via `/api/v1/import`.

The current architecture works but has the `Backend` trait without a matching `Source` trait —
the MQTT side is wired directly rather than through an abstraction. The next step is to migrate
to a Cargo workspace with a `core` crate that defines the open interfaces, so sources and sinks
can be developed and composed independently.

---

## Target Architecture — Cargo Workspace

```
metrics-pipeline/              # workspace root
├── Cargo.toml                 # [workspace] — lists members, shared deps
├── config.example.toml
├── crates/
│   ├── core/                  # MetricPoint, MetricSource + MetricSink traits, Pipeline
│   ├── source-mqtt/           # MqttSource implementing MetricSource
│   ├── sink-vm/               # VmSink implementing MetricSink
│   ├── sink-prometheus/       # (future) scrape endpoint via axum
│   ├── sink-influx/           # (future) InfluxDB line protocol
│   └── source-proxmox/        # (future) Proxmox API poller
└── bins/
    ├── mqtt-exporter/         # main.rs: wires source-mqtt + configured sinks
    └── proxmox-exporter/      # (future) main.rs: wires source-proxmox + configured sinks
```

### Why workspace now, not later

Defining `core` first means the interfaces are stable before any implementation is written.
Doing it after means touching all existing code twice. The cost of setting up the workspace
is low; the cost of retrofitting it is higher.

### Binaries vs feature flags

No feature flags needed. Each binary's `Cargo.toml` lists only the source/sink crates it
needs — unused crates are never compiled into that binary. The dependency list *is* the
feature selector:

```
mqtt-exporter binary
  depends on: source-mqtt + sink-vm + core
  → proxmox, influx code never compiled in

proxmox-exporter binary (future)
  depends on: source-proxmox + sink-vm + core
  → MQTT code never compiled in
```

Feature flags would only make sense for a single binary with optional compile-time includes.
Multiple focused binaries is cleaner — each is minimal by construction.

### Dependency graph

```
core                           (traits + MetricPoint only — zero internal deps)
  ▲              ▲
source-mqtt    sink-vm         (each depends on core + their own external deps only)
  ▲              ▲
  └─ mqtt-exporter bin ────────┘   (thin: config, CLI, wires source + sinks together)
```

`core` must never depend on any source or sink crate. That's the rule that keeps the
interface clean and prevents circular deps.

### Shared deps via workspace root

```toml
# workspace Cargo.toml
[workspace.dependencies]
tokio      = { version = "1", features = ["full"] }
serde      = { version = "1", features = ["derive"] }
anyhow     = "1"
tracing    = "0.1"
async-trait = "0.1"

# member Cargo.toml references:
tokio = { workspace = true }
```

Each crate opts into shared deps with `workspace = true`. Versions are managed in one place.

---

## Core Types

### MetricPoint (evolving from MetricSample)

```rust
use std::collections::BTreeMap;

pub struct MetricPoint {
    pub name: String,
    pub value: f64,                          // was serde_json::Value — normalise at source
    pub labels: BTreeMap<String, String>,    // was HashMap — BTreeMap gives deterministic order
    pub timestamp_ms: i64,
    pub metric_type: Option<MetricType>,     // needed for Prometheus sink later
}

pub enum MetricType {
    Gauge,
    Counter,
}
```

**Why `f64` not `Value`:** sources are responsible for coercing to numeric. Non-numeric payloads
(strings, nulls, objects) are filtered at the source boundary, not passed downstream.

**Why `BTreeMap`:** deterministic label ordering matters for dedup keys and Prometheus exposition.
The cost over `HashMap` is negligible at label counts in the single digits.

**Why `metric_type: Option`:** push sinks (VM, InfluxDB) ignore it. Prometheus scrape needs it for
`# TYPE` lines. Optional so VM-only deployments don't need to set it.

---

## Traits

### MetricSource (new)

```rust
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

#[async_trait]
pub trait MetricSource: Send + Sync {
    fn name(&self) -> &str;
    async fn run(
        self,
        tx: mpsc::Sender<MetricPoint>,
        shutdown: CancellationToken,
    ) -> Result<(), anyhow::Error>;
}
```

Sources own their async loop. They push `MetricPoint`s onto the channel and exit cleanly when
`shutdown` is cancelled. `main` spawns each source as its own task.

### MetricSink (rename from Backend)

```rust
#[async_trait]
pub trait MetricSink: Send + Sync {
    fn name(&self) -> &str;
    async fn push(&mut self, batch: &[MetricPoint]) -> Result<(), anyhow::Error>;
    async fn flush(&mut self) -> Result<(), anyhow::Error> { Ok(()) }
}
```

Sinks receive batches from the pipeline. `flush` has a default no-op so non-buffering sinks
(future Prometheus scrape) don't need to implement it.

---

## Pipeline

Currently the poll loop in `main.rs` handles batching directly. This should move to
`pipeline.rs` once sources become trait objects.

Responsibilities:
- Receive `MetricPoint`s from `mpsc::Receiver<MetricPoint>`
- Fan out each point to all registered sinks via `sink.push()`
- Drive flush timer via `tokio::select!` + `tokio::time::interval`
- On shutdown: drain the channel, call `flush()` on all sinks, then exit

```
MqttSource ──▶ mpsc::channel ──▶ Pipeline ──┬──▶ VmSink
                                             └──▶ InfluxSink (future)
                                             └──▶ PrometheusSink (future)
```

---

## Source: MQTT (`sources/mqtt.rs`)

### Current config (unchanged)

```toml
[mqtt]
host = "10.0.9.4"
port = 1883
client_id = "mqtt-exporter"

[[topics]]
pattern = "zigbee2mqtt/UPS Plug"
labels = { device = "ups_plug", location = "study" }

  [[topics.fields]]
  path = "power"
  metric = "plug_power_watts"
```

### JSON path resolution

Current: single-level key lookup (`payload.data.get(&field.path)`).
Near-term: dot-notation descent for nested payloads:

```rust
// "state.battery.level" walks the Value tree
fn get_nested<'a>(value: &'a Value, path: &str) -> Option<&'a Value> {
    path.split('.').try_fold(value, |v, key| v.get(key))
}
```

No JSONPath crate needed — dot-notation covers all known use cases.

### Value coercion (at source boundary)

| JSON type | Action |
|---|---|
| Number | `as_f64()` — pass through |
| Boolean | `true → 1.0`, `false → 0.0` |
| String | Check `mappings` config, skip + warn if no mapping |
| Null | Skip silently |
| Array / Object | Skip + warn |

### MQTT wildcard label capture (deferred)

```toml
[[topics]]
pattern = "zigbee2mqtt/+"
capture_labels = ["device"]   # first + segment becomes device="<value>"
```

Deferred until there's a concrete use case with enough devices to justify it.

---

## Sink: VictoriaMetrics (`sinks/vm.rs`)

### Current config

```toml
[[backends.backend]]
name = "victoria_metrics"
endpoint = "http://10.0.8.3:8428/api/v1/import"
buffer_size = 1000
```

### Wire format

Newline-delimited JSON, one `VMSample` per line:

```json
{"metric":{"__name__":"plug_power_watts","device":"ups_plug"},"values":[141.0],"timestamps":[1774912099239]}
```

`VMSample` is a private serialisation struct inside `sinks/vm.rs`. It is not exposed as a public
type — it exists only to drive `serde_json::to_string`.

### Batching

Currently: buffer per time-series keyed by metric name. Values/timestamps accumulate as a
`Vec` per series, flushed together. This is correct for VM's bulk import format and should be
kept.

---

## Sink: Prometheus (`sinks/prometheus.rs`) — Future

- Spawns an `axum` HTTP server on a configurable bind address
- Maintains `RwLock<HashMap<(String, BTreeMap<String,String>), MetricPoint>>` of latest values
- `push()` updates the map; `GET /metrics` renders Prometheus exposition format
- Needs `metric_type` from `MetricPoint` for `# TYPE` lines
- Acts as both a `MetricSink` (write path) and an HTTP server (read path)

---

## Graceful Shutdown

Currently: `Ctrl-C` terminates abruptly. No final flush.

Target flow using `tokio_util::sync::CancellationToken`:

```
tokio::signal::ctrl_c() ──▶ token.cancel()
                              │
                              ├──▶ MqttSource exits its run() loop
                              └──▶ Pipeline drains channel, calls flush() on all sinks
```

Add `tokio-util` to dependencies for `CancellationToken`.

---

## Dependency Notes

Current `Cargo.toml` has some unused or to-revisit entries:

| Crate | Status |
|---|---|
| `prometheus` | Unused — added early, not yet needed. Remove until Prometheus sink is built |
| `config` | Unused — config loading uses `toml` directly now. Remove |
| `lazy_static` | Used for HTTP client in config.rs — replace with `std::sync::OnceLock` |
| `tokio-util` | Not yet added — needed for `CancellationToken` |
| `axum` | Not yet added — needed for Prometheus scrape sink |
| `futures` | Not yet added — needed for `select_all` if per-backend intervals are added |

---

## Implementation Phases

### Phase 1 — Open the interfaces (next)
- Add `MetricSource` trait to `sources/mod.rs`
- Refactor `MqttClient` into `MqttSource` implementing that trait
- Rename `Backend` → `MetricSink`, `backends/` → `sinks/`
- Rename `MetricSample` → `MetricPoint`, migrate to `f64` + `BTreeMap`
- Add graceful shutdown via `CancellationToken`
- Move pipeline fan-out logic out of `main.rs` into `pipeline.rs`
- Clean up unused deps (`prometheus`, `config`, `lazy_static`)

### Phase 2 — Prometheus scrape sink
- Add `axum` dep
- Implement `PrometheusSink` with `/metrics` endpoint
- Validates that push and pull sinks coexist in the pipeline
- Add `metric_type` to `MetricPoint` and wire it through `MqttSource` config

### Phase 3 — Nested JSON paths + string mappings
- Dot-notation path descent in `MqttSource`
- `mappings` field in `TopicFieldConfig` for string → f64 coercion
- Required for Frigate event topics and HA boolean sensors

### Phase 4 — Additional sources and workspace split
- Convert to Cargo workspace when a second binary is needed
- `source-proxmox`: HTTP polling of Proxmox API for node/VM metrics
- `sink-influx`: InfluxDB line protocol push
- MQTT wildcard `capture_labels`

---

## Deferred / Explicit Non-Goals

| Feature | Reason |
|---|---|
| Prometheus remote-write | Protobuf + snappy, not needed for VM |
| Multi-broker MQTT | Add only if needed |
| SIGHUP config reload | Nice, not MVP |
| mTLS | Basic TLS first |
| MQTT v5 | v3.1.1 sufficient for z2m/Frigate/HA |
| Per-sink buffer sizes | Single shared pipeline buffer is simpler and sufficient |
