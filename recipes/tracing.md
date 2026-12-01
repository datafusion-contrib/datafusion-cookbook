---
name: tracing
category: observability
provides: OpenTelemetry traces of query planning and execution
status: verified
verified: 2026-12-01
arrow_major: 60
crates: datafusion-tracing@56.0.0, instrumented-object-store@56.0.0, opentelemetry@0.31.0, opentelemetry_sdk@0.31.0, opentelemetry-otlp@0.31.1, tracing-opentelemetry@0.32.1
datafusion: 56.0.0
---

# Tracing

Record what a query did and where the time went: one span for each
planning phase, each operator of the physical plan (with DataFusion's
metrics: rows, bytes, compute time) and each file or object store request,
using [datafusion-tracing](https://github.com/datafusion-contrib/datafusion-tracing).

The spans are sent over [OTLP] (the OpenTelemetry Protocol) to any
[OpenTelemetry] collector (Jaeger, Datadog, Grafana Tempo, ...), where each
run of the tool shows up as one trace.

Upstream docs: [README], [API docs], [OTLP example].

[OTLP]: https://opentelemetry.io/docs/specs/otlp/
[OpenTelemetry]: https://opentelemetry.io/
[README]: https://github.com/datafusion-contrib/datafusion-tracing
[API docs]: https://docs.rs/datafusion-tracing/56.0.0
[OTLP example]: https://github.com/datafusion-contrib/datafusion-tracing/blob/main/examples/otlp.rs

## Dependencies

```shell
cargo add datafusion@56.0.0
cargo add datafusion-tracing@56.0.0
cargo add instrumented-object-store@56.0.0
cargo add url@2
cargo add tokio@1 --features rt-multi-thread,macros
cargo add tracing@0.1 tracing-subscriber@0.3
cargo add opentelemetry@0.31 tracing-opentelemetry@0.32
cargo add opentelemetry_sdk@0.31 --features rt-tokio
cargo add opentelemetry-otlp@0.31 --features grpc-tonic
```

Match the `tracing` and OpenTelemetry versions to the ones the
`datafusion-tracing` release you pinned is built and tested with: `tracing`
from the crate's own dependencies, and the four OpenTelemetry crates from
its [examples `Cargo.toml`].

[examples `Cargo.toml`]: https://github.com/datafusion-contrib/datafusion-tracing/blob/56.0.0/examples/Cargo.toml

## Versions

The major version of `datafusion-tracing` matches the DataFusion major
version it works with: `56.a.b` works with any DataFusion `56.x.y`
(arrow 60), and there is a release for each DataFusion major back to 47
(see the cross-crate matrix in [base](base.md)).

The crate depends on `tracing` only. The OpenTelemetry crates are used
in the example below of where to send the spans.

`instrumented-object-store` is released from the same repository with the
same version numbers and all three must line up:

| datafusion | instrumented-object-store | object_store |
|-----------:|--------------------------:|-------------:|
|     56.0.0 |                    56.0.0 |       0.14.2 |
|     55.0.0 |                    55.0.0 |       0.13.2 |
|     54.0.0 |                    54.0.0 |       0.13.2 |
|     53.0.0 |                    53.0.0 |       0.13.2 |
|     52.0.0 |                    52.0.0 |       0.12.4 |
|     51.0.0 |                    51.0.0 |       0.12.4 |
|     50.0.0 |                    50.0.0 |       0.12.3 |
|     49.0.0 |                    49.0.0 |       0.12.3 |
|     48.0.0 |                    48.0.0 |       0.12.1 |
|     47.0.0 |           47.0.0 – 47.0.1 |       0.12.0 |

## Code

Three pieces, each needed once per program:

1. `init_tracing`: connect [`tracing`] to an [OTLP exporter] (at startup).
2. `traced_context`: build the [`SessionContext`] with the instrumentation
   rules and a registry that instruments every object store. Use it
   wherever the project would call [`SessionContext::new()`].
3. A root span around each unit of work ([`#[instrument]`][instrument] on `run`), so all
   the spans of one command land in one trace.

[`tracing`]: https://docs.rs/tracing/0.1/tracing/
[OTLP exporter]: https://docs.rs/opentelemetry-otlp/0.31.0/opentelemetry_otlp/struct.SpanExporter.html
[`SessionContext`]: https://docs.rs/datafusion/56.0.0/datafusion/execution/context/struct.SessionContext.html
[`SessionContext::new()`]: https://docs.rs/datafusion/56.0.0/datafusion/execution/context/struct.SessionContext.html#method.new
[instrument]: https://docs.rs/tracing/0.1/tracing/attr.instrument.html

This `src/main.rs` runs one query over a Parquet file and exports its
trace:

```rust
use std::sync::Arc;

use datafusion::error::{DataFusionError, Result};
use datafusion::execution::SessionStateBuilder;
use datafusion::execution::object_store::{DefaultObjectStoreRegistry, ObjectStoreRegistry};
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::object_store::ObjectStore;
use datafusion::prelude::*;
use datafusion_tracing::{
    InstrumentationOptions, RuleInstrumentationOptions, instrument_rules_with_info_spans,
    instrument_with_info_spans,
};
use instrumented_object_store::instrument_object_store;
use opentelemetry::trace::TracerProvider;
use opentelemetry_sdk::Resource;
use opentelemetry_sdk::trace::SdkTracerProvider;
use tracing::instrument;
use tracing_subscriber::prelude::*;
use url::Url;

/// Name the traces are filed under in the trace viewer.
const SERVICE_NAME: &str = "my-tool";

#[tokio::main]
async fn main() -> Result<()> {
    let path = std::env::args().nth(1).expect("usage: <file.parquet>");

    // Must run inside the tokio runtime: the exporter sends over gRPC.
    let tracer_provider = init_tracing()?;

    let result = run(&path).await;

    // Sends the spans that are still buffered. Without this the last
    // (often all) spans of a short-lived program are lost.
    tracer_provider
        .shutdown()
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    result
}

/// One unit of work = one trace. Every span DataFusion creates while this
/// function runs becomes a child of the `run` span.
#[instrument]
async fn run(path: &str) -> Result<()> {
    let ctx = traced_context();
    ctx.register_parquet("trips", path, ParquetReadOptions::default())
        .await?;
    ctx.sql(
        "SELECT passenger_count, count(*) AS trips FROM trips
         WHERE passenger_count > 0 GROUP BY passenger_count ORDER BY passenger_count",
    )
    .await?
    .show()
    .await
}

/// A SessionContext that emits a span for each planning phase, each
/// operator of the physical plan and each object store request.
fn traced_context() -> SessionContext {
    // One span per ExecutionPlan node, with DataFusion's metrics
    // (output_rows, elapsed_compute, ...) recorded as span attributes.
    let exec_options = InstrumentationOptions::builder()
        .record_metrics(true)
        .build();
    // One span per object store request, for every store the context uses.
    let runtime = RuntimeEnvBuilder::new()
        .with_object_store_registry(Arc::new(TracedObjectStoreRegistry::new()))
        .build_arc()
        .expect("default runtime configuration is valid");
    let state = SessionStateBuilder::new()
        .with_default_features()
        .with_runtime_env(runtime)
        // Register after any other physical optimizer rules
        .with_physical_optimizer_rule(instrument_with_info_spans!(options: exec_options))
        .build();

    // One span per planning phase: analyzer, logical optimizer, physical optimizer.
    let state = instrument_rules_with_info_spans!(
        options: RuleInstrumentationOptions::phase_only(),
        state: state
    );
    SessionContext::new_with_state(state)
}

/// Wraps every object store registered with the context, including the
/// local filesystem store that is there by default, so that each request
/// (get, put, list, ...) is a span named `<url scheme>.<operation>`, e.g.
/// `file.get_ranges` or `s3.put_opts`.
#[derive(Debug)]
struct TracedObjectStoreRegistry {
    inner: DefaultObjectStoreRegistry,
}

impl TracedObjectStoreRegistry {
    fn new() -> Self {
        let registry = Self {
            inner: DefaultObjectStoreRegistry::new(),
        };
        // Re-register the default local filesystem store so it is wrapped too.
        let file_url = Url::parse("file://").unwrap();
        if let Ok(local) = registry.inner.get_store(&file_url) {
            registry.register_store(&file_url, local);
        }
        registry
    }
}

impl ObjectStoreRegistry for TracedObjectStoreRegistry {
    fn register_store(
        &self,
        url: &Url,
        store: Arc<dyn ObjectStore>,
    ) -> Option<Arc<dyn ObjectStore>> {
        let traced = instrument_object_store(store, url.scheme());
        self.inner.register_store(url, traced)
    }

    fn deregister_store(&self, url: &Url) -> Result<Arc<dyn ObjectStore>> {
        self.inner.deregister_store(url)
    }

    fn get_store(&self, url: &Url) -> Result<Arc<dyn ObjectStore>> {
        self.inner.get_store(url)
    }
}

/// Sends `tracing` spans to an OpenTelemetry collector over OTLP/gRPC.
/// The endpoint is `OTEL_EXPORTER_OTLP_ENDPOINT`, default http://localhost:4317.
fn init_tracing() -> Result<SdkTracerProvider> {
    let exporter = opentelemetry_otlp::SpanExporter::builder()
        .with_tonic()
        .build()
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    let tracer_provider = SdkTracerProvider::builder()
        .with_batch_exporter(exporter)
        .with_resource(Resource::builder().with_service_name(SERVICE_NAME).build())
        .build();

    let telemetry = tracing_opentelemetry::layer()
        .with_tracer(tracer_provider.tracer(SERVICE_NAME))
        .with_filter(tracing::level_filters::LevelFilter::INFO);
    tracing_subscriber::registry().with(telemetry).init();
    Ok(tracer_provider)
}
```

## Verify

Start a collector. [Jaeger](https://www.jaegertracing.io/) receives OTLP
on port 4317 and serves a UI and query API on port 16686:

```shell
docker run --rm -d --name jaeger -p 16686:16686 -p 4317:4317 \
    cr.jaegertracing.io/jaegertracing/jaeger:2.14.0
```

Run against the [`testing/data/trips.parquet`](../testing/data/README.md)
fixture (path shown is from `workdir/<project_name>/`), then list the span
names of the newest trace:

```shell
cargo run -- ../../testing/data/trips.parquet
sleep 2   # the collector takes a moment to index the trace
curl -s 'http://localhost:16686/api/traces?service=my-tool&limit=1' \
    | grep -o '"operationName":"[^"]*"' | cut -d'"' -f4 | LC_ALL=C sort -u
```

Expected output of `cargo run`, exactly:

```text
+-----------------+-------+
| passenger_count | trips |
+-----------------+-------+
| 1               | 2     |
| 2               | 3     |
+-----------------+-------+
```

Expected output of `curl`:

```text
AggregateExec
DataSourceExec
FilterExec
ProjectionExec
RepartitionExec
SortExec
SortPreservingMergeExec
analyze_logical_plan
create_physical_plan
file.get_opts
file.get_ranges
optimize_logical_plan
optimize_physical_plan
run
```

Note: `RepartitionExec` and `SortPreservingMergeExec` are missing on a machine
with one core; the other twelve names are always present. An empty result
means no trace arrived: see the first two Notes.

To look at the trace, open http://localhost:16686, pick the service
`my-tool` and click the trace. Stop the collector with `docker stop jaeger`.

## Notes

- **A collector that is not running is not an error.** The program prints
  its results and exits 0, and the spans are dropped silently. Check the
  collector when a trace is missing.
- The endpoint comes from the standard `OTEL_EXPORTER_OTLP_ENDPOINT`
  environment variable (default `http://localhost:4317`), so one binary
  can send to a local Jaeger or a hosted collector without a rebuild.
- **Spans created outside a root span each become their own trace.** Wrap
  each command or request in one span, with `#[instrument]` or
  `async { ... }.instrument(tracing::info_span!("query"))` (from
  `tracing::Instrument`). Arguments of an `#[instrument]` function are
  recorded as span attributes; skip large or secret ones with
  `#[instrument(skip(arg))]`.
- **Register the execution rule after any other physical optimizer rule**,
  so it wraps the final plan.
- `RuleInstrumentationOptions::phase_only()` gives one span per planning
  phase (19 spans for the query above). `::full()` adds one span per
  optimizer rule (95 spans), and `::full().with_plan_diff()` also records
  how each rule changed the plan. Use those to find a slow or misbehaving
  rule; they are noisy otherwise.
- Operator spans are named after the operator (`FilterExec`) and carry
  `datafusion.node` (the `EXPLAIN` line) and `datafusion.metrics.*`
  attributes such as `output_rows`, `elapsed_compute` and, for scans,
  `bytes_scanned` and the pruning counters. An operator span covers the
  time until its output stream is exhausted, including its children.
- Object store spans are named `<url scheme>.<operation>`
  (`file.get_ranges`, `s3.put_opts`) and carry the location, the byte
  ranges requested and the size of the result. `TracedObjectStoreRegistry`
  wraps every store registered on the context, including ones added later
  with `ctx.register_object_store`, so no per-store setup is needed. A
  store that is used directly, without going through the context, is not
  traced.
- The code uses DataFusion's re-export (`datafusion::object_store`), so it
  needs no `object_store` dependency of its own. A project that adds one
  (for S3, GCS, ...) must use the version in the Versions table.
- **To see spans without a collector**, add a layer that prints each span
  to stderr as it closes, with its busy and idle time. Keep the `INFO`
  filter: without it DataFusion's own `DEBUG` logging is printed too.

  ```rust
  use tracing_subscriber::fmt::format::FmtSpan;

  let stderr = tracing_subscriber::fmt::layer()
      .with_span_events(FmtSpan::CLOSE)
      .with_writer(std::io::stderr)
      .with_filter(tracing::level_filters::LevelFilter::INFO);
  tracing_subscriber::registry().with(telemetry).with(stderr).init();
  ```
