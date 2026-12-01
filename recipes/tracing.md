---
name: tracing
category: observability
provides: OpenTelemetry traces of query planning and execution
status: verified
verified: 2026-11-30
arrow_major: 60
crates: datafusion-tracing@56.0.0, opentelemetry@0.31.0, opentelemetry_sdk@0.31.0, opentelemetry-otlp@0.31.1, tracing-opentelemetry@0.32.1
datafusion: 56.0.0
---

# Tracing

Record what a query did and where the time went: one span for each
planning phase and each operator of the physical plan, with DataFusion's
metrics (rows, bytes, compute time) attached, using
[datafusion-tracing](https://github.com/datafusion-contrib/datafusion-tracing).

The spans are sent over [OTLP] (the OpenTelemetry Protocol) to any
[OpenTelemetry] collector (Jaeger, Datadog, Grafana Tempo, ...), where each
run of the tool shows up as one trace.

[OTLP]: https://opentelemetry.io/docs/specs/otlp/
[OpenTelemetry]: https://opentelemetry.io/

## Dependencies

This recipe is verified with DataFusion 56 (arrow 60), so use that pin
instead of the [base](base.md) default:

```shell
cargo add datafusion@56.0.0
cargo add datafusion-tracing@56.0.0
cargo add tokio@1 --features rt-multi-thread,macros
cargo add tracing@0.1 tracing-subscriber@0.3
cargo add opentelemetry@0.31 tracing-opentelemetry@0.32
cargo add opentelemetry_sdk@0.31 --features rt-tokio
cargo add opentelemetry-otlp@0.31 --features grpc-tonic
```

Match the `tracing` and OpenTelemetry versions to the ones the
`datafusion-tracing` release you pinned is built and tested with: `tracing`
from the crate's own dependencies, and the four OpenTelemetry crates from
its [examples `Cargo.toml`] (the crate itself does not depend on them). The
versions above are the ones for 56.0.0. When moving to another
`datafusion-tracing` release, take all of them from that release rather than
bumping one at a time.

[examples `Cargo.toml`]: https://github.com/datafusion-contrib/datafusion-tracing/blob/56.0.0/examples/Cargo.toml

## Versions

The major version of `datafusion-tracing` matches the DataFusion major
version it works with: `56.a.b` works with any DataFusion `56.x.y`
(arrow 60), and there is a release for each DataFusion major back to 47
(see the cross-crate matrix in [base](base.md)). Only 56.0.0 is verified
here. `datafusion-tracing` 56.0.0 needs Rust 1.95 or later.

The crate depends on `tracing` only. The OpenTelemetry crates are this
recipe's choice of where to send the spans and are not tied to an arrow
version.

## Code

Three pieces, each needed once per program:

1. `init_tracing`: connect `tracing` to an OTLP exporter (at startup).
2. `traced_context`: build the `SessionContext` with the instrumentation
   rules. Use it wherever the project would call `SessionContext::new()`.
3. A root span around each unit of work (`#[instrument]` on `run`), so all
   the spans of one command land in one trace.

This `src/main.rs` runs one query over a Parquet file and exports its
trace:

```rust
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::SessionStateBuilder;
use datafusion::prelude::*;
use datafusion_tracing::{
    InstrumentationOptions, RuleInstrumentationOptions, instrument_rules_with_info_spans,
    instrument_with_info_spans,
};
use opentelemetry::trace::TracerProvider;
use opentelemetry_sdk::Resource;
use opentelemetry_sdk::trace::SdkTracerProvider;
use tracing::instrument;
use tracing_subscriber::prelude::*;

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
/// optimizer rule and each operator of the physical plan.
fn traced_context() -> SessionContext {
    // One span per ExecutionPlan node, with DataFusion's metrics
    // (output_rows, elapsed_compute, ...) recorded as span attributes.
    let exec_options = InstrumentationOptions::builder()
        .record_metrics(true)
        .build();
    let state = SessionStateBuilder::new()
        .with_default_features()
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
optimize_logical_plan
optimize_physical_plan
run
```

`RepartitionExec` and `SortPreservingMergeExec` are missing on a machine
with one core; the other ten names are always present. An empty result
means no trace arrived: see the first two Notes.

To look at the trace, open http://localhost:16686, pick the service
`my-tool` and click the trace. Stop the collector with `docker stop jaeger`.

## Notes

- **A collector that is not running is not an error.** The program prints
  its results and exits 0, and the spans are dropped silently. Check the
  collector when a trace is missing.
- **Call `tracer_provider.shutdown()` before exiting**, on the error path
  too (the code above keeps the `Result` and returns it after the
  shutdown). Spans are exported in batches in the background, so a command
  line tool that returns from `main` without it loses its trace.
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
  phase (15 spans for the query above). `::full()` adds one span per
  optimizer rule (91 spans), and `::full().with_plan_diff()` also records
  how each rule changed the plan. Use those to find a slow or misbehaving
  rule; they are noisy otherwise.
- Operator spans are named after the operator (`FilterExec`) and carry
  `datafusion.node` (the `EXPLAIN` line) and `datafusion.metrics.*`
  attributes such as `output_rows`, `elapsed_compute` and, for scans,
  `bytes_scanned` and the pruning counters. An operator span covers the
  time until its output stream is exhausted, including its children.
- **To trace file and object store I/O**, add
  `instrumented-object-store@56.0.0`, `object_store@0.14.2` and `url@2`, and
  register a wrapped store on the context. Each `get`, `put` and `list`
  becomes a span such as `local_fs.get_ranges` with the location and byte
  ranges:

  ```rust
  let store = instrumented_object_store::instrument_object_store(
      std::sync::Arc::new(object_store::local::LocalFileSystem::new()),
      "local_fs",
  );
  ctx.register_object_store(&url::Url::parse("file://").unwrap(), store);
  ```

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

- Works together with the [variant](variant.md) recipe: build the context
  with `traced_context()`, then call `.enable_url_table()` and
  `register_all(&mut ctx)` on it as usual.
- Upstream docs: [README](https://github.com/datafusion-contrib/datafusion-tracing),
  [API docs](https://docs.rs/datafusion-tracing/56.0.0),
  [OTLP example](https://github.com/datafusion-contrib/datafusion-tracing/blob/main/examples/otlp.rs).
