---
name: materialized-views
category: query-acceleration
provides: Materialized views refreshed per partition and used to answer queries
status: verified
verified: 2026-12-11
arrow_major: 60
crates: datafusion-materialized-views@0.3.0
datafusion: 56.0.0
---

# Materialized views

Store the result of a query as Parquet files, recompute only the partitions
whose source files changed, and answer queries on the source table from the
stored result, using
[datafusion-materialized-views](https://github.com/datafusion-contrib/datafusion-materialized-views).

The crate provides the building blocks, not `CREATE MATERIALIZED VIEW`. A
project brings its own table type for views, its own refresh job, and its own
rule for when a view may answer queries. This recipe has all three, for views
stored as Hive-partitioned Parquet files.

Upstream docs: [README], [API docs], [integration test] (the upstream
end-to-end example this recipe started from).

[README]: https://github.com/datafusion-contrib/datafusion-materialized-views
[API docs]: https://docs.rs/datafusion-materialized-views/0.3.0
[integration test]: https://github.com/datafusion-contrib/datafusion-materialized-views/blob/v0.3.0/tests/materialized_listing_table.rs

## Dependencies

Use the DataFusion 56 pin when scaffolding the [base](base.md) project:

```shell
cargo add datafusion@56.0.0
cargo add datafusion-materialized-views@0.3.0
cargo add tokio@1 --features rt-multi-thread,macros
cargo add async-trait@0.1 futures@0.3
```

## Versions

Release numbers of `datafusion-materialized-views` do not follow DataFusion's.
Each release works with one DataFusion major (see the cross-crate matrix in
[base](base.md)):

| datafusion-materialized-views | datafusion | arrow |
|------------------------------:|-----------:|------:|
|                         0.3.0 |         56 |    60 |
|                         0.2.0 |         50 |    56 |
|                 0.1.0 – 0.1.1 |         43 |    53 |

## Code

The program keeps a source table `events` and a materialized view `errors`
(the events with `status >= 500`) in a data directory, both partitioned by
`day`. It has two commands: `sql` runs one SQL statement and `refresh` brings
the view up to date.

It has four parts:

1. `MaterializedView`, a [`TableProvider`] that implements the crate's
   [`Materialized`] trait: a [`ListingTable`] over the view's directory plus
   the query that defines the view. [`register_materialized`] makes the crate
   recognize the type.
2. The [`mv_dependencies`] and [`stale_files`] table functions, which map each
   partition of a view to its source files and report the partitions that are
   older than their sources.
3. `refresh`, which recomputes each stale partition by running the view's
   query filtered to that partition.
4. Query rewriting. The [`ViewMatcher`] optimizer rule adds the view as a
   candidate wherever it can answer part of a query, [`ViewExploitationPlanner`]
   plans the candidates, a cost function picks one, and [`PruneCandidates`]
   removes the rest. `rewrite_readiness` keeps a stale view out.

[`TableProvider`]: https://docs.rs/datafusion/56.0.0/datafusion/catalog/trait.TableProvider.html
[`ListingTable`]: https://docs.rs/datafusion/56.0.0/datafusion/datasource/listing/struct.ListingTable.html
[`Materialized`]: https://docs.rs/datafusion-materialized-views/0.3.0/datafusion_materialized_views/materialized/trait.Materialized.html
[`register_materialized`]: https://docs.rs/datafusion-materialized-views/0.3.0/datafusion_materialized_views/materialized/fn.register_materialized.html
[`mv_dependencies`]: https://docs.rs/datafusion-materialized-views/0.3.0/datafusion_materialized_views/materialized/dependencies/fn.mv_dependencies.html
[`stale_files`]: https://docs.rs/datafusion-materialized-views/0.3.0/datafusion_materialized_views/materialized/dependencies/fn.stale_files.html
[`ViewMatcher`]: https://docs.rs/datafusion-materialized-views/0.3.0/datafusion_materialized_views/rewrite/exploitation/struct.ViewMatcher.html
[`ViewExploitationPlanner`]: https://docs.rs/datafusion-materialized-views/0.3.0/datafusion_materialized_views/rewrite/exploitation/struct.ViewExploitationPlanner.html
[`PruneCandidates`]: https://docs.rs/datafusion-materialized-views/0.3.0/datafusion_materialized_views/rewrite/exploitation/struct.PruneCandidates.html

This is `src/main.rs`:

```rust
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use async_trait::async_trait;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::util::display::array_value_to_string;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::{Result, plan_err};
use datafusion::dataframe::DataFrameWriteOptions;
use datafusion::datasource::file_format::parquet::ParquetFormat;
use datafusion::datasource::listing::{
    ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl,
};
use datafusion::execution::SessionStateBuilder;
use datafusion::execution::context::QueryPlanner;
use datafusion::logical_expr::dml::InsertOp;
use datafusion::logical_expr::utils::conjunction;
use datafusion::logical_expr::{
    LogicalPlan, LogicalPlanBuilder, TableProviderFilterPushDown, TableType,
};
use datafusion::object_store::ObjectStoreExt;
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_planner::{DefaultPhysicalPlanner, PhysicalPlanner};
use datafusion::prelude::*;
use datafusion_materialized_views::materialized::dependencies::{mv_dependencies, stale_files};
use datafusion_materialized_views::materialized::file_metadata::{
    DefaultFileMetadataProvider, FileMetadata,
};
use datafusion_materialized_views::materialized::row_metadata::RowMetadataRegistry;
use datafusion_materialized_views::materialized::{
    ListingTableLike, Materialized, RewriteReadiness, register_materialized,
};
use datafusion_materialized_views::rewrite::exploitation::{
    CandidateMetadata, CostFn, PruneCandidates, ViewExploitationPlanner, ViewMatcher,
};
use futures::{StreamExt, TryStreamExt};

#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().collect();
    let usage = "usage: <data_dir> sql <statement> | <data_dir> refresh";
    let (Some(dir), Some(command)) = (args.get(1), args.get(2)) else {
        return plan_err!("{usage}");
    };
    std::fs::create_dir_all(dir)?;
    let dir = std::fs::canonicalize(dir)?.display().to_string();

    match command.as_str() {
        "sql" => {
            let Some(sql) = args.get(3) else {
                return plan_err!("{usage}");
            };
            let ctx = open(&dir, true).await?;
            ctx.sql(sql).await?.show().await
        }
        "refresh" => {
            // Refresh with query rewriting off, or the view's own query would
            // be rewritten to read the (stale) view.
            let ctx = open(&dir, false).await?;
            for partition in refresh(&ctx, "errors").await? {
                println!("refreshed {partition}");
            }
            Ok(())
        }
        _ => plan_err!("{usage}"),
    }
}

/// A session over `dir` with the base table `events`, the materialized view
/// `errors` and the `mv_dependencies` / `stale_files` table functions.
/// With `rewrite`, queries on `events` that `errors` can answer read `errors`,
/// if `errors` was up to date when the session opened.
async fn open(dir: &str, rewrite: bool) -> Result<SessionContext> {
    // Every Materialized TableProvider type must be registered, or the
    // library does not recognize it as a materialized view.
    register_materialized::<MaterializedView>();

    let state = SessionStateBuilder::new()
        .with_default_features()
        // Plans each rewrite candidate (a `OneOf` node) as a `OneOfExec`...
        .with_query_planner(Arc::new(RewritePlanner))
        // ...and replaces each `OneOfExec` with its cheapest candidate.
        .with_physical_optimizer_rule(Arc::new(PruneCandidates))
        .build();
    let ctx = SessionContext::new_with_state(state);

    let catalogs = Arc::clone(ctx.state().catalog_list());
    let file_metadata = Arc::new(FileMetadata::new(
        Arc::clone(&catalogs),
        Arc::new(DefaultFileMetadataProvider),
    ));
    let row_metadata = Arc::new(RowMetadataRegistry::new(Arc::clone(&file_metadata)));
    ctx.register_udtf(
        "mv_dependencies",
        mv_dependencies(
            Arc::clone(&catalogs),
            Arc::clone(&row_metadata),
            ctx.state().config_options(),
        ),
    );
    ctx.register_udtf(
        "stale_files",
        stale_files(
            catalogs,
            row_metadata,
            file_metadata,
            ctx.state().config_options(),
        ),
    );

    // The base table: Hive-partitioned Parquet files under <dir>/events/
    ctx.sql(&format!(
        "CREATE EXTERNAL TABLE events (
            service VARCHAR, status INT, latency_ms INT, day VARCHAR)
         STORED AS PARQUET PARTITIONED BY (day)
         LOCATION '{dir}/events/'"
    ))
    .await?;

    // The materialized view: its query, stored under <dir>/errors/ and
    // partitioned by `day`. Partition columns go last in the SELECT list.
    // Use the optimized plan: query rewriting compares it with the optimized
    // plans of queries (see Notes).
    let query = ctx
        .sql("SELECT service, status, latency_ms, day FROM events WHERE status >= 500")
        .await?
        .into_optimized_plan()?;
    let errors = Arc::new(MaterializedView::try_new(
        query,
        &format!("{dir}/errors/"),
        &["day"],
    )?);
    ctx.register_table("errors", Arc::clone(&errors) as _)?;

    if rewrite {
        // A stale view gives stale answers: only rewrite queries to views
        // with no stale partitions.
        let stale = ctx
            .sql("SELECT target FROM stale_files('errors') WHERE is_stale")
            .await?
            .count()
            .await?;
        errors.fresh.store(stale == 0, Ordering::Relaxed);

        // Reads the views registered so far: create it after registering them.
        let matcher = ViewMatcher::try_new_from_state(&ctx.state()).await?;
        ctx.add_optimizer_rule(Arc::new(matcher));
    }
    Ok(ctx)
}

/// A materialized view stored as Hive-partitioned Parquet files: a
/// `ListingTable` over the view's directory plus the query that defines it.
#[derive(Debug)]
struct MaterializedView {
    table: ListingTable,
    query: LogicalPlan,
    schema: SchemaRef,
    /// The schema of the files, which do not store the partition columns
    file_schema: SchemaRef,
    /// Whether query rewriting may read this view
    fresh: AtomicBool,
}

impl MaterializedView {
    /// `partition_cols` must be the last columns of `query`'s output.
    fn try_new(query: LogicalPlan, path: &str, partition_cols: &[&str]) -> Result<Self> {
        let schema = query.schema().as_arrow().clone();
        let Some(n) = schema.fields().len().checked_sub(partition_cols.len()) else {
            return plan_err!("more partition columns than output columns");
        };
        if schema.fields()[n..]
            .iter()
            .map(|f| f.name())
            .ne(partition_cols)
        {
            return plan_err!("partition columns {partition_cols:?} must be last in the query");
        }

        let options = ListingOptions::new(Arc::new(ParquetFormat::default()))
            .with_file_extension(".parquet")
            .with_table_partition_cols(
                schema.fields()[n..]
                    .iter()
                    .map(|f| (f.name().clone(), f.data_type().clone()))
                    .collect(),
            );
        let file_schema = Arc::new(schema.project(&(0..n).collect::<Vec<_>>())?);
        let config = ListingTableConfig::new(ListingTableUrl::parse(path)?)
            .with_listing_options(options)
            .with_schema(Arc::clone(&file_schema));

        Ok(Self {
            table: ListingTable::try_new(config)?,
            query,
            schema: Arc::new(schema),
            file_schema,
            fresh: AtomicBool::new(false),
        })
    }
}

impl ListingTableLike for MaterializedView {
    fn table_paths(&self) -> Vec<ListingTableUrl> {
        ListingTableLike::table_paths(&self.table)
    }

    fn partition_columns(&self) -> Vec<String> {
        self.table.partition_columns()
    }

    fn file_ext(&self) -> String {
        self.table.file_ext()
    }
}

impl Materialized for MaterializedView {
    fn query(&self) -> LogicalPlan {
        self.query.clone()
    }

    // `NotReady` views are not used to rewrite queries
    fn rewrite_readiness(&self) -> RewriteReadiness {
        if self.fresh.load(Ordering::Relaxed) {
            RewriteReadiness::Ready
        } else {
            RewriteReadiness::NotReady
        }
    }
}

#[async_trait]
impl TableProvider for MaterializedView {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.table.scan(state, projection, filters, limit).await
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> Result<Vec<TableProviderFilterPushDown>> {
        self.table.supports_filters_pushdown(filters)
    }

    async fn insert_into(
        &self,
        state: &dyn Session,
        input: Arc<dyn ExecutionPlan>,
        insert_op: InsertOp,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.table.insert_into(state, input, insert_op).await
    }
}

/// Recompute each partition of the view `name` whose source files changed
/// since it was written. Returns the refreshed partitions, e.g. `day=2026-12-02/`.
async fn refresh(ctx: &SessionContext, name: &str) -> Result<Vec<String>> {
    let provider = ctx.table_provider(name).await?;
    let Some(view) = provider.downcast_ref::<MaterializedView>() else {
        return plan_err!("{name} is not a materialized view");
    };
    let root = ListingTableLike::table_paths(view)[0].clone();
    let store = ctx.runtime_env().object_store(&root)?;

    // `target` is the URL of a partition directory of the view
    let stale = ctx
        .sql(&format!(
            "SELECT target FROM stale_files('{name}') WHERE is_stale ORDER BY target"
        ))
        .await?
        .collect()
        .await?;
    let mut refreshed = vec![];
    for batch in stale {
        for row in 0..batch.num_rows() {
            let target = ListingTableUrl::parse(array_value_to_string(batch.column(0), row)?)?;

            // 1. Delete the partition's files. Not atomic: readers can see
            //    the partition empty until step 2 finishes.
            let files = store
                .list(Some(target.prefix()))
                .map_ok(|f| f.location)
                .boxed();
            store.delete_stream(files).try_collect::<Vec<_>>().await?;

            // 2. Write the view's query, restricted to this partition's values
            let values: HashMap<String, String> = target
                .prefix()
                .parts()
                .filter_map(|p| {
                    let (k, v) = p.as_ref().split_once('=')?;
                    Some((k.to_string(), v.to_string()))
                })
                .collect();
            let filters = view
                .table
                .options()
                .table_partition_cols
                .iter()
                .map(|(col, ty)| ident(col).eq(cast(lit(values[col].clone()), ty.clone())));
            let job = LogicalPlanBuilder::from(view.query.clone())
                .filter(conjunction(filters).unwrap_or(lit(true)))?
                .build()?;
            ctx.execute_logical_plan(job)
                .await?
                .write_table(name, DataFrameWriteOptions::new())
                .await?;

            // 3. A partition with no rows gets no file, and `stale_files`
            //    reports a partition without files as stale forever. Write an
            //    empty Parquet file to record that it is up to date.
            if store.list(Some(target.prefix())).next().await.is_none() {
                let mut buf = vec![];
                ArrowWriter::try_new(&mut buf, Arc::clone(&view.file_schema), None)?.close()?;
                let path = target.prefix().clone().join("empty.parquet");
                store.put(&path, buf.into()).await?;
            }

            let partition = target.as_str().strip_prefix(root.as_str());
            refreshed.push(partition.unwrap_or(target.as_str()).to_string());
        }
    }
    Ok(refreshed)
}

/// The default planner, plus the planner for the `OneOf` nodes that
/// `ViewMatcher` adds when a view can answer part of a query.
#[derive(Debug)]
struct RewritePlanner;

#[async_trait]
impl QueryPlanner for RewritePlanner {
    async fn create_physical_plan(
        &self,
        logical_plan: &LogicalPlan,
        session: &dyn Session,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        // One cost per candidate plan; the lowest wins. Candidate 0 is the
        // original plan, the others read materialized views: pick a ready view.
        let cost: CostFn = Arc::new(|ctx| {
            let candidates = ctx.rewrite_context().candidates().to_vec();
            ctx.into_candidate_plans()
                .enumerate()
                .map(|(i, _)| match candidates.get(i) {
                    Some(CandidateMetadata::Materialized {
                        readiness: RewriteReadiness::Ready,
                        ..
                    }) => 0.0,
                    _ => 1.0,
                })
                .collect()
        });
        DefaultPhysicalPlanner::with_extension_planners(vec![Arc::new(
            ViewExploitationPlanner::new(cost),
        )])
        .create_physical_plan(logical_plan, session)
        .await
    }
}
```

## Verify

Run each step from `workdir/<project_name>/`, in order. The expected output is
what the commands print to stdout, exactly.

### 1. Build the view

Load six events over three days and refresh the view. 2026-12-03 has no
errors, so its partition of the view is empty.

```shell
rm -rf data
cargo run -q -- data sql "INSERT INTO events VALUES
    ('api', 200, 12, '2026-12-01'), ('api', 500, 85, '2026-12-01'),
    ('web', 503, 40, '2026-12-01'), ('api', 200, 9, '2026-12-02'),
    ('web', 504, 1200, '2026-12-02'), ('api', 200, 5, '2026-12-03')"
cargo run -q -- data refresh
cargo run -q -- data sql "SELECT * FROM errors ORDER BY day, service"
```

Expected output:

```text
+-------+
| count |
+-------+
| 6     |
+-------+
refreshed day=2026-12-01/
refreshed day=2026-12-02/
refreshed day=2026-12-03/
+---------+--------+------------+------------+
| service | status | latency_ms | day        |
+---------+--------+------------+------------+
| api     | 500    | 85         | 2026-12-01 |
| web     | 503    | 40         | 2026-12-01 |
| web     | 504    | 1200       | 2026-12-02 |
+---------+--------+------------+------------+
```

### 2. New source data makes one partition stale

```shell
cargo run -q -- data sql "INSERT INTO events VALUES ('api', 502, 30, '2026-12-02')"
cargo run -q -- data sql "SELECT regexp_replace(target, '^.*/errors/', '') AS partition, is_stale
    FROM stale_files('errors') ORDER BY partition"
```

Expected output:

```text
+-------+
| count |
+-------+
| 1     |
+-------+
+-----------------+----------+
| partition       | is_stale |
+-----------------+----------+
| day=2026-12-01/ | false    |
| day=2026-12-02/ | true     |
| day=2026-12-03/ | false    |
+-----------------+----------+
```

### 3. Queries read the view once it is up to date

`EXPLAIN` lists the files a query reads, and `grep` keeps their table and
partition. While the view is stale, the query reads `events`. After the
refresh, the same query reads `errors`.

```shell
Q="SELECT service, count(*) AS errors FROM events
   WHERE status >= 500 AND day = '2026-12-02' GROUP BY service ORDER BY service"
cargo run -q -- data sql "EXPLAIN $Q" | grep -oE '/data/[a-z]+/day=[0-9-]+' | sort -u
cargo run -q -- data refresh
cargo run -q -- data sql "EXPLAIN $Q" | grep -oE '/data/[a-z]+/day=[0-9-]+' | sort -u
cargo run -q -- data sql "$Q"
```

Expected output:

```text
/data/events/day=2026-12-02
refreshed day=2026-12-02/
/data/errors/day=2026-12-02
+---------+--------+
| service | errors |
+---------+--------+
| api     | 1      |
| web     | 1      |
+---------+--------+
```

## Notes

- **Give the view its optimized plan** (`into_optimized_plan()`). The
  upstream integration test uses `into_unoptimized_plan()`. With that, the
  view still builds and refreshes, but no query is ever rewritten to read it,
  and nothing reports an error. In the unoptimized plan, `status >= 500` is
  `CAST(status AS Int64) >= Int64(500)`, which the view matcher cannot compare
  with the query's optimized filter `status >= Int32(500)`. Check with
  `EXPLAIN` as in step 3.
- **Only views that filter and project one table can answer queries.** The
  view matcher in 0.3.0 handles a single table scan with filters and
  projections, and skips views with an aggregate, join, sort or limit. Such
  views can still be refreshed with `stale_files` (the upstream integration
  test maintains a `COUNT(*) ... GROUP BY` view), but queries must name them.
  The query can aggregate on top: the matcher replaces the part below the
  aggregate, as in step 3.
- **Keep stale views out of query rewriting.** The default
  `rewrite_readiness()` is `Unknown`, which the matcher treats as usable.
  Without the `fresh` check, a query reads the view even when it misses rows
  added since the last refresh, and a view that was never refreshed answers
  with no rows. The check runs once, when the session opens. A long-running
  server must check again after its sources change.
- **A partition with no rows needs a file.** Writing a partition with no rows
  creates no file, and `stale_files` reports a partition without files as
  stale forever, which would keep the view out of query rewriting for good.
  `refresh` writes an empty Parquet file there instead.
- `stale_files` compares modification times: a view partition is stale when it
  is older than the newest source file it depends on (`SELECT * FROM
  stale_files('errors')` shows the times).
- `MaterializedView::try_new` requires the partition columns to be the last
  columns of the view's query, which is where a `ListingTable` puts them.
- **Create `ViewMatcher` after registering the views.** It reads the catalog
  once, so a view registered later is never used.
- `refresh` runs without query rewriting. The refresh job is the view's own
  query, so the matcher would otherwise rewrite it to read the view it is
  rebuilding.
- `refresh` deletes a partition's files and then writes the new ones, which is
  not atomic: a query that runs in between sees the partition empty. If the
  program stops in between, the partition has no files, so the next `refresh`
  rebuilds it.
- The cost function chooses which candidate runs. Candidate 0 is the original
  plan, and the rest read views, in the order of `rewrite_context().candidates()`.
  The one here always prefers a ready view. A real system could compare the
  candidate plans' statistics instead.
- `register_materialized` adds the type to a process-wide registry. Without it,
  `stale_files('errors')` fails with `table 'errors is not a materialized view`.
