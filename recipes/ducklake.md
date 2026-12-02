---
name: ducklake
category: file-formats
provides: Read and write DuckLake tables (SQLite catalog, Parquet data)
status: verified
verified: 2026-12-02
arrow_major: 59
crates: datafusion-ducklake@0.9.0
datafusion: 55.0.0 - 55.3.0
---

# DuckLake

Create, write and query [DuckLake](https://ducklake.select) tables with
[datafusion-ducklake](https://github.com/datafusion-contrib/datafusion-ducklake).
DuckLake is a lakehouse format that keeps its catalog (schemas, tables,
snapshots, file lists) in a SQL database and the data in Parquet files. This
recipe keeps the catalog in a local SQLite file, so it needs no server.

It provides transactional `INSERT` / `UPDATE` / `DELETE` on Parquet-backed
tables, a snapshot for each commit, and queries of a table as of an
earlier snapshot.

Upstream docs: [README], [COMPATIBILITY.md] (backends, types, limitations),
[API docs].

[README]: https://github.com/datafusion-contrib/datafusion-ducklake/blob/v0.9.0/README.md
[COMPATIBILITY.md]: https://github.com/datafusion-contrib/datafusion-ducklake/blob/v0.9.0/COMPATIBILITY.md
[API docs]: https://docs.rs/datafusion-ducklake/0.9.0

## Dependencies

```shell
cargo add datafusion@55.0.0
cargo add datafusion-ducklake@0.9.0 --features write-sqlite
cargo add tokio@1 --features rt-multi-thread,macros
```

Reading a SQLite catalog works with the crate's default features;
`write-sqlite` adds the writer (`SqliteMetadataWriter`) used below. SQLite
itself is compiled in (through `sqlx`), so nothing needs to be installed.

## Versions

`datafusion-ducklake` has its own version numbers; each release works with
one DataFusion major version:

| datafusion-ducklake | datafusion | arrow |
|--------------------:|-----------:|------:|
|       0.8.0 – 0.9.0 |         55 |    59 |
|       0.4.0 – 0.7.0 |         54 |    58 |
|       0.2.0 – 0.3.1 |         53 |    58 |
|       0.1.0 – 0.1.2 |         52 |    57 |
|       0.0.6 – 0.0.7 |         51 |    57 |
|       0.0.1 – 0.0.5 |         50 |    56 |

There is no release for DataFusion 56 (arrow 60) yet. See the cross-crate
matrix in [base](base.md) before combining it with other recipes.

## Code

`open_lake` is the part to reuse: call it wherever the project would call
`SessionContext::new()`. It opens (or creates) the lake in a directory
and registers it as the catalog `lake`, so tables are named
`lake.<schema>.<table>`.

This `src/main.rs` opens a lake and runs each SQL statement given on the
command line:

```rust
use std::path::Path;
use std::sync::Arc;

use datafusion::error::{DataFusionError, Result};
use datafusion::prelude::*;
use datafusion_ducklake::{
    DuckLakeCatalog, DuckLakeError, MetadataProvider, MetadataWriter, SqliteMetadataProvider,
    SqliteMetadataWriter, register_ducklake_functions,
};

#[tokio::main]
async fn main() -> Result<()> {
    let mut args = std::env::args().skip(1);
    let lake_dir = args.next().expect("usage: <lake_dir> <sql>...");

    let ctx = open_lake(Path::new(&lake_dir)).await?;
    for sql in args {
        ctx.sql(&sql).await?.show().await?;
    }
    Ok(())
}

/// Opens the DuckLake stored in `lake_dir`, creating it if needed, and
/// registers it as the catalog `lake`: tables are `lake.<schema>.<table>`.
///
/// `lake_dir/catalog.db` is the SQLite catalog database (schemas, tables,
/// snapshots, file lists) and `lake_dir/data/` holds the Parquet data files.
async fn open_lake(lake_dir: &Path) -> Result<SessionContext> {
    let data_dir = lake_dir.join("data");
    std::fs::create_dir_all(&data_dir)?;
    // mode=rwc creates the database file if it does not exist
    let conn = format!("sqlite:{}?mode=rwc", lake_dir.join("catalog.db").display());

    // new_with_init creates the DuckLake catalog tables if they are missing.
    let writer = SqliteMetadataWriter::new_with_init(&conn).await.map_err(ext)?;
    // Stored in the catalog as an absolute path; a no-op if already set.
    let data_path = data_dir.canonicalize()?;
    writer
        .set_data_path(data_path.to_str().expect("data path is valid UTF-8"))
        .map_err(ext)?;

    // A new catalog has no schemas, and CREATE SCHEMA is not supported from
    // SQL, so create `main` with the writer API the first time.
    let provider = Arc::new(SqliteMetadataProvider::new(&conn).await.map_err(ext)?);
    let current = provider.get_current_snapshot().map_err(ext)?;
    if provider.get_schema_by_name("main", current).map_err(ext)?.is_none() {
        let snapshot = writer.create_snapshot().map_err(ext)?;
        writer.get_or_create_schema("main", None, snapshot).map_err(ext)?;
    }

    // with_writer makes the catalog writable (CREATE TABLE, INSERT, UPDATE,
    // DELETE); DuckLakeCatalog::new(provider) gives a read-only catalog.
    let catalog = DuckLakeCatalog::with_writer(provider.clone(), Arc::new(writer)).map_err(ext)?;

    // enable_url_table lets SQL read files by path: FROM 'trips.parquet'
    let ctx = SessionContext::new().enable_url_table();
    DuckLakeCatalog::register(&ctx, "lake", catalog);
    // Adds ducklake_snapshots(), ducklake_table_at(), ducklake_list_files(), ...
    register_ducklake_functions(&ctx, provider);
    Ok(ctx)
}

fn ext(e: DuckLakeError) -> DataFusionError {
    DataFusionError::External(Box::new(e))
}
```

## Verify

Run from `workdir/<project_name>/` against the
[`testing/data/trips.parquet`](../testing/data/README.md) fixture. The
statements create a table, load the Parquet file into it, delete a row,
query the table, list the snapshots, and query the table as it was before
the delete. Start from an empty lake, since `CREATE TABLE` fails if the
table exists:

```shell
rm -rf lake
cargo run -- lake \
  "CREATE TABLE lake.main.trips (passenger_count INT)" \
  "INSERT INTO lake.main.trips SELECT * FROM '../../testing/data/trips.parquet'" \
  "DELETE FROM lake.main.trips WHERE passenger_count = 0" \
  "SELECT passenger_count, count(*) AS trips FROM lake.main.trips GROUP BY passenger_count ORDER BY passenger_count" \
  "SELECT snapshot_id, changes FROM ducklake_snapshots()" \
  "SELECT count(*) AS trips_before_delete FROM ducklake_table_at('main', 'trips', 3)"
```

Expected output, exactly:

```text
++
++
+-------+
| count |
+-------+
| 6     |
+-------+
+-------+
| count |
+-------+
| 1     |
+-------+
+-----------------+-------+
| passenger_count | trips |
+-----------------+-------+
| 1               | 2     |
| 2               | 3     |
+-----------------+-------+
+-------------+-----------------------------------------------------------+
| snapshot_id | changes                                                   |
+-------------+-----------------------------------------------------------+
| 1           | {schemas_created: [main]}                                 |
| 2           | {tables_created: [main.trips], tables_inserted_into: [1]} |
| 3           | {tables_inserted_into: [1]}                               |
| 4           | {tables_deleted_from: [1]}                                |
+-------------+-----------------------------------------------------------+
+---------------------+
| trips_before_delete |
+---------------------+
| 6                   |
+---------------------+
```

Then check that the lake persisted, by querying it from a new process:

```shell
cargo run -- lake "SELECT count(*) AS trips FROM lake.main.trips"
find lake -type f | sed -E 's/[0-9a-f-]{36}/<uuid>/' | sort
```

Expected output, exactly:

```text
+-------+
| trips |
+-------+
| 5     |
+-------+
lake/catalog.db
lake/data/main/trips/<uuid>.parquet
lake/data/main/trips/<uuid>.parquet
```

The two Parquet files are the inserted rows and the positions the `DELETE`
removed.

## Notes

- **Create the schema with the writer API.** A new catalog has no schemas,
  not even `main`: SQL against it fails with `failed to resolve schema:
  main`, and `CREATE SCHEMA` fails with `Registering new schemas is not
  supported`. `open_lake` creates `main` the first time it runs.
- **`CREATE TABLE ... AS SELECT` is rejected** (`CREATE TABLE AS SELECT
  with rows is not supported`). Use `CREATE TABLE` with a column list, then
  `INSERT INTO ... SELECT`.
- `INSERT`, `UPDATE` and `DELETE` return one `count` row. Each commits one
  snapshot. Data files are never changed: `DELETE` writes a delete file and
  `UPDATE` writes a delete file plus a new data file.
- **Time travel is a table function**, since DataFusion has no `AS OF`
  syntax: `ducklake_table_at('<schema>', '<table>', <snapshot_id>)`. The
  third argument can also be a timestamp. To pin a whole catalog to one
  snapshot, build it with `DuckLakeCatalog::with_snapshot(provider, id)`
  instead of `with_writer`.
- `register_ducklake_functions` also adds `ducklake_table_info()`,
  `ducklake_list_files()` and the change feeds `ducklake_table_changes`,
  `ducklake_table_insertions` and `ducklake_table_deletions`, which take
  `('<schema>.<table>', <start_snapshot>, <end_snapshot>)`.
- **The data path is stored in the catalog as an absolute path**, so a lake
  directory cannot be moved or copied to another machine as is. Data in
  object storage (a `s3://bucket/prefix/` data path plus a registered
  `object_store` 0.13 store) is described in the upstream [README] and was
  not tested for this recipe.
- **The DuckDB `ducklake` extension cannot attach a catalog that 0.9.0
  created.** DuckDB 2.0.1 fails with `Referenced column "next_catalog_id"
  not found`. Reading a catalog that DuckDB wrote is documented upstream
  and was not tested for this recipe.
- For a read-only tool, drop the `write-sqlite` feature and the writer, and
  register `DuckLakeCatalog::new(provider)`.
- A PostgreSQL, MySQL or DuckDB catalog database uses the same code with a
  different provider and writer pair (`metadata-postgres` /
  `write-postgres`, ...); see [COMPATIBILITY.md].
