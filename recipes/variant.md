---
name: variant
category: semi-structured-data
provides: Store and query JSON-like data as Variant
status: verified
verified: 2026-11-28
arrow_major: 60
crates: datafusion-variant@56.0.0, parquet@60.2.0
datafusion: 56.0.0
---

# Variant

Store and query semi-structured (JSON-like) data with the
[Variant](https://parquet.apache.org/docs/file-format/types/variantencoding/)
type using [datafusion-variant](https://github.com/datafusion-contrib/datafusion-variant):
a `VARIANT` SQL type, `parse_json` / `to_json`, Spark-style `event:field`
access, and reading and writing (optionally shredded) Variant columns in
Parquet files.

## Dependencies

This recipe needs DataFusion 56 (arrow 60), so use that pin instead of the
[base](base.md) default:

```shell
cargo add datafusion@56.0.0
cargo add datafusion-variant@56.0.0
cargo add parquet@60.2.0 --features variant_experimental
cargo add tokio@1 --features rt-multi-thread,macros
```

The `parquet` line is required even though the code never names the crate:
it turns on the feature that writes and reads the Parquet `VARIANT` logical
type (see Notes).

## Versions

The major version of `datafusion-variant` matches the DataFusion major version
it works with: `56.a.b` works with any DataFusion `56.x.y` (arrow 60). See the
cross-crate matrix in [base](base.md) before combining it with other recipes.

## Code

Register the Variant support once, right after creating the
`SessionContext` and before running any SQL. Everything else is plain SQL.

This `src/main.rs` loads a newline-delimited JSON file into a Variant
column, writes it to Parquet with two fields shredded into typed columns,
and queries the Parquet file:

```rust
use datafusion::prelude::*;
use datafusion_variant::register_all;

#[tokio::main]
async fn main() -> datafusion::error::Result<()> {
    let path = std::env::args().nth(1).expect("usage: <file.ndjson>");

    // enable_url_table lets SQL read files by path: FROM 'events.parquet'
    let mut ctx = SessionContext::new().enable_url_table();
    // Adds the VARIANT type, the Variant functions and `:` field access.
    register_all(&mut ctx)?;

    // Read each line of the file as one string: a CSV with a single column,
    // using a delimiter (tab) and quote (0x01) that cannot appear unescaped
    // in JSON text. Also works for .ndjson.gz with 'format.compression' 'gzip'.
    ctx.sql(&format!(
        r#"CREATE EXTERNAL TABLE raw (json_data VARCHAR)
           STORED AS CSV LOCATION '{path}'
           OPTIONS ('format.has_header' 'false',
                    'format.delimiter' E'\t',
                    'format.quote' E'\u0001')"#
    ))
    .await?;

    // JSON text -> Variant -> Parquet, with `service` and `status` shredded
    // into typed columns. try_parse_json returns NULL for malformed lines;
    // parse_json fails the query instead.
    ctx.sql(
        r#"COPY (SELECT try_parse_json(json_data) AS event FROM raw)
           TO 'events.parquet' STORED AS PARQUET
           OPTIONS ('variant.shredding'
                    '{"event": "STRUCT<service VARCHAR, status BIGINT>"}')"#,
    )
    .await?
    .collect()
    .await?;

    // Extract fields with `:` and cast them to SQL types before comparing,
    // grouping or ordering.
    ctx.sql(
        r#"SELECT event:service::VARCHAR AS service,
                  event:status::BIGINT AS status,
                  event:tags[0]::VARCHAR AS first_tag,
                  -- to_json(event) fails on shredded columns in 56.0.0,
                  -- see Notes; variant_get(event, '$') unshreds first
                  to_json(variant_get(event, '$')) AS json
           FROM 'events.parquet'
           WHERE event:status::BIGINT >= 400
           ORDER BY status"#,
    )
    .await?
    .show()
    .await?;

    ctx.sql("SELECT schema_of_variant_agg(event) AS schema FROM 'events.parquet'")
        .await?
        .show()
        .await?;

    Ok(())
}
```

## Verify

Run against the [`testing/data/events.ndjson`](../testing/data/README.md)
fixture (path shown is from `workdir/<project_name>/`):

```shell
cargo run -- ../../testing/data/events.ndjson
```

Expected output, exactly:

```text
+---------+--------+-----------+--------------------------------------------------------------------------+
| service | status | first_tag | json                                                                     |
+---------+--------+-----------+--------------------------------------------------------------------------+
| api     | 500    |           | {"error":null,"latency_ms":85,"service":"api","status":500}              |
| web     | 504    |           | {"error":"timeout, \"quoted\"\tand tabbed","service":"web","status":504} |
+---------+--------+-----------+--------------------------------------------------------------------------+
+-------------------------------------------------------------------------------------------------+
| schema                                                                                          |
+-------------------------------------------------------------------------------------------------+
| OBJECT<error: STRING, latency_ms: BIGINT, service: STRING, status: BIGINT, tags: ARRAY<STRING>> |
+-------------------------------------------------------------------------------------------------+
```

## Notes

- **Cast before comparing, grouping or joining.** `WHERE event:status >= 400`
  fails to plan (`Cannot infer common argument type`), and `GROUP BY
  event:service` silently puts equal values in separate groups. Write
  `event:status::BIGINT` / `event:service::VARCHAR` instead.
- **Use `:` for the first step into a Variant**, then `.` or `[]`:
  `event:commit.collection`, `event:tags[0]`, `event:['user-agent']`.
  `event.tags` is struct access on the Variant's storage and fails with
  `Field tags not found in struct`.
- A missing field is SQL `NULL`; a JSON `null` is a Variant null, which
  `IS NULL` does not match — use `is_variant_null(event:error)`.
- `event:field::TYPE` is rewritten to `variant_get(event, '$.field',
  'TYPE')`; use `try_variant_get` / `TRY_CAST` to get `NULL` instead of an
  error when a value does not fit the type.
- **`to_json(event)` and `event::VARCHAR` fail on a column with shredded
  object fields** in 56.0.0 (`Not yet implemented: VariantArray::try_value
  cannot materialize typed_value ...`,
  [#202](https://github.com/datafusion-contrib/datafusion-variant/issues/202)).
  Wrap the column as `to_json(variant_get(event, '$'))`, which works on
  shredded and unshredded columns alike. Extracting fields (`event:a.b`) and
  `schema_of_variant` are not affected.
- Selecting a Variant column without `to_json` prints its storage struct
  (hex `metadata` / `value` bytes), not JSON.
- **Without `parquet`'s `variant_experimental` feature** the program still
  builds and runs, but the files it writes carry no `VARIANT` annotation:
  other engines (e.g. DuckDB) see a plain struct of binary columns rather
  than a Variant.
- Shredding is optional: drop the `OPTIONS (...)` clause to write
  unshredded Variant. Queries are the same either way; shredded fields are
  read from typed columns and are much faster to filter on.
- To query a directory of Parquet files (especially one mixing shredded and
  unshredded files) use `CREATE EXTERNAL TABLE t STORED AS PARQUET LOCATION
  'dir/'` rather than `FROM 'dir/'`.
- **Larger test data:** the Bluesky event files from
  [JSONBench](https://github.com/ClickHouse/JSONBench) are gzipped NDJSON
  with 1,000,000 events (about 135 MB) each, at
  `https://clickhouse-public-datasets.s3.amazonaws.com/bluesky/file_0001.json.gz`
  through `file_0100.json.gz`. Load them with the same `raw` table plus
  `'format.compression' 'gzip'`; fields worth shredding are `kind`, `did`,
  `time_us`, `commit.collection` and `commit.operation`.
- `register_all` replaces the session's type planner and same-named
  functions and clears prepared statements, so call it during setup.
- The crate aims for Apache Spark Variant compatibility but is incomplete
  and its API may change. Upstream docs:
  [user guide](https://datafusion-contrib.github.io/datafusion-variant/),
  [SQL reference](https://datafusion-contrib.github.io/datafusion-variant/sql-reference.html),
  [shredding](https://datafusion-contrib.github.io/datafusion-variant/shredding.html),
  [Spark compatibility](https://datafusion-contrib.github.io/datafusion-variant/spark-compatibility.html).
