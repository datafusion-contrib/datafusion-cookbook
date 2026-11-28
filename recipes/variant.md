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

The major version of `datafusion-variant` matches the DataFusion major
version it works with (verified 2026-11-28; full cross-crate matrix in
[base](base.md)):

|  datafusion-variant | needs arrow | compatible datafusion |
|--------------------:|------------:|----------------------:|
| 56.0.0 (this recipe) |          60 |                56.x.y |
|               0.1.0 |          57 |                52.x.y |

There are no releases for DataFusion 53 – 55. `0.1.0` is a much smaller,
older API (no `VARIANT` type, `:` access or `register_all`); nothing in this
recipe applies to it.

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

### Larger test: Bluesky events (JSONBench)

To test with real data, use the Bluesky event files from
[JSONBench](https://github.com/ClickHouse/JSONBench) (Apache-2.0): 100
gzipped NDJSON files, `file_0001.json.gz` to `file_0100.json.gz`, of
1,000,000 events (about 135 MB) each. Download the first into the project
(`data/` is not checked in):

```shell
mkdir -p data
curl -o data/file_0001.json.gz \
  https://clickhouse-public-datasets.s3.amazonaws.com/bluesky/file_0001.json.gz
```

Replace `src/main.rs` with the program below. It loads the file into a
Variant column named `data`, shredding the five fields the queries filter
and group on, then runs the five JSONBench queries (Q1 and Q2 limited to
five rows) as adapted for Variant by
[datafusion-variant](https://github.com/datafusion-contrib/datafusion-variant/tree/main/benchmarks/jsonbench):

```rust
use datafusion::prelude::*;
use datafusion_variant::register_all;

#[tokio::main]
async fn main() -> datafusion::error::Result<()> {
    let path = std::env::args().nth(1).expect("usage: <file.json.gz>");

    let mut ctx = SessionContext::new();
    register_all(&mut ctx)?;

    // One string per line, as in the main example, plus gzip decompression.
    ctx.sql(&format!(
        r#"CREATE EXTERNAL TABLE raw (json_data VARCHAR)
           STORED AS CSV LOCATION '{path}'
           OPTIONS ('format.has_header' 'false',
                    'format.delimiter' E'\t',
                    'format.quote' E'\u0001',
                    'format.compression' 'gzip')"#
    ))
    .await?;

    // Shred the fields the queries filter and group on, including two
    // nested under `commit`.
    ctx.sql(
        r#"COPY (SELECT try_parse_json(json_data) AS data FROM raw)
           TO 'bluesky.parquet' STORED AS PARQUET
           OPTIONS ('variant.shredding' '{"data": "STRUCT<kind VARCHAR, did VARCHAR, time_us BIGINT, commit STRUCT<collection VARCHAR, operation VARCHAR>>"}')"#,
    )
    .await?
    .collect()
    .await?;

    ctx.sql("CREATE EXTERNAL TABLE bluesky STORED AS PARQUET LOCATION 'bluesky.parquet'")
        .await?;

    let queries = [
        // Rows loaded, and rows that were not valid JSON
        "SELECT count(*) AS rows, count(*) - count(data) AS malformed FROM bluesky",
        // JSONBench Q1: events by collection
        r#"SELECT data:commit.collection::VARCHAR AS event,
                  COUNT(*) AS count
           FROM bluesky
           GROUP BY event
           ORDER BY count DESC, event ASC NULLS FIRST
           LIMIT 5"#,
        // JSONBench Q2: created events and distinct users by collection
        r#"SELECT data:commit.collection::VARCHAR AS event,
                  COUNT(*) AS count,
                  COUNT(DISTINCT data:did::VARCHAR) AS users
           FROM bluesky
           WHERE data:kind::VARCHAR = 'commit'
             AND data:commit.operation::VARCHAR = 'create'
           GROUP BY event
           ORDER BY count DESC, event ASC NULLS FIRST
           LIMIT 5"#,
        // JSONBench Q3: posts, reposts and likes by hour of day
        r#"SELECT data:commit.collection::VARCHAR AS event,
                  EXTRACT(HOUR FROM to_timestamp_micros(data:time_us::BIGINT)) AS hour_of_day,
                  COUNT(*) AS count
           FROM bluesky
           WHERE data:kind::VARCHAR = 'commit'
             AND data:commit.operation::VARCHAR = 'create'
             AND data:commit.collection::VARCHAR IN (
                 'app.bsky.feed.post', 'app.bsky.feed.repost', 'app.bsky.feed.like')
           GROUP BY event, hour_of_day
           ORDER BY hour_of_day ASC NULLS FIRST, event"#,
        // JSONBench Q4: the three users with the earliest posts
        r#"SELECT data:did::VARCHAR AS user_id,
                  MIN(to_timestamp_micros(data:time_us::BIGINT)) AS first_post_ts
           FROM bluesky
           WHERE data:kind::VARCHAR = 'commit'
             AND data:commit.operation::VARCHAR = 'create'
             AND data:commit.collection::VARCHAR = 'app.bsky.feed.post'
           GROUP BY user_id
           ORDER BY first_post_ts ASC NULLS LAST, user_id ASC NULLS FIRST
           LIMIT 3"#,
        // JSONBench Q5: the three users with the longest span between posts (ms)
        r#"SELECT data:did::VARCHAR AS user_id,
                  MAX(data:time_us::BIGINT) / 1000
                    - MIN(data:time_us::BIGINT) / 1000 AS activity_span
           FROM bluesky
           WHERE data:kind::VARCHAR = 'commit'
             AND data:commit.operation::VARCHAR = 'create'
             AND data:commit.collection::VARCHAR = 'app.bsky.feed.post'
           GROUP BY user_id
           ORDER BY activity_span DESC NULLS LAST, user_id ASC NULLS FIRST
           LIMIT 3"#,
    ];
    for query in queries {
        ctx.sql(query).await?.show().await?;
    }
    Ok(())
}
```

```shell
cargo run --release -- data/file_0001.json.gz
```

Expected output, exactly (about 3 seconds after the build; it also writes
a 118 MB `bluesky.parquet`):

```text
+---------+-----------+
| rows    | malformed |
+---------+-----------+
| 1000000 | 0         |
+---------+-----------+
+-----------------------+--------+
| event                 | count  |
+-----------------------+--------+
| app.bsky.feed.like    | 448944 |
| app.bsky.graph.follow | 360374 |
| app.bsky.feed.post    | 90816  |
| app.bsky.feed.repost  | 58540  |
| app.bsky.graph.block  | 14040  |
+-----------------------+--------+
+-----------------------+--------+--------+
| event                 | count  | users  |
+-----------------------+--------+--------+
| app.bsky.feed.like    | 444523 | 117617 |
| app.bsky.graph.follow | 337978 | 63957  |
| app.bsky.feed.post    | 86812  | 50464  |
| app.bsky.feed.repost  | 56993  | 26581  |
| app.bsky.graph.block  | 13838  | 5785   |
+-----------------------+--------+--------+
+----------------------+-------------+--------+
| event                | hour_of_day | count  |
+----------------------+-------------+--------+
| app.bsky.feed.like   | 16          | 444523 |
| app.bsky.feed.post   | 16          | 86812  |
| app.bsky.feed.repost | 16          | 56993  |
+----------------------+-------------+--------+
+----------------------------------+----------------------------+
| user_id                          | first_post_ts              |
+----------------------------------+----------------------------+
| did:plc:yj3sjq3blzpynh27cumnp5ks | 2024-11-21T16:25:49.000167 |
| did:plc:l5o3qjrmfztir54cpwlv2eme | 2024-11-21T16:25:49.001905 |
| did:plc:s4bwqchfzm6gjqfeb6mexgbu | 2024-11-21T16:25:49.003907 |
+----------------------------------+----------------------------+
+----------------------------------+---------------+
| user_id                          | activity_span |
+----------------------------------+---------------+
| did:plc:tsyymlun4eqjuw7hqrhmwagd | 813007        |
| did:plc:3ug235sfy2pz7cawmpsftb65 | 811602        |
| did:plc:doxhhgtxqiv47tmcovpbcqai | 811404        |
+----------------------------------+---------------+
```

To load more files, download them into `data/` and use `LOCATION 'data/'`
for the `raw` table: every file adds 1,000,000 rows. Some documents in
the full dataset are truncated, so expect `malformed` to become non-zero.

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
- `register_all` replaces the session's type planner and same-named
  functions and clears prepared statements, so call it during setup.
- The crate aims for Apache Spark Variant compatibility but is incomplete
  and its API may change. Upstream docs:
  [user guide](https://datafusion-contrib.github.io/datafusion-variant/),
  [SQL reference](https://datafusion-contrib.github.io/datafusion-variant/sql-reference.html),
  [shredding](https://datafusion-contrib.github.io/datafusion-variant/shredding.html),
  [Spark compatibility](https://datafusion-contrib.github.io/datafusion-variant/spark-compatibility.html).
