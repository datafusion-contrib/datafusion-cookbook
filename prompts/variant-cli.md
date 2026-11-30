---
name: variant-cli
builds: Command line tool that loads JSON into Variant Parquet files and queries them with SQL
recipes: [base, cli, repl, variant]
---

# Query JSON as Variant from the command line

We are making a command line tool that converts newline-delimited JSON
(NDJSON) files into Parquet files with a Variant column, and runs SQL
queries over those Parquet files.

Each line of the input is one JSON document. Documents may have different
fields from line to line, so no schema is given up front.

## Example usage

```shell
# one row per line of the input, in a single Variant column named `data`
variant-cli load events.ndjson --output events.parquet

# store commonly queried fields as typed (shredded) Parquet columns
variant-cli load events.ndjson --output events.parquet \
    --shred 'STRUCT<service VARCHAR, status BIGINT>'

# the Parquet file is available as the table `t`
variant-cli query events.parquet \
    "SELECT data:service::VARCHAR AS service, count(*) AS errors
     FROM t WHERE data:status::BIGINT >= 400 GROUP BY 1 ORDER BY 1"

# with no SQL, start an interactive SQL prompt with `t` available
variant-cli query events.parquet

# print the merged schema of all the documents
variant-cli schema events.parquet
```

To try it on real data, use the Bluesky events from
[JSONBench](https://github.com/ClickHouse/JSONBench): 1,000,000 JSON
documents per gzipped file.

```shell
curl -O https://clickhouse-public-datasets.s3.amazonaws.com/bluesky/file_0001.json.gz

variant-cli load file_0001.json.gz --output bluesky.parquet \
    --shred 'STRUCT<kind VARCHAR, did VARCHAR, time_us BIGINT, commit STRUCT<collection VARCHAR, operation VARCHAR>>'

variant-cli query bluesky.parquet \
    "SELECT data:commit.collection::VARCHAR AS event,
            COUNT(*) AS count,
            COUNT(DISTINCT data:did::VARCHAR) AS users
     FROM t
     WHERE data:kind::VARCHAR = 'commit' AND data:commit.operation::VARCHAR = 'create'
     GROUP BY event ORDER BY count DESC LIMIT 5"
```

## Example output

```
Wrote events.parquet (4 rows, 0 malformed lines skipped) in 0.02s
```

```
+---------+--------+
| service | errors |
+---------+--------+
| api     | 1      |
| web     | 1      |
+---------+--------+
```

```
OBJECT<error: STRING, latency_ms: BIGINT, service: STRING, status: BIGINT, tags: ARRAY<STRING>>
```

For the Bluesky file:

```
Wrote bluesky.parquet (1000000 rows, 0 malformed lines skipped) in 2.61s
```

```
+-----------------------+--------+--------+
| event                 | count  | users  |
+-----------------------+--------+--------+
| app.bsky.feed.like    | 444523 | 117617 |
| app.bsky.graph.follow | 337978 | 63957  |
| app.bsky.feed.post    | 86812  | 50464  |
| app.bsky.feed.repost  | 56993  | 26581  |
| app.bsky.graph.block  | 13838  | 5785   |
+-----------------------+--------+--------+
```

## Features

1. `load`: convert an NDJSON file to a Parquet file with one Variant column
2. `load --shred`: optionally shred the given fields into typed Parquet columns
3. Malformed lines do not fail the load; report how many were skipped
4. Gzip-compressed input (`.gz`) is read directly
5. `query`: run a SQL query over a Parquet file written by `load`
6. `query` with no SQL: an interactive SQL prompt (line editing, history,
   multi-line statements) over the same table
7. `schema`: print the merged schema of the documents in a Parquet file
8. The Parquet files are readable as Variant by other engines

## Additional potential options

1. Load a directory of NDJSON files into a directory of Parquet files in parallel
