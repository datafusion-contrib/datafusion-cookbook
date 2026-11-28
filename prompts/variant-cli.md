---
name: variant-cli
builds: Command line tool that loads JSON into Variant Parquet files and queries them with SQL
recipes: [base, cli, variant]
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

# print the merged schema of all the documents
variant-cli schema events.parquet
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

## Features

1. `load`: convert an NDJSON file to a Parquet file with one Variant column
2. `load --shred`: optionally shred the given fields into typed Parquet columns
3. Malformed lines do not fail the load; report how many were skipped
4. `query`: run a SQL query over a Parquet file written by `load`
5. `schema`: print the merged schema of the documents in a Parquet file
6. The Parquet files are readable as Variant by other engines

## Additional potential options

1. Read gzip-compressed input (`.ndjson.gz`)
2. Load a directory of NDJSON files into a directory of Parquet files in parallel
3. An interactive SQL prompt when `query` is given no SQL
