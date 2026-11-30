# Test fixtures

Small, deterministic data files that recipe **Verify** steps query, so every
run checks against the same exact results.

## trips.parquet

One `passenger_count` column (`Int32`, nullable) with six rows: `0, 1, 1, 2,
2, 2`.

| query | result |
|-------|--------|
| `select count(*) from trips` | `6` |
| `select passenger_count, count(*) from trips where passenger_count > 0 group by passenger_count order by passenger_count` | `(1, 2)`, `(2, 3)` |

Regenerate with [datafusion-cli](https://datafusion.apache.org/user-guide/cli/):

```shell
datafusion-cli -c "COPY (SELECT CAST(column1 AS INT) AS passenger_count FROM (VALUES (0),(1),(1),(2),(2),(2))) TO 'testing/data/trips.parquet' STORED AS PARQUET;"
```

## events.ndjson

Four newline-delimited JSON documents with differing fields, used by the
[variant](../../recipes/variant.md) recipe.

For a larger fixture, the [Variant CLI prompt](../../prompts/variant-cli.md#example-usage)
includes the download and query for one million gzipped Bluesky events. Its
[example output](../../prompts/variant-cli.md#example-output) gives the five result rows.

## places.csv

Five rows of `name, wkt`: three points (`origin` at `0 0`, `harbor` at `3 4`,
`summit` at `10 10`), a 4 x 3 polygon (`park`) and a three-vertex linestring
(`trail`). Coordinates are small integers so planar results are exact. Used by
the [geodatafusion](../../recipes/geodatafusion.md) recipe.

| query | result |
|-------|--------|
| `select count(*) from places` | `5` |
| `select ST_Area(ST_GeomFromText(wkt)) from places where name = 'park'` | `12.0` |
| `select ST_Length(ST_GeomFromText(wkt)) from places where name = 'trail'` | `11.0` |

Hand-written; edit the file directly.
