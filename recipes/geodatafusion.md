---
name: geodatafusion
category: geospatial
provides: Geospatial (PostGIS-style ST_*) SQL functions and file formats
status: verified
verified: 2026-11-30
arrow_major: 59
crates: datafusion@55.0.0, geodatafusion@0.6.0, geodatafusion-geoparquet@0.6.0, geodatafusion-flatgeobuf@0.6.0, geodatafusion-geojson@0.6.0
datafusion: 55.0.0 - 55.3.0
---

# Geospatial functions with geodatafusion

Add PostGIS-style `ST_*` SQL functions (constructors, WKT / WKB I/O, spatial
predicates, measurements) to a DataFusion `SessionContext` using
[geodatafusion](https://github.com/datafusion-contrib/geodatafusion), which is
built on [GeoArrow](https://geoarrow.org/). Its sibling crates add the
GeoParquet, FlatGeobuf and GeoJSON [file formats](#file-formats).

Upstream docs: [README](https://github.com/datafusion-contrib/geodatafusion)
and [docs.rs](https://docs.rs/geodatafusion/0.6.0).

## Dependencies

```shell
cargo add datafusion@55.0.0
cargo add geodatafusion@0.6.0
cargo add tokio@1 --features full
```

For the [file formats](#file-formats), add only the crates you need (they are
released together with geodatafusion, at the same version):

```shell
cargo add geodatafusion-geoparquet@0.6.0
cargo add geodatafusion-flatgeobuf@0.6.0
cargo add geodatafusion-geojson@0.6.0
```

## Versions

Each geodatafusion release supports exactly one DataFusion major; see the
version matrix in [base](base.md#versions) for which release matches each
DataFusion / arrow version.

## Code

One call registers every function on the context; after that they are plain
SQL functions. `src/main.rs`:

```rust
use datafusion::error::Result;
use datafusion::prelude::{CsvReadOptions, SessionContext};

#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().collect();

    let ctx = SessionContext::new();
    // Adds the ST_* scalar and aggregate functions to this context
    geodatafusion::register(&ctx);

    ctx.register_csv("places", &args[1], CsvReadOptions::new())
        .await?;
    ctx.sql(&args[2]).await?.show().await?;
    Ok(())
}
```

Geometries are GeoArrow arrays, not strings: parse text columns with
`ST_GeomFromText(wkt)` (or `ST_GeomFromWKB(bytes)`) before passing them to any
other function, and wrap geometry results in `ST_AsText(...)` to print them.

For the list of available functions, see the
[geodatafusion docs](https://docs.rs/geodatafusion/0.6.0).

### File formats

Each sibling crate provides a `FileFormatFactory` to register on the
`SessionState`:

| crate | format | extension | read | write |
|-------|--------|-----------|:----:|:-----:|
| `geodatafusion-geoparquet` | [GeoParquet](https://geoparquet.org/) | `.parquet` | ✅ | ❌ |
| `geodatafusion-flatgeobuf` | [FlatGeobuf](https://flatgeobuf.org/) | `.fgb` | ✅ | limited (see Notes) |
| `geodatafusion-geojson` | newline-delimited [GeoJSON](https://geojson.org/) | `.geojsonl` | ❌ | ✅ |

This `src/main.rs` replaces the one above. It registers all three formats,
lets SQL name files by path, and runs each SQL argument in order:

```rust
use std::sync::Arc;

use datafusion::error::Result;
use datafusion::execution::SessionStateBuilder;
use datafusion::prelude::{CsvReadOptions, SessionContext};
use geodatafusion_flatgeobuf::FlatGeobufFileFactory;
use geodatafusion_geojson::GeoJsonFileFactory;
use geodatafusion_geoparquet::file_format::GeoParquetFormatFactory;

#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().collect();

    let mut state = SessionStateBuilder::new().with_default_features().build();
    // `true` replaces the built-in Parquet format (same `.parquet` extension)
    state.register_file_format(Arc::new(GeoParquetFormatFactory::new()), true)?;
    state.register_file_format(Arc::new(FlatGeobufFileFactory::default()), false)?;
    state.register_file_format(Arc::new(GeoJsonFileFactory::new()), false)?;

    // enable_url_table lets SQL read a file by path: FROM 'places.fgb'
    let ctx = SessionContext::new_with_state(state).enable_url_table();
    // Adds the ST_* scalar and aggregate functions to this context
    geodatafusion::register(&ctx);

    ctx.register_csv("places", &args[1], CsvReadOptions::new())
        .await?;
    for sql in &args[2..] {
        ctx.sql(sql).await?.show().await?;
    }
    Ok(())
}
```

Files read through these formats already have a geometry column (named
`geometry`), so no `ST_GeomFromText` is needed. Write with
`COPY (SELECT ...) TO 'file.geojsonl'`; the file extension selects the format.

## Verify

Run from the project directory (`workdir/<project_name>/`) against the
[places.csv](../testing/data/places.csv) fixture, which holds three points, a
polygon and a linestring as WKT:

```shell
cargo run -- ../../testing/data/places.csv \
  "SELECT name,
          ST_GeometryType(ST_GeomFromText(wkt)) AS type,
          ST_Distance(ST_GeomFromText(wkt), ST_Point(0, 0)) AS dist
   FROM places
   WHERE ST_Intersects(ST_GeomFromText(wkt),
                       ST_MakeBox2D(ST_Point(-1, -1), ST_Point(5, 5)))
   ORDER BY name"
```

Expected (`summit` at `POINT(10 10)` is outside the box and filtered out):

```text
+--------+---------------+------+
| name   | type          | dist |
+--------+---------------+------+
| harbor | ST_Point      | 5.0  |
| origin | ST_Point      | 0.0  |
| park   | ST_Polygon    | 0.0  |
| trail  | ST_LineString | 0.0  |
+--------+---------------+------+
```

```shell
cargo run -- ../../testing/data/places.csv \
  "SELECT name,
          ST_Area(ST_GeomFromText(wkt)) AS area,
          ST_Length(ST_GeomFromText(wkt)) AS length,
          ST_AsText(ST_Centroid(ST_GeomFromText(wkt))) AS centroid
   FROM places
   ORDER BY name"
```

Expected:

```text
+--------+------+--------+----------------------------------------------+
| name   | area | length | centroid                                     |
+--------+------+--------+----------------------------------------------+
| harbor | 0.0  | 0.0    | POINT(3 4)                                   |
| origin | 0.0  | 0.0    | POINT(0 0)                                   |
| park   | 12.0 | 0.0    | POINT(2 1.5)                                 |
| summit | 0.0  | 0.0    | POINT(10 10)                                 |
| trail  | 0.0  | 11.0   | POINT(2.3181818181818183 4.7272727272727275) |
+--------+------+--------+----------------------------------------------+
```

### File formats

These use the [file formats](#file-formats) `src/main.rs` and the
`places.parquet` (GeoParquet) and `places.fgb` (FlatGeobuf) fixtures, which
hold the same five rows as `places.csv`.

Read GeoParquet, then write it back out as GeoJSON:

```shell
cargo run -- ../../testing/data/places.csv \
  "SELECT name, ST_AsText(geometry) AS wkt
   FROM '../../testing/data/places.parquet'
   WHERE ST_Intersects(geometry,
                       ST_MakeBox2D(ST_Point(-1, -1), ST_Point(5, 5)))
   ORDER BY name" \
  "COPY (SELECT * FROM '../../testing/data/places.parquet' ORDER BY name)
   TO 'places.geojsonl'"
diff places.geojsonl ../../testing/data/places.geojsonl && echo same
```

Expected:

```text
+--------+--------------------------------+
| name   | wkt                            |
+--------+--------------------------------+
| harbor | POINT(3 4)                     |
| origin | POINT(0 0)                     |
| park   | POLYGON((0 0,4 0,4 3,0 3,0 0)) |
| trail  | LINESTRING(0 0,3 4,3 10)       |
+--------+--------------------------------+
+-------+
| count |
+-------+
| 5     |
+-------+
same
```

Read FlatGeobuf, first filtering the file directly and then loading it into
an in-memory table to compute on the geometry (see Notes for why):

```shell
cargo run -- ../../testing/data/places.csv \
  "SELECT name
   FROM '../../testing/data/places.fgb'
   WHERE ST_Intersects(geometry,
                       ST_MakeBox2D(ST_Point(-1, -1), ST_Point(5, 5)))
   ORDER BY name" \
  "CREATE TABLE fgb AS SELECT * FROM '../../testing/data/places.fgb'" \
  "SELECT name, ST_Area(geometry) AS area, ST_AsText(geometry) AS wkt
   FROM fgb
   ORDER BY name"
```

Expected (the empty table is the `CREATE TABLE` result):

```text
+--------+
| name   |
+--------+
| harbor |
| origin |
| park   |
| trail  |
+--------+
++
++
+--------+------+--------------------------------+
| name   | area | wkt                            |
+--------+------+--------------------------------+
| harbor | 0.0  | POINT(3 4)                     |
| origin | 0.0  | POINT(0 0)                     |
| park   | 12.0 | POLYGON((0 0,4 0,4 3,0 3,0 0)) |
| summit | 0.0  | POINT(10 10)                   |
| trail  | 0.0  | LINESTRING(0 0,3 4,3 10)       |
+--------+------+--------------------------------+
```

## Notes

- To list what a given version registers, compare
  `ctx.state().scalar_functions()` before and after `register`.
- To register a subset, call the per-group functions that the top-level
  `register` calls, e.g. `geodatafusion::udf::native::constructors::register(&ctx)`
  or `geodatafusion::udf::geohash::register(&ctx)`. (The upstream README shows
  `udf::native::register`, which does not exist in 0.6.0.)
- **GeoParquet replaces Parquet.** Registering `GeoParquetFormatFactory`
  takes over the `.parquet` extension. Plain Parquet files still read, but
  any Parquet write (`COPY ... TO 'x.parquet'`) panics with
  `not yet implemented: writing not implemented for GeoParquet yet`. Leave it
  out if the project writes Parquet: the `ST_*` functions also accept the raw
  WKB column from the built-in Parquet reader, but the column is then not
  marked as geometry, so writing it to GeoJSON fails with
  `No geometry column found in the batch`.
- **FlatGeobuf: only select plain columns from the file.** In 0.6.0 an
  expression in the `SELECT` list over a `.fgb` scan (e.g.
  `SELECT ST_Area(geometry) FROM 'x.fgb'`) fails with
  `Column 'area' provided in schema but not found in FlatGeobuf header` or
  `FlatGeobuf geometry type 'Unknown' does not support expected geometry type`.
  Plain columns, `count(*)` and `WHERE` filters work, so load the rows first
  (`CREATE TABLE t AS SELECT * FROM 'x.fgb' WHERE ...`) and compute on the
  table, as Verify does.
- **FlatGeobuf writes are limited.** `COPY ... TO 'x.fgb'` works when the
  geometry column holds a single geometry type and other columns are not view
  types. Mixed geometries fail with `Cannot mix geometry types`, and string
  columns read from Parquet or FlatGeobuf fail with
  `unsupported type: Utf8View` unless cast with `arrow_cast(name, 'Utf8')`.
- GeoJSON is write only and always newline-delimited (one `Feature` per
  line, not a `FeatureCollection`); reading a `.geojsonl` file returns
  `Reading GeoJSON files is not currently supported`.
- A `WHERE ST_Intersects(geometry, <constant box or geometry>)` filter on a
  `.fgb` file is passed to the reader as a bounding box, to use the file's
  spatial index. `EXPLAIN` does not show it.
- `CREATE EXTERNAL TABLE ... STORED AS fgb` fails with
  `Unable to find factory for FGB`; read files by path with
  `enable_url_table` instead.
- Register formats with `SessionState::register_file_format` as shown.
  `SessionStateBuilder::with_file_formats` replaces the built-in formats
  (CSV, JSON, Parquet, ...) rather than adding to them.
- `FlatGeobufFileFactory::default()` and `GeoParquetFormatFactory::default()`
  are ambiguous (`error[E0034]`) if the `FileFormatFactory` trait is imported;
  use `GeoParquetFormatFactory::new()` or
  `<FlatGeobufFileFactory as Default>::default()`.
