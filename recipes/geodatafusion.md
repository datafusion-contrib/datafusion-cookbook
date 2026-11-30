---
name: geodatafusion
category: geospatial
provides: Geospatial (PostGIS-style ST_*) SQL functions
status: verified
verified: 2026-11-30
arrow_major: 59
crates: datafusion@55.0.0, geodatafusion@0.6.0
datafusion: 55.0.0 - 55.3.0
---

# Geospatial functions with geodatafusion

Add PostGIS-style `ST_*` SQL functions (constructors, WKT / WKB I/O, spatial
predicates, measurements) to a DataFusion `SessionContext` using
[geodatafusion](https://github.com/datafusion-contrib/geodatafusion), which is
built on [GeoArrow](https://geoarrow.org/).

## Dependencies

```shell
cargo add datafusion@=55.0.0
cargo add geodatafusion@=0.6.0
cargo add tokio@1 --features full
```

geodatafusion 0.6.0 requires rustc 1.95 or newer.

## Versions

Each geodatafusion release supports exactly one DataFusion major (verified
against crates.io 2026-11-30; full cross-crate matrix in [base](base.md)):

|        geodatafusion | needs datafusion | needs arrow | geoarrow |
|---------------------:|-----------------:|------------:|---------:|
| 0.6.0 (this recipe)  |              ^55 |          59 |    0.9.0 |
|                0.5.0 |              ^54 |          58 |    0.8.0 |
|                0.4.0 |              ^53 |          58 |    0.8.0 |
|                0.3.0 |              ^52 |          57 |    0.7.0 |
|                0.2.0 |              ^51 |          57 |    0.7.0 |
|                0.1.1 |              ^50 |          56 |    0.6.1 |

There is no release for DataFusion 56 (arrow 60) yet, so this recipe cannot
be combined with recipes that need DataFusion 56, such as
[variant](variant.md).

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

`geodatafusion::register` returns `()`, so there is no `?` on it.

Geometries are GeoArrow arrays, not strings: parse text columns with
`ST_GeomFromText(wkt)` (or `ST_GeomFromWKB(bytes)`) before passing them to any
other function, and wrap geometry results in `ST_AsText(...)` to print them.

### Functions registered by 0.6.0

This list was read back from the `SessionContext` after `register`. It is
shorter than the list in the upstream README on `main`, which documents
unreleased functions (for example `ST_MakeEnvelope`, `ST_Envelope`,
`ST_DWithin`, `ST_Perimeter` and `ST_Force2D` are **not** in 0.6.0).

| group | functions |
|-------|-----------|
| constructors | `ST_Point` `ST_PointZ` `ST_PointM` `ST_PointZM` `ST_MakePoint` `ST_MakePointM` `ST_MakeBox2D` `ST_3DMakeBox` |
| text / binary I/O | `ST_GeomFromText` (aliases `ST_GeometryFromText`, `ST_WKTToSQL`) `ST_GeomFromWKB` (alias `ST_WKBToSQL`) `ST_AsText` `ST_AsBinary` |
| geohash | `ST_GeoHash` `ST_PointFromGeoHash` `ST_Box2dFromGeoHash` |
| predicates | `ST_Intersects` `ST_Contains` `ST_Within` `ST_Covers` `ST_CoveredBy` `ST_Crosses` `ST_Disjoint` `ST_Equals` `ST_Overlaps` `ST_Touches` |
| measurement | `ST_Area` `ST_Distance` `ST_Length` (alias `ST_Length2D`) |
| accessors | `GeometryType` `ST_GeometryType` `ST_CoordDim` `ST_NDims` `ST_NPoints` (alias `ST_NumPoints`) `ST_NumInteriorRings` (alias `ST_NumInteriorRing`) `ST_StartPoint` `ST_EndPoint` `ST_IsClosed` `ST_IsEmpty` `ST_X` `ST_Y` `ST_Z` `ST_M` `ST_Dump` |
| validation | `ST_IsValid` `ST_IsValidReason` |
| processing | `ST_Centroid` `ST_ConvexHull` `ST_OrientedEnvelope` `ST_PointOnSurface` `ST_Simplify` `ST_SimplifyPreserveTopology` `ST_SimplifyVW` |
| bounding box | `Box2D` `Box3D` `ST_XMin` `ST_XMax` `ST_YMin` `ST_YMax` `ST_ZMin` `ST_ZMax` `ST_Extent` (aggregate) |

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

## Notes

- All measurements and predicates are **planar** (computed by the
  [geo](https://crates.io/crates/geo) crate on raw coordinates).
  `ST_Distance` on longitude / latitude returns degrees, not metres; there is
  no geography type or reprojection (`ST_Transform`).
- `ST_Extent` fails in 0.6.0 at execution time with
  `number of columns(4) must match number of fields(1) in schema`. Use
  `min(ST_XMin(g))`, `min(ST_YMin(g))`, `max(ST_XMax(g))`, `max(ST_YMax(g))`
  instead.
- `ST_GeoHash` takes only a point; the PostGIS precision argument is not
  supported.
- Spatial joins (`JOIN ... ON ST_Contains(a.g, b.g)`) work but run as nested
  loop joins; there is no spatial index.
- To list what a given version registers, compare
  `ctx.state().scalar_functions()` before and after `register`.
- To register a subset, call the per-group functions that the top-level
  `register` calls, e.g. `geodatafusion::udf::native::constructors::register(&ctx)`
  or `geodatafusion::udf::geohash::register(&ctx)`. (The upstream README shows
  `udf::native::register`, which does not exist in 0.6.0.)
- File formats live in sibling crates, all at 0.6.0 and **not verified
  here**: `geodatafusion-geoparquet` (read only), `geodatafusion-flatgeobuf`
  (read, with bounding-box pushdown) and `geodatafusion-geojson` (write
  only). Each provides a `FileFormatFactory` to pass to
  `SessionStateBuilder::with_file_formats`.
- Upstream docs: [README](https://github.com/datafusion-contrib/geodatafusion)
  and [docs.rs](https://docs.rs/geodatafusion/0.6.0).
