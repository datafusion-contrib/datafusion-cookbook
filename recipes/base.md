---
name: base
category: base
provides: New cargo project with DataFusion
status: verified
verified: 2026-08-31
arrow_major: any
crates: datafusion@55.0.0 (default pin; see Versions)
---

# Base

Create a new cargo project with the core DataFusion dependency.

## Dependencies

None (requires a working Rust toolchain; see https://rustup.rs).

## Code

```shell
mkdir -p workdir
cd workdir
cargo new <project_name> --bin
cd <project_name>
```

For projects that run queries, choose the DataFusion version required by your
recipes before the first build (see [Versions](#versions)).

If the selected recipes have no version requirement, use the default:

```shell
cargo add datafusion@=55.0.0
```

Skip the DataFusion dependency for projects that only generate data.

## Verify

```shell
cargo build
```

Expected: the build completes without errors.

## Versions

Every arrow-based crate in a project must share **one arrow major
version**. Since `RecordBatch`s from `arrow` 57 and one from `arrow` 59 are
different Rust types, they cannot be passed between crates. 

DataFusion pins `arrow` and it appears in the Public API, so choosing a
DataFusion version chooses the project's arrow version, and adding a crate that
needs a different arrow means downgrading DataFusion to match (or dropping it if
the project doesn't actually query anything, e.g. a pure data generator).

Choose the Arrow major shared by your recipes, then pin the crate versions
they specify. The tables group published releases by their declared Arrow
dependencies (checked 2026-12-01). A range can span several DataFusion
majors, and `none` means no matching stable release was found.

| Arrow major |      datafusion |  datafusion-cli | datafusion-variant | datafusion-flight-sql-server | datafusion-tracing | geodatafusion |
|------------:|----------------:|----------------:|-------------------:|-----------------------------:|-------------------:|--------------:|
|          60 |          56.0.0 |          56.0.0 |             56.0.0 |                       0.4.20 |             56.0.0 |          none |
|          59 | 55.0.0 – 55.3.0 | 55.0.0 – 55.3.0 |               none |                       0.4.19 |    55.0.0 – 55.0.1 |         0.6.0 |
|          58 | 53.0.0 – 54.2.0 | 53.0.0 – 54.2.0 |               none |              0.4.16 – 0.4.18 |    53.0.0 – 54.0.0 | 0.4.0 – 0.5.0 |
|          57 | 51.0.0 – 52.5.0 | 51.0.0 – 52.5.0 |              0.1.0 |              0.4.14 – 0.4.15 |    51.0.0 – 52.0.0 | 0.2.0 – 0.3.0 |
|          56 | 50.0.0 – 50.3.0 | 50.0.0 – 50.3.0 |               none |              0.4.12 – 0.4.13 |    50.0.1 – 50.0.2 | 0.1.0 – 0.1.1 |
|          55 | 47.0.0 – 49.0.2 | 47.0.0 – 49.0.2 |               none |               0.4.8 – 0.4.11 |    47.0.1 – 49.0.0 |          none |
|          54 | 45.0.0 – 46.0.1 | 45.0.0 – 46.0.1 |               none |                        0.4.7 |               none |          none |

Use the same release of `datafusion-cli` as `datafusion` for the [REPL](repl.md).
Within an Arrow row, check each extension's DataFusion requirement. For example,
`datafusion-variant` 0.1.0 requires DataFusion `^52.1.0`, and the
[Flight SQL server](flight-sql-server.md) recipe pairs server 0.4.19 with DataFusion 55.1.0.

| Arrow major | arrow-flight / parquet |          vortex | tpchgen / tpchgen-arrow |
|------------:|-----------------------:|----------------:|------------------------:|
|          60 |                 60.2.0 | 0.94.0 – 0.95.0 |                   4.0.0 |
|          59 |                 59.2.0 | 0.86.1 – 0.93.0 |            3.0.0, 4.0.0 |
|          58 |                 58.3.0 | 0.67.0 – 0.85.0 |                    none |
|          57 |                 57.1.0 | 0.57.2 – 0.66.0 |                   2.0.2 |
|          56 |                 56.2.0 | 0.53.0 – 0.56.0 |           2.0.0 – 2.0.1 |
|          55 |                 55.2.0 | 0.33.1 – 0.52.1 |                    none |
|          54 |                 54.3.1 | 0.25.2 – 0.32.0 |           0.1.0 – 1.1.1 |

`arrow-flight` and `parquet` follow Arrow's release numbers. Their column gives
one pin per major, including the [Flight SQL client](flight-sql-client.md) and
[Variant](variant.md) recipe pins. `tpchgen-arrow` 4.0.0 defaults to Arrow 60.
For Arrow 59 with 4.0.0, disable default features and enable `arrow_59`.

To check which arrow version a project resolved:

```shell
grep -A2 'name = "arrow"' Cargo.lock
```

To check a candidate crate's arrow requirement before adding it (the
crates.io API requires a User-Agent header):

```shell
curl -s -A "cookbook" \
  "https://crates.io/api/v1/crates/<crate>/<version>/dependencies" \
  | grep -o '"crate_id":"arrow[^,]*,"req":"[^"]*"'
```
