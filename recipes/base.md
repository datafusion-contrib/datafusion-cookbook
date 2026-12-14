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
cargo add datafusion@55.0.0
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

**Pick the DataFusion pin from your menu.** Here are the known-good
versions of crates for each arrow major version (re-check before using new
versions of DataFusion):

| Arrow major |      datafusion |  datafusion-cli | datafusion-variant | datafusion-tracing | datafusion-materialized-views | geodatafusion |          vortex | tpchgen / tpchgen-arrow |
|------------:|----------------:|----------------:|-------------------:|-------------------:|------------------------------:|--------------:|----------------:|------------------------:|
|          60 |          56.0.0 |          56.0.0 |             56.0.0 |             56.0.0 |                         0.3.0 |          none | 0.94.0 – 0.95.0 |                   4.0.0 |
|          59 | 55.0.0 – 55.3.0 | 55.0.0 – 55.3.0 |               none |    55.0.0 – 55.0.1 |                          none |         0.6.0 | 0.86.1 – 0.93.0 |            3.0.0, 4.0.0 |
|          58 | 53.0.0 – 54.2.0 | 53.0.0 – 54.2.0 |               none |    53.0.0 – 54.0.0 |                          none | 0.4.0 – 0.5.0 | 0.67.0 – 0.85.0 |                    none |
|          57 | 51.0.0 – 52.5.0 | 51.0.0 – 52.5.0 |              0.1.0 |    51.0.0 – 52.0.0 |                          none | 0.2.0 – 0.3.0 | 0.57.2 – 0.66.0 |                   2.0.2 |
|          56 | 50.0.0 – 50.3.0 | 50.0.0 – 50.3.0 |               none |    50.0.1 – 50.0.2 |                         0.2.0 | 0.1.0 – 0.1.1 | 0.53.0 – 0.56.0 |           2.0.0 – 2.0.1 |
|          55 | 47.0.0 – 49.0.2 | 47.0.0 – 49.0.2 |               none |    47.0.1 – 49.0.0 |                          none |          none | 0.33.1 – 0.52.1 |                    none |
|          54 | 45.0.0 – 46.0.1 | 45.0.0 – 46.0.1 |               none |               none |                          none |          none | 0.25.2 – 0.32.0 |           0.1.0 – 1.1.1 |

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
