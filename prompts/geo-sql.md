---
name: geo-sql
builds: Command line tool running geospatial SQL over a CSV file of WKT geometries
recipes: [base, cli, geodatafusion]
---

# Geospatial SQL over a CSV file

We are making a command line tool that runs geospatial SQL queries over a CSV
file whose geometries are stored as WKT text, so that questions like "which
places fall inside this area" and "how far is each from here" can be answered
without loading the file into a spatial database.

The CSV file is exposed as a table named after the file stem, and the query
can use PostGIS-style `ST_*` functions.

## Example usage

```shell
geo-sql testing/data/places.csv \
  "SELECT name,
          ST_GeometryType(ST_GeomFromText(wkt)) AS type,
          ST_Distance(ST_GeomFromText(wkt), ST_Point(0, 0)) AS dist
   FROM places
   WHERE ST_Intersects(ST_GeomFromText(wkt),
                       ST_MakeBox2D(ST_Point(-1, -1), ST_Point(5, 5)))
   ORDER BY name"
```

## Example output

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

## Features

1. Register a CSV file as a table named after the file stem
2. Run a SQL query given on the command line and print the result as a table
3. Support geospatial functions in the query: parsing WKT, spatial
   predicates, distance, area, length and centroid
4. Exit with a clear error when the file is missing or the query is invalid

## Additional potential options

1. Add a `--geometry-column` option that parses the WKT column once, so
   queries can use the geometry directly
2. Read GeoParquet and FlatGeobuf files as well as CSV
3. Write query results as newline-delimited GeoJSON
4. Add an interactive REPL for running several queries against one file
