#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: Parquet geo types are not tested in the fast test, like in the other GeoParquet tests.
#
# Fail-closed coverage for `rowGroupFailsSpatialFilters` (src/Processors/Formats/Impl/Parquet/
# GeoFilter.cpp), the `geospatial_statistics.bbox` fallback of
# `input_format_parquet_spatial_filter_push_down`: "skip whole row groups ... based on spatial
# predicates in the WHERE clause and the geometry bounding box statistics
# (`geospatial_statistics.bbox` or `covering.bbox` columns)"
# (docs/reference/settings/formats/input-format.mdx).
#
# A row group may be skipped only when the metadata *proves* it cannot match. Every case prints
# two user-visible numbers: the rows the query returns, and how many row groups of the file the
# reader skipped (`ParquetPrunedRowGroups`, the per-query delta of the global counter). A guard
# that stops working changes one of them:
#   1. no column chunk is named like the filtered column (a point stored as a struct of two
#      doubles), so there is no bounding box: nothing may be skipped at all;
#   2. the chunk may hide NULLs, which a non-nullable read turns into the default point (0, 0),
#      and the query box covers the origin (`statistics.null_count > 0`): the disjoint row group
#      with the NULL has to be kept, and its default point is the only match;
#   3. the same query on a nullable read: NULLs stay NULL and cannot match, so that row group is
#      skipped too - one skipped row group more than in case 2, and one row less;
#   4. the non-nullable read with a query box that does not cover the origin, once entirely above
#      y = 0 and once below: the default point cannot match either, so both disjoint row groups
#      are skipped (dropping the y part of the origin test would skip only one);
#   5. the chunk's X range wraps across the antimeridian (`xmin > xmax`, allowed by the spec): it
#      is the union of [xmin, +inf) and (-inf, xmax], so a query west of `xmin` is disjoint only
#      if it is also east of `xmax`. 48 of the 50 row groups are skipped; skipping the two
#      wrapped ones would lose every matching row.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A committed fixture written by another implementation: 500 points in 50 row groups, of which the
# row groups 29 and 43 have a wrapped X range (160.63 > -159.25, resp. 164.67 > -95.02), which
# ClickHouse's own writer, always emitting xmin <= xmax, cannot produce.
GEO_FILE="$CUR_DIR/data_parquet/05361_geospatial_geography_points.parquet"
STRUCT_FILE="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_struct.parquet"
NULL_FILE="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_null.parquet"

# `output_format_parquet_row_group_size`/`_bytes` fix the row group boundaries,
# `output_format_parquet_geometry_logical_type` makes the writer emit `GeospatialStatistics`. The
# read settings are the pruning paths the cases exercise; `use_query_condition_cache = 0` keeps
# the skipped count the pruning of this query alone.
WRITE_SETTINGS="output_format_parquet_row_group_size = 3, output_format_parquet_row_group_size_bytes = 1000000000, engine_file_truncate_on_insert = 1"
READ_SETTINGS="input_format_parquet_spatial_filter_push_down = 1, input_format_parquet_filter_push_down = 1, input_format_parquet_page_filter_push_down = 1, use_query_condition_cache = 0"

$CLICKHOUSE_LOCAL --queries-file /dev/stdin <<EOF
-- A plain tuple is written as a group of two DOUBLE leaves, so the file has no column chunk
-- named 'p' and no geospatial statistics at all. 6 points in 2 row groups, 3 of them inside the
-- query polygon: nothing may be skipped, all 6 rows have to be scanned.
INSERT INTO FUNCTION file('$STRUCT_FILE', Parquet, 'p Tuple(Float64, Float64)')
SELECT arrayJoin([(0., 0.), (1., 0.), (2., 0.), (10., 10.), (11., 10.), (12., 10.)])
SETTINGS $WRITE_SETTINGS;

-- A Geometry column is written as WKB with the GEOMETRY logical type and a per-chunk bounding
-- box. 9 values in 3 row groups:
--   row group 0: (0, 50) (1, 50) (2, 50)   box x [0, 2]  y [50, 50],   null_count 0
--   row group 1: NULL    (4, 50) (5, 50)   box x [4, 5]  y [50, 50],   null_count 1
--   row group 2: (0, 15) (0, -15) (9, 50)  box x [0, 9]  y [-15, 50],  null_count 0
-- The box of row group 1 describes only its two non-NULL points; the NULL is outside it.
INSERT INTO FUNCTION file('$NULL_FILE', Parquet, 'g Geometry')
WITH [0., 1., 2., 0., 4., 5., 0., 0., 9.] AS xs, [50., 50., 50., 0., 50., 50., 15., -15., 50.] AS ys
SELECT if(number = 3, CAST(NULL, 'Geometry'), CAST((xs[number + 1], ys[number + 1])::Point, 'Geometry'))
FROM numbers(9)
SETTINGS $WRITE_SETTINGS, output_format_parquet_geometry_logical_type = 1;

-- The running total of ParquetPrunedRowGroups after each case; the deltas are printed at the end.
CREATE TABLE skipped (i UInt8, tag String, total UInt64) ENGINE = Memory;

-- 1. No chunk is named 'p', so there is no bounding box for the filtered column: every row group
-- is scanned and the three points inside the polygon are returned.
SELECT 'struct_column_no_bbox', count() FROM file('$STRUCT_FILE', Parquet, 'p Point')
WHERE pointInPolygon(p, [(-1., -1.), (3., -1.), (3., 1.), (-1., 1.), (-1., -1.)])
SETTINGS $READ_SETTINGS;
INSERT INTO skipped SELECT 1, 'struct_column_no_bbox', sum(value) FROM system.events WHERE event = 'ParquetPrunedRowGroups';

-- 2. Read as a non-nullable Point, so the NULL of row group 1 decodes as the default point
-- (0, 0). The polygon is disjoint from the boxes of the row groups 0 and 1, but it covers the
-- origin: row group 1 must be kept and its default point is the only match of the query.
SELECT 'null_default_at_origin_kept', count() FROM file('$NULL_FILE', Parquet, 'g Point')
WHERE pointInPolygon(g, [(-1., -1.), (1., -1.), (1., 1.), (-1., 1.), (-1., -1.)])
SETTINGS $READ_SETTINGS;
INSERT INTO skipped SELECT 2, 'null_default_at_origin_kept', sum(value) FROM system.events WHERE event = 'ParquetPrunedRowGroups';

-- 3. The same query on a nullable read: the NULL stays NULL and cannot match, so row group 1 may
-- be skipped as well - one row less and one skipped row group more than in case 2.
SELECT 'null_as_null_both_skipped', count() FROM file('$NULL_FILE', Parquet, 'g Nullable(Point)')
WHERE pointInPolygon(g, [(-1., -1.), (1., -1.), (1., 1.), (-1., 1.), (-1., -1.)])
SETTINGS $READ_SETTINGS;
INSERT INTO skipped SELECT 3, 'null_as_null_both_skipped', sum(value) FROM system.events WHERE event = 'ParquetPrunedRowGroups';

-- 4. Non-nullable again, with a polygon that spans x = 0 but lies entirely above y = 0, so the
-- default point (0, 0) cannot match: both disjoint row groups are skipped, (0, 15) is the match.
SELECT 'above_origin_both_skipped', count() FROM file('$NULL_FILE', Parquet, 'g Point')
WHERE pointInPolygon(g, [(-1., 10.), (1., 10.), (1., 20.), (-1., 20.), (-1., 10.)])
SETTINGS $READ_SETTINGS;
INSERT INTO skipped SELECT 4, 'above_origin_both_skipped', sum(value) FROM system.events WHERE event = 'ParquetPrunedRowGroups';

-- The mirrored polygon, entirely below y = 0: (0, -15) from row group 2 is the only match.
SELECT 'below_origin_both_skipped', count() FROM file('$NULL_FILE', Parquet, 'g Point')
WHERE pointInPolygon(g, [(-1., -20.), (1., -20.), (1., -10.), (-1., -10.), (-1., -20.)])
SETTINGS $READ_SETTINGS;
INSERT INTO skipped SELECT 5, 'below_origin_both_skipped', sum(value) FROM system.events WHERE event = 'ParquetPrunedRowGroups';

-- 5. The polygon x [-180, -159] y [-25, 0] lies west of xmin of the row groups 29 and 43 but not
-- east of their xmax, so the wrapped X range proves nothing: both are kept with all seven matches.
SELECT 'wrapped_x_kept', id FROM file('$GEO_FILE', Parquet)
WHERE pointInPolygon(geometry, [(-180., -25.), (-159., -25.), (-159., 0.), (-180., 0.), (-180., -25.)])
ORDER BY id
SETTINGS $READ_SETTINGS;
INSERT INTO skipped SELECT 6, 'wrapped_x_kept', sum(value) FROM system.events WHERE event = 'ParquetPrunedRowGroups';

SELECT 'skipped_row_groups', tag, total - lagInFrame(total, 1, 0) OVER (ORDER BY i)
FROM skipped ORDER BY i;
EOF

rm -f "$STRUCT_FILE" "$NULL_FILE"
