#!/usr/bin/env bash
# Tags: no-fasttest, no-msan
# no-fasttest, no-msan: WebAssembly is not available.

# The spatial index works for a WebAssembly function that declares `is_spatial_predicate = 1`. The function of the test
# returns 1 for every pair, so the result shows which pairs it is called for: the ones with intersecting bounding boxes.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

$CLICKHOUSE_LOCAL --config-file "$CUR_DIR/../../config/config.d/wasm_udf.xml" --queries-file /dev/stdin <<EOF
SET enable_analyzer = 1, query_plan_join_swap_table = 'false';

INSERT INTO system.webassembly_modules (name, code)
SELECT 'spatial_join_index', raw_blob FROM file('$CUR_DIR/wasm/spatial_predicate.wasm', RawBLOB);

CREATE FUNCTION wasm_spatial LANGUAGE WASM ABI BUFFERED_V1 FROM 'spatial_join_index' :: 'always_true'
    ARGUMENTS (a Polygon, b Polygon) RETURNS UInt8 DETERMINISTIC SETTINGS serialization_format = 'CSV', is_spatial_predicate = 1;
CREATE FUNCTION wasm_not_spatial LANGUAGE WASM ABI BUFFERED_V1 FROM 'spatial_join_index' :: 'always_true'
    ARGUMENTS (a Polygon, b Polygon) RETURNS UInt8 DETERMINISTIC SETTINGS serialization_format = 'CSV';
CREATE FUNCTION wasm_spatial_points LANGUAGE WASM ABI BUFFERED_V1 FROM 'spatial_join_index' :: 'always_true'
    ARGUMENTS (a Point, b Point) RETURNS UInt8 DETERMINISTIC SETTINGS serialization_format = 'CSV', is_spatial_predicate = 1;

-- Squares, which are equal to their bounding boxes.
CREATE VIEW l AS SELECT number AS id, [[(x, y), (x, y + 2), (x + 2, y + 2), (x + 2, y), (x, y)]]::Polygon AS g FROM (SELECT number, sipHash64(number, 'l') % 1000 / 70 AS x, sipHash64(number, 'l', 1) % 1000 / 70 AS y FROM numbers(12));
CREATE VIEW r AS SELECT number AS id, [[(x, y), (x, y + 2), (x + 2, y + 2), (x + 2, y), (x, y)]]::Polygon AS g FROM (SELECT number, sipHash64(number, 'r') % 1000 / 70 AS x, sipHash64(number, 'r', 1) % 1000 / 70 AS y FROM numbers(12));

SELECT 'all pairs without the index';
SELECT count(), sum(l.id * 100 + r.id) FROM l JOIN r ON wasm_spatial(l.g, r.g) SETTINGS use_spatial_index_in_join = 0;
SELECT 'the pairs of intersecting squares';
SELECT count(), sum(l.id * 100 + r.id) FROM l JOIN r ON polygonsIntersectCartesian(l.g, r.g);
SELECT 'the same pairs with the index';
SELECT count(), sum(l.id * 100 + r.id) FROM l JOIN r ON wasm_spatial(l.g, r.g) SETTINGS use_spatial_index_in_join = 1;
SELECT count(), sum(l.id * 100 + r.id) FROM l, r WHERE wasm_spatial(l.g, r.g) SETTINGS use_spatial_index_in_join = 1;
SELECT 'a function that is not a spatial predicate';
SELECT count(), sum(l.id * 100 + r.id) FROM l JOIN r ON wasm_not_spatial(l.g, r.g) SETTINGS use_spatial_index_in_join = 1;

SELECT 'points, and geometries without a bounding box, which are never skipped';
SELECT l.id, r.id FROM (SELECT 1 AS id, (1, 1)::Point AS p UNION ALL SELECT 2, (nan, 1)) AS l
JOIN (SELECT 1 AS id, (1, 1)::Point AS p UNION ALL SELECT 2, (5, 5)) AS r ON wasm_spatial_points(l.p, r.p) ORDER BY ALL;
SELECT count() FROM (SELECT []::Polygon AS g) AS l JOIN r ON wasm_spatial(l.g, r.g);
EOF
