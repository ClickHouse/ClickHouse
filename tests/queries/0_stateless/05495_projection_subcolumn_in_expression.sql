-- https://github.com/ClickHouse/ClickHouse/issues/120901
-- A projection which uses a subcolumn inside an expression is calculated on INSERT.

SET optimize_aggregation_in_order = 0, parallel_replicas_local_plan = 1, parallel_replicas_support_projection = 1;

DROP TABLE IF EXISTS t_json;
DROP TABLE IF EXISTS t_json_dynamic_path;
DROP TABLE IF EXISTS t_tuple;
DROP TABLE IF EXISTS t_nullable;
DROP TABLE IF EXISTS t_dynamic;
DROP TABLE IF EXISTS t_where;
DROP TABLE IF EXISTS t_update;
DROP TABLE IF EXISTS t_update_tuple;
DROP TABLE IF EXISTS t_update_wide;
DROP TABLE IF EXISTS t_clear;
DROP TABLE IF EXISTS t_update_materialize;
DROP TABLE IF EXISTS t_update_materialize_tuple;
DROP TABLE IF EXISTS t_prefix;
DROP TABLE IF EXISTS t_merge_rebuild;
DROP TABLE IF EXISTS t_merge_dotted;
DROP TABLE IF EXISTS t_merge_json;

SELECT 'JSON typed path';
CREATE TABLE t_json (id UInt64, j JSON(a UInt64)) ENGINE = MergeTree ORDER BY id;
SYSTEM STOP MERGES t_json;
INSERT INTO t_json SELECT number, '{"a":' || toString(number % 3) || '}' FROM numbers(10);
ALTER TABLE t_json ADD PROJECTION p (SELECT j.a::UInt64 AS k, count() GROUP BY k);
ALTER TABLE t_json ADD PROJECTION p_sum (SELECT id % 2 AS g, sum(j.a) GROUP BY g);
INSERT INTO t_json SELECT number + 100, '{"a":' || toString(number % 3) || '}' FROM numbers(5);
SELECT j.a::UInt64 AS k, count() FROM t_json GROUP BY k ORDER BY k SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;
SELECT j.a::UInt64 AS k, count() FROM t_json GROUP BY k ORDER BY k SETTINGS optimize_use_projections = 0;
SELECT id % 2 AS g, sum(j.a) FROM t_json GROUP BY g ORDER BY g SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;
SELECT id % 2 AS g, sum(j.a) FROM t_json GROUP BY g ORDER BY g SETTINGS optimize_use_projections = 0;

SELECT 'JSON dynamic path';
CREATE TABLE t_json_dynamic_path (id UInt64, j JSON) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_json_dynamic_path ADD PROJECTION p (SELECT j.b::UInt64 AS k, count() GROUP BY k);
INSERT INTO t_json_dynamic_path SELECT number, '{"b":' || toString(number % 3) || '}' FROM numbers(10);
SELECT j.b::UInt64 AS k, count() FROM t_json_dynamic_path GROUP BY k ORDER BY k SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;
SELECT j.b::UInt64 AS k, count() FROM t_json_dynamic_path GROUP BY k ORDER BY k SETTINGS optimize_use_projections = 0;

SELECT 'Tuple element';
CREATE TABLE t_tuple (id UInt64, t Tuple(a UInt32, b String), PROJECTION p (SELECT t.a + 1 AS k, count() GROUP BY k)) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_tuple SELECT number, tuple(number % 4, 'x') FROM numbers(10);
SELECT t.a + 1 AS k, count() FROM t_tuple GROUP BY k ORDER BY k SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;
SELECT t.a + 1 AS k, count() FROM t_tuple GROUP BY k ORDER BY k SETTINGS optimize_use_projections = 0;

SELECT 'Nullable null';
CREATE TABLE t_nullable (id UInt64, n Nullable(UInt32)) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_nullable ADD PROJECTION p (SELECT toUInt8(n.null) AS k, count() GROUP BY k);
INSERT INTO t_nullable SELECT number, if(number % 3 = 0, NULL, number) FROM numbers(10);
SELECT toUInt8(n.null) AS k, count() FROM t_nullable GROUP BY k ORDER BY k SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;
SELECT toUInt8(n.null) AS k, count() FROM t_nullable GROUP BY k ORDER BY k SETTINGS optimize_use_projections = 0;

SELECT 'Dynamic';
CREATE TABLE t_dynamic (id UInt64, d Dynamic, PROJECTION p (SELECT (d.`Tuple(x Int64)`).x AS px, count() GROUP BY px)) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_dynamic SELECT number, tuple(number % 2)::Tuple(x Int64) FROM numbers(5);
SELECT (d.`Tuple(x Int64)`).x AS px, count() FROM t_dynamic GROUP BY px ORDER BY px SETTINGS optimize_use_projections = 0;

SELECT 'WHERE with the parent column';
CREATE TABLE t_where (id UInt64, j JSON(a UInt64)) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_where ADD PROJECTION p (SELECT id, j WHERE j.a > 6 ORDER BY id);
INSERT INTO t_where SELECT number, '{"a":' || toString(number) || '}' FROM numbers(10);
SELECT id, j FROM t_where WHERE j.a > 6 ORDER BY id SETTINGS optimize_use_projections = 0;

SELECT 'UPDATE of the parent column';
CREATE TABLE t_update (id UInt64, j JSON(a UInt64)) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_update SELECT number, '{"a":' || toString(number % 3) || '}' FROM numbers(10);
ALTER TABLE t_update ADD PROJECTION p (SELECT j.a::UInt64 AS k, count() GROUP BY k);
ALTER TABLE t_update MATERIALIZE PROJECTION p SETTINGS mutations_sync = 2;
ALTER TABLE t_update UPDATE j = '{"a":7}' WHERE id < 5 SETTINGS mutations_sync = 2;
SELECT j.a::UInt64 AS k, count() FROM t_update GROUP BY k ORDER BY k SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;
SELECT j.a::UInt64 AS k, count() FROM t_update GROUP BY k ORDER BY k SETTINGS optimize_use_projections = 0;
DROP TABLE t_update;

SELECT 'UPDATE of the parent column (Tuple)';
CREATE TABLE t_update_tuple (id UInt64, t Tuple(a UInt32, b String), PROJECTION p (SELECT t.a + 1 AS k, count() GROUP BY k)) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_update_tuple SELECT number, tuple(number % 4, 'x') FROM numbers(10);
ALTER TABLE t_update_tuple UPDATE t = tuple(7, 'y') WHERE id < 5 SETTINGS mutations_sync = 2;
SELECT t.a + 1 AS k, count() FROM t_update_tuple GROUP BY k ORDER BY k SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;
SELECT t.a + 1 AS k, count() FROM t_update_tuple GROUP BY k ORDER BY k SETTINGS optimize_use_projections = 0;
DROP TABLE t_update_tuple;

SELECT 'UPDATE of the parent column in a Wide part';
CREATE TABLE t_update_wide (id UInt64, x UInt64, j JSON(a UInt64)) ENGINE = MergeTree ORDER BY id SETTINGS min_bytes_for_wide_part = 0;
INSERT INTO t_update_wide SELECT number, number, '{"a":' || toString(number % 3) || '}' FROM numbers(10);
ALTER TABLE t_update_wide ADD PROJECTION p (SELECT j.a::UInt64 AS k, sum(x) GROUP BY k);
ALTER TABLE t_update_wide MATERIALIZE PROJECTION p SETTINGS mutations_sync = 2;
ALTER TABLE t_update_wide UPDATE j = '{"a":7}' WHERE id < 5 SETTINGS mutations_sync = 2;
SELECT j.a::UInt64 AS k, sum(x) FROM t_update_wide GROUP BY k ORDER BY k SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;
SELECT j.a::UInt64 AS k, sum(x) FROM t_update_wide GROUP BY k ORDER BY k SETTINGS optimize_use_projections = 0;
DROP TABLE t_update_wide;

SELECT 'CLEAR COLUMN of the parent column';
CREATE TABLE t_clear (id UInt64, j JSON(a UInt64)) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_clear SELECT number, '{"a":' || toString(number % 3) || '}' FROM numbers(10);
ALTER TABLE t_clear ADD PROJECTION p (SELECT j.a::UInt64 AS k, count() GROUP BY k);
ALTER TABLE t_clear MATERIALIZE PROJECTION p SETTINGS mutations_sync = 2;
ALTER TABLE t_clear CLEAR COLUMN j SETTINGS mutations_sync = 2;
SELECT j.a::UInt64 AS k, count() FROM t_clear GROUP BY k ORDER BY k SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;
SELECT j.a::UInt64 AS k, count() FROM t_clear GROUP BY k ORDER BY k SETTINGS optimize_use_projections = 0;
DROP TABLE t_clear;

SELECT 'UPDATE of the parent column with MATERIALIZE PROJECTION';
CREATE TABLE t_update_materialize (id UInt64, j JSON(a UInt64)) ENGINE = MergeTree ORDER BY id SETTINGS min_bytes_for_wide_part = 0;
INSERT INTO t_update_materialize SELECT number, '{"a":' || toString(number % 3) || '}' FROM numbers(10);
ALTER TABLE t_update_materialize ADD PROJECTION p (SELECT j.a::UInt64 AS k, count() GROUP BY k);
ALTER TABLE t_update_materialize UPDATE j = '{"a":7}' WHERE id < 5, MATERIALIZE PROJECTION p SETTINGS mutations_sync = 2;
SELECT j.a::UInt64 AS k, count() FROM t_update_materialize GROUP BY k ORDER BY k SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;
SELECT j.a::UInt64 AS k, count() FROM t_update_materialize GROUP BY k ORDER BY k SETTINGS optimize_use_projections = 0;
DROP TABLE t_update_materialize;

SELECT 'UPDATE of the parent column with MATERIALIZE PROJECTION (Tuple)';
CREATE TABLE t_update_materialize_tuple (id UInt64, t Tuple(a UInt32, b String)) ENGINE = MergeTree ORDER BY id SETTINGS min_bytes_for_wide_part = 0;
INSERT INTO t_update_materialize_tuple SELECT number, tuple(number % 4, 'x') FROM numbers(10);
ALTER TABLE t_update_materialize_tuple ADD PROJECTION p (SELECT t.a + 1 AS k, count() GROUP BY k);
ALTER TABLE t_update_materialize_tuple UPDATE t = tuple(7, 'y') WHERE id < 5, MATERIALIZE PROJECTION p SETTINGS mutations_sync = 2;
SELECT t.a + 1 AS k, count() FROM t_update_materialize_tuple GROUP BY k ORDER BY k SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;
SELECT t.a + 1 AS k, count() FROM t_update_materialize_tuple GROUP BY k ORDER BY k SETTINGS optimize_use_projections = 0;
DROP TABLE t_update_materialize_tuple;

SELECT 'JSON column and a dotted column with the same prefix';
CREATE TABLE t_prefix (id UInt64, a JSON, `a.b` Tuple(x UInt64), PROJECTION p (SELECT `a.b.x`::UInt64 AS k, count() GROUP BY k)) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_prefix VALUES (1, '{"b":{"x":100}}', tuple(2));
SELECT `a.b.x`::UInt64 AS k, count() FROM t_prefix GROUP BY k ORDER BY k SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;
SELECT `a.b.x`::UInt64 AS k, count() FROM t_prefix GROUP BY k ORDER BY k SETTINGS optimize_use_projections = 0;
DROP TABLE t_prefix;

SELECT 'Merge that rebuilds the projection';
CREATE TABLE t_merge_rebuild (id UInt64, j Tuple(a UInt64), x UInt64, PROJECTION p (SELECT j.a + 1 AS k, sum(x) GROUP BY k)) ENGINE = ReplacingMergeTree ORDER BY id SETTINGS deduplicate_merge_projection_mode = 'rebuild';
INSERT INTO t_merge_rebuild VALUES (1, tuple(1), 10);
INSERT INTO t_merge_rebuild VALUES (1, tuple(2), 20);
OPTIMIZE TABLE t_merge_rebuild FINAL;
SELECT j.a + 1 AS k, sum(x) FROM t_merge_rebuild GROUP BY k ORDER BY k SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;
SELECT j.a + 1 AS k, sum(x) FROM t_merge_rebuild GROUP BY k ORDER BY k SETTINGS optimize_use_projections = 0;
DROP TABLE t_merge_rebuild;

SELECT 'Vertical merge with a dotted parent column';
CREATE TABLE t_merge_dotted
(
    id UInt64,
    a JSON,
    `a.b` Tuple(x UInt64),
    v UInt64,
    PROJECTION p (SELECT `a.b.x` + 1 AS k, sum(v) GROUP BY k)
)
ENGINE = ReplacingMergeTree ORDER BY id
SETTINGS deduplicate_merge_projection_mode = 'rebuild', min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0,
    enable_vertical_merge_algorithm = 1, vertical_merge_algorithm_min_rows_to_activate = 0,
    vertical_merge_algorithm_min_bytes_to_activate = 0, vertical_merge_algorithm_min_columns_to_activate = 0;
INSERT INTO t_merge_dotted VALUES (1, '{"b":{"x":100}}', tuple(2), 10);
INSERT INTO t_merge_dotted VALUES (1, '{"b":{"x":200}}', tuple(3), 20);
OPTIMIZE TABLE t_merge_dotted FINAL;
SELECT `a.b.x` + 1 AS k, sum(v) FROM t_merge_dotted GROUP BY k ORDER BY k SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;
SELECT `a.b.x` + 1 AS k, sum(v) FROM t_merge_dotted GROUP BY k ORDER BY k SETTINGS optimize_use_projections = 0;
DROP TABLE t_merge_dotted;

SELECT 'Merge that materializes the projection (JSON)';
CREATE TABLE t_merge_json (id UInt64, j JSON, x UInt64, PROJECTION p (SELECT j.a::UInt64 + 1 AS k, sum(x) GROUP BY k)) ENGINE = MergeTree ORDER BY id SETTINGS materialize_projections_on_insert = 0, materialize_projections_on_merge = 1;
INSERT INTO t_merge_json VALUES (1, '{"a":1}', 10);
INSERT INTO t_merge_json VALUES (2, '{"a":2}', 20);
OPTIMIZE TABLE t_merge_json FINAL;
SELECT j.a::UInt64 + 1 AS k, sum(x) FROM t_merge_json GROUP BY k ORDER BY k SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;
SELECT j.a::UInt64 + 1 AS k, sum(x) FROM t_merge_json GROUP BY k ORDER BY k SETTINGS optimize_use_projections = 0;
DROP TABLE t_merge_json;

SELECT 'Projection parts';
SELECT table, name, rows FROM system.projection_parts WHERE database = currentDatabase() AND active ORDER BY table, name;

DROP TABLE t_json;
DROP TABLE t_json_dynamic_path;
DROP TABLE t_tuple;
DROP TABLE t_nullable;
DROP TABLE t_dynamic;
DROP TABLE t_where;
