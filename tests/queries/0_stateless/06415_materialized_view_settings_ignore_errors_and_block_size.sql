-- `materialized_views_ignore_errors` and the block sizes in the `SETTINGS` of a materialized view apply to that view.

SET send_logs_level = 'fatal'; -- an ignored error is logged as a warning
SET async_insert = 0, materialized_views_ignore_errors = 0;

DROP TABLE IF EXISTS mv_good;
DROP TABLE IF EXISTS mv_optional;
DROP TABLE IF EXISTS mv_optional_2;
DROP TABLE IF EXISTS mv_required;
DROP TABLE IF EXISTS mv_child;
DROP TABLE IF EXISTS mv_blocks;
DROP TABLE IF EXISTS src;
DROP TABLE IF EXISTS dst_good;
DROP TABLE IF EXISTS dst_middle;
DROP TABLE IF EXISTS dst_broken;
DROP TABLE IF EXISTS dst_blocks;
DROP TABLE IF EXISTS dst_view;

CREATE TABLE src (x UInt64) ENGINE = MergeTree ORDER BY x;
CREATE TABLE dst_good (x UInt64) ENGINE = MergeTree ORDER BY x;
CREATE TABLE dst_middle (x UInt64) ENGINE = MergeTree ORDER BY x;
CREATE TABLE dst_broken (x UInt64) ENGINE = MergeTree ORDER BY x;
CREATE MATERIALIZED VIEW mv_good TO dst_good AS SELECT x FROM src;

SELECT 'the error of one view is ignored';
CREATE MATERIALIZED VIEW mv_optional TO dst_broken AS SELECT throwIf(x < 100) + x AS x FROM src SETTINGS materialized_views_ignore_errors = 1;
INSERT INTO src VALUES (1);
SELECT (SELECT count() FROM src), (SELECT count() FROM dst_good), (SELECT count() FROM dst_broken);

SELECT 'the old behavior';
INSERT INTO src SETTINGS materialized_views_apply_settings_to_insert = 0 VALUES (2); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }

SELECT 'the errors of other views still fail the INSERT';
CREATE MATERIALIZED VIEW mv_required TO dst_broken AS SELECT throwIf(x < 100) + x AS x FROM src;
INSERT INTO src VALUES (3); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
DROP TABLE mv_required;

SELECT 'a view cannot make an INSERT strict that ignores errors';
CREATE MATERIALIZED VIEW mv_required TO dst_broken AS SELECT throwIf(x < 100) + x AS x FROM src SETTINGS materialized_views_ignore_errors = 0;
INSERT INTO src SETTINGS materialized_views_ignore_errors = 1 VALUES (4);
DROP TABLE mv_required;
DROP TABLE mv_optional;

SELECT 'an error while writing, and a missing target table';
CREATE TABLE dst_blocks (x UInt64) ENGINE = MergeTree PARTITION BY x ORDER BY x;
CREATE MATERIALIZED VIEW mv_optional TO dst_blocks AS SELECT x FROM src SETTINGS materialized_views_ignore_errors = 1, max_partitions_per_insert_block = 2;
TRUNCATE TABLE src;
TRUNCATE TABLE dst_good;
INSERT INTO src SELECT number FROM numbers(10);
SELECT (SELECT count() FROM src), (SELECT count() FROM dst_good), (SELECT count() FROM dst_blocks);
DROP TABLE dst_blocks;
INSERT INTO src SELECT number FROM numbers(10);
SELECT (SELECT count() FROM src), (SELECT count() FROM dst_good);
DROP TABLE mv_optional;

SELECT 'a target that cannot be written to, which fails before any row arrives';
TRUNCATE TABLE src;
TRUNCATE TABLE dst_good;
CREATE VIEW dst_view AS SELECT 1::UInt64 AS x;
CREATE MATERIALIZED VIEW mv_optional TO dst_view AS SELECT x FROM src SETTINGS materialized_views_ignore_errors = 1;
INSERT INTO src VALUES (1);
SELECT (SELECT count() FROM src), (SELECT count() FROM dst_good);
INSERT INTO mv_optional VALUES (2); -- { serverError NOT_IMPLEMENTED }
CREATE MATERIALIZED VIEW mv_required TO dst_view AS SELECT x FROM src;
INSERT INTO src VALUES (3); -- { serverError NOT_IMPLEMENTED }
DROP TABLE mv_required;
DROP TABLE mv_optional;
DROP TABLE dst_view;

SELECT 'the views below it are covered too';
TRUNCATE TABLE src;
CREATE MATERIALIZED VIEW mv_optional TO dst_middle AS SELECT x FROM src SETTINGS materialized_views_ignore_errors = 1;
CREATE MATERIALIZED VIEW mv_child TO dst_broken AS SELECT throwIf(x < 100) + x AS x FROM dst_middle;
INSERT INTO src VALUES (5);
SELECT (SELECT count() FROM src), (SELECT count() FROM dst_middle), (SELECT count() FROM dst_broken);

SELECT 'but not if a view that does not ignore errors leads to them as well';
CREATE MATERIALIZED VIEW mv_required TO dst_middle AS SELECT x FROM src;
INSERT INTO src SETTINGS parallel_view_processing = 0 VALUES (6); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
INSERT INTO src SETTINGS parallel_view_processing = 1 VALUES (7); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
DROP TABLE mv_optional;
CREATE MATERIALIZED VIEW mv_optional_2 TO dst_middle AS SELECT x FROM src SETTINGS materialized_views_ignore_errors = 1;
INSERT INTO src SETTINGS parallel_view_processing = 0 VALUES (8); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
INSERT INTO src SETTINGS parallel_view_processing = 1 VALUES (9); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
DROP TABLE mv_required;
DROP TABLE mv_optional_2;
DROP TABLE mv_child;

SELECT 'the block sizes of the write';
SET max_insert_threads = 1, max_block_size = 65505, min_insert_block_size_rows = 1000000, min_insert_block_size_bytes = 0, use_strict_insert_block_limits = 0;
TRUNCATE TABLE src;
CREATE TABLE dst_blocks (x UInt64) ENGINE = MergeTree ORDER BY x;
SYSTEM STOP MERGES src;
SYSTEM STOP MERGES dst_blocks;
CREATE MATERIALIZED VIEW mv_blocks TO dst_blocks AS SELECT x FROM src SETTINGS max_insert_block_size = 1000, use_strict_insert_block_limits = 1;
INSERT INTO src SELECT number FROM numbers(10000);
SELECT table, count(), sum(rows) FROM system.parts WHERE database = currentDatabase() AND table IN ('src', 'dst_blocks') AND active GROUP BY table ORDER BY table DESC;

DROP TABLE mv_blocks;
DROP TABLE mv_good;
DROP TABLE dst_blocks;
DROP TABLE dst_broken;
DROP TABLE dst_middle;
DROP TABLE dst_good;
DROP TABLE src;
