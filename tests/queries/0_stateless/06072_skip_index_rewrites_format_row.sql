-- The alternative (analyzer-rewritten) form of a key must not be used when the key contains
-- `formatRow`: it emits the names of its arguments, and a rewrite (`multiIf` to `if`) changes them.

SET use_query_condition_cache = 0;
-- The output of `formatRow` contains the names of its arguments, and they differ when a remote parallel replica
-- evaluates the filter (e.g. `__table1.x`), so the filter would match no rows there.
SET enable_parallel_replicas = 0;

DROP TABLE IF EXISTS t_format_row_pk;
DROP TABLE IF EXISTS t_format_row_part;
DROP TABLE IF EXISTS t_format_row_idx;

CREATE TABLE t_format_row_pk (x UInt64)
ENGINE = MergeTree ORDER BY formatRow('JSONEachRow', multiIf(x > 0, x, 0))
SETTINGS index_granularity = 1, add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_format_row_pk SELECT number FROM numbers(100);

SELECT count() FROM t_format_row_pk WHERE formatRow('JSONEachRow', if(x > 0, x, 0)) = '{"if(greater(x, 0), x, 0)":99}\n';
SELECT count() FROM t_format_row_pk WHERE formatRow('JSONEachRow', if(x > 0, x, 0)) = '{"if(greater(x, 0), x, 0)":99}\n' SETTINGS use_primary_key = 0;
SELECT count() FROM t_format_row_pk WHERE formatRowNoNewline('JSONEachRow', if(x > 0, x, 0)) = '{"if(greater(x, 0), x, 0)":99}';

CREATE TABLE t_format_row_part (x UInt64)
ENGINE = MergeTree PARTITION BY formatRow('JSONEachRow', multiIf(x > 90, x, 0)) ORDER BY tuple()
SETTINGS add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_format_row_part SELECT number FROM numbers(100);

SELECT count() FROM t_format_row_part WHERE formatRow('JSONEachRow', if(x > 90, x, 0)) = '{"if(greater(x, 90), x, 0)":99}\n';
SELECT count() FROM t_format_row_part WHERE formatRow('JSONEachRow', if(x > 90, x, 0)) = '{"if(greater(x, 90), x, 0)":99}\n' SETTINGS use_partition_pruning = 0;

ALTER TABLE t_format_row_part DELETE WHERE formatRow('JSONEachRow', if(x > 90, x, 0)) = '{"if(greater(x, 90), x, 0)":99}\n' SETTINGS mutations_sync = 2;
SELECT count() FROM t_format_row_part WHERE x = 99;

CREATE TABLE t_format_row_idx (x UInt64, INDEX i formatRow('JSONEachRow', multiIf(x > 0, x, 0)) TYPE minmax GRANULARITY 1)
ENGINE = MergeTree ORDER BY tuple()
SETTINGS index_granularity = 1, add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_format_row_idx SELECT number FROM numbers(100);

SELECT count() FROM t_format_row_idx WHERE formatRow('JSONEachRow', if(x > 0, x, 0)) = '{"if(greater(x, 0), x, 0)":99}\n';
SELECT count() FROM t_format_row_idx WHERE formatRow('JSONEachRow', if(x > 0, x, 0)) = '{"if(greater(x, 0), x, 0)":99}\n' SETTINGS use_skip_indexes = 0;

DROP TABLE t_format_row_pk;
DROP TABLE t_format_row_part;
DROP TABLE t_format_row_idx;
