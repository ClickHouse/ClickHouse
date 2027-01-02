-- `ALTER TABLE ... ADD INDEX` resolves an index with the settings of the server, so a hypothetical index must not depend on those of the session

SET enable_parallel_replicas = 0;
SET use_skip_indexes = 1, use_skip_indexes_on_data_read = 0;

CREATE TABLE t (k UInt64, n Nullable(UInt64)) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 100, index_granularity_bytes = 0, min_bytes_for_wide_part = 0;
CREATE TABLE r (k UInt64, n Nullable(UInt64)) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 100, index_granularity_bytes = 0, min_bytes_for_wide_part = 0;

SET cast_keep_nullable = 1;
CREATE HYPOTHETICAL INDEX i ON t (CAST(n AS UInt64)) TYPE minmax;
ALTER TABLE r ADD INDEX i (CAST(n AS UInt64)) TYPE minmax;
INSERT INTO t SELECT number, number FROM numbers(1000);
INSERT INTO r SELECT number, number FROM numbers(1000);

SELECT '-- the index does not serve a CAST that keeps Nullable';
SELECT trim(explain) FROM (EXPLAIN WHATIF SELECT k FROM t WHERE CAST(n AS UInt64) = 123) WHERE match(explain, '^ +status:');
SELECT 'the real index is used:', countIf(explain LIKE '%Skip%') > 0 FROM (EXPLAIN indexes = 1 SELECT k FROM r WHERE CAST(n AS UInt64) = 123);

SELECT '-- it serves a CAST that does not';
SET cast_keep_nullable = 0;
SELECT trim(explain) FROM (EXPLAIN WHATIF SELECT k FROM t WHERE CAST(n AS UInt64) = 123) WHERE match(explain, '^ +status:');
SELECT 'the real index is used:', countIf(explain LIKE '%Skip%') > 0 FROM (EXPLAIN indexes = 1 SELECT k FROM r WHERE CAST(n AS UInt64) = 123);

DROP TABLE t, r;
