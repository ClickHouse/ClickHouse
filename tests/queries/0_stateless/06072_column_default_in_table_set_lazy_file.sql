-- Tags: no-fasttest
-- Tag no-fasttest: Parquet

-- With lazy materialization of a format read, the defaults `x IN table` are evaluated with one set per query, built
-- from one snapshot of the table, whichever pass reads them: the main pass and the lazy reread share the sets.
-- Today a default that reads a table stays in the main pass (the name of the table is an input that the lazy reread
-- does not read), and only the other columns are deferred.

SET enable_parallel_replicas = 0;
SET query_plan_optimize_lazy_materialization = 1, query_plan_max_limit_for_lazy_materialization = 0, query_plan_optimize_lazy_materialization_for_file = 1;

DROP TABLE IF EXISTS t_default_set_lazy_file_rhs;
CREATE TABLE t_default_set_lazy_file_rhs (p UInt64) ENGINE = MergeTree ORDER BY p;
INSERT INTO t_default_set_lazy_file_rhs SELECT number * 2 FROM numbers(50);

-- The file contains only `k`, `p`, `q` and `s`: `d1` and `d2` are evaluated by the reader. The query also reads `p`
-- and `q`: a default whose input column is not read is not supported yet, see
-- https://github.com/ClickHouse/ClickHouse/issues/133518.
INSERT INTO FUNCTION file(currentDatabase() || '_06072.parquet', 'Parquet', 'k UInt64, p UInt64, q UInt64, s String')
SELECT number, number, number + 1, toString(number) FROM numbers(100) SETTINGS engine_file_truncate_on_insert = 1;

SELECT trim(explain) FROM (
    EXPLAIN actions = 1 SELECT k, s, p, q, d1, d2 FROM file(currentDatabase() || '_06072.parquet', 'Parquet',
        'k UInt64, p UInt64, q UInt64, s String, d1 UInt8 DEFAULT p IN t_default_set_lazy_file_rhs, d2 UInt8 DEFAULT q IN t_default_set_lazy_file_rhs')
    ORDER BY k LIMIT 3) WHERE explain LIKE '%Lazily read columns%';

SELECT k, s, p, q, d1, d2 FROM file(currentDatabase() || '_06072.parquet', 'Parquet',
    'k UInt64, p UInt64, q UInt64, s String, d1 UInt8 DEFAULT p IN t_default_set_lazy_file_rhs, d2 UInt8 DEFAULT q IN t_default_set_lazy_file_rhs')
ORDER BY k LIMIT 3
SETTINGS log_comment = 'default_set_06072_lazy';

SYSTEM FLUSH LOGS query_log;

SELECT ProfileEvents['SetsBuiltFromSubquery']
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = 'default_set_06072_lazy';

DROP TABLE t_default_set_lazy_file_rhs;
