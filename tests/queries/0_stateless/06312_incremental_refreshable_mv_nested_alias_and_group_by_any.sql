-- An alias of a nested `SELECT` is not visible in the outer query, so it does not make `k IN lookup` there
-- an alias: the table `lookup` is read, and it is another source of an incremental refresh.

CREATE TABLE src (k UInt64) ENGINE = MergeTree ORDER BY k
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
CREATE TABLE lookup (k UInt64) ENGINE = Memory;
CREATE TABLE tgt (k UInt64) ENGINE = MergeTree ORDER BY k;

CREATE MATERIALIZED VIEW mv_nested_alias REFRESH EVERY 10 YEAR APPEND INCREMENTAL TO tgt EMPTY
    AS SELECT k FROM src WHERE 1 IN (SELECT 1 AS lookup) AND k IN lookup; -- { serverError BAD_ARGUMENTS }

-- An alias of the outer query is still not a table.
CREATE MATERIALIZED VIEW mv_outer_alias REFRESH EVERY 10 YEAR APPEND INCREMENTAL TO tgt EMPTY
    AS WITH [1, 2] AS lookup SELECT k FROM src WHERE k IN lookup;
DROP TABLE mv_outer_alias;

-- `group_by_overflow_mode = 'any'` keeps only the first keys and finishes successfully: a partial result.
CREATE MATERIALIZED VIEW mv_group_by_any REFRESH EVERY 10 YEAR APPEND INCREMENTAL TO tgt EMPTY
    AS SELECT k FROM src GROUP BY k
    SETTINGS max_rows_to_group_by = 1, group_by_overflow_mode = 'any'; -- { serverError NOT_IMPLEMENTED }
SET group_by_overflow_mode = 'any';
CREATE MATERIALIZED VIEW mv_group_by_any REFRESH EVERY 10 YEAR APPEND INCREMENTAL TO tgt EMPTY
    AS SELECT k FROM src GROUP BY k; -- { serverError NOT_IMPLEMENTED }
SET group_by_overflow_mode = 'throw';

CREATE MATERIALIZED VIEW mv_group_by_throw REFRESH EVERY 10 YEAR APPEND INCREMENTAL TO tgt EMPTY
    AS SELECT k FROM src GROUP BY k SETTINGS max_rows_to_group_by = 1000, group_by_overflow_mode = 'throw';
INSERT INTO src VALUES (1), (2);
SYSTEM REFRESH VIEW mv_group_by_throw;
SYSTEM WAIT VIEW mv_group_by_throw;
SELECT k FROM tgt ORDER BY k;

DROP TABLE mv_group_by_throw;
DROP TABLE tgt;
DROP TABLE lookup;
DROP TABLE src;
