-- Tags: atomic-database
-- An incremental refresh resumes from the cursor after all the rows of the source. `group_by_overflow_mode = 'any'`
-- drops the rows of the keys that do not fit into `max_rows_to_group_by`, so such definitions are rejected.

DROP TABLE IF EXISTS gb_src;
DROP TABLE IF EXISTS gb_tgt;
DROP TABLE IF EXISTS gb_mv;

CREATE TABLE gb_src (k UInt64)
ENGINE = MergeTree ORDER BY k
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
CREATE TABLE gb_tgt (k UInt64, c UInt64) ENGINE = MergeTree ORDER BY k;

CREATE MATERIALIZED VIEW gb_mv REFRESH EVERY 10 YEAR APPEND INCREMENTAL TO gb_tgt EMPTY
    AS SELECT k, count() AS c FROM gb_src GROUP BY k
    SETTINGS max_rows_to_group_by = 1, group_by_overflow_mode = 'any'; -- { serverError NOT_IMPLEMENTED }
CREATE MATERIALIZED VIEW gb_mv REFRESH EVERY 10 YEAR APPEND INCREMENTAL TO gb_tgt EMPTY
    AS SELECT k, count() AS c FROM gb_src GROUP BY k
    SETTINGS max_rows_to_group_by = 1, group_by_overflow_mode = 'break'; -- { serverError NOT_IMPLEMENTED }

-- The mode `throw` remains allowed.
CREATE MATERIALIZED VIEW gb_mv REFRESH EVERY 10 YEAR APPEND INCREMENTAL TO gb_tgt EMPTY
    AS SELECT k, count() AS c FROM gb_src GROUP BY k
    SETTINGS max_rows_to_group_by = 1, group_by_overflow_mode = 'throw';
SELECT name FROM system.tables WHERE database = currentDatabase() AND name = 'gb_mv';

DROP TABLE gb_mv;
DROP TABLE gb_tgt;
DROP TABLE gb_src;
