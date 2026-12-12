-- An `ALIAS` column of the source of an incremental refreshable materialized view that reads another table
-- with `joinGet` or `IN table` is rejected: the analyzer expands the column only after the validation of the view,
-- and the rows that the first refresh filtered out would never be reconsidered after the other table changes.

CREATE TABLE lookup_join (k UInt64, v UInt64) ENGINE = Join(ANY, LEFT, k);
CREATE TABLE lookup (k UInt64) ENGINE = Memory;
CREATE TABLE tgt (k UInt64) ENGINE = Memory;

CREATE TABLE src_join_get (k UInt64, v UInt64 ALIAS joinGet('lookup_join', 'v', k)) ENGINE = MergeTree ORDER BY k
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
CREATE MATERIALIZED VIEW mv_join_get REFRESH EVERY 10 YEAR APPEND INCREMENTAL TO tgt EMPTY
    AS SELECT k FROM src_join_get WHERE v > 0; -- { serverError BAD_ARGUMENTS }

CREATE TABLE src_in (k UInt64, allowed UInt8 ALIAS k IN lookup) ENGINE = MergeTree ORDER BY k
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
CREATE MATERIALIZED VIEW mv_in REFRESH EVERY 10 YEAR APPEND INCREMENTAL TO tgt EMPTY
    AS SELECT k FROM src_in WHERE allowed; -- { serverError BAD_ARGUMENTS }

-- An `ALIAS` column that reads only the source is allowed.
CREATE TABLE src_plain (k UInt64, d UInt64 ALIAS k * 2) ENGINE = MergeTree ORDER BY k
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
CREATE MATERIALIZED VIEW mv_plain REFRESH EVERY 10 YEAR APPEND INCREMENTAL TO tgt EMPTY
    AS SELECT k FROM src_plain WHERE d > 2;

INSERT INTO src_plain VALUES (1), (2);
SYSTEM REFRESH VIEW mv_plain;
SYSTEM WAIT VIEW mv_plain;
SELECT k FROM tgt ORDER BY k;
