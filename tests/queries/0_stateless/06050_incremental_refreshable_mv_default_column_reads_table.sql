-- A `DEFAULT` or `MATERIALIZED` column of the source of an incremental refreshable materialized view that reads
-- another table with `joinGet` or `IN table` is rejected: in a part written before the column was added, the
-- expression is evaluated while reading, and the rows that the first refresh filtered out would never be
-- reconsidered after the other table changes.

CREATE TABLE lookup_join (k UInt64, v UInt64) ENGINE = Join(ANY, LEFT, k);
CREATE TABLE lookup (k UInt64) ENGINE = Memory;
CREATE TABLE tgt (k UInt64) ENGINE = Memory;

CREATE TABLE src_default (k UInt64) ENGINE = MergeTree ORDER BY k
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
INSERT INTO src_default VALUES (1);
ALTER TABLE src_default ADD COLUMN v UInt64 DEFAULT joinGet(currentDatabase() || '.lookup_join', 'v', k);
CREATE MATERIALIZED VIEW mv_default REFRESH EVERY 10 YEAR APPEND INCREMENTAL TO tgt EMPTY
    AS SELECT k FROM src_default WHERE v > 0; -- { serverError BAD_ARGUMENTS }

CREATE TABLE src_materialized (k UInt64) ENGINE = MergeTree ORDER BY k
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
INSERT INTO src_materialized VALUES (1);
ALTER TABLE src_materialized ADD COLUMN allowed UInt8 MATERIALIZED k IN lookup;
CREATE MATERIALIZED VIEW mv_materialized REFRESH EVERY 10 YEAR APPEND INCREMENTAL TO tgt EMPTY
    AS SELECT k FROM src_materialized WHERE allowed; -- { serverError BAD_ARGUMENTS }

-- A `DEFAULT` column that reads only the source is allowed.
CREATE TABLE src_plain (k UInt64, d UInt64 DEFAULT k * 2) ENGINE = MergeTree ORDER BY k
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
CREATE MATERIALIZED VIEW mv_plain REFRESH EVERY 10 YEAR APPEND INCREMENTAL TO tgt EMPTY
    AS SELECT k FROM src_plain WHERE d > 2;

INSERT INTO src_plain (k) VALUES (1), (2);
SYSTEM REFRESH VIEW mv_plain;
SYSTEM WAIT VIEW mv_plain;
SELECT k FROM tgt ORDER BY k;
