-- An incremental refreshable materialized view must read a single table: a table read by `x IN table`
-- or `joinGet` is another source, whose changes would never make the refresh reconsider the rows of the source.

CREATE TABLE src (k UInt64, allowed Array(UInt64)) ENGINE = MergeTree ORDER BY k
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
CREATE TABLE lookup (k UInt64) ENGINE = Memory;
CREATE TABLE lookup_join (k UInt64, v UInt64) ENGINE = Join(ANY, LEFT, k);
CREATE TABLE tgt (k UInt64) ENGINE = MergeTree ORDER BY k;

CREATE MATERIALIZED VIEW mv_in REFRESH EVERY 10 YEAR APPEND INCREMENTAL TO tgt EMPTY
    AS SELECT k FROM src WHERE k IN lookup; -- { serverError BAD_ARGUMENTS }
CREATE MATERIALIZED VIEW mv_not_in REFRESH EVERY 10 YEAR APPEND INCREMENTAL TO tgt EMPTY
    AS SELECT k FROM src WHERE k NOT IN lookup; -- { serverError BAD_ARGUMENTS }
CREATE MATERIALIZED VIEW mv_global_in REFRESH EVERY 10 YEAR APPEND INCREMENTAL TO tgt EMPTY
    AS SELECT k FROM src WHERE k GLOBAL IN lookup; -- { serverError BAD_ARGUMENTS }
CREATE MATERIALIZED VIEW mv_join_get REFRESH EVERY 10 YEAR APPEND INCREMENTAL TO tgt EMPTY
    AS SELECT k FROM src WHERE joinGet('lookup_join', 'v', k) > 0; -- { serverError BAD_ARGUMENTS }

-- A set of values and an alias of an expression are not tables.
CREATE MATERIALIZED VIEW mv_values REFRESH EVERY 10 YEAR APPEND INCREMENTAL TO tgt EMPTY
    AS SELECT k FROM src WHERE k IN (1, 2);
CREATE MATERIALIZED VIEW mv_alias REFRESH EVERY 10 YEAR APPEND INCREMENTAL TO tgt EMPTY
    AS WITH [1, 2] AS s SELECT k FROM src WHERE k IN s;
-- A column of the source qualified with its name or alias is not a table.
CREATE MATERIALIZED VIEW mv_qualified_column REFRESH EVERY 10 YEAR APPEND INCREMENTAL TO tgt EMPTY
    AS SELECT k FROM src WHERE k IN src.allowed;
CREATE MATERIALIZED VIEW mv_aliased_column REFRESH EVERY 10 YEAR APPEND INCREMENTAL TO tgt EMPTY
    AS SELECT k FROM src AS t WHERE k IN t.allowed;
-- A table with the same name as an alias of an expression is not read.
CREATE MATERIALIZED VIEW mv_alias_of_table_name REFRESH EVERY 10 YEAR APPEND INCREMENTAL TO tgt EMPTY
    AS WITH [1, 2] AS lookup SELECT k FROM src WHERE k IN lookup;

INSERT INTO src VALUES (1, []), (3, []);
SYSTEM REFRESH VIEW mv_values;
SYSTEM WAIT VIEW mv_values;
SELECT k FROM tgt ORDER BY k;
