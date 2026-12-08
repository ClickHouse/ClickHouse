-- Tags: atomic-database
-- atomic-database: refreshable materialized views need an `Atomic` database.

-- The source of an incremental refreshable materialized view must be a table. A CTE reference is kept
-- in the stored definition, but it is not a table.

CREATE TABLE src (x UInt64) ENGINE = MergeTree ORDER BY x SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
CREATE TABLE dst (x UInt64) ENGINE = MergeTree ORDER BY x;

CREATE MATERIALIZED VIEW rmv REFRESH EVERY 10 YEAR APPEND INCREMENTAL TO dst EMPTY
AS WITH c AS (SELECT x FROM src) SELECT x FROM c; -- { serverError BAD_ARGUMENTS }

CREATE MATERIALIZED VIEW rmv REFRESH EVERY 10 YEAR APPEND INCREMENTAL TO dst EMPTY
AS WITH c AS MATERIALIZED (SELECT x FROM src) SELECT x FROM c SETTINGS enable_materialized_cte = 1; -- { serverError BAD_ARGUMENTS }

CREATE MATERIALIZED VIEW rmv REFRESH EVERY 10 YEAR APPEND INCREMENTAL TO dst EMPTY
AS SELECT x FROM src;

SELECT count() FROM system.tables WHERE database = currentDatabase() AND name = 'rmv';
