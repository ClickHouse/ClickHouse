-- `array_join_use_nulls` makes only the columns of `LEFT ARRAY JOIN` `Nullable`. A view or a materialized view
-- that converts a column which is `Nullable` regardless of the setting must keep working with the setting enabled.

DROP TABLE IF EXISTS mv_06070;
DROP TABLE IF EXISTS src_06070;
DROP TABLE IF EXISTS dst_06070;
DROP VIEW IF EXISTS v_06070;
DROP VIEW IF EXISTS v_06070_elem;
DROP VIEW IF EXISTS v_06070_cte;
DROP VIEW IF EXISTS v_06070_joined;
DROP VIEW IF EXISTS v_06070_subcolumn;
DROP TABLE IF EXISTS mv_06070_subcolumn;
DROP TABLE IF EXISTS dst_06070_subcolumn;

CREATE TABLE src_06070 (arr Array(UInt8), x Nullable(UInt8), narr Array(Nullable(UInt8))) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE dst_06070 (x UInt8) ENGINE = MergeTree ORDER BY tuple();
CREATE MATERIALIZED VIEW mv_06070 TO dst_06070 AS SELECT x FROM src_06070 LEFT ARRAY JOIN arr AS y;

-- `x` is `Nullable` in the source, the join affects only `y`.
INSERT INTO src_06070 SETTINGS array_join_use_nulls = 1 VALUES ([1], 5, [7]);
SELECT * FROM dst_06070;

-- An ordinary view projecting the already `Nullable` column.
CREATE VIEW v_06070 (x UInt8) AS SELECT x FROM src_06070 LEFT ARRAY JOIN arr AS y;
SELECT * FROM v_06070 SETTINGS array_join_use_nulls = 1;

-- An array of a `Nullable` type is `Nullable` with the setting disabled too.
CREATE VIEW v_06070_elem (y UInt8) AS SELECT y FROM src_06070 LEFT ARRAY JOIN narr AS y;
SELECT * FROM v_06070_elem SETTINGS array_join_use_nulls = 1;

-- The enabled `LEFT ARRAY JOIN` is only in an unused CTE.
CREATE VIEW v_06070_cte (x UInt8) AS
    WITH unused AS (SELECT y FROM src_06070 LEFT ARRAY JOIN arr AS y SETTINGS array_join_use_nulls = 1)
    SELECT x FROM src_06070;
SELECT * FROM v_06070_cte;

-- The joined column itself still reports the mismatch.
CREATE VIEW v_06070_joined (y UInt8) AS SELECT y FROM src_06070 LEFT ARRAY JOIN arr AS y;
SELECT * FROM v_06070_joined SETTINGS array_join_use_nulls = 1; -- { serverError INCORRECT_QUERY }

-- A query that is valid only with the setting enabled (it reads the `null` subcolumn of the joined column)
-- cannot be analyzed with the setting disabled; the already `Nullable` column is still converted.
CREATE VIEW v_06070_subcolumn (x UInt8) AS
    SELECT x FROM src_06070 LEFT ARRAY JOIN arr AS y WHERE getSubcolumn(y, 'null') = 0 SETTINGS array_join_use_nulls = 1;
SELECT * FROM v_06070_subcolumn;

CREATE TABLE dst_06070_subcolumn (x UInt8) ENGINE = MergeTree ORDER BY tuple();
CREATE MATERIALIZED VIEW mv_06070_subcolumn TO dst_06070_subcolumn AS
    SELECT x FROM src_06070 LEFT ARRAY JOIN arr AS y WHERE getSubcolumn(y, 'null') = 0 SETTINGS array_join_use_nulls = 1;
INSERT INTO src_06070 VALUES ([2], 6, [8]);
SELECT * FROM dst_06070_subcolumn;

-- `Array` elements cannot be `Nullable`, so a lazily replicated column is not materialized for them.
DROP TABLE IF EXISTS t_rep_06070;
CREATE TABLE t_rep_06070 (first Array(UInt32), second Array(Array(UInt64))) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_rep_06070 SELECT range(toUInt32(1024)), [range(4096)];
SELECT sum(length(x))
FROM (SELECT a, second FROM t_rep_06070 ARRAY JOIN first AS a)
LEFT ARRAY JOIN second AS x
SETTINGS array_join_use_nulls = 1, enable_lazy_columns_replication = 1, max_block_size = 16, max_memory_usage = 20000000;

DROP TABLE t_rep_06070;
DROP VIEW v_06070;
DROP VIEW v_06070_elem;
DROP VIEW v_06070_cte;
DROP VIEW v_06070_joined;
DROP VIEW v_06070_subcolumn;
DROP TABLE mv_06070_subcolumn;
DROP TABLE dst_06070_subcolumn;
DROP TABLE mv_06070;
DROP TABLE src_06070;
DROP TABLE dst_06070;
