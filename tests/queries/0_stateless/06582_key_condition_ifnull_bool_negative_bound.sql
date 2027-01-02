-- A comparison bound pushed through an `ifNull` or `coalesce` key over a `Nullable(Bool)` column must
-- keep its value: converting `-1` to `Bool` gives `true`, and `y >= true` would drop the `false` rows.

DROP TABLE IF EXISTS t_bool_partition_ifnull;
DROP TABLE IF EXISTS t_bool_partition_coalesce;
DROP TABLE IF EXISTS t_bool_order_ifnull;
DROP TABLE IF EXISTS t_bool_minmax_coalesce;

CREATE TABLE t_bool_partition_ifnull (y Nullable(Bool)) ENGINE = MergeTree PARTITION BY ifNull(y, true) ORDER BY tuple();
INSERT INTO t_bool_partition_ifnull VALUES (NULL), (false), (true);

CREATE TABLE t_bool_partition_coalesce (y Nullable(Bool)) ENGINE = MergeTree PARTITION BY coalesce(y, true) ORDER BY tuple();
INSERT INTO t_bool_partition_coalesce VALUES (NULL), (false), (true);

CREATE TABLE t_bool_order_ifnull (y Nullable(Bool)) ENGINE = MergeTree ORDER BY ifNull(y, true) SETTINGS index_granularity = 1, allow_nullable_key = 1;
INSERT INTO t_bool_order_ifnull VALUES (NULL), (false), (true);

CREATE TABLE t_bool_minmax_coalesce (x UInt32, y Nullable(Bool), INDEX idx coalesce(y, true) TYPE minmax GRANULARITY 1)
ENGINE = MergeTree ORDER BY x SETTINGS index_granularity = 1;
INSERT INTO t_bool_minmax_coalesce VALUES (1, NULL), (2, false), (3, true);

SET use_query_condition_cache = 0;

SELECT 'partition ifNull', count() FROM t_bool_partition_ifnull WHERE y >= -1;
SELECT 'partition coalesce', count() FROM t_bool_partition_coalesce WHERE y >= -1;
SELECT 'order by ifNull', count() FROM t_bool_order_ifnull WHERE y >= -1;
SELECT 'minmax coalesce', count() FROM t_bool_minmax_coalesce WHERE y >= -1;
SELECT 'partition ifNull > -0.5', count() FROM t_bool_partition_ifnull WHERE y > -0.5;
SELECT 'order by ifNull = 2', count() FROM t_bool_order_ifnull WHERE y = 2;

-- The bounds `0` and `1` still use the key.
SELECT 'partition ifNull >= 1', count() FROM t_bool_partition_ifnull WHERE y >= 1;
SELECT 'order by ifNull < 1', count() FROM t_bool_order_ifnull WHERE y < 1;

DROP TABLE t_bool_partition_ifnull;
DROP TABLE t_bool_partition_coalesce;
DROP TABLE t_bool_order_ifnull;
DROP TABLE t_bool_minmax_coalesce;
