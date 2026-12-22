-- The index analysis gives a function that depends on the names of its arguments a name with a prefix, so that it does not
-- match a key by name. A column can have such a name too, and the predicate must not match it.

SET use_query_condition_cache = 0;

DROP TABLE IF EXISTS t_order_by;
CREATE TABLE t_order_by (x UInt64, `__depends_on_argument_names_formatRowNoNewline('JSONEachRow', x)` String)
ENGINE = MergeTree ORDER BY `__depends_on_argument_names_formatRowNoNewline('JSONEachRow', x)` SETTINGS index_granularity = 1;
INSERT INTO t_order_by SELECT number, '' FROM numbers(10);
SELECT 'ORDER BY', count() FROM t_order_by
WHERE formatRowNoNewline('JSONEachRow', x) = (SELECT formatRowNoNewline('JSONEachRow', x) FROM t_order_by WHERE x = 1 SETTINGS use_primary_key = 0);
DROP TABLE t_order_by;

DROP TABLE IF EXISTS t_partition_by;
CREATE TABLE t_partition_by (x UInt64, `__depends_on_argument_names_formatRowNoNewline('JSONEachRow', x)` String)
ENGINE = MergeTree PARTITION BY `__depends_on_argument_names_formatRowNoNewline('JSONEachRow', x)` ORDER BY tuple();
INSERT INTO t_partition_by SELECT number, '' FROM numbers(10);
SELECT 'PARTITION BY', count() FROM t_partition_by
WHERE formatRowNoNewline('JSONEachRow', x) = (SELECT formatRowNoNewline('JSONEachRow', x) FROM t_partition_by WHERE x = 1);
DROP TABLE t_partition_by;

DROP TABLE IF EXISTS t_minmax;
CREATE TABLE t_minmax
(
    x UInt64,
    `__depends_on_argument_names_formatRowNoNewline('JSONEachRow', x)` String,
    INDEX i `__depends_on_argument_names_formatRowNoNewline('JSONEachRow', x)` TYPE minmax GRANULARITY 1
)
ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 1;
INSERT INTO t_minmax SELECT number, '' FROM numbers(10);
SELECT 'minmax', count() FROM t_minmax
WHERE formatRowNoNewline('JSONEachRow', x) = (SELECT formatRowNoNewline('JSONEachRow', x) FROM t_minmax WHERE x = 1 SETTINGS use_skip_indexes = 0);
DROP TABLE t_minmax;

DROP TABLE IF EXISTS t_set;
CREATE TABLE t_set
(
    x UInt64,
    `__depends_on_argument_names_formatRowNoNewline('JSONEachRow', x)` String,
    INDEX i `__depends_on_argument_names_formatRowNoNewline('JSONEachRow', x)` TYPE set(0) GRANULARITY 1
)
ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 1;
INSERT INTO t_set SELECT number, '' FROM numbers(10);
SELECT 'set', count() FROM t_set
WHERE formatRowNoNewline('JSONEachRow', x) = (SELECT formatRowNoNewline('JSONEachRow', x) FROM t_set WHERE x = 1 SETTINGS use_skip_indexes = 0);
DROP TABLE t_set;
