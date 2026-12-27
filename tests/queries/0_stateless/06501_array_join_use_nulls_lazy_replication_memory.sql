-- `LEFT ARRAY JOIN` with `array_join_use_nulls` keeps a lazily replicated array lazy when it wraps its elements as
-- `Nullable`, so a chained `ARRAY JOIN` runs within the same memory as without the setting.

DROP TABLE IF EXISTS t_aj_memory;
CREATE TABLE t_aj_memory (first Array(UInt32), second Array(UInt64)) ENGINE = Memory;
INSERT INTO t_aj_memory SELECT range(toUInt32(1024)), range(4096);

SELECT sum(x)
FROM (SELECT a, second FROM t_aj_memory ARRAY JOIN first AS a)
LEFT ARRAY JOIN second AS x
SETTINGS array_join_use_nulls = 0, enable_lazy_columns_replication = 1, max_memory_usage = 20000000;

SELECT sum(x), toTypeName(any(x))
FROM (SELECT a, second FROM t_aj_memory ARRAY JOIN first AS a)
LEFT ARRAY JOIN second AS x
SETTINGS array_join_use_nulls = 1, enable_lazy_columns_replication = 1, max_memory_usage = 20000000;

-- Empty arrays in a lazily replicated column give `NULL`.
SELECT a, x
FROM (SELECT a, arr FROM (SELECT [1, 2] AS first, [[], [10]][1] AS arr) ARRAY JOIN first AS a)
LEFT ARRAY JOIN arr AS x
ORDER BY a
SETTINGS array_join_use_nulls = 1, enable_lazy_columns_replication = 1;

SELECT a, x
FROM (SELECT a, arr FROM (SELECT [1, 2] AS first, [10, 20]::Array(UInt8) AS arr) ARRAY JOIN first AS a)
LEFT ARRAY JOIN arr AS x
ORDER BY a, x
SETTINGS array_join_use_nulls = 1, enable_lazy_columns_replication = 1;

DROP TABLE t_aj_memory;
