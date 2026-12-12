SET max_threads = 1;

DROP TABLE IF EXISTS t_adaptive_sparse_group_array;
CREATE TABLE t_adaptive_sparse_group_array (k UInt32, x UInt64, y UInt64)
ENGINE = MergeTree ORDER BY (k, x)
SETTINGS ratio_of_defaults_for_sparse_serialization = 0;

INSERT INTO t_adaptive_sparse_group_array
SELECT number % 70, number, if(number % 3 = 0, 0, number)
FROM numbers(300000);

SELECT DISTINCT serialization_kind
FROM system.parts_columns
WHERE database = currentDatabase() AND table = 't_adaptive_sparse_group_array' AND column = 'y' AND active;

SELECT countIf(arrayZip(a, b) != c)
FROM
(
    SELECT k, groupArray(x) AS a, groupArray(y) AS b, groupArray((x, y)) AS c
    FROM t_adaptive_sparse_group_array
    GROUP BY k
)
SETTINGS enable_adaptive_aggregator = 1;

SELECT countIf(arrayZip(a, b) != c)
FROM
(
    SELECT k, groupArray(x) AS a, groupArray(y) AS b, groupArray((x, y)) AS c
    FROM t_adaptive_sparse_group_array
    GROUP BY k
)
SETTINGS enable_adaptive_aggregator = 0;

DROP TABLE t_adaptive_sparse_group_array;