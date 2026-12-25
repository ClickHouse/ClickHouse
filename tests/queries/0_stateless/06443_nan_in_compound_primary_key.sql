DROP TABLE IF EXISTS t_nan_key;
CREATE TABLE t_nan_key (a Int64, b Float64) ENGINE = MergeTree ORDER BY (a, b);

-- The granule spans two values of `a`, so the upper bound of `b` at `a = 0` is open.
INSERT INTO t_nan_key VALUES (0, 1), (0, nan), (1, 1);
SELECT count() FROM t_nan_key WHERE a = 0 AND NOT (b > 0.0);
SELECT count() FROM t_nan_key WHERE a = 0 AND NOT (b / -1.0 < 0.0);

TRUNCATE TABLE t_nan_key;
INSERT INTO t_nan_key VALUES (0, 1), (0, -1), (1, 1);
SELECT count() FROM t_nan_key WHERE a = 0 AND NOT (b > 0.0);

-- Exact counting must not count the entire granule containing the `NaN` rows.
TRUNCATE TABLE t_nan_key;
INSERT INTO t_nan_key SELECT number >= 12000, if(number < 4000, nan, number) FROM numbers(13000);
SELECT count() FROM t_nan_key WHERE (a = 0 AND b > 0.0) OR a = 1;

DROP TABLE t_nan_key;
