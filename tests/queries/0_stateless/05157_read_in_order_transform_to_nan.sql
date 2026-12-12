-- The `ORDER BY` expression maps a stored `-inf` to `NaN`, which sorts after everything else, so the
-- forward read of the key does not produce the requested order: the read-in-order optimization must
-- not treat such a transform as monotonic. No `NaN` is in the data or in the query.

-- Disable force_primary_key_reverse_order: the reference pins the read-in-order plan, which depends on the sorting key direction
SET force_primary_key_reverse_order = 0;

SET optimize_read_in_order = 1;

DROP TABLE IF EXISTS t_read_in_order_nan;

CREATE TABLE t_read_in_order_nan (x Float64) ENGINE = MergeTree ORDER BY x;
INSERT INTO t_read_in_order_nan VALUES (-inf), (1), (2), (3);

SELECT x / inf AS n FROM t_read_in_order_nan ORDER BY n;
SELECT x / inf AS n FROM t_read_in_order_nan ORDER BY n LIMIT 2;
SELECT x / inf AS n FROM t_read_in_order_nan ORDER BY n SETTINGS optimize_read_in_order = 0;
SELECT x * 0 AS n FROM t_read_in_order_nan ORDER BY n;
SELECT x * nan AS n FROM t_read_in_order_nan ORDER BY n;

-- An ordinary constant cannot produce a `NaN`, so the order still comes from the key.

SELECT x / 2 AS n FROM t_read_in_order_nan ORDER BY n;
SELECT x * 2 AS n FROM t_read_in_order_nan ORDER BY n LIMIT 2;

-- The read type: 1 = in order, 0 = the order is not taken from the key.
SELECT 'Float64 key';
SELECT 'x / inf', countIf(explain LIKE '%InOrder%') FROM (EXPLAIN PLAN actions = 1 SELECT x / inf AS n FROM t_read_in_order_nan ORDER BY n);
SELECT 'x * 0.', countIf(explain LIKE '%InOrder%') FROM (EXPLAIN PLAN actions = 1 SELECT x * 0. AS n FROM t_read_in_order_nan ORDER BY n);
SELECT 'x / 0', countIf(explain LIKE '%InOrder%') FROM (EXPLAIN PLAN actions = 1 SELECT x / 0 AS n FROM t_read_in_order_nan ORDER BY n);
SELECT 'x * inf', countIf(explain LIKE '%InOrder%') FROM (EXPLAIN PLAN actions = 1 SELECT x * inf AS n FROM t_read_in_order_nan ORDER BY n);
SELECT 'x * nan', countIf(explain LIKE '%InOrder%') FROM (EXPLAIN PLAN actions = 1 SELECT x * nan AS n FROM t_read_in_order_nan ORDER BY n);
SELECT 'x / 2', countIf(explain LIKE '%InOrder%') FROM (EXPLAIN PLAN actions = 1 SELECT x / 2 AS n FROM t_read_in_order_nan ORDER BY n);

DROP TABLE t_read_in_order_nan;

-- An integer key cannot hold `±inf`, so `x / inf` cannot produce a `NaN` from it and the key is still
-- read in order; `x / 0` produces a `NaN` at `x = 0`, which any key can hold. (`x * c` with unknown
-- endpoints is declined for every constant, independently of this check, so only `divide` is shown.)

CREATE TABLE t_read_in_order_nan_int (x UInt64) ENGINE = MergeTree ORDER BY x;
INSERT INTO t_read_in_order_nan_int VALUES (0), (1), (2), (3);

SELECT 'UInt64 key';
SELECT 'x / inf', countIf(explain LIKE '%InOrder%') FROM (EXPLAIN PLAN actions = 1 SELECT x / inf AS n FROM t_read_in_order_nan_int ORDER BY n);
SELECT 'x / 0', countIf(explain LIKE '%InOrder%') FROM (EXPLAIN PLAN actions = 1 SELECT x / 0 AS n FROM t_read_in_order_nan_int ORDER BY n);
SELECT x / inf AS n FROM t_read_in_order_nan_int ORDER BY n;
SELECT x / 0 AS n FROM t_read_in_order_nan_int ORDER BY n;
SELECT x * inf AS n FROM t_read_in_order_nan_int ORDER BY n;

-- Index analysis over the key must not prune the matching rows either way.
SELECT count() FROM t_read_in_order_nan_int WHERE x / inf = 0;
SELECT count() FROM t_read_in_order_nan_int WHERE x * 0. = 0;
SELECT count() FROM t_read_in_order_nan_int WHERE x / 0 = inf;

DROP TABLE t_read_in_order_nan_int;

-- `x / inf` over an integer key is monotonic but maps every value to `0`, so it is not strict: the next
-- `ORDER BY` term must not be taken from the key, the rows have to be sorted by `y`.

CREATE TABLE t_read_in_order_nan_two_keys (x UInt64, y UInt64) ENGINE = MergeTree ORDER BY (x, y);
INSERT INTO t_read_in_order_nan_two_keys VALUES (0, 100), (1, 0);

SELECT x, y FROM t_read_in_order_nan_two_keys ORDER BY x / inf, y;
SELECT x, y FROM t_read_in_order_nan_two_keys ORDER BY x / inf, y LIMIT 1;
SELECT x, y FROM t_read_in_order_nan_two_keys ORDER BY inf / (x + 1), y;
SELECT x, y FROM t_read_in_order_nan_two_keys ORDER BY x / 2, y;
SELECT 'prefix covers y', countIf(explain LIKE '%Prefix sort description: divide(x, inf) ASC, y ASC%' OR explain LIKE '%Prefix sort description: x / inf ASC, y ASC%') FROM (EXPLAIN PLAN actions = 1 SELECT x, y FROM t_read_in_order_nan_two_keys ORDER BY x / inf, y);

DROP TABLE t_read_in_order_nan_two_keys;

-- Index analysis passes the concrete bounds of a range of marks: a range with finite endpoints holds
-- no `±inf` and one on a side of zero holds no zero, so the transform keeps its monotonicity there and
-- the granules are still pruned. A range that reaches `-inf` or zero is not pruned by it.

CREATE TABLE t_read_in_order_nan_ranges (x Float64) ENGINE = MergeTree ORDER BY x SETTINGS index_granularity = 2, index_granularity_bytes = '10Mi';
INSERT INTO t_read_in_order_nan_ranges SELECT number + 1 FROM numbers(8);

SELECT 'finite ranges';
SELECT 'x / inf', extract(explain, 'Granules: \\d+/\\d+') FROM (EXPLAIN indexes = 1 SELECT count() FROM t_read_in_order_nan_ranges WHERE x / inf = 1) WHERE explain LIKE '%Granules: %/%';
SELECT 'x * 0.', extract(explain, 'Granules: \\d+/\\d+') FROM (EXPLAIN indexes = 1 SELECT count() FROM t_read_in_order_nan_ranges WHERE x * 0. = 1) WHERE explain LIKE '%Granules: %/%';

INSERT INTO t_read_in_order_nan_ranges VALUES (-inf), (0);

SELECT count() FROM t_read_in_order_nan_ranges WHERE x / inf = 1;
SELECT count() FROM t_read_in_order_nan_ranges WHERE isNaN(x / inf);
SELECT count() FROM t_read_in_order_nan_ranges WHERE isNaN(x * 0.);
SELECT count() FROM t_read_in_order_nan_ranges WHERE isNaN(x * inf);

DROP TABLE t_read_in_order_nan_ranges;

-- The same for a `BFloat16` key, whose mark range endpoints are `Float64`.
DROP TABLE IF EXISTS t_read_in_order_nan_ranges_bf16;
CREATE TABLE t_read_in_order_nan_ranges_bf16 (x BFloat16) ENGINE = MergeTree ORDER BY x SETTINGS index_granularity = 2, index_granularity_bytes = '10Mi';
INSERT INTO t_read_in_order_nan_ranges_bf16 SELECT number + 1 FROM numbers(8);

SELECT 'finite ranges BFloat16';
SELECT 'x / inf', extract(explain, 'Granules: \\d+/\\d+') FROM (EXPLAIN indexes = 1 SELECT count() FROM t_read_in_order_nan_ranges_bf16 WHERE x / inf = 1) WHERE explain LIKE '%Granules: %/%';
SELECT 'x * 0.', extract(explain, 'Granules: \\d+/\\d+') FROM (EXPLAIN indexes = 1 SELECT count() FROM t_read_in_order_nan_ranges_bf16 WHERE x * 0. = 1) WHERE explain LIKE '%Granules: %/%';

INSERT INTO t_read_in_order_nan_ranges_bf16 VALUES (-inf), (0);

SELECT count() FROM t_read_in_order_nan_ranges_bf16 WHERE isNaN(x / inf);
SELECT count() FROM t_read_in_order_nan_ranges_bf16 WHERE isNaN(x * 0.);

DROP TABLE t_read_in_order_nan_ranges_bf16;

-- The same for a `Decimal` key, whose mark range endpoints are `DecimalField`: a range away from zero
-- keeps the monotonicity of `0. / x`, and the granules are still pruned.
DROP TABLE IF EXISTS t_read_in_order_nan_ranges_decimal;
-- The implicit minmax index on `x` would add its own `Granules` line to the plan below.
CREATE TABLE t_read_in_order_nan_ranges_decimal (x Decimal(10, 2)) ENGINE = MergeTree ORDER BY x SETTINGS index_granularity = 2, index_granularity_bytes = '10Mi', add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_read_in_order_nan_ranges_decimal SELECT number + 1 FROM numbers(8);

SELECT 'finite ranges Decimal';
SELECT '0. / x', extract(explain, 'Granules: \\d+/\\d+') FROM (EXPLAIN indexes = 1 SELECT count() FROM t_read_in_order_nan_ranges_decimal WHERE 0. / x = 1 SETTINGS use_statistics_for_part_pruning = 0) WHERE explain LIKE '%Granules: %/%';

INSERT INTO t_read_in_order_nan_ranges_decimal VALUES (0);

SELECT count() FROM t_read_in_order_nan_ranges_decimal WHERE isNaN(0. / x);
SELECT count() FROM t_read_in_order_nan_ranges_decimal WHERE isNaN(x * inf);

DROP TABLE t_read_in_order_nan_ranges_decimal;
