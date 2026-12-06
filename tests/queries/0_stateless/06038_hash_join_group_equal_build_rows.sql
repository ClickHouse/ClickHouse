-- A `RIGHT ANY`, `RIGHT SEMI` or `RIGHT ANTI` hash join with a condition beside the keys puts one row of each group of right
-- rows with the same key and the same columns of the condition into the hash table. The other rows of the group must get the
-- result of that row.

DROP TABLE IF EXISTS probe_06038;
DROP TABLE IF EXISTS build_06038;

CREATE TABLE probe_06038 (k Nullable(UInt32), v Int32, s String) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE build_06038 (id UInt32, k Nullable(UInt32), v Int32, f Float64, s String) ENGINE = MergeTree ORDER BY id;

INSERT INTO probe_06038 VALUES (1, 5, 'a'), (1, 5, 'a'), (2, 0, 'b'), (3, 100, 'c'), (4, 0, 'x'), (NULL, 1, 'n');

-- Key 1: two groups by `v`, one passes `p.v < b.v` and one does not.
-- Key 2: `f` is `0.`, `-0.` or NaN. The bytes of `0.` and `-0.` differ, and `1 / b.f > 0` is true only for `0.`.
-- Key 3: no row passes. Key 4: groups by the string `s`. Key 5: no probe row. NULL keys never match.
INSERT INTO build_06038 SELECT number, 1, if(number % 2 = 0, 10, 1), 1, '' FROM numbers(1, 20);
INSERT INTO build_06038 SELECT number, 2, 1, [0., -0., nan][number % 3 + 1], '' FROM numbers(101, 12);
INSERT INTO build_06038 SELECT number, 3, 0, 1, '' FROM numbers(201, 8);
INSERT INTO build_06038 SELECT number, 4, 1, 1, ['x', 'y', 'x\0'][number % 3 + 1] FROM numbers(301, 12);
INSERT INTO build_06038 SELECT number, 5, 1, 1, '' FROM numbers(401, 4);
INSERT INTO build_06038 SELECT number, NULL, 1, 1, '' FROM numbers(501, 4);

-- Small blocks, so that the groups are split between the stored blocks too.
SET max_block_size = 7;
SET join_use_nulls = 0;

SELECT 'any';
SELECT b.id, ifNull(p.k, 0) != 0 AS matched
FROM probe_06038 AS p RIGHT ANY JOIN build_06038 AS b
ON p.k = b.k AND p.v < b.v AND 1 / b.f > 0 AND (b.k != 4 OR p.s = b.s)
ORDER BY b.id
SETTINGS join_algorithm = 'hash';

SELECT 'any, parallel_hash';
SELECT b.id, ifNull(p.k, 0) != 0 AS matched
FROM probe_06038 AS p RIGHT ANY JOIN build_06038 AS b
ON p.k = b.k AND p.v < b.v AND 1 / b.f > 0 AND (b.k != 4 OR p.s = b.s)
ORDER BY b.id
SETTINGS join_algorithm = 'parallel_hash';

SELECT 'semi';
SELECT b.id
FROM probe_06038 AS p RIGHT SEMI JOIN build_06038 AS b
ON p.k = b.k AND p.v < b.v AND 1 / b.f > 0 AND (b.k != 4 OR p.s = b.s)
ORDER BY b.id
SETTINGS join_algorithm = 'hash';

SELECT 'anti';
SELECT b.id
FROM probe_06038 AS p RIGHT ANTI JOIN build_06038 AS b
ON p.k = b.k AND p.v < b.v AND 1 / b.f > 0 AND (b.k != 4 OR p.s = b.s)
ORDER BY b.id
SETTINGS join_algorithm = 'hash';

SELECT 'anti, parallel_hash';
SELECT b.id
FROM probe_06038 AS p RIGHT ANTI JOIN build_06038 AS b
ON p.k = b.k AND p.v < b.v AND 1 / b.f > 0 AND (b.k != 4 OR p.s = b.s)
ORDER BY b.id
SETTINGS join_algorithm = 'parallel_hash';

-- A condition only on the right side: the rows it rejects stay out of the groups.
SELECT 'right-only condition';
SELECT b.id, ifNull(p.k, 0) != 0 AS matched
FROM probe_06038 AS p RIGHT ANY JOIN build_06038 AS b
ON p.k = b.k AND p.v < b.v AND b.id % 4 != 0
ORDER BY b.id
SETTINGS join_algorithm = 'hash';

DROP TABLE probe_06038;
DROP TABLE build_06038;

-- A left row with at least 64 pairs is skipped when an earlier left row of its block has the same key and the same left
-- columns of the condition. The first row of key 1 matches nothing, and each later kind of row matches more right rows.
-- Equal values with other bytes are not equal rows: `-0.` and `0.` differ in `1 / (p.f * b.one) > 0`, and `'x'` and
-- `'x\0'` in `length(p.s)`. Each part of the condition reads both sides, so none of it is moved out of the join.
DROP TABLE IF EXISTS probe_skip_06038;
DROP TABLE IF EXISTS build_skip_06038;
CREATE TABLE probe_skip_06038 (k Nullable(UInt32), v Int32, f Float64, s String) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE build_skip_06038 (id UInt32, k UInt32, v Int32, one Float64) ENGINE = MergeTree ORDER BY id;

-- 100 groups of 2 equal rows for key 1, so the hash table has 100 rows of the key.
INSERT INTO build_skip_06038 SELECT number + 1, 1, number % 100, 1 FROM numbers(200);
INSERT INTO build_skip_06038 SELECT number + 1001, 2, number, 1 FROM numbers(80);
-- One insert, so the rows are in one part and, with a large block size, in one probe block in this order.
INSERT INTO probe_skip_06038 VALUES
    (1, 95, -0., 'x'), (1, 95, -0., 'x'), (1, 95, nan, 'x'), (1, 95, 0., 'x'), (1, 95, 0., 'x'), (1, 95, 0., 'x\0'),
    (1, 95, 0., 'x\0'), (1, 90, 0., 'x'), (1, 90, 0., 'x'), (2, 75, 1., 'x'), (2, 75, 1., 'x'), (NULL, 0, 1., 'x');

SELECT 'skip equal left rows: any';
SELECT b.id, ifNull(p.k, 0) != 0 AS matched
FROM probe_skip_06038 AS p RIGHT ANY JOIN build_skip_06038 AS b
ON p.k = b.k AND b.v > p.v - length(p.s) AND 1 / (p.f * b.one) > 0
WHERE matched
ORDER BY b.id
SETTINGS join_algorithm = 'hash', max_block_size = 65536, max_threads = 1, query_plan_join_swap_table = 0;

SELECT 'skip equal left rows: semi, parallel_hash';
SELECT b.id
FROM probe_skip_06038 AS p RIGHT SEMI JOIN build_skip_06038 AS b
ON p.k = b.k AND b.v > p.v - length(p.s) AND 1 / (p.f * b.one) > 0
ORDER BY b.id
SETTINGS join_algorithm = 'parallel_hash', max_block_size = 65536, max_threads = 1, query_plan_join_swap_table = 0;

-- The row limit cuts the probe of the block into calls of one or two left rows, so equal rows are found across the calls.
SELECT 'skip equal left rows: anti, calls of a few rows';
SELECT count(), sum(b.id)
FROM probe_skip_06038 AS p RIGHT ANTI JOIN build_skip_06038 AS b
ON p.k = b.k AND b.v > p.v - length(p.s) AND 1 / (p.f * b.one) > 0
SETTINGS join_algorithm = 'hash', max_joined_block_size_rows = 150, max_block_size = 65536, max_threads = 1, query_plan_join_swap_table = 0;

SELECT 'skip equal left rows: semi, blocks of 2 rows';
SELECT count(), sum(b.id)
FROM probe_skip_06038 AS p RIGHT SEMI JOIN build_skip_06038 AS b
ON p.k = b.k AND b.v > p.v - length(p.s) AND 1 / (p.f * b.one) > 0
SETTINGS join_algorithm = 'hash', max_block_size = 2, query_plan_join_swap_table = 0;

DROP TABLE probe_skip_06038;
DROP TABLE build_skip_06038;

-- Two NULLs of a `Nullable` column can hold different nested values, and `assumeNotNull` or `byteSize` read them. So the
-- rows below are not equal, although their serialized values are.
SELECT 'nullable values: build rows, semi';
SELECT groupArray(id) FROM
(
    SELECT b.id AS id
    FROM (SELECT toUInt8(1) AS k, toUInt8(number) AS v FROM numbers(1)) AS p
    RIGHT SEMI JOIN (SELECT number AS id, toUInt8(1) AS k, nullIf(repeat('x', number), repeat('x', number)) AS s FROM numbers(1, 3)) AS b
    ON p.k = b.k AND byteSize(p.v, b.s) > 11
    ORDER BY b.id
    SETTINGS join_algorithm = 'hash', max_threads = 1, query_plan_join_swap_table = 0, enable_join_runtime_filters = 0
);

SELECT 'nullable values: build rows, anti';
SELECT groupArray(id) FROM
(
    SELECT b.id AS id
    FROM (SELECT toUInt8(1) AS k, toUInt8(number) AS v FROM numbers(1)) AS p
    RIGHT ANTI JOIN (SELECT number AS id, toUInt8(1) AS k, nullIf(repeat('x', number), repeat('x', number)) AS s FROM numbers(1, 3)) AS b
    ON p.k = b.k AND length(assumeNotNull(b.s)) > p.v + 1
    ORDER BY b.id
    SETTINGS join_algorithm = 'hash', max_threads = 1, query_plan_join_swap_table = 0, enable_join_runtime_filters = 0
);

-- 100 right rows per left row, so the left rows are checked for equal earlier rows. The first left row matches no right row,
-- the second one matches all of them.
SELECT 'nullable values: left rows, semi';
SELECT count()
FROM (SELECT toUInt8(1) AS k, nullIf(repeat('x', number), repeat('x', number)) AS s FROM numbers(1, 2)) AS p
RIGHT SEMI JOIN (SELECT number AS id, toUInt8(1) AS k, number AS v FROM numbers(100)) AS b
ON p.k = b.k AND length(assumeNotNull(p.s)) > b.v % 1 + 1
SETTINGS join_algorithm = 'hash', max_threads = 1, max_block_size = 65536, query_plan_join_swap_table = 0, enable_join_runtime_filters = 0;

-- A function with side effects sees every pair: the probe does not leave out the pairs of a right row that an earlier
-- probe call used. A small row limit makes each probe call take one left row.
SELECT 'sleepEachRow', count()
FROM (SELECT intDiv(number, 100) AS k, number AS v FROM numbers(10)) AS p
RIGHT SEMI JOIN (SELECT intDiv(number, 100) AS k, number + 100 AS v FROM numbers(10)) AS b
ON p.k = b.k AND p.v + sleepEachRow(0) <= b.v
SETTINGS join_algorithm = 'hash', max_threads = 1, query_plan_join_swap_table = 0, enable_join_runtime_filters = 0,
    query_plan_convert_join_to_in = 0, max_joined_block_size_rows = 10, log_comment = '06038_sleep_each_row';
SYSTEM FLUSH LOGS query_log;
SELECT 'sleepEachRow calls', ProfileEvents['SleepFunctionCalls'] FROM system.query_log
WHERE current_database = currentDatabase() AND log_comment = '06038_sleep_each_row' AND type = 'QueryFinish';

-- A replicated column keeps each value once for many rows: grouping the build rows must not expand it.
SELECT 'replicated', count()
FROM (SELECT number + 100 AS k, toString(number) AS s FROM numbers(1)) AS p
RIGHT SEMI JOIN
(
    SELECT number AS k, repeat(toString(number), 4096) AS s
    FROM numbers(10) ARRAY JOIN range(1000) AS j
) AS b ON p.k = b.k AND p.s != b.s
SETTINGS join_algorithm = 'hash', max_threads = 1, query_plan_join_swap_table = 0, enable_join_runtime_filters = 0,
    query_plan_convert_join_to_in = 0, enable_lazy_columns_replication = 1, max_bytes_in_join = 5000000,
    max_memory_usage = 30000000;
