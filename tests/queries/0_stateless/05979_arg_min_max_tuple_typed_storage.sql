-- `argMin` and `argMax` keep a `Tuple` value typed: a fixed-size element as its bytes, a `String` in a buffer of the
-- state, a `Nullable` one of these with a null flag, and another type as a `Field`. A tuple with a `Variant` keeps the
-- single-value data with a column. The orderings have no ties, so the selected rows do not depend on the order in which
-- rows arrive.

-- Every kind of element, with `NULL` and other values in the `Nullable` ones. The `Nullable` string comes before another
-- string, which starts where a `NULL` ends.
SELECT
    k,
    argMax((x, nullIf(toString(x % 3), '0'), toString(x), nullIf(x % 3, 0), [x]), v),
    argAndMin((x, nullIf(toString(x % 3), '0'), toString(x), nullIf(x % 3, 0), [x]), v)
FROM (SELECT number % 4 AS k, number AS x, intHash64(number) AS v FROM numbers(100))
GROUP BY k
ORDER BY k;

-- The rows keep getting longer, so the state replaces its strings buffer: the first buffer has the row's exact size,
-- the later ones are rounded up to a power of two.
SELECT length(t.1), length(t.2)
FROM (SELECT argMax((repeat('a', number), repeat('b', number * 3)), number) AS t FROM numbers(50));

-- A state whose strings keep getting longer replaces its buffer only when their size doubles, so the replaced buffers
-- that stay in the arena take at most as much as the last one: 64 groups whose strings grow one byte at a time up to
-- 3124 bytes fit into a small memory limit. The `sum` makes every row reach the states.
SELECT max(length(t.1)), sum(n)
FROM
(
    SELECT number % 64 AS k, argMax(tuple(repeat('a', intDiv(number, 64))), number) AS t, sum(number) AS n
    FROM numbers(200000)
    GROUP BY k
)
SETTINGS max_threads = 1, max_block_size = 1024, max_memory_usage = '64Mi', enable_adaptive_aggregator = 0,
    max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0;

-- The state has the format that other versions write and read: a flag, then the binary value of every element. A
-- tuple with a `Variant` writes its elements as columns, so an `AggregateFunction` state has no size prefix there.
SELECT hex(argMaxState((toUInt16(number), toString(number), nullIf(number, 1), nullIf(toString(number), '1'), [number]), number))
FROM numbers(2);
SELECT hex(argMaxState((s, toUInt64(7)::Variant(UInt64, String)), toUInt64(1))) FROM (SELECT sumState(toUInt64(42)) AS s);

-- States written to a table, read back and merged into new states: a state grows its strings buffer with every string
-- that it reads, the state of `k = 0` holds an empty string and a `NULL` before the last string, and the array is a
-- `Field`.
CREATE TABLE states
(
    k UInt8,
    s AggregateFunction(argMax, Tuple(String, Nullable(String), UInt8, Array(UInt8), String), UInt64)
)
ENGINE = MergeTree ORDER BY k;
INSERT INTO states
SELECT
    number % 2,
    argMaxState(
        (if(number = 8, '', toString(number)), nullIf(repeat(toString(number), 10), '8888888888'), toUInt8(number), [toUInt8(number)], toString(number * 3)),
        number)
FROM numbers(10)
GROUP BY number % 2;
SELECT k, argMaxMerge(s) FROM states GROUP BY k ORDER BY k;
DROP TABLE states;

-- A string that goes past the read buffer is staged as its bytes arrive: the wide part has compressed blocks of 1 KiB,
-- so the reader holds at most 1 KiB of the 5000-byte string at a time.
CREATE TABLE long_state (s AggregateFunction(argMax, Tuple(String), UInt8))
ENGINE = MergeTree ORDER BY tuple() SETTINGS min_bytes_for_wide_part = 0, max_compress_block_size = 1024;
INSERT INTO long_state SELECT argMaxState(tuple(repeat('a', 5000)), 1);
SELECT length(argMaxMerge(s).1) FROM long_state;
DROP TABLE long_state;

-- A truncated state fails where its bytes end, without taking the 512 MiB that it declares for the string.
SELECT finalizeAggregation(CAST(unhex('01' || '8080808002' || '616161') AS AggregateFunction(argMax, Tuple(String), UInt64)))
SETTINGS max_memory_usage = '100Mi'; -- { serverError CANNOT_READ_ALL_DATA }

-- No rows: the default tuple, and a state without a value.
SELECT argMax((1, 'a', toNullable(2)), number), hex(argMaxState((1, 'a'), number)) FROM numbers(0);

-- An empty tuple has no elements to lay out, so it keeps a `Field`.
SELECT argMax(tuple(), number) FROM numbers(3);
