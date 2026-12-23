-- Tags: long, no-parallel-replicas
-- Tag no-parallel-replicas: the read through `ReadPoolParallelReplicas` exceeds the `max_memory_usage` this test pins

-- An aggregate state value that arrives across compressed-block boundaries must round-trip
-- unchanged, and staging it must cost the value rather than the number of pieces it arrives in.
-- A `CAST(unhex(...))` blob is always fully buffered, so only a state read back from a table
-- reaches the staged path.

-- Part type and both block sizes are randomized per run, so all three are pinned: the state below
-- spans 31 blocks here, and a compact part ignores a block size this small and writes 2 of 1 MiB.
DROP TABLE IF EXISTS t_deserialize_allocation_bomb_refill;
CREATE TABLE t_deserialize_allocation_bomb_refill
(
    gua AggregateFunction(groupUniqArray, String)
)
ENGINE = MergeTree ORDER BY tuple()
SETTINGS min_bytes_for_wide_part = 0,
    min_compress_block_size = 65536, max_compress_block_size = 65536;

INSERT INTO t_deserialize_allocation_bomb_refill
SELECT (SELECT groupUniqArrayState(s) FROM (SELECT repeat('x', 1000000) AS s UNION ALL SELECT repeat('y', 1000000) AS s));

SELECT sum(length(x)), countIf(x = repeat('x', 1000000)) + countIf(x = repeat('y', 1000000)) FROM (SELECT arrayJoin(groupUniqArrayMerge(gua)) AS x FROM t_deserialize_allocation_bomb_refill);

DROP TABLE t_deserialize_allocation_bomb_refill;

-- Staging a value that arrives in pieces must cost the value, not the number of pieces: this one
-- arrives in 250001 blocks and the limit is five times what the read needs. The uncompressed cache
-- is pinned off because caching that many blocks would cost more than this assertion measures.
DROP TABLE IF EXISTS t_deserialize_allocation_bomb_chunks;
CREATE TABLE t_deserialize_allocation_bomb_chunks
(
    gua AggregateFunction(groupUniqArray, String)
)
ENGINE = MergeTree ORDER BY tuple()
-- Packed storage: a full-storage stream's file buffer is one compress block, so at this size
-- every block costs a write syscall.
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_full_part_storage = 2,
    min_compress_block_size = 4, max_compress_block_size = 4;

INSERT INTO t_deserialize_allocation_bomb_chunks
SELECT (SELECT groupUniqArrayState(s) FROM (SELECT repeat('z', 1000000) AS s));

SELECT sum(length(x)), countIf(x = repeat('z', 1000000)) FROM (SELECT arrayJoin(groupUniqArrayMerge(gua)) AS x FROM t_deserialize_allocation_bomb_chunks) SETTINGS max_memory_usage = 8000000, use_uncompressed_cache = 0;

DROP TABLE t_deserialize_allocation_bomb_chunks;

-- Both limbs of a statistics state arrive one element at a time here: at 4-byte blocks
-- `available` is below `sizeof(Float64)`, so every element spans a refill and the sample grows
-- once per element. A fully buffered blob reads all of it in a single batch instead.
DROP TABLE IF EXISTS t_deserialize_allocation_bomb_stat;
CREATE TABLE t_deserialize_allocation_bomb_stat
(
    mw AggregateFunction(mannWhitneyUTest, Float64, UInt8)
)
ENGINE = MergeTree ORDER BY tuple()
SETTINGS min_bytes_for_wide_part = 0,
    min_compress_block_size = 4, max_compress_block_size = 4;

INSERT INTO t_deserialize_allocation_bomb_stat
SELECT mannWhitneyUTestState(number::Float64, (number % 2)::UInt8) FROM numbers(100);

SELECT mannWhitneyUTestMerge(mw) FROM t_deserialize_allocation_bomb_stat;

DROP TABLE t_deserialize_allocation_bomb_stat;

-- The other states that grow as their payload arrives, read back from 4-byte blocks the same way;
-- each `sequenceNextNode` event string is 300 bytes, so it spans blocks and is staged before it is stored.
SET enable_funnel_functions = 1;
DROP TABLE IF EXISTS t_deserialize_allocation_bomb_grow;
CREATE TABLE t_deserialize_allocation_bomb_grow
(
    moving AggregateFunction(groupArrayMovingSum, UInt64),
    intersections AggregateFunction(maxIntersectionsPosition, UInt64, UInt64),
    intervals AggregateFunction(intervalLengthSum, UInt64, UInt64),
    nodes AggregateFunction(sequenceNextNode('forward', 'head'), DateTime, String, UInt8, UInt8)
)
ENGINE = MergeTree ORDER BY tuple()
SETTINGS min_bytes_for_wide_part = 0,
    min_compress_block_size = 4, max_compress_block_size = 4;

INSERT INTO t_deserialize_allocation_bomb_grow
SELECT
    groupArrayMovingSumState(number),
    maxIntersectionsPositionState(number, number + 10),
    intervalLengthSumState(number * 3, number * 3 + 2),
    sequenceNextNodeState('forward', 'head')(toDateTime(number), repeat(toString(number % 10), 300), number = 0, number = 0)
FROM numbers(1000);

SELECT groupArrayMovingSumMerge(moving) = (SELECT groupArrayMovingSum(number) FROM numbers(1000)) FROM t_deserialize_allocation_bomb_grow;
SELECT maxIntersectionsPositionMerge(intersections) = (SELECT maxIntersectionsPosition(number, number + 10) FROM numbers(1000)) FROM t_deserialize_allocation_bomb_grow;
SELECT intervalLengthSumMerge(intervals) = (SELECT intervalLengthSum(number * 3, number * 3 + 2) FROM numbers(1000)) FROM t_deserialize_allocation_bomb_grow;
SELECT sequenceNextNodeMerge('forward', 'head')(nodes) = (SELECT sequenceNextNode('forward', 'head')(toDateTime(number), repeat(toString(number % 10), 300), number = 0, number = 0) FROM numbers(1000)) FROM t_deserialize_allocation_bomb_grow;

DROP TABLE t_deserialize_allocation_bomb_grow;
