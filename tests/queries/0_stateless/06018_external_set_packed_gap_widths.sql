-- A set of `IN` that spills to disk stores its keys in blocks. A block packs the gaps between its keys with
-- `PFor`, which cuts them into runs of 128 residuals and packs each run at the base width that makes it
-- smallest, so the unpacker takes the case of that width. Gaps of `2^(W-1) + i % 64 + 1` give residuals of
-- exactly `W` bits that are not all equal, so the smallest layout of their run is the width `W` with no
-- exceptions, whatever the number of residuals. A block of packed gaps keeps its payload within 4096 bytes
-- and holds at most 4096 keys, and the last block of a set is written in the layout it has, so each set
-- below is one block of packed gaps that covers the widths named in its comment.
-- See `src/Interpreters/DiskSet/BlockFormat.h` and the setting `max_bytes_before_external_set`.
--
-- Each case probes every key of its set and every key plus one. The gaps are far wider than one, so only the
-- keys are found and the rows found are as many as the keys: a gap decoded wrong would drop a key or add
-- one. An unpacked block holds 512 keys of 8 bytes, so a set of more keys that reads one block is packed.
SET max_bytes_before_external_set = 1;
SET max_threads = 1;
SET max_block_size = 65536;
-- The ordinary build writes the set to disk while it reads the subquery, so that every probe reads its block.
SET enable_adaptive_set = 0;

-- Widths 17, 19, 21, 22, 24, 26, 27, 29 and 31, in nine full runs of 128 residuals: 3474 bytes of payload.
WITH k AS
(
    SELECT arrayCumSum(arrayPushFront(arrayMap(
        i -> bitShiftLeft(toUInt64(1), [16, 18, 20, 21, 23, 25, 26, 28, 30][intDiv(i, 128) + 1]) + i % 64 + 1,
        range(1152)), toUInt64(0))) AS keys
)
SELECT 'widths 17 to 31', count()
FROM (SELECT arrayJoin(arrayConcat(keys, arrayMap(x -> x + 1, keys))) AS probe FROM k)
WHERE probe IN (SELECT arrayJoin(keys) FROM k)
SETTINGS log_comment = '06018_external_set_packed_gap_widths/widths 17 to 31';

-- Widths 38, 39, 40, 46 and 47, in five full runs: 3370 bytes of payload.
WITH k AS
(
    SELECT arrayCumSum(arrayPushFront(arrayMap(
        i -> bitShiftLeft(toUInt64(1), [37, 38, 39, 45, 46][intDiv(i, 128) + 1]) + i % 64 + 1,
        range(640)), toUInt64(0))) AS keys
)
SELECT 'widths 38 to 47', count()
FROM (SELECT arrayJoin(arrayConcat(keys, arrayMap(x -> x + 1, keys))) AS probe FROM k)
WHERE probe IN (SELECT arrayJoin(keys) FROM k)
SETTINGS log_comment = '06018_external_set_packed_gap_widths/widths 38 to 47';

-- Width 57 in a full run, and width 58 in a trailing run of 16 residuals. A full run of 128 gaps of 2^57
-- would overflow the 64-bit offset from the first key of the block, so widths 58 and 59 take shorter runs.
WITH k AS
(
    SELECT arrayCumSum(arrayPushFront(arrayMap(
        i -> bitShiftLeft(toUInt64(1), [56, 57][intDiv(i, 128) + 1]) + i % 64 + 1,
        range(144)), toUInt64(0))) AS keys
)
SELECT 'widths 57 and 58', count()
FROM (SELECT arrayJoin(arrayConcat(keys, arrayMap(x -> x + 1, keys))) AS probe FROM k)
WHERE probe IN (SELECT arrayJoin(keys) FROM k)
SETTINGS log_comment = '06018_external_set_packed_gap_widths/widths 57 and 58';

-- Width 59, in one run of 32 residuals.
WITH k AS
(
    SELECT arrayCumSum(arrayPushFront(arrayMap(
        i -> bitShiftLeft(toUInt64(1), 58) + i % 64 + 1,
        range(32)), toUInt64(0))) AS keys
)
SELECT 'width 59', count()
FROM (SELECT arrayJoin(arrayConcat(keys, arrayMap(x -> x + 1, keys))) AS probe FROM k)
WHERE probe IN (SELECT arrayJoin(keys) FROM k)
SETTINGS log_comment = '06018_external_set_packed_gap_widths/width 59';

-- Every set spilled to disk, and the lookups of each case read its one block. The test runner gives its own
-- queries a log comment of its own, so the cases are found by the name of the test that starts theirs.
SYSTEM FLUSH LOGS query_log;
SELECT substring(log_comment, length('06018_external_set_packed_gap_widths/') + 1),
    ProfileEvents['SetsSpilledToDisk'], ProfileEvents['ExternalSetReadBlocks']
FROM system.query_log
WHERE event_date >= yesterday() AND type = 'QueryFinish' AND current_database = currentDatabase()
    AND startsWith(log_comment, '06018_external_set_packed_gap_widths/')
ORDER BY event_time_microseconds;
