-- An `OR` join builds one table per disjunct, and each table copies the `String` keys it gets into its own arena.
-- `max_bytes_in_join` counts the tables and the arenas of all the disjuncts when a build round closes. Here the 16 disjuncts
-- share the right key `r.s`: 500 keys of 4000 bytes, so the arenas hold 16 copies of 2 MB, about 32 MiB.

SET query_plan_join_swap_table = 'false';
-- Packed keys are not copied into the arenas.
SET enable_packed_string_keys_in_hash_join = 0;
-- Without a spill threshold, the size limits throw or stop the build.
SET max_bytes_before_external_join = 0, max_bytes_ratio_before_external_join = 0, legacy_join_size_limits_trigger_spilling = 0;
SET collect_hash_table_stats_during_joins = 0, enable_hash_join_row_store = 0, max_rows_in_join = 0;

-- One table of one bucket per disjunct, 1024 cells after 500 keys. Blocks of 100 rows: the arenas grow by doubling, to
-- 8 MiB after the first block, 16 MiB after the second and 32 MiB after the third.
SELECT 'hash, throw';
SELECT count(), max(r.v)
FROM (SELECT leftPad(toString(number * 25), 4000, 'x') AS s FROM numbers(20)) AS l
INNER JOIN (SELECT leftPad(toString(number), 4000, 'x') AS s, number AS v FROM numbers(500)) AS r
ON l.s = r.s OR concat(l.s, '1') = r.s OR concat(l.s, '2') = r.s OR concat(l.s, '3') = r.s OR concat(l.s, '4') = r.s
    OR concat(l.s, '5') = r.s OR concat(l.s, '6') = r.s OR concat(l.s, '7') = r.s OR concat(l.s, '8') = r.s
    OR concat(l.s, '9') = r.s OR concat(l.s, '10') = r.s OR concat(l.s, '11') = r.s OR concat(l.s, '12') = r.s
    OR concat(l.s, '13') = r.s OR concat(l.s, '14') = r.s OR concat(l.s, '15') = r.s
SETTINGS join_algorithm = 'hash', hash_join_layout = 'serial', max_block_size = 100,
    max_bytes_in_join = 25165824, join_overflow_mode = 'throw'; -- { serverError SET_SIZE_LIMIT_EXCEEDED }

-- About 34 MiB with the stored blocks, under 40 MiB.
SELECT 'hash, under the limit';
SELECT count(), max(r.v)
FROM (SELECT leftPad(toString(number * 25), 4000, 'x') AS s FROM numbers(20)) AS l
INNER JOIN (SELECT leftPad(toString(number), 4000, 'x') AS s, number AS v FROM numbers(500)) AS r
ON l.s = r.s OR concat(l.s, '1') = r.s OR concat(l.s, '2') = r.s OR concat(l.s, '3') = r.s OR concat(l.s, '4') = r.s
    OR concat(l.s, '5') = r.s OR concat(l.s, '6') = r.s OR concat(l.s, '7') = r.s OR concat(l.s, '8') = r.s
    OR concat(l.s, '9') = r.s OR concat(l.s, '10') = r.s OR concat(l.s, '11') = r.s OR concat(l.s, '12') = r.s
    OR concat(l.s, '13') = r.s OR concat(l.s, '14') = r.s OR concat(l.s, '15') = r.s
SETTINGS join_algorithm = 'hash', hash_join_layout = 'serial', max_block_size = 100,
    max_bytes_in_join = 41943040, join_overflow_mode = 'throw';

-- A round runs once the next one could reach 24 MiB, and the check at its end stops the build. The join keeps the right
-- rows 0 to 399: 16 of the 20 left rows match.
SELECT 'hash, break';
SELECT count(), max(r.v)
FROM (SELECT leftPad(toString(number * 25), 4000, 'x') AS s FROM numbers(20)) AS l
INNER JOIN (SELECT leftPad(toString(number), 4000, 'x') AS s, number AS v FROM numbers(500)) AS r
ON l.s = r.s OR concat(l.s, '1') = r.s OR concat(l.s, '2') = r.s OR concat(l.s, '3') = r.s OR concat(l.s, '4') = r.s
    OR concat(l.s, '5') = r.s OR concat(l.s, '6') = r.s OR concat(l.s, '7') = r.s OR concat(l.s, '8') = r.s
    OR concat(l.s, '9') = r.s OR concat(l.s, '10') = r.s OR concat(l.s, '11') = r.s OR concat(l.s, '12') = r.s
    OR concat(l.s, '13') = r.s OR concat(l.s, '14') = r.s OR concat(l.s, '15') = r.s
SETTINGS join_algorithm = 'hash', hash_join_layout = 'serial', max_block_size = 100,
    max_bytes_in_join = 25165824, join_overflow_mode = 'break';

-- The split table of each disjunct reserves 256 buckets of 256 cells at the first insert, 2 MiB, so the tables and the
-- arenas take about 66 MiB. One right block, which one build stream inserts.
SELECT 'parallel_hash, throw';
SELECT count(), max(r.v)
FROM (SELECT leftPad(toString(number * 25), 4000, 'x') AS s FROM numbers(20)) AS l
INNER JOIN (SELECT leftPad(toString(number), 4000, 'x') AS s, number AS v FROM numbers(500)) AS r
ON l.s = r.s OR concat(l.s, '1') = r.s OR concat(l.s, '2') = r.s OR concat(l.s, '3') = r.s OR concat(l.s, '4') = r.s
    OR concat(l.s, '5') = r.s OR concat(l.s, '6') = r.s OR concat(l.s, '7') = r.s OR concat(l.s, '8') = r.s
    OR concat(l.s, '9') = r.s OR concat(l.s, '10') = r.s OR concat(l.s, '11') = r.s OR concat(l.s, '12') = r.s
    OR concat(l.s, '13') = r.s OR concat(l.s, '14') = r.s OR concat(l.s, '15') = r.s
SETTINGS join_algorithm = 'parallel_hash', hash_join_layout = 'parallel', max_threads = 4, max_block_size = 65536,
    max_bytes_in_join = 25165824, join_overflow_mode = 'throw'; -- { serverError SET_SIZE_LIMIT_EXCEEDED }

SELECT 'parallel_hash, under the limit';
SELECT count(), max(r.v)
FROM (SELECT leftPad(toString(number * 25), 4000, 'x') AS s FROM numbers(20)) AS l
INNER JOIN (SELECT leftPad(toString(number), 4000, 'x') AS s, number AS v FROM numbers(500)) AS r
ON l.s = r.s OR concat(l.s, '1') = r.s OR concat(l.s, '2') = r.s OR concat(l.s, '3') = r.s OR concat(l.s, '4') = r.s
    OR concat(l.s, '5') = r.s OR concat(l.s, '6') = r.s OR concat(l.s, '7') = r.s OR concat(l.s, '8') = r.s
    OR concat(l.s, '9') = r.s OR concat(l.s, '10') = r.s OR concat(l.s, '11') = r.s OR concat(l.s, '12') = r.s
    OR concat(l.s, '13') = r.s OR concat(l.s, '14') = r.s OR concat(l.s, '15') = r.s
SETTINGS join_algorithm = 'parallel_hash', hash_join_layout = 'parallel', max_threads = 4, max_block_size = 65536,
    max_bytes_in_join = 83886080, join_overflow_mode = 'throw';

-- The only block passes the limit, and `break` keeps the block that does.
SELECT 'parallel_hash, break';
SELECT count(), max(r.v)
FROM (SELECT leftPad(toString(number * 25), 4000, 'x') AS s FROM numbers(20)) AS l
INNER JOIN (SELECT leftPad(toString(number), 4000, 'x') AS s, number AS v FROM numbers(500)) AS r
ON l.s = r.s OR concat(l.s, '1') = r.s OR concat(l.s, '2') = r.s OR concat(l.s, '3') = r.s OR concat(l.s, '4') = r.s
    OR concat(l.s, '5') = r.s OR concat(l.s, '6') = r.s OR concat(l.s, '7') = r.s OR concat(l.s, '8') = r.s
    OR concat(l.s, '9') = r.s OR concat(l.s, '10') = r.s OR concat(l.s, '11') = r.s OR concat(l.s, '12') = r.s
    OR concat(l.s, '13') = r.s OR concat(l.s, '14') = r.s OR concat(l.s, '15') = r.s
SETTINGS join_algorithm = 'parallel_hash', hash_join_layout = 'parallel', max_threads = 4, max_block_size = 65536,
    max_bytes_in_join = 25165824, join_overflow_mode = 'break';
