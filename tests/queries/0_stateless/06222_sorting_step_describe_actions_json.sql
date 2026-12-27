-- Tags: no-random-settings, no-parallel-replicas
-- Tag no-random-settings: the assertions read the query plan, and the randomizer flips the optimizations that shape it.
-- Tag no-parallel-replicas: neither the per-stream LIMIT BY nor the independent window partitions are applied under parallel replicas.

-- `EXPLAIN PLAN json = 1, actions = 1` prints the action fields of every plan step
-- (docs/en/sql-reference/statements/explain.md, section "EXPLAIN PLAN", option `actions`).
-- For `SortingStep` those fields are the sort descriptions, the per-stream `LIMIT BY` hint and
-- the skipped scatter by partition. 04105 asserts the text form of the hint and its JSON form
-- for a full sort; 04669 asserts the text form of the skipped scatter. Asserted here: the JSON
-- form for a `FinishSorting`, which also names the prefix of the order it reads in, and the JSON
-- form of a window sort that reuses the table partitions -- together with the query results.

DROP TABLE IF EXISTS t_sort_json;
DROP TABLE IF EXISTS t_sort_json_win;

-- Two parts, so reading in order merges two sorted streams and the sort keeps a prefix.
CREATE TABLE t_sort_json (a UInt32, b UInt32, c UInt32) ENGINE = MergeTree ORDER BY (a, b);
SYSTEM STOP MERGES t_sort_json;
INSERT INTO t_sort_json SELECT number % 4, number, number % 3 FROM numbers(20);
INSERT INTO t_sort_json SELECT number % 4, number + 20, number % 3 FROM numbers(20);

-- Four equally sized partitions, and the window `PARTITION BY` key is the partition key.
CREATE TABLE t_sort_json_win (a UInt32, b UInt32) ENGINE = MergeTree ORDER BY tuple() PARTITION BY a;
SYSTEM STOP MERGES t_sort_json_win;
INSERT INTO t_sort_json_win SELECT number % 4, number FROM numbers(12);

-- Reading in order turns the sort into a `FinishSorting`, and `pushLimitByIntoSort` attaches the
-- `LIMIT BY` hint to it, with the row count a `LIMIT` above the `LIMIT BY` leaves it.
SET optimize_read_in_order = 1, optimize_sorting_by_input_stream_properties = 1, read_in_order_use_virtual_row = 0;
SET query_plan_push_limit_by_into_sort = 1, query_plan_push_down_limit_below_limit_by = 1;
-- A window sort reuses the table partitions only without a per-stream sort limit and without
-- parallel replicas; `force_` skips the cost heuristic, which four partitions would not pass.
SET allow_window_partitions_independently = 1, force_window_partitions_independently = 1;
SET max_rows_to_sort = 0, max_bytes_to_sort = 0, enable_parallel_replicas = 0, max_threads = 4;

SELECT 'LIMIT BY key is a prefix of the whole sort order';
SELECT trimLeft(line) FROM
(
    SELECT arrayJoin(splitByChar('\n', explain)) AS line FROM
    (
        EXPLAIN json = 1, actions = 1
        SELECT a, b FROM t_sort_json ORDER BY a, b LIMIT 2, 3 BY a
    )
)
WHERE line LIKE '%Sort Description%' OR line LIKE '%Per-stream LIMIT BY%'
FORMAT TSVRaw;

SELECT a, b FROM t_sort_json ORDER BY a, b LIMIT 2, 3 BY a;

SELECT 'the sort has a suffix, so the hint is not printed';
SELECT trimLeft(line) FROM
(
    SELECT arrayJoin(splitByChar('\n', explain)) AS line FROM
    (
        EXPLAIN json = 1, actions = 1
        SELECT a, b FROM t_sort_json ORDER BY a, b, c LIMIT 2, 3 BY a
    )
)
WHERE line LIKE '%Sort Description%' OR line LIKE '%Per-stream LIMIT BY%'
FORMAT TSVRaw;

SELECT a, b FROM t_sort_json ORDER BY a, b, c LIMIT 2, 3 BY a;

SELECT 'a LIMIT above the LIMIT BY bounds the rows each stream needs';
SELECT trimLeft(line) FROM
(
    SELECT arrayJoin(splitByChar('\n', explain)) AS line FROM
    (
        EXPLAIN json = 1, actions = 1
        SELECT a, b FROM t_sort_json ORDER BY a, b LIMIT 2, 3 BY a LIMIT 5
    )
)
WHERE line LIKE '%Sort Description%' OR line LIKE '%Per-stream LIMIT BY%'
FORMAT TSVRaw;

SELECT a, b FROM t_sort_json ORDER BY a, b LIMIT 2, 3 BY a LIMIT 5;

SELECT 'the window sort reuses the table partitions';
SELECT trimLeft(line) FROM
(
    SELECT arrayJoin(splitByChar('\n', explain)) AS line FROM
    (
        EXPLAIN json = 1, actions = 1
        SELECT a, sum(b) OVER (PARTITION BY a ORDER BY b) FROM t_sort_json_win
    )
)
WHERE line LIKE '%Skip scatter by partition%'
FORMAT TSVRaw;

SELECT a, b, s FROM
(
    SELECT a, b, sum(b) OVER (PARTITION BY a ORDER BY b) AS s FROM t_sort_json_win
)
ORDER BY a, b;

SELECT 'without the optimization the field is absent';
SELECT count() FROM
(
    SELECT arrayJoin(splitByChar('\n', explain)) AS line FROM
    (
        EXPLAIN json = 1, actions = 1
        SELECT a, sum(b) OVER (PARTITION BY a ORDER BY b) FROM t_sort_json_win
        SETTINGS allow_window_partitions_independently = 0
    )
)
WHERE line LIKE '%Skip scatter by partition%';

DROP TABLE t_sort_json;
DROP TABLE t_sort_json_win;
