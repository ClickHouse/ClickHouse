#!/usr/bin/env bash

# `INSERT ... SELECT` reads the rows in the order of the sorting key of the destination table, if it takes no sorting:
# https://github.com/ClickHouse/ClickHouse/issues/141664

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The lines between `explain: <case>` and `end` are the pipeline of an `INSERT ... SELECT`.
# They are replaced with one line: the case and whether the streams of the `SELECT` are merged in order.
$CLICKHOUSE_CLIENT <<'EOF' | awk '
    /^explain: / { label = substr($0, 10); merged = 0; inside = 1; next }
    /^end$/ { print label "\t" merged; inside = 0; next }
    inside { if (/MergingSortedTransform/) merged = 1; next }
    { print }'

SET optimize_insert_select_in_order = 1,
    optimize_read_in_order = 1,
    max_threads = 4,
    max_threads_min_free_memory_per_thread = 0,
    max_insert_threads = 1,
    max_insert_threads_min_free_memory_per_thread = 0,
    enable_parallel_replicas = 0,
    automatic_parallel_replicas_mode = 0,
    parallel_distributed_insert_select = 0,
    optimize_aggregation_in_order = 0,
    async_insert = 0,
    max_block_size = 1000,
    max_insert_block_size = 1000,
    min_insert_block_size_rows = 4000,
    min_insert_block_size_bytes = 0,
    use_strict_insert_block_limits = 0,
    merge_tree_read_split_ranges_into_intersecting_and_non_intersecting_injection_probability = 0;

-- Every part covers the whole range of the key, so a block of the rows that are not read in order is not sorted,
-- and the parts created from such blocks overlap.
CREATE TABLE src (k UInt64, s String, d Date) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 8192;
SYSTEM STOP MERGES src;
INSERT INTO src SELECT number * 4, toString(number), toDate('2020-01-01') + number % 100 FROM numbers(5000);
INSERT INTO src SELECT number * 4 + 1, toString(number), toDate('2020-01-01') + number % 100 FROM numbers(5000);
INSERT INTO src SELECT number * 4 + 2, toString(number), toDate('2020-01-01') + number % 100 FROM numbers(5000);
INSERT INTO src SELECT number * 4 + 3, toString(number), toDate('2020-01-01') + number % 100 FROM numbers(5000);

CREATE TABLE src_by_string (k UInt64, s String, d Date) ENGINE = MergeTree ORDER BY s SETTINGS index_granularity = 8192;
SYSTEM STOP MERGES src_by_string;
INSERT INTO src_by_string SELECT * FROM src WHERE k % 2 = 0;
INSERT INTO src_by_string SELECT * FROM src WHERE k % 2 = 1;

CREATE TABLE src_by_date (k UInt64, s String, d Date) ENGINE = MergeTree ORDER BY (d, k) SETTINGS index_granularity = 8192;
SYSTEM STOP MERGES src_by_date;
INSERT INTO src_by_date SELECT * FROM src WHERE k % 2 = 0;
INSERT INTO src_by_date SELECT * FROM src WHERE k % 2 = 1;

CREATE TABLE src_by_time (t DateTime('UTC'), s String) ENGINE = MergeTree ORDER BY t SETTINGS index_granularity = 8192;
SYSTEM STOP MERGES src_by_time;
INSERT INTO src_by_time SELECT toDateTime('2020-01-01 00:00:00', 'UTC') + number * 600, toString(number) FROM numbers(5000);
INSERT INTO src_by_time SELECT toDateTime('2020-01-01 00:00:00', 'UTC') + number * 600 + 300, toString(number) FROM numbers(5000);

SELECT 'The parts of the destination table';

CREATE TABLE dst (k UInt64, s String, d Date) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 8192;
SYSTEM STOP MERGES dst;

INSERT INTO dst SELECT * FROM src;

SELECT 'in order', count() > 1 AS several_parts, arrayExists((x, y) -> x.2 >= y.1, arrayPopBack(arraySort(groupArray((lo, hi))) AS ranges), arrayPopFront(ranges)) AS overlap
FROM (SELECT min(k) AS lo, max(k) AS hi FROM dst GROUP BY _part);
SELECT 'the same rows', (SELECT count(), sum(cityHash64(k, s, d)) FROM dst) = (SELECT count(), sum(cityHash64(k, s, d)) FROM src);

-- The parts are read one after another here: threads that read them in turns could form blocks that do not overlap by chance.
TRUNCATE TABLE dst;
INSERT INTO dst SELECT * FROM src SETTINGS optimize_insert_select_in_order = 0, max_threads = 1;

SELECT 'not in order', count() > 1 AS several_parts, arrayExists((x, y) -> x.2 >= y.1, arrayPopBack(arraySort(groupArray((lo, hi))) AS ranges), arrayPopFront(ranges)) AS overlap
FROM (SELECT min(k) AS lo, max(k) AS hi FROM dst GROUP BY _part);
SELECT 'the same rows', (SELECT count(), sum(cityHash64(k, s, d)) FROM dst) = (SELECT count(), sum(cityHash64(k, s, d)) FROM src);

SELECT 'Whether the streams are merged in order';

SELECT 'explain: the same key'; EXPLAIN PIPELINE INSERT INTO dst SELECT * FROM src; SELECT 'end';
SELECT 'explain: columns in another order'; EXPLAIN PIPELINE INSERT INTO dst (d, s, k) SELECT d, s, k FROM src; SELECT 'end';
SELECT 'explain: a filter in PREWHERE'; EXPLAIN PIPELINE INSERT INTO dst SELECT * FROM src PREWHERE s LIKE '%1%'; SELECT 'end';
SELECT 'explain: a subquery'; EXPLAIN PIPELINE INSERT INTO dst SELECT * FROM (SELECT k AS x, s AS y, d AS z FROM src PREWHERE k % 3 = 0); SELECT 'end';
SELECT 'explain: a fixed prefix of the key of the source'; EXPLAIN PIPELINE INSERT INTO dst SELECT * FROM src_by_date PREWHERE d = '2020-01-05'; SELECT 'end';

SELECT 'explain: the setting is disabled'; EXPLAIN PIPELINE INSERT INTO dst SELECT * FROM src SETTINGS optimize_insert_select_in_order = 0; SELECT 'end';
SELECT 'explain: reading in order is disabled'; EXPLAIN PIPELINE INSERT INTO dst SELECT * FROM src SETTINGS optimize_read_in_order = 0; SELECT 'end';
SELECT 'explain: a filter in WHERE'; EXPLAIN PIPELINE INSERT INTO dst SELECT * FROM src WHERE s LIKE '%1%' SETTINGS optimize_move_to_prewhere = 0; SELECT 'end';
SELECT 'explain: functions of other columns'; EXPLAIN PIPELINE INSERT INTO dst SELECT k, concat(s, '!'), d + 1 FROM src; SELECT 'end';
SELECT 'explain: several insert threads'; EXPLAIN PIPELINE INSERT INTO dst SELECT * FROM src SETTINGS max_insert_threads = 2; SELECT 'end';
SELECT 'explain: another key of the source'; EXPLAIN PIPELINE INSERT INTO dst SELECT * FROM src_by_string; SELECT 'end';
SELECT 'explain: the key of the source is not fixed'; EXPLAIN PIPELINE INSERT INTO dst SELECT * FROM src_by_date; SELECT 'end';
SELECT 'explain: the key is another column of the source'; EXPLAIN PIPELINE INSERT INTO dst SELECT cityHash64(s), s, d FROM src; SELECT 'end';
SELECT 'explain: the key is not inserted'; EXPLAIN PIPELINE INSERT INTO dst (s, d) SELECT s, d FROM src; SELECT 'end';
SELECT 'explain: the key is converted'; EXPLAIN PIPELINE INSERT INTO dst SELECT toUInt32(k), s, d FROM src; SELECT 'end';
SELECT 'explain: a limit'; EXPLAIN PIPELINE INSERT INTO dst SELECT * FROM src LIMIT 100; SELECT 'end';
SELECT 'explain: an aggregation'; EXPLAIN PIPELINE INSERT INTO dst SELECT k, any(s), any(d) FROM src GROUP BY k; SELECT 'end';
SELECT 'explain: a union'; EXPLAIN PIPELINE INSERT INTO dst SELECT * FROM src UNION ALL SELECT * FROM src; SELECT 'end';

DROP TABLE dst;

SELECT 'Other sorting keys';

CREATE TABLE dst (a UInt64, b String, c Date) ENGINE = MergeTree ORDER BY (a, b) SETTINGS index_granularity = 8192;
SELECT 'explain: more columns than in the key of the source'; EXPLAIN PIPELINE INSERT INTO dst SELECT * FROM src; SELECT 'end';
DROP TABLE dst;

CREATE TABLE dst (k UInt64, s String, d Date) ENGINE = MergeTree ORDER BY d SETTINGS index_granularity = 8192;
SELECT 'explain: a prefix of the key of the source'; EXPLAIN PIPELINE INSERT INTO dst SELECT * FROM src_by_date; SELECT 'end';
DROP TABLE dst;

CREATE TABLE dst (a UInt64, b String, c Date) ENGINE = MergeTree ORDER BY a SETTINGS index_granularity = 8192;
SELECT 'explain: other names of columns'; EXPLAIN PIPELINE INSERT INTO dst SELECT * FROM src; SELECT 'end';
INSERT INTO dst SELECT * FROM src;
SELECT 'the same rows', (SELECT count(), sum(cityHash64(a, b, c)) FROM dst) = (SELECT count(), sum(cityHash64(k, s, d)) FROM src);
DROP TABLE dst;

CREATE TABLE dst (t DateTime('UTC'), s String) ENGINE = MergeTree ORDER BY toDate(t) SETTINGS index_granularity = 8192;
SELECT 'explain: a monotonic function'; EXPLAIN PIPELINE INSERT INTO dst SELECT * FROM src_by_time; SELECT 'end';
INSERT INTO dst SELECT * FROM src_by_time;
SELECT 'the same rows', (SELECT count(), sum(cityHash64(t, s)) FROM dst) = (SELECT count(), sum(cityHash64(t, s)) FROM src_by_time);
DROP TABLE dst;

CREATE TABLE dst (t DateTime('UTC'), s String) ENGINE = MergeTree ORDER BY toHour(t) SETTINGS index_granularity = 8192;
SELECT 'explain: a function that is not monotonic'; EXPLAIN PIPELINE INSERT INTO dst SELECT * FROM src_by_time; SELECT 'end';
DROP TABLE dst;

SELECT 'Partitions';

CREATE TABLE dst (k UInt64, s String, d Date) ENGINE = MergeTree PARTITION BY toYYYYMM(d) ORDER BY (d, k) SETTINGS index_granularity = 8192;
SYSTEM STOP MERGES dst;
SELECT 'explain: a monotonic function of the first column of the key'; EXPLAIN PIPELINE INSERT INTO dst SELECT * FROM src_by_date; SELECT 'end';
INSERT INTO dst SELECT * FROM src_by_date;
SELECT 'the same rows', (SELECT count(), sum(cityHash64(k, s, d)) FROM dst) = (SELECT count(), sum(cityHash64(k, s, d)) FROM src);
SELECT 'in order', uniqExact(partition) AS partitions, arrayExists((x, y) -> x.2 >= y.1, arrayPopBack(arraySort(groupArray((lo, hi))) AS ranges), arrayPopFront(ranges)) AS overlap
FROM (SELECT any(_partition_id) AS partition, min((d, k)) AS lo, max((d, k)) AS hi FROM dst GROUP BY _part);
DROP TABLE dst;

CREATE TABLE dst (k UInt64, s String, d Date) ENGINE = MergeTree PARTITION BY toYYYYMM(d) ORDER BY k SETTINGS index_granularity = 8192;
SELECT 'explain: not a function of the key'; EXPLAIN PIPELINE INSERT INTO dst SELECT * FROM src; SELECT 'end';
DROP TABLE dst;

CREATE TABLE dst (k UInt64, s String, d Date) ENGINE = MergeTree PARTITION BY k % 3 ORDER BY k SETTINGS index_granularity = 8192;
SELECT 'explain: a function that is not monotonic'; EXPLAIN PIPELINE INSERT INTO dst SELECT * FROM src; SELECT 'end';
DROP TABLE dst;

CREATE TABLE dst (k UInt64, s String, d Date) ENGINE = MergeTree PARTITION BY toYYYYMM(d) ORDER BY (k, d) SETTINGS index_granularity = 8192;
SELECT 'explain: a function of the second column of the key'; EXPLAIN PIPELINE INSERT INTO dst SELECT * FROM src; SELECT 'end';
DROP TABLE dst;

SELECT 'Tables that depend on the order of insertion';

CREATE TABLE dst (k UInt64, s String, d Date) ENGINE = ReplacingMergeTree ORDER BY k SETTINGS index_granularity = 8192;
SELECT 'explain: ReplacingMergeTree'; EXPLAIN PIPELINE INSERT INTO dst SELECT * FROM src; SELECT 'end';
DROP TABLE dst;

CREATE TABLE dst (k UInt64, s String, d Date) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 8192;
CREATE TABLE dst_view_target (k UInt64, s String, d Date) ENGINE = SummingMergeTree ORDER BY k SETTINGS index_granularity = 8192;
CREATE MATERIALIZED VIEW dst_view TO dst_view_target AS SELECT * FROM dst;
SELECT 'explain: a materialized view to SummingMergeTree'; EXPLAIN PIPELINE INSERT INTO dst SELECT * FROM src; SELECT 'end';
DROP VIEW dst_view;
DROP TABLE dst_view_target;

CREATE TABLE dst_view_target (k UInt64, s String, d Date) ENGINE = ReplacingMergeTree ORDER BY k SETTINGS index_granularity = 8192;
CREATE MATERIALIZED VIEW dst_view TO dst_view_target AS SELECT * FROM dst;
SELECT 'explain: a materialized view to ReplacingMergeTree'; EXPLAIN PIPELINE INSERT INTO dst SELECT * FROM src; SELECT 'end';
DROP VIEW dst_view;
DROP TABLE dst_view_target;
DROP TABLE dst;

DROP TABLE src;
DROP TABLE src_by_string;
DROP TABLE src_by_date;
DROP TABLE src_by_time;
EOF
