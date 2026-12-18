-- Random settings limits: prefer_external_sort_block_bytes=(None, 1)
-- Results of `ORDER BY ... LIMIT BY ... LIMIT` with the per-stream outer limit (`query_plan_push_down_limit_below_limit_by`)
-- in the shapes where each sorted stream stops early: outer `OFFSET`, both sort directions, `LIMIT n BY` with n > 1,
-- `LIMIT BY` offset, buffered read in order, `FINAL`, parallel replicas and a distributed read. Issue https://github.com/ClickHouse/ClickHouse/issues/113110.

DROP TABLE IF EXISTS t_lbol;
DROP TABLE IF EXISTS t_lbol_ref;
DROP TABLE IF EXISTS t_lbol_final;
DROP TABLE IF EXISTS t_lbol_rows;

CREATE TABLE t_lbol (k UInt32, v UInt32) ENGINE = MergeTree ORDER BY (k, v) SETTINGS index_granularity = 64;
SYSTEM STOP MERGES t_lbol;
-- Four parts with overlapping keys, so every key has rows in several streams.
INSERT INTO t_lbol SELECT number % 250, number FROM numbers(1000);
INSERT INTO t_lbol SELECT number % 250, number + 100000 FROM numbers(1000);
INSERT INTO t_lbol SELECT (number * 7) % 250, number + 200000 FROM numbers(1000);
INSERT INTO t_lbol SELECT number % 30, number + 300000 FROM numbers(300);

-- The expected results are read from this copy, which is not read in order.
CREATE TABLE t_lbol_ref (k UInt32, v UInt32) ENGINE = Memory;
INSERT INTO t_lbol_ref SELECT k, v FROM t_lbol;

CREATE TABLE t_lbol_final (k UInt32, v UInt32, ver UInt32) ENGINE = ReplacingMergeTree(ver) ORDER BY k SETTINGS index_granularity = 64;
SYSTEM STOP MERGES t_lbol_final;
INSERT INTO t_lbol_final SELECT number, number, 1 FROM numbers(500);
INSERT INTO t_lbol_final SELECT number, number + 1000000, 2 FROM numbers(500);

-- Every key has 50 rows in each of four parts.
CREATE TABLE t_lbol_rows (k UInt32, v UInt32) ENGINE = MergeTree ORDER BY (k, v) SETTINGS index_granularity = 64;
SYSTEM STOP MERGES t_lbol_rows;
INSERT INTO t_lbol_rows SELECT intDiv(number, 50), number FROM numbers(5000);
INSERT INTO t_lbol_rows SELECT intDiv(number, 50), number + 1000000 FROM numbers(5000);
INSERT INTO t_lbol_rows SELECT intDiv(number, 50), number + 2000000 FROM numbers(5000);
INSERT INTO t_lbol_rows SELECT intDiv(number, 50), number + 3000000 FROM numbers(5000);

-- Small blocks, so that the streams stop inside a part. With a large `prefer_external_sort_block_bytes` the buffered read
-- in order reads whole parts ahead in these blocks, hence the limit on it above.
SET query_plan_push_limit_by_into_sort = 1, query_plan_push_down_limit_below_limit_by = 1, optimize_read_in_order = 1, max_block_size = 7;

SELECT 'desc, offset';
SELECT k, v FROM t_lbol ORDER BY k DESC, v DESC LIMIT 2 BY k LIMIT 6 OFFSET 9;
SELECT 'asc, offset';
SELECT k, v FROM t_lbol ORDER BY k, v LIMIT 3 BY k LIMIT 5 OFFSET 11;
SELECT 'limit by length above outer limit';
SELECT k, v FROM t_lbol ORDER BY k DESC, v DESC LIMIT 10 BY k LIMIT 4;
SELECT 'single thread';
SELECT k, v FROM t_lbol ORDER BY k DESC, v DESC LIMIT 1 BY k LIMIT 5 OFFSET 2 SETTINGS max_threads = 1;
SELECT 'buffered read in order';
SELECT k, v FROM t_lbol WHERE v % 3 = 0 ORDER BY k DESC, v DESC LIMIT 2 BY k LIMIT 6 OFFSET 3 SETTINGS read_in_order_use_buffering = 1, max_threads = 4;
SELECT 'unbuffered read in order';
SELECT k, v FROM t_lbol WHERE v % 3 = 0 ORDER BY k DESC, v DESC LIMIT 2 BY k LIMIT 6 OFFSET 3 SETTINGS read_in_order_use_buffering = 0, max_threads = 4;
SELECT 'parallel replicas';
SELECT k, v FROM t_lbol ORDER BY k DESC, v DESC LIMIT 2 BY k LIMIT 6 OFFSET 5
SETTINGS enable_parallel_replicas = 1, max_parallel_replicas = 3, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost', parallel_replicas_for_non_replicated_merge_tree = 1;
SELECT 'distributed';
SELECT k, v FROM remote('127.0.0.{1,2}', currentDatabase(), t_lbol) ORDER BY k DESC, v DESC LIMIT 3 BY k LIMIT 7 OFFSET 4;
SELECT 'same rows as without the outer limit';
SELECT
    (SELECT groupArray((k, v)) FROM (SELECT k, v FROM t_lbol ORDER BY k DESC, v DESC LIMIT 2 BY k LIMIT 50 OFFSET 30))
    = (SELECT groupArray((k, v)) FROM (SELECT k, v FROM t_lbol_ref ORDER BY k DESC, v DESC LIMIT 2 BY k LIMIT 50 OFFSET 30 WITH TIES));

SELECT 'limit by offset';
SELECT k, v FROM t_lbol ORDER BY k DESC, v DESC LIMIT 2 OFFSET 1 BY k LIMIT 6 OFFSET 3;
SELECT 'limit by offset, asc';
SELECT k, v FROM t_lbol ORDER BY k, v LIMIT 3 OFFSET 2 BY k LIMIT 5 OFFSET 4;
SELECT 'limit by offset above the rows of a group in one part';
SELECT k, v FROM t_lbol ORDER BY k DESC, v DESC LIMIT 2 OFFSET 5 BY k LIMIT 6;
SELECT 'limit by offset, parallel replicas';
SELECT k, v FROM t_lbol ORDER BY k DESC, v DESC LIMIT 2 OFFSET 1 BY k LIMIT 6 OFFSET 5
SETTINGS enable_parallel_replicas = 1, max_parallel_replicas = 3, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost', parallel_replicas_for_non_replicated_merge_tree = 1;
SELECT 'limit by offset, distributed';
SELECT k, v FROM remote('127.0.0.{1,2}', currentDatabase(), t_lbol) ORDER BY k DESC, v DESC LIMIT 2 OFFSET 1 BY k LIMIT 7 OFFSET 4;

-- `LIMIT n OFFSET m BY k LIMIT 7 OFFSET o` for every combination, against `WITH TIES` on `t_lbol_ref`, which does not push the
-- outer limit down and returns the same rows because `(k, v)` is unique. A `SETTINGS` clause of a subquery does not change its plan.
SELECT 'desc, n = 1, m = 0, offset = 0', (SELECT groupArray((k, v)) FROM (SELECT k, v FROM t_lbol ORDER BY k DESC, v DESC LIMIT 1 OFFSET 0 BY k LIMIT 7 OFFSET 0)) = (SELECT groupArray((k, v)) FROM (SELECT k, v FROM t_lbol_ref ORDER BY k DESC, v DESC LIMIT 1 OFFSET 0 BY k LIMIT 7 OFFSET 0 WITH TIES));
SELECT 'desc, n = 1, m = 0, offset = 5', (SELECT groupArray((k, v)) FROM (SELECT k, v FROM t_lbol ORDER BY k DESC, v DESC LIMIT 1 OFFSET 0 BY k LIMIT 7 OFFSET 5)) = (SELECT groupArray((k, v)) FROM (SELECT k, v FROM t_lbol_ref ORDER BY k DESC, v DESC LIMIT 1 OFFSET 0 BY k LIMIT 7 OFFSET 5 WITH TIES));
SELECT 'desc, n = 1, m = 2, offset = 0', (SELECT groupArray((k, v)) FROM (SELECT k, v FROM t_lbol ORDER BY k DESC, v DESC LIMIT 1 OFFSET 2 BY k LIMIT 7 OFFSET 0)) = (SELECT groupArray((k, v)) FROM (SELECT k, v FROM t_lbol_ref ORDER BY k DESC, v DESC LIMIT 1 OFFSET 2 BY k LIMIT 7 OFFSET 0 WITH TIES));
SELECT 'desc, n = 1, m = 2, offset = 5', (SELECT groupArray((k, v)) FROM (SELECT k, v FROM t_lbol ORDER BY k DESC, v DESC LIMIT 1 OFFSET 2 BY k LIMIT 7 OFFSET 5)) = (SELECT groupArray((k, v)) FROM (SELECT k, v FROM t_lbol_ref ORDER BY k DESC, v DESC LIMIT 1 OFFSET 2 BY k LIMIT 7 OFFSET 5 WITH TIES));
SELECT 'desc, n = 1, m = 6, offset = 0', (SELECT groupArray((k, v)) FROM (SELECT k, v FROM t_lbol ORDER BY k DESC, v DESC LIMIT 1 OFFSET 6 BY k LIMIT 7 OFFSET 0)) = (SELECT groupArray((k, v)) FROM (SELECT k, v FROM t_lbol_ref ORDER BY k DESC, v DESC LIMIT 1 OFFSET 6 BY k LIMIT 7 OFFSET 0 WITH TIES));
SELECT 'desc, n = 1, m = 6, offset = 5', (SELECT groupArray((k, v)) FROM (SELECT k, v FROM t_lbol ORDER BY k DESC, v DESC LIMIT 1 OFFSET 6 BY k LIMIT 7 OFFSET 5)) = (SELECT groupArray((k, v)) FROM (SELECT k, v FROM t_lbol_ref ORDER BY k DESC, v DESC LIMIT 1 OFFSET 6 BY k LIMIT 7 OFFSET 5 WITH TIES));
SELECT 'desc, n = 3, m = 0, offset = 0', (SELECT groupArray((k, v)) FROM (SELECT k, v FROM t_lbol ORDER BY k DESC, v DESC LIMIT 3 OFFSET 0 BY k LIMIT 7 OFFSET 0)) = (SELECT groupArray((k, v)) FROM (SELECT k, v FROM t_lbol_ref ORDER BY k DESC, v DESC LIMIT 3 OFFSET 0 BY k LIMIT 7 OFFSET 0 WITH TIES));
SELECT 'desc, n = 3, m = 0, offset = 5', (SELECT groupArray((k, v)) FROM (SELECT k, v FROM t_lbol ORDER BY k DESC, v DESC LIMIT 3 OFFSET 0 BY k LIMIT 7 OFFSET 5)) = (SELECT groupArray((k, v)) FROM (SELECT k, v FROM t_lbol_ref ORDER BY k DESC, v DESC LIMIT 3 OFFSET 0 BY k LIMIT 7 OFFSET 5 WITH TIES));
SELECT 'desc, n = 3, m = 2, offset = 0', (SELECT groupArray((k, v)) FROM (SELECT k, v FROM t_lbol ORDER BY k DESC, v DESC LIMIT 3 OFFSET 2 BY k LIMIT 7 OFFSET 0)) = (SELECT groupArray((k, v)) FROM (SELECT k, v FROM t_lbol_ref ORDER BY k DESC, v DESC LIMIT 3 OFFSET 2 BY k LIMIT 7 OFFSET 0 WITH TIES));
SELECT 'desc, n = 3, m = 2, offset = 5', (SELECT groupArray((k, v)) FROM (SELECT k, v FROM t_lbol ORDER BY k DESC, v DESC LIMIT 3 OFFSET 2 BY k LIMIT 7 OFFSET 5)) = (SELECT groupArray((k, v)) FROM (SELECT k, v FROM t_lbol_ref ORDER BY k DESC, v DESC LIMIT 3 OFFSET 2 BY k LIMIT 7 OFFSET 5 WITH TIES));
SELECT 'desc, n = 3, m = 6, offset = 0', (SELECT groupArray((k, v)) FROM (SELECT k, v FROM t_lbol ORDER BY k DESC, v DESC LIMIT 3 OFFSET 6 BY k LIMIT 7 OFFSET 0)) = (SELECT groupArray((k, v)) FROM (SELECT k, v FROM t_lbol_ref ORDER BY k DESC, v DESC LIMIT 3 OFFSET 6 BY k LIMIT 7 OFFSET 0 WITH TIES));
SELECT 'desc, n = 3, m = 6, offset = 5', (SELECT groupArray((k, v)) FROM (SELECT k, v FROM t_lbol ORDER BY k DESC, v DESC LIMIT 3 OFFSET 6 BY k LIMIT 7 OFFSET 5)) = (SELECT groupArray((k, v)) FROM (SELECT k, v FROM t_lbol_ref ORDER BY k DESC, v DESC LIMIT 3 OFFSET 6 BY k LIMIT 7 OFFSET 5 WITH TIES));
SELECT 'asc, n = 1, m = 0, offset = 0', (SELECT groupArray((k, v)) FROM (SELECT k, v FROM t_lbol ORDER BY k ASC, v ASC LIMIT 1 OFFSET 0 BY k LIMIT 7 OFFSET 0)) = (SELECT groupArray((k, v)) FROM (SELECT k, v FROM t_lbol_ref ORDER BY k ASC, v ASC LIMIT 1 OFFSET 0 BY k LIMIT 7 OFFSET 0 WITH TIES));
SELECT 'asc, n = 1, m = 0, offset = 5', (SELECT groupArray((k, v)) FROM (SELECT k, v FROM t_lbol ORDER BY k ASC, v ASC LIMIT 1 OFFSET 0 BY k LIMIT 7 OFFSET 5)) = (SELECT groupArray((k, v)) FROM (SELECT k, v FROM t_lbol_ref ORDER BY k ASC, v ASC LIMIT 1 OFFSET 0 BY k LIMIT 7 OFFSET 5 WITH TIES));
SELECT 'asc, n = 1, m = 2, offset = 0', (SELECT groupArray((k, v)) FROM (SELECT k, v FROM t_lbol ORDER BY k ASC, v ASC LIMIT 1 OFFSET 2 BY k LIMIT 7 OFFSET 0)) = (SELECT groupArray((k, v)) FROM (SELECT k, v FROM t_lbol_ref ORDER BY k ASC, v ASC LIMIT 1 OFFSET 2 BY k LIMIT 7 OFFSET 0 WITH TIES));
SELECT 'asc, n = 1, m = 2, offset = 5', (SELECT groupArray((k, v)) FROM (SELECT k, v FROM t_lbol ORDER BY k ASC, v ASC LIMIT 1 OFFSET 2 BY k LIMIT 7 OFFSET 5)) = (SELECT groupArray((k, v)) FROM (SELECT k, v FROM t_lbol_ref ORDER BY k ASC, v ASC LIMIT 1 OFFSET 2 BY k LIMIT 7 OFFSET 5 WITH TIES));
SELECT 'asc, n = 1, m = 6, offset = 0', (SELECT groupArray((k, v)) FROM (SELECT k, v FROM t_lbol ORDER BY k ASC, v ASC LIMIT 1 OFFSET 6 BY k LIMIT 7 OFFSET 0)) = (SELECT groupArray((k, v)) FROM (SELECT k, v FROM t_lbol_ref ORDER BY k ASC, v ASC LIMIT 1 OFFSET 6 BY k LIMIT 7 OFFSET 0 WITH TIES));
SELECT 'asc, n = 1, m = 6, offset = 5', (SELECT groupArray((k, v)) FROM (SELECT k, v FROM t_lbol ORDER BY k ASC, v ASC LIMIT 1 OFFSET 6 BY k LIMIT 7 OFFSET 5)) = (SELECT groupArray((k, v)) FROM (SELECT k, v FROM t_lbol_ref ORDER BY k ASC, v ASC LIMIT 1 OFFSET 6 BY k LIMIT 7 OFFSET 5 WITH TIES));
SELECT 'asc, n = 3, m = 0, offset = 0', (SELECT groupArray((k, v)) FROM (SELECT k, v FROM t_lbol ORDER BY k ASC, v ASC LIMIT 3 OFFSET 0 BY k LIMIT 7 OFFSET 0)) = (SELECT groupArray((k, v)) FROM (SELECT k, v FROM t_lbol_ref ORDER BY k ASC, v ASC LIMIT 3 OFFSET 0 BY k LIMIT 7 OFFSET 0 WITH TIES));
SELECT 'asc, n = 3, m = 0, offset = 5', (SELECT groupArray((k, v)) FROM (SELECT k, v FROM t_lbol ORDER BY k ASC, v ASC LIMIT 3 OFFSET 0 BY k LIMIT 7 OFFSET 5)) = (SELECT groupArray((k, v)) FROM (SELECT k, v FROM t_lbol_ref ORDER BY k ASC, v ASC LIMIT 3 OFFSET 0 BY k LIMIT 7 OFFSET 5 WITH TIES));
SELECT 'asc, n = 3, m = 2, offset = 0', (SELECT groupArray((k, v)) FROM (SELECT k, v FROM t_lbol ORDER BY k ASC, v ASC LIMIT 3 OFFSET 2 BY k LIMIT 7 OFFSET 0)) = (SELECT groupArray((k, v)) FROM (SELECT k, v FROM t_lbol_ref ORDER BY k ASC, v ASC LIMIT 3 OFFSET 2 BY k LIMIT 7 OFFSET 0 WITH TIES));
SELECT 'asc, n = 3, m = 2, offset = 5', (SELECT groupArray((k, v)) FROM (SELECT k, v FROM t_lbol ORDER BY k ASC, v ASC LIMIT 3 OFFSET 2 BY k LIMIT 7 OFFSET 5)) = (SELECT groupArray((k, v)) FROM (SELECT k, v FROM t_lbol_ref ORDER BY k ASC, v ASC LIMIT 3 OFFSET 2 BY k LIMIT 7 OFFSET 5 WITH TIES));
SELECT 'asc, n = 3, m = 6, offset = 0', (SELECT groupArray((k, v)) FROM (SELECT k, v FROM t_lbol ORDER BY k ASC, v ASC LIMIT 3 OFFSET 6 BY k LIMIT 7 OFFSET 0)) = (SELECT groupArray((k, v)) FROM (SELECT k, v FROM t_lbol_ref ORDER BY k ASC, v ASC LIMIT 3 OFFSET 6 BY k LIMIT 7 OFFSET 0 WITH TIES));
SELECT 'asc, n = 3, m = 6, offset = 5', (SELECT groupArray((k, v)) FROM (SELECT k, v FROM t_lbol ORDER BY k ASC, v ASC LIMIT 3 OFFSET 6 BY k LIMIT 7 OFFSET 5)) = (SELECT groupArray((k, v)) FROM (SELECT k, v FROM t_lbol_ref ORDER BY k ASC, v ASC LIMIT 3 OFFSET 6 BY k LIMIT 7 OFFSET 5 WITH TIES));

-- `FINAL`: the replaced row of every key must not come back.
SELECT 'final';
SELECT k, v FROM t_lbol_final FINAL ORDER BY k DESC LIMIT 1 BY k LIMIT 4 OFFSET 2;

-- Rows read. For `LIMIT n OFFSET m BY k LIMIT l OFFSET o` the stream of a part of `t_lbol_rows` needs `ceil((l + o) / n)`
-- groups and stops within two granules after them: the read in order can read one chunk ahead. As many threads as parts of
-- the same size, so that every part is read by one stream: with more threads a part can be split into several streams.
-- Parallel replicas are disabled: with them the rows are read on the replicas and `read_rows` varies from run to run.
-- The sliced pool is disabled: it reads slices of a part ahead of the merge, so `read_rows` varies from run to run too.
SET max_threads = 4, read_in_order_use_sliced_pool = 0;
SELECT k, v FROM t_lbol_rows ORDER BY k DESC, v DESC LIMIT 1 OFFSET 0 BY k LIMIT 7 OFFSET 0 SETTINGS enable_parallel_replicas = 0, log_comment = '05839_rows|desc, n = 1, m = 0, offset = 0|1|7|0|4' FORMAT Null;
SELECT k, v FROM t_lbol_rows ORDER BY k DESC, v DESC LIMIT 1 OFFSET 0 BY k LIMIT 7 OFFSET 5 SETTINGS enable_parallel_replicas = 0, log_comment = '05839_rows|desc, n = 1, m = 0, offset = 5|1|7|5|4' FORMAT Null;
SELECT k, v FROM t_lbol_rows ORDER BY k DESC, v DESC LIMIT 1 OFFSET 2 BY k LIMIT 7 OFFSET 0 SETTINGS enable_parallel_replicas = 0, log_comment = '05839_rows|desc, n = 1, m = 2, offset = 0|1|7|0|4' FORMAT Null;
SELECT k, v FROM t_lbol_rows ORDER BY k DESC, v DESC LIMIT 1 OFFSET 2 BY k LIMIT 7 OFFSET 5 SETTINGS enable_parallel_replicas = 0, log_comment = '05839_rows|desc, n = 1, m = 2, offset = 5|1|7|5|4' FORMAT Null;
SELECT k, v FROM t_lbol_rows ORDER BY k DESC, v DESC LIMIT 1 OFFSET 6 BY k LIMIT 7 OFFSET 0 SETTINGS enable_parallel_replicas = 0, log_comment = '05839_rows|desc, n = 1, m = 6, offset = 0|1|7|0|4' FORMAT Null;
SELECT k, v FROM t_lbol_rows ORDER BY k DESC, v DESC LIMIT 1 OFFSET 6 BY k LIMIT 7 OFFSET 5 SETTINGS enable_parallel_replicas = 0, log_comment = '05839_rows|desc, n = 1, m = 6, offset = 5|1|7|5|4' FORMAT Null;
SELECT k, v FROM t_lbol_rows ORDER BY k DESC, v DESC LIMIT 3 OFFSET 0 BY k LIMIT 7 OFFSET 0 SETTINGS enable_parallel_replicas = 0, log_comment = '05839_rows|desc, n = 3, m = 0, offset = 0|3|7|0|4' FORMAT Null;
SELECT k, v FROM t_lbol_rows ORDER BY k DESC, v DESC LIMIT 3 OFFSET 0 BY k LIMIT 7 OFFSET 5 SETTINGS enable_parallel_replicas = 0, log_comment = '05839_rows|desc, n = 3, m = 0, offset = 5|3|7|5|4' FORMAT Null;
SELECT k, v FROM t_lbol_rows ORDER BY k DESC, v DESC LIMIT 3 OFFSET 2 BY k LIMIT 7 OFFSET 0 SETTINGS enable_parallel_replicas = 0, log_comment = '05839_rows|desc, n = 3, m = 2, offset = 0|3|7|0|4' FORMAT Null;
SELECT k, v FROM t_lbol_rows ORDER BY k DESC, v DESC LIMIT 3 OFFSET 2 BY k LIMIT 7 OFFSET 5 SETTINGS enable_parallel_replicas = 0, log_comment = '05839_rows|desc, n = 3, m = 2, offset = 5|3|7|5|4' FORMAT Null;
SELECT k, v FROM t_lbol_rows ORDER BY k DESC, v DESC LIMIT 3 OFFSET 6 BY k LIMIT 7 OFFSET 0 SETTINGS enable_parallel_replicas = 0, log_comment = '05839_rows|desc, n = 3, m = 6, offset = 0|3|7|0|4' FORMAT Null;
SELECT k, v FROM t_lbol_rows ORDER BY k DESC, v DESC LIMIT 3 OFFSET 6 BY k LIMIT 7 OFFSET 5 SETTINGS enable_parallel_replicas = 0, log_comment = '05839_rows|desc, n = 3, m = 6, offset = 5|3|7|5|4' FORMAT Null;
SELECT k, v FROM t_lbol_rows ORDER BY k ASC, v ASC LIMIT 1 OFFSET 0 BY k LIMIT 7 OFFSET 0 SETTINGS enable_parallel_replicas = 0, log_comment = '05839_rows|asc, n = 1, m = 0, offset = 0|1|7|0|4' FORMAT Null;
SELECT k, v FROM t_lbol_rows ORDER BY k ASC, v ASC LIMIT 1 OFFSET 0 BY k LIMIT 7 OFFSET 5 SETTINGS enable_parallel_replicas = 0, log_comment = '05839_rows|asc, n = 1, m = 0, offset = 5|1|7|5|4' FORMAT Null;
SELECT k, v FROM t_lbol_rows ORDER BY k ASC, v ASC LIMIT 1 OFFSET 2 BY k LIMIT 7 OFFSET 0 SETTINGS enable_parallel_replicas = 0, log_comment = '05839_rows|asc, n = 1, m = 2, offset = 0|1|7|0|4' FORMAT Null;
SELECT k, v FROM t_lbol_rows ORDER BY k ASC, v ASC LIMIT 1 OFFSET 2 BY k LIMIT 7 OFFSET 5 SETTINGS enable_parallel_replicas = 0, log_comment = '05839_rows|asc, n = 1, m = 2, offset = 5|1|7|5|4' FORMAT Null;
SELECT k, v FROM t_lbol_rows ORDER BY k ASC, v ASC LIMIT 1 OFFSET 6 BY k LIMIT 7 OFFSET 0 SETTINGS enable_parallel_replicas = 0, log_comment = '05839_rows|asc, n = 1, m = 6, offset = 0|1|7|0|4' FORMAT Null;
SELECT k, v FROM t_lbol_rows ORDER BY k ASC, v ASC LIMIT 1 OFFSET 6 BY k LIMIT 7 OFFSET 5 SETTINGS enable_parallel_replicas = 0, log_comment = '05839_rows|asc, n = 1, m = 6, offset = 5|1|7|5|4' FORMAT Null;
SELECT k, v FROM t_lbol_rows ORDER BY k ASC, v ASC LIMIT 3 OFFSET 0 BY k LIMIT 7 OFFSET 0 SETTINGS enable_parallel_replicas = 0, log_comment = '05839_rows|asc, n = 3, m = 0, offset = 0|3|7|0|4' FORMAT Null;
SELECT k, v FROM t_lbol_rows ORDER BY k ASC, v ASC LIMIT 3 OFFSET 0 BY k LIMIT 7 OFFSET 5 SETTINGS enable_parallel_replicas = 0, log_comment = '05839_rows|asc, n = 3, m = 0, offset = 5|3|7|5|4' FORMAT Null;
SELECT k, v FROM t_lbol_rows ORDER BY k ASC, v ASC LIMIT 3 OFFSET 2 BY k LIMIT 7 OFFSET 0 SETTINGS enable_parallel_replicas = 0, log_comment = '05839_rows|asc, n = 3, m = 2, offset = 0|3|7|0|4' FORMAT Null;
SELECT k, v FROM t_lbol_rows ORDER BY k ASC, v ASC LIMIT 3 OFFSET 2 BY k LIMIT 7 OFFSET 5 SETTINGS enable_parallel_replicas = 0, log_comment = '05839_rows|asc, n = 3, m = 2, offset = 5|3|7|5|4' FORMAT Null;
SELECT k, v FROM t_lbol_rows ORDER BY k ASC, v ASC LIMIT 3 OFFSET 6 BY k LIMIT 7 OFFSET 0 SETTINGS enable_parallel_replicas = 0, log_comment = '05839_rows|asc, n = 3, m = 6, offset = 0|3|7|0|4' FORMAT Null;
SELECT k, v FROM t_lbol_rows ORDER BY k ASC, v ASC LIMIT 3 OFFSET 6 BY k LIMIT 7 OFFSET 5 SETTINGS enable_parallel_replicas = 0, log_comment = '05839_rows|asc, n = 3, m = 6, offset = 5|3|7|5|4' FORMAT Null;
SELECT k, v FROM t_lbol_rows ORDER BY k DESC, v DESC LIMIT 1 BY k LIMIT 5 OFFSET 2 SETTINGS max_threads = 1, enable_parallel_replicas = 0, log_comment = '05839_rows|single thread|1|5|2|4' FORMAT Null;
-- Two shards, each with the four streams.
SELECT k, v FROM remote('127.0.0.{1,2}', currentDatabase(), t_lbol_rows) ORDER BY k DESC, v DESC LIMIT 3 BY k LIMIT 7 OFFSET 4 SETTINGS enable_parallel_replicas = 0, log_comment = '05839_rows|distributed|3|7|4|8' FORMAT Null;

SYSTEM FLUSH LOGS query_log;
SELECT 'rows read';
-- At most the groups that each stream needs and two more granules.
SELECT p[2], if(read_rows <= bound, 'ok', format('read {} rows, more than {}', read_rows, bound))
FROM
(
    SELECT
        splitByChar('|', log_comment) AS p,
        read_rows,
        toUInt64(p[6]) * (50 * intDiv(toUInt64(p[4]) + toUInt64(p[5]) + toUInt64(p[3]) - 1, toUInt64(p[3])) + 128) AS bound,
        query_start_time_microseconds
    FROM system.query_log
    WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND is_initial_query AND log_comment LIKE '05839\\_rows|%'
)
ORDER BY query_start_time_microseconds
SETTINGS max_block_size = 65536;

DROP TABLE t_lbol;
DROP TABLE t_lbol_ref;
DROP TABLE t_lbol_final;
DROP TABLE t_lbol_rows;
