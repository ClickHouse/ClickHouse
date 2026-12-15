-- A window with INTERVAL frame offsets below a join. The hash table statistics of the join are keyed by a hash of the
-- steps below it, which is computed with the query plan serialization: the INTERVAL kinds must not be rejected there.
-- The old query analysis of this release still passes only the count of units, so the test needs the analyzer.

SET enable_analyzer = 1;

DROP TABLE IF EXISTS test_window_interval_offset_join;
CREATE TABLE test_window_interval_offset_join (d Date, val UInt32) ENGINE = MergeTree ORDER BY d;
INSERT INTO test_window_interval_offset_join VALUES
    ('2024-01-10', 1), ('2024-01-25', 2), ('2024-02-05', 3), ('2024-02-07', 4), ('2024-02-28', 5), ('2024-03-01', 6);

SELECT w.d, w.by_month, w.by_day, t.val
FROM
(
    SELECT d,
        sum(val) OVER (ORDER BY d RANGE BETWEEN INTERVAL 1 MONTH PRECEDING AND CURRENT ROW) AS by_month,
        sum(val) OVER (ORDER BY d RANGE BETWEEN INTERVAL 1 WEEK PRECEDING AND INTERVAL 1 DAY FOLLOWING) AS by_day
    FROM test_window_interval_offset_join
) AS w
INNER JOIN test_window_interval_offset_join AS t ON w.d = t.d
ORDER BY w.d
SETTINGS collect_hash_table_stats_during_joins = 1, join_algorithm = 'hash';

DROP TABLE test_window_interval_offset_join;
