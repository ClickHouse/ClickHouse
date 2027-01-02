-- `max_partitions_to_read` counts the partitions of the table also when the parts are read from a projection.
-- `force_optimize_projection` makes a read that does not use a projection fail.

SET enable_parallel_replicas = 0;
SET optimize_use_projections = 1, optimize_use_implicit_projections = 0, force_optimize_projection = 1;

DROP TABLE IF EXISTS t_projection_partitions;

CREATE TABLE t_projection_partitions
(
    p UInt8,
    a UInt64,
    b UInt64,
    c UInt8,
    PROJECTION pb (SELECT * ORDER BY b),
    PROJECTION pc (SELECT c, sum(a) GROUP BY c)
)
ENGINE = MergeTree PARTITION BY p ORDER BY a
-- No statistics and no minmax index on `b`: only the index of the projection drops partitions.
SETTINGS index_granularity = 100, index_granularity_bytes = '10Mi', add_minmax_index_for_numeric_columns = 0, auto_statistics_types = '';

INSERT INTO t_projection_partitions SELECT intDiv(number, 1000), number, number, number % 2 FROM numbers(3000);

SELECT 'normal projection, three partitions';
SELECT sum(a) FROM t_projection_partitions WHERE b >= 500 SETTINGS max_partitions_to_read = 2; -- { serverError TOO_MANY_PARTITIONS }
SELECT sum(a) FROM t_projection_partitions WHERE b >= 500 SETTINGS max_partitions_to_read = 3, log_comment = '06505_normal';

SELECT 'normal projection, its index leaves one partition';
SELECT p, a FROM t_projection_partitions WHERE b = 2500 SETTINGS max_partitions_to_read = 1;

SELECT 'aggregate projection, limit of the table';
ALTER TABLE t_projection_partitions MODIFY SETTING max_partitions_to_read = 2;
SELECT c, sum(a) FROM t_projection_partitions GROUP BY c ORDER BY c; -- { serverError TOO_MANY_PARTITIONS }
SELECT c, sum(a) FROM t_projection_partitions GROUP BY c ORDER BY c SETTINGS max_partitions_to_read = 3;

SELECT 'partitions in the query log';
SYSTEM FLUSH LOGS query_log;
SELECT arraySort(arrayMap(x -> splitByChar('.', x)[-1], partitions)) FROM system.query_log
WHERE event_date >= yesterday() AND current_database = currentDatabase() AND log_comment = '06505_normal' AND type = 'QueryFinish'
SETTINGS force_optimize_projection = 0;

DROP TABLE t_projection_partitions;
