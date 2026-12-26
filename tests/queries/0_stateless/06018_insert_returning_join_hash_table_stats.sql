-- The `RETURNING` query reads the data of each insert, so its join must not use the size of the hash table that the previous
-- insert built: a one-row insert after a large one reserved the hash table for the rows of the large one.

SET max_threads = 4, join_algorithm = 'parallel_hash', query_plan_join_swap_table = 'false', max_bytes_ratio_before_external_join = 0;
SET collect_hash_table_stats_during_joins = 1, max_size_to_preallocate_for_joins = 1000000000000;

DROP TABLE IF EXISTS t_returning_join_stats;
CREATE TABLE t_returning_join_stats (x UInt64) ENGINE = Null;

INSERT INTO t_returning_join_stats
RETURNING (SELECT count() FROM numbers(1) AS n INNER JOIN t_returning_join_stats ON n.number = t_returning_join_stats.x)
SELECT number FROM numbers(1000000);

INSERT INTO t_returning_join_stats
RETURNING (SELECT count() FROM numbers(1) AS n INNER JOIN t_returning_join_stats ON n.number = t_returning_join_stats.x)
SETTINGS log_comment = '06018_one_row' VALUES (0);

SYSTEM FLUSH LOGS query_log;
SELECT ProfileEvents['HashJoinPreallocatedElementsInHashTables'] < 1000
FROM system.query_log
WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryFinish' AND log_comment = '06018_one_row';

DROP TABLE t_returning_join_stats;
