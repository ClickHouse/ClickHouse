-- The column `data_skipping_indices_stats` of `system.part_log` and `system.query_log`.

DROP TABLE IF EXISTS t_skip_index_stats;
DROP TABLE IF EXISTS t_skip_index_stats_replacing;

CREATE TABLE t_skip_index_stats
(
    k UInt64,
    v UInt64,
    s String,
    INDEX v_minmax v TYPE minmax GRANULARITY 1,
    INDEX s_text s TYPE text(tokenizer = 'splitByNonAlpha')
)
ENGINE = MergeTree ORDER BY k
SETTINGS index_granularity = 1000;

INSERT INTO t_skip_index_stats SELECT number, number, concat('w', toString(number % 10)) FROM numbers(10000);
INSERT INTO t_skip_index_stats SELECT number + 10000, number + 10000, concat('w', toString(number % 10)) FROM numbers(10000);
OPTIMIZE TABLE t_skip_index_stats FINAL;

-- A merge that can remove rows calculates the text index again from the merged rows, through temporary segments.
CREATE TABLE t_skip_index_stats_replacing
(
    k UInt64,
    s String,
    INDEX s_text s TYPE text(tokenizer = 'splitByNonAlpha')
)
ENGINE = ReplacingMergeTree ORDER BY k;

INSERT INTO t_skip_index_stats_replacing SELECT number, concat('w', toString(number % 10)) FROM numbers(10000);
INSERT INTO t_skip_index_stats_replacing SELECT number, concat('x', toString(number % 10)) FROM numbers(10000);
OPTIMIZE TABLE t_skip_index_stats_replacing FINAL;

SYSTEM FLUSH LOGS part_log;

SELECT table, event_type, index, s.mode, s.rows, s.bytes > 0, s.temporary_bytes > 0
FROM system.part_log
ARRAY JOIN
    mapKeys(data_skipping_indices_stats) AS index,
    mapValues(data_skipping_indices_stats) AS s
WHERE database = currentDatabase()
    AND table IN ('t_skip_index_stats', 't_skip_index_stats_replacing')
    AND event_type IN ('NewPart', 'MergeParts')
    AND length(merged_from) != 1
    AND index IN ('v_minmax', 's_text')
ORDER BY table, event_type, index, s.rows;

-- Both places where a skip index is applied, before the read and at read time.
SELECT sum(k) FROM t_skip_index_stats WHERE v >= 19000
SETTINGS use_skip_indexes = 1, use_skip_indexes_on_data_read = 0, use_query_condition_cache = 0, enable_parallel_replicas = 0, log_comment = '06134_before_read'
FORMAT Null;

SELECT sum(k) FROM t_skip_index_stats WHERE v >= 19000
SETTINGS use_skip_indexes = 1, use_skip_indexes_on_data_read = 1, use_query_condition_cache = 0, enable_parallel_replicas = 0, log_comment = '06134_at_read'
FORMAT Null;

SYSTEM FLUSH LOGS query_log;

SELECT log_comment, replaceOne(index, currentDatabase() || '.', ''), s.parts, s.granules_after < s.granules_before, s.granules_after > 0
FROM system.query_log
ARRAY JOIN
    mapKeys(data_skipping_indices_stats) AS index,
    mapValues(data_skipping_indices_stats) AS s
WHERE current_database = currentDatabase()
    AND type = 'QueryFinish'
    AND is_initial_query
    AND log_comment IN ('06134_before_read', '06134_at_read')
ORDER BY log_comment, index;

DROP TABLE t_skip_index_stats;
DROP TABLE t_skip_index_stats_replacing;
