-- `TTL GROUP BY` must free the memory of the finished groups during the merge, and not at its end.
-- The state of `histogram` takes several kilobytes in the arena, so the states of all groups together take about 500 MB.

DROP TABLE IF EXISTS t_ttl_group_by_memory;

CREATE TABLE t_ttl_group_by_memory (k UInt64, d DateTime, v UInt64, s AggregateFunction(groupArray, String))
ENGINE = MergeTree ORDER BY k
TTL d + INTERVAL 1 DAY GROUP BY k
SET v = if(length(histogram(250)(v)) > 0, sum(v), 0), s = groupArrayMergeState(s), d = max(d);

INSERT INTO t_ttl_group_by_memory
SELECT intDiv(number, 2), '2020-01-01 00:00:00', number, arrayReduce('groupArrayState', [toString(number)])
FROM numbers(100000);

OPTIMIZE TABLE t_ttl_group_by_memory FINAL;

-- The states are read after the memory of their groups was released by the aggregation.
SELECT count(), countIf(v = k * 4 + 1), countIf(finalizeAggregation(s) = [toString(k * 2), toString(k * 2 + 1)])
FROM t_ttl_group_by_memory;

SYSTEM FLUSH LOGS part_log;

SELECT count() > 0, max(peak_memory_usage) < 200000000 ? 'ok' : 'too much memory: ' || formatReadableSize(max(peak_memory_usage))
FROM system.part_log
WHERE event_date >= yesterday() AND event_time >= now() - 600
    AND database = currentDatabase() AND table = 't_ttl_group_by_memory'
    AND event_type = 'MergeParts';

DROP TABLE t_ttl_group_by_memory;
