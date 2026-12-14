-- An empty block tells nothing about the `GROUP BY` keys, so it does not choose the aggregation method: the lookup
-- table of packed keys (see `use_block_hints_for_aggregation_key_ranges`) starts from the first block with rows.
-- Here `arrayJoin` of empty arrays passes the first block of the source without rows.

SET max_threads = 1, max_block_size = 8192;
SET use_block_hints_for_aggregation_key_ranges = 1;

SELECT k, count(), sum(x)
FROM (SELECT toInt64(2000 + number % 4) AS k, arrayJoin(if(number < 8192, [], [number])) AS x FROM numbers(16384))
GROUP BY k ORDER BY k
SETTINGS log_comment = '06187_empty_first_block';

-- Only empty blocks: no groups, as without the packed keys.
SELECT 'only empty blocks';
SELECT k, count() FROM (SELECT toInt64(2000 + number % 4) AS k, arrayJoin(emptyArrayUInt64()) AS x FROM numbers(16384)) GROUP BY k ORDER BY k;
SELECT k, count() FROM (SELECT toInt64(2000 + number % 4) AS k, arrayJoin(emptyArrayUInt64()) AS x FROM numbers(16384)) GROUP BY k WITH TOTALS ORDER BY k;
SELECT k, count() FROM (SELECT toInt64(2000 + number % 4) AS k, arrayJoin(emptyArrayUInt64()) AS x FROM numbers(16384)) GROUP BY k WITH ROLLUP ORDER BY k;

-- An empty block between the blocks with rows.
SELECT 'empty block in the middle';
SELECT k, count(), sum(x)
FROM (SELECT toInt64(2000 + number % 4) AS k, arrayJoin(if(number >= 8192 AND number < 16384, [], [number])) AS x FROM numbers(24576))
GROUP BY k ORDER BY k;

SYSTEM FLUSH LOGS query_log;
SELECT 'packed keys after an empty first block', ProfileEvents['AggregationBlocksWithNarrowKeys'] > 0
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '06187_empty_first_block' AND event_date >= yesterday();
