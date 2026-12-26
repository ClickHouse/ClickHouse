-- One key of 16 bits is already aggregated in a lookup table, of 65536 cells, with the key as it is. Its values are
-- not packed for a table of 256 cells (see `use_block_hints_for_aggregation_key_ranges`): that is one more pass over
-- the keys, which makes some aggregate functions a little faster and others slower by up to a quarter.
-- A wider key gets a lookup table in place of a hash table, and two keys of 8 bits get one packed key in place of
-- two bytes put together for every row, so these are packed.

SET max_threads = 1, max_block_size = 8192;
SET use_block_hints_for_aggregation_key_ranges = 1;

SELECT k, sum(x), groupArraySorted(3)(x) FROM (SELECT toUInt16(number % 4) AS k, number AS x FROM numbers(100000))
GROUP BY k ORDER BY k
SETTINGS log_comment = '06188_one_16_bit_key_two_functions';

SELECT k, sum(x) FROM (SELECT toUInt16(number % 4) AS k, number AS x FROM numbers(100000))
GROUP BY k ORDER BY k
SETTINGS log_comment = '06188_one_16_bit_key';

SELECT k, sum(x) FROM (SELECT toUInt32(number % 4) AS k, number AS x FROM numbers(100000))
GROUP BY k ORDER BY k
SETTINGS log_comment = '06188_one_32_bit_key';

SELECT a, b, sum(x) FROM (SELECT toUInt8(number % 2) AS a, toUInt8(number % 3) AS b, number AS x FROM numbers(100000))
GROUP BY a, b ORDER BY a, b
SETTINGS log_comment = '06188_two_8_bit_keys';

SYSTEM FLUSH LOGS query_log;
SELECT log_comment, ProfileEvents['AggregationBlocksWithNarrowKeys'] > 0
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND event_date >= yesterday()
    AND log_comment IN ('06188_one_16_bit_key_two_functions', '06188_one_16_bit_key', '06188_one_32_bit_key', '06188_two_8_bit_keys')
ORDER BY log_comment;
