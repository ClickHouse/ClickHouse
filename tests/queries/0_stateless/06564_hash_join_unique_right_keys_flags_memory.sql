-- A `RIGHT` or `FULL` join with unique right keys keeps a used flag per right row. Almost all keys are `NULL` here, so a flag per hash
-- table cell takes much less memory. Under the lower threshold only those flags fit, and the join scans the hash table without a spill.
SET join_algorithm = 'hash,grace_hash', hash_join_layout = 'serial', max_block_size = 16384, enable_hash_join_row_store = 0,
    query_plan_join_swap_table = 0, query_plan_convert_outer_join_to_inner_join = 0, max_bytes_ratio_before_external_join = 0;

SELECT 'flag per cell', count(), sum(l.a), sum(r.a), sum(r.b)
FROM (SELECT toNullable(toUInt8(number % 256)) AS a, toNullable(toUInt8(number % 251)) AS b FROM numbers(1000)) AS l
FULL JOIN (SELECT if(number % 1000 != 0, NULL, toUInt8(number % 256)) AS a, toNullable(toUInt8(number % 251)) AS b FROM numbers(1000000)) AS r
ON l.a = r.a AND l.b = r.b
SETTINGS max_bytes_before_external_join = 3600000, log_comment = 'flags_cell';

SELECT 'flag per row', count(), sum(l.a), sum(r.a), sum(r.b)
FROM (SELECT toNullable(toUInt8(number % 256)) AS a, toNullable(toUInt8(number % 251)) AS b FROM numbers(1000)) AS l
FULL JOIN (SELECT if(number % 1000 != 0, NULL, toUInt8(number % 256)) AS a, toNullable(toUInt8(number % 251)) AS b FROM numbers(1000000)) AS r
ON l.a = r.a AND l.b = r.b
SETTINGS max_bytes_before_external_join = 8000000, log_comment = 'flags_row';

SYSTEM FLUSH LOGS query_log;
SELECT log_comment, ProfileEvents['JoinNonJoinedHashTableScans'] AS hash_table_scans, ProfileEvents['JoinSpillingHashJoinSwitchedToGraceJoin'] AS switched
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND startsWith(log_comment, 'flags_')
ORDER BY log_comment;
