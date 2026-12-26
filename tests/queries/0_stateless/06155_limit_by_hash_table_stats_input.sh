#!/usr/bin/env bash
# The data of `input()` exists only for the query reading it, so a `LIMIT BY` over it keeps no hash table
# statistics: the later inserts of 650e3 groups do not presize for the earlier ones (a repeated query presizes
# from its third run), checked through `AggregationPreallocatedElementsInHashTables`.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

$CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS dst_06155; CREATE TABLE dst_06155 (k UInt64, v UInt64) ENGINE = Null"
for i in 1 2 3; do
    $CLICKHOUSE_LOCAL -q "SELECT number, number FROM numbers(650000) FORMAT TSV" | $CLICKHOUSE_CLIENT \
        --enable_parallel_replicas 0 --collect_hash_table_stats_during_aggregation 1 \
        --max_size_to_preallocate_for_aggregation 1000000000000 \
        --max_bytes_before_external_limit_by 0 --max_bytes_ratio_before_external_limit_by 0 \
        --log_comment "q06155_input_$i" \
        -q "INSERT INTO dst_06155 SELECT k, v FROM input('k UInt64, v UInt64') LIMIT 1 BY k FORMAT TSV"
done
$CLICKHOUSE_CLIENT -q "SYSTEM FLUSH LOGS query_log"
$CLICKHOUSE_CLIENT -q "SELECT log_comment, ProfileEvents['AggregationPreallocatedElementsInHashTables'] FROM system.query_log
    WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment LIKE 'q06155\_input\_%' ORDER BY log_comment"
$CLICKHOUSE_CLIENT -q "DROP TABLE dst_06155"
