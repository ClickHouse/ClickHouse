#!/usr/bin/env bash
# Tags: no-random-settings, no-random-merge-tree-settings
# With `exact_rows_before_limit = 1` an unordered `LIMIT` reads all its input, so it cannot be copied into the
# shard plans of a plan-level distributed read. Such a query keeps the classic path, where each shard applies
# a preliminary limit and still reports the exact number of rows before the limit. Otherwise every row of every
# shard would be sent to the initiator.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

SETTINGS="enable_parallel_replicas = 0, serialize_query_plan = 1, prefer_localhost_replica = 0, query_plan_optimize_distributed_lazy_materialization = 1, exact_rows_before_limit = 1, max_network_bytes = 30000"

$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS exact_rbl_dist;
    DROP TABLE IF EXISTS exact_rbl;
    CREATE TABLE exact_rbl (x UInt64, payload String) ENGINE = MergeTree ORDER BY tuple();
    CREATE TABLE exact_rbl_dist AS exact_rbl ENGINE = Distributed(test_cluster_two_shards, currentDatabase(), exact_rbl);
    INSERT INTO exact_rbl SELECT number, repeat('a', 1024) FROM numbers(1000);
"

echo '-- shard plans limit'
$CLICKHOUSE_CLIENT -q "
    SELECT count() FROM (EXPLAIN distributed = 1 SELECT payload FROM exact_rbl_dist LIMIT 5 SETTINGS $SETTINGS)
    WHERE explain LIKE '%Limit%'"

echo '-- network budget, result and rows before limit'
for query in "SELECT payload FROM exact_rbl_dist LIMIT 5" "SELECT payload FROM exact_rbl_dist LIMIT 5 OFFSET 2"
do
    $CLICKHOUSE_CLIENT -q "$query SETTINGS $SETTINGS FORMAT JSON" \
        | python3 -c 'import json, sys; r = json.load(sys.stdin); print(r["rows"], sum(len(row["payload"]) for row in r["data"]), r["rows_before_limit_at_least"])'
done

$CLICKHOUSE_CLIENT -q "
    DROP TABLE exact_rbl_dist;
    DROP TABLE exact_rbl;
"
