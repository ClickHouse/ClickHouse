#!/usr/bin/env bash
# Tags: no-object-storage, no-replicated-database, no-shared-merge-tree, no-random-merge-tree-settings
# no-shared-merge-tree: custom disk
# no-random-merge-tree-settings: the nodes are given the granularity of the table explicitly

# `mergeTreePartsCluster` reads a table of the initiator on the nodes of a cluster through `mergeTreeParts`:
# the nodes get their share of the parts in the text of the query and need neither the table nor its metadata.
# Here the nodes are the server itself, three times, and the results are compared with the table.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DISK_ROOT="${CLICKHOUSE_DISKS_FILES}/mtpc_${CLICKHOUSE_DATABASE}"
CLUSTER="test_cluster_one_shard_three_replicas_localhost"

# Two wide parts and a compact one.
${CLICKHOUSE_CLIENT} --query "
    DROP TABLE IF EXISTS mtpc SYNC;
    CREATE TABLE mtpc (k UInt64, s String, v UInt32) ENGINE = MergeTree ORDER BY k
    SETTINGS disk = disk(type = local, path = '${DISK_ROOT}/'), index_granularity = 64, min_bytes_for_wide_part = 100000;
    SYSTEM STOP MERGES mtpc;
    INSERT INTO mtpc SELECT number, toString(number % 1000), number % 7 FROM numbers(50000);
    INSERT INTO mtpc SELECT number, toString(number % 1000), number % 7 FROM numbers(50000, 50000);
    INSERT INTO mtpc SELECT number, toString(number % 1000), number % 7 FROM numbers(100000, 100);"

function compare()
{
    local from_table from_nodes
    from_table=$(${CLICKHOUSE_CLIENT} --query "SELECT $1 FROM mtpc $2")
    from_nodes=$(${CLICKHOUSE_CLIENT} --query "SELECT $1 FROM mergeTreePartsCluster(${CLUSTER}, ${CLICKHOUSE_DATABASE}, mtpc) $2")
    if [[ "${from_table}" == "${from_nodes}" ]]
    then
        echo "OK: $(echo "${from_nodes}" | wc -l) rows"
    else
        echo "FAIL: $1 $2"
        echo "table: ${from_table}"
        echo "nodes: ${from_nodes}"
    fi
}

echo "-- the parts of the table"
${CLICKHOUSE_CLIENT} --query "SELECT part_type, count() FROM system.parts WHERE database = currentDatabase() AND table = 'mtpc' AND active GROUP BY part_type ORDER BY part_type"

echo "-- an aggregation without keys"
compare "count(), sum(k), uniqExact(s), sum(v)" ""
echo "-- a filter by the primary key"
compare "count(), sum(k), min(k), max(k)" "WHERE k BETWEEN 12345 AND 67890"
echo "-- a filter by another column"
compare "count(), sum(k)" "WHERE v = 3 AND s LIKE '%7'"
echo "-- GROUP BY"
compare "v, count(), sum(k), uniqExact(s)" "GROUP BY v ORDER BY v"
echo "-- rows, ORDER BY and LIMIT"
compare "k, s, v" "WHERE k % 1000 = 999 ORDER BY k DESC LIMIT 20"
echo "-- nothing to read"
compare "count(), sum(k)" "WHERE k > 1000000"

echo "-- every node reads a share: three queries with different parts"
QUERY_ID="${CLICKHOUSE_DATABASE}_shares"
${CLICKHOUSE_CLIENT} --query_id "${QUERY_ID}" --query "SELECT sum(k) FROM mergeTreePartsCluster(${CLUSTER}, ${CLICKHOUSE_DATABASE}, mtpc)"
${CLICKHOUSE_CLIENT} --query "
    SYSTEM FLUSH LOGS query_log;
    SELECT count(), uniqExact(query), sum(read_rows)
    FROM system.query_log
    WHERE event_date >= yesterday() AND type = 'QueryFinish' AND initial_query_id = '${QUERY_ID}' AND NOT is_initial_query
        AND query LIKE '%mergeTreeParts(%'"

${CLICKHOUSE_CLIENT} --query "DROP TABLE mtpc SYNC"
