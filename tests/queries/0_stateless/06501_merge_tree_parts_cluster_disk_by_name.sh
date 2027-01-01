#!/usr/bin/env bash
# Tags: no-fasttest, no-object-storage, no-replicated-database, no-shared-merge-tree, no-random-merge-tree-settings
# no-fasttest: an S3 disk
# no-shared-merge-tree: a table on a disk that is given by its name
# no-random-merge-tree-settings: the nodes are given the granularity of the table explicitly

# `mergeTreePartsCluster` over a table that is defined with the name of a disk, `SETTINGS disk = 'name'`: the nodes
# have a disk with this name in their configuration, and they get `disk('name')` instead of a description, so they
# create no disk for the query. Here the nodes are the server itself, three times.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

CLUSTER="test_cluster_one_shard_three_replicas_localhost"

${CLICKHOUSE_CLIENT} --query "
    DROP TABLE IF EXISTS mtpc_by_name SYNC;
    CREATE TABLE mtpc_by_name (k UInt64, s String, v UInt32) ENGINE = MergeTree ORDER BY k
    SETTINGS disk = 's3_plain_rewritable', index_granularity = 64, min_bytes_for_wide_part = 100000;
    SYSTEM STOP MERGES mtpc_by_name;
    INSERT INTO mtpc_by_name SELECT number, toString(number % 1000), number % 7 FROM numbers(50000);
    INSERT INTO mtpc_by_name SELECT number, toString(number % 1000), number % 7 FROM numbers(50000, 50000);
    INSERT INTO mtpc_by_name SELECT number, toString(number % 1000), number % 7 FROM numbers(100000, 100);"

function compare()
{
    local from_table from_nodes
    from_table=$(${CLICKHOUSE_CLIENT} --query "SELECT $1 FROM mtpc_by_name $2")
    from_nodes=$(${CLICKHOUSE_CLIENT} --query "SELECT $1 FROM mergeTreePartsCluster(${CLUSTER}, ${CLICKHOUSE_DATABASE}, mtpc_by_name) $2")
    if [[ "${from_table}" == "${from_nodes}" ]]
    then
        echo "OK: $(echo "${from_nodes}" | wc -l) rows"
    else
        echo "FAIL: $1 $2"
        echo "table: ${from_table}"
        echo "nodes: ${from_nodes}"
    fi
}

echo "-- an aggregation without keys"
compare "count(), sum(k), uniqExact(s), sum(v)" ""
echo "-- a filter by the primary key"
compare "count(), sum(k), min(k), max(k)" "WHERE k BETWEEN 12345 AND 67890"
echo "-- GROUP BY"
compare "v, count(), sum(k), uniqExact(s)" "GROUP BY v ORDER BY v"

echo "-- the nodes get the disk by its name"
QUERY_ID="${CLICKHOUSE_DATABASE}_by_name"
${CLICKHOUSE_CLIENT} --query_id "${QUERY_ID}" --query "SELECT sum(k) FROM mergeTreePartsCluster(${CLUSTER}, ${CLICKHOUSE_DATABASE}, mtpc_by_name)"
${CLICKHOUSE_CLIENT} --query "
    SYSTEM FLUSH LOGS query_log;
    SELECT count(), countIf(query LIKE '%disk(\\'[HIDDEN]\\'), table_settings(%'), sum(ProfileEvents['S3Clients'])
    FROM system.query_log
    WHERE event_date >= yesterday() AND type = 'QueryFinish' AND initial_query_id = '${QUERY_ID}' AND NOT is_initial_query
        AND query LIKE '%mergeTreeParts(%'"

${CLICKHOUSE_CLIENT} --query "DROP TABLE mtpc_by_name SYNC"
