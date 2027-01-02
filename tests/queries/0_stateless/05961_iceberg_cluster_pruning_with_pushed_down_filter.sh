#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: Iceberg needs Avro.

# The initiator of `icebergLocalCluster` must prune data files with a filter that the query plan pushes down
# to the read: a filter of an outer query, or a filter above a JOIN.
# The header of the read has the column names of the replicas (`__table1.bid`). The initiator names the same
# column `__table2.bid` when the table is not the first one in the query, and the filter was then ignored.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

TABLE_PATH="${USER_FILES_PATH}/${CLICKHOUSE_TEST_UNIQUE_NAME}/"
ICE="icebergLocalCluster('test_cluster_two_shards_localhost', '${TABLE_PATH}', 'Parquet')"

# Four data files. `bid >= 3` keeps two of them, `d >= '2024-01-03'` keeps one.
${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 --query "
    CREATE TABLE foo (d Date, symbol String, bid Int32) ENGINE = IcebergLocal('${TABLE_PATH}', 'Parquet');
    INSERT INTO foo SELECT '2024-01-01', 'AAPL', 1;
    INSERT INTO foo SELECT '2024-01-02', 'AAPL', 2;
    INSERT INTO foo SELECT '2024-01-03', 'AAPL', 3;
    INSERT INTO foo SELECT '2024-01-01', 'AAPL', 4;
    CREATE TABLE bar (symbol String) ENGINE = Memory;
    INSERT INTO bar SELECT arrayJoin(['AAPL', 'MSFT']);"

# The query condition cache would skip the files an earlier query found to have no match.
run()
{
    echo "$1: $(${CLICKHOUSE_CLIENT} --query_id="${CLICKHOUSE_TEST_UNIQUE_NAME}_$1" --use_query_condition_cache=0 --query "$2")"
}

JOIN="LEFT JOIN bar ON foo.symbol = bar.symbol WHERE foo.bid >= 3"
run join "SELECT count() FROM ${ICE} AS foo ${JOIN}"
run join_in_subquery "SELECT count() FROM (SELECT * FROM ${ICE} AS foo ${JOIN})"
run join_in_subquery_and_outer_filter "SELECT count() FROM (SELECT * FROM ${ICE} AS foo ${JOIN}) WHERE d >= '2024-01-03'"
run join_right_side "SELECT count() FROM bar INNER JOIN ${ICE} AS foo ON foo.symbol = bar.symbol WHERE foo.bid >= 3"
run outer_filter "SELECT count() FROM (SELECT * FROM ${ICE}) WHERE bid >= 3"
# The filter of the outer query keeps every file. It must not replace the filter of the subquery.
run inner_and_outer_filter "SELECT count() FROM (SELECT * FROM ${ICE} WHERE bid >= 3) WHERE d >= '2024-01-01'"

echo "--- data files opened across the cluster"
# The secondary queries of the cluster run in the default database; the query id prefix scopes them to this test.
${CLICKHOUSE_CLIENT} --query "SYSTEM FLUSH LOGS query_log"
${CLICKHOUSE_CLIENT} --query "
    SELECT replaceOne(initial_query_id, '${CLICKHOUSE_TEST_UNIQUE_NAME}_', '') AS name, sum(ProfileEvents['EngineFileLikeReadFiles'])
    FROM system.query_log
    WHERE (current_database = currentDatabase() OR NOT is_initial_query) AND event_date >= yesterday() AND type = 'QueryFinish'
        AND initial_query_id LIKE '${CLICKHOUSE_TEST_UNIQUE_NAME}\_%'
    GROUP BY name ORDER BY name"

${CLICKHOUSE_CLIENT} --query "DROP TABLE foo; DROP TABLE bar"
rm -rf "${TABLE_PATH}"
