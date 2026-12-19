#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: IcebergLocal needs the Avro and Parquet formats, which the fasttest build omits.

# The initiator of a query with a cluster table function sets `cluster_table_function_pushed_down_filter`
# for the replicas "to the serialized filter on the table, so that the replicas drop the rows that do
# not pass it before sending them" (docs/reference/settings/session-settings/cluster-table.mdx).
# Only the part of the WHERE that a replica can rebuild on its own goes into that filter
# (src/Storages/IStorageCluster.cpp, isSerializableFilterNode); the rest stays on the initiator.
#
# Two things are checked for every shape below.
#  * The answer does not change: the same data is also read without the cluster function, and both
#    reads print count() and sum(id).
#  * What the replicas sent is visible: `result_rows` of the secondary queries is the number of rows
#    that reached the initiator. A conjunct that travels makes that number drop to the rows it
#    passes; a conjunct that stays behind leaves them in. So a filter that loses a part it should
#    have kept, or that is dropped as a whole, changes the printed number even though the answer
#    stays right.
#
# Every conjunct below rejects rows, the non-serializable one too: 300 of the 1000 rows get a `ts`
# in 2099, so `t.ts < today()` keeps 700. The rows the replicas send and the rows of the answer are
# therefore different numbers for the two shapes that carry that conjunct, and the printed pair says
# which side applied it: 500 sent against 300 answered means the replicas applied `t.id % 2 = 0`
# and not `t.ts < today()`. Were `t.ts < today()` to travel as well, the replicas would send 300.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

TABLE="t_${CLICKHOUSE_DATABASE}"
TABLE_PATH="${USER_FILES_PATH}/${TABLE}/"
# One prefix per invocation, so the query_log aggregation below cannot pick up the rows of an
# earlier run of this test in the same database.
RUN=$(${CLICKHOUSE_CLIENT} --query "SELECT replaceAll(toString(generateUUIDv4()), '-', '')")
PREFIX="${CLICKHOUSE_TEST_UNIQUE_NAME}_${RUN}_"
CF="icebergLocalCluster('test_cluster_two_shards_localhost', '${TABLE_PATH}', 'Parquet')"
# The join keeps the aggregation on the initiator, so the replicas run a plain filtered read.
U="(SELECT number AS n FROM numbers(1000)) AS u"

${CLICKHOUSE_CLIENT} --query "DROP TABLE IF EXISTS ${TABLE}"
rm -rf "${TABLE_PATH}"
${CLICKHOUSE_CLIENT} --query "CREATE TABLE ${TABLE} (id Int64, tag String, ts DateTime) ENGINE = IcebergLocal('${TABLE_PATH}', 'Parquet')"
${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 --max_insert_threads=1 --query "
    INSERT INTO ${TABLE}
    SELECT number, toString(number % 5), toDateTime(if(number % 10 < 3, '2099-01-01', '2024-01-01'))
    FROM numbers(1000)"

shape() { # $1 = name, $2 = query on the cluster function, $3 = the same filter read locally
    echo "$1"
    ${CLICKHOUSE_CLIENT} --query_id "${PREFIX}$1" --query "$2"
    ${CLICKHOUSE_CLIENT} --query "$3"
}

# `t.id % 2 = 0` is rebuildable, `t.ts < today()` is not: the replicas get the first one only and
# send the 500 even rows, not all 1000 and not the 300 of the answer.
shape partially_serializable \
    "SELECT count(), sum(t.id) FROM ${CF} AS t, ${U} WHERE t.id = u.n AND t.id % 2 = 0 AND t.ts < today()" \
    "SELECT count(), sum(id) FROM ${TABLE} WHERE id % 2 = 0 AND ts < today()"

# Nothing in this WHERE can be rebuilt by a replica, so no filter is sent at all and all 1000 rows
# travel; the initiator alone drops the 300 rows that `t.ts < today()` rejects.
shape nothing_serializable \
    "SELECT count(), sum(t.id) FROM ${CF} AS t, ${U} WHERE t.id = u.n AND t.ts < today()" \
    "SELECT count(), sum(id) FROM ${TABLE} WHERE ts < today()"

# A set written as a tuple of literals travels with the filter, so the replicas send the 400 rows
# that pass it. The set that the subquery fills passes every row of the table, so this shape says
# nothing about whether such a set travels too.
shape set_from_tuple \
    "SELECT count(), sum(t.id) FROM ${CF} AS t, ${U} WHERE t.id = u.n AND t.tag IN ('1', '3') AND t.id IN (SELECT number FROM numbers(1000))" \
    "SELECT count(), sum(id) FROM ${TABLE} WHERE tag IN ('1', '3') AND id IN (SELECT number FROM numbers(1000))"

# Rows that the replicas of each shape sent to the initiator, and whether every one of them was
# given a filter. Summed over the secondary queries, so the number does not depend on how many
# replicas got work.
echo "rows_the_replicas_sent"
${CLICKHOUSE_CLIENT} --query "SYSTEM FLUSH LOGS query_log"
${CLICKHOUSE_CLIENT} --query "
    SELECT
        replaceOne(initial_query_id, '${PREFIX}', '') AS shape,
        sum(result_rows) AS rows_sent,
        countIf(Settings['cluster_table_function_pushed_down_filter'] != '') = count() AS every_replica_got_a_filter
    FROM system.query_log
    WHERE type = 'QueryFinish' AND is_initial_query = 0
        AND startsWith(initial_query_id, '${PREFIX}')
        AND initial_query_id IN (
            SELECT query_id FROM system.query_log
            WHERE current_database = currentDatabase() AND is_initial_query
                AND startsWith(query_id, '${PREFIX}'))
    GROUP BY shape
    ORDER BY shape"

${CLICKHOUSE_CLIENT} --query "DROP TABLE IF EXISTS ${TABLE}"
rm -rf "${TABLE_PATH}"
