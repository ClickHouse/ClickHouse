#!/usr/bin/env bash

# A constant `body(...)` of `urlCluster` is evaluated on the initiator, and the workers send that value rather than
# evaluating the expression themselves. `randConstant` has a different value in every query, so if the workers
# evaluated it, the requests of different workers would carry different bodies. The distributed `INSERT ... SELECT`
# sends the original query to the workers, so it is the case where they could evaluate it.
# The server's own HTTP interface is used as the endpoint: it executes the body as a query, which shows in `query_log`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

LOG_COMMENT="${CLICKHOUSE_DATABASE}_body"
URL="http://${CLICKHOUSE_HOST}:${CLICKHOUSE_PORT_HTTP}/?database=${CLICKHOUSE_DATABASE}&log_comment=${LOG_COMMENT}&param_a={1..16}"

$CLICKHOUSE_CLIENT --query "
    CREATE TABLE t (x UInt64) ENGINE = MergeTree ORDER BY x;
    CREATE TABLE dist AS t ENGINE = Distributed(test_cluster_two_shards_localhost, currentDatabase(), t, rand());
"

$CLICKHOUSE_CLIENT --query "
    INSERT INTO dist
    SELECT * FROM urlCluster('test_cluster_two_shards_localhost', '${URL}', 'TSV', 'x UInt64',
        body(concat('SELECT ', toString(randConstant()))))
    SETTINGS parallel_distributed_insert_select = 1
"

$CLICKHOUSE_CLIENT --query "
    SYSTEM FLUSH LOGS query_log;
    SELECT count(), uniqExact(query) FROM system.query_log
    WHERE event_date >= yesterday() AND current_database = currentDatabase() AND log_comment = '${LOG_COMMENT}' AND type = 'QueryFinish';
"

$CLICKHOUSE_CLIENT --query "
    DROP TABLE dist;
    DROP TABLE t;
"
