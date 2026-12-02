#!/usr/bin/env bash
# Tags: zookeeper

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A parallel `INSERT ... SELECT` from `urlCluster` must send the nodes the `http_method` that the initiator evaluated,
# not its expression. The nodes get the default of the initiator-only `parallel_replicas_for_object_storage_tables`,
# so there the expression below gives `PUT`, which reads with GET.
# The inner queries go to this server's HTTP interface, which logs the method in `system.query_log.http_method`.
# `http_make_head_request=0`: no HEAD pre-request, which the HTTP interface would log as well.

TAG_DIST="${CLICKHOUSE_DATABASE}_dist"
TAG_REPL="${CLICKHOUSE_DATABASE}_repl"
TAG_URL="${CLICKHOUSE_DATABASE}_url"
METHOD="http_method = if(getSetting('parallel_replicas_for_object_storage_tables'), 'PUT', 'POST')"
INSERT_SETTINGS="parallel_distributed_insert_select = 2, parallel_replicas_for_object_storage_tables = 0"

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE t (x UInt8) ENGINE = MergeTree ORDER BY x;
    CREATE TABLE t_dist AS t ENGINE = Distributed(test_shard_localhost, currentDatabase(), t);
    CREATE TABLE t_repl (x UInt8) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_repl', 'r1') ORDER BY x"

# Into a `Distributed` table, then into a replicated one, then the same from `url` turned into `urlCluster`.
$CLICKHOUSE_CLIENT --http_make_head_request=0 -q "
    INSERT INTO t_dist SELECT * FROM urlCluster('test_shard_localhost', '${CLICKHOUSE_URL}&query=SELECT+1&log_comment=${TAG_DIST}', 'TSV', 'x UInt8', ${METHOD})
    SETTINGS ${INSERT_SETTINGS};
    INSERT INTO t_repl SELECT * FROM urlCluster('test_shard_localhost', '${CLICKHOUSE_URL}&query=SELECT+2&log_comment=${TAG_REPL}', 'TSV', 'x UInt8', ${METHOD})
    SETTINGS ${INSERT_SETTINGS};
    INSERT INTO t_repl SELECT * FROM url('${CLICKHOUSE_URL}&query=SELECT+3&log_comment=${TAG_URL}', 'TSV', 'x UInt8', ${METHOD})
    SETTINGS ${INSERT_SETTINGS}, enable_parallel_replicas = 1, max_parallel_replicas = 3,
        cluster_for_parallel_replicas = 'test_shard_localhost', parallel_replicas_for_cluster_engines = 1"

$CLICKHOUSE_CLIENT -q "
    SELECT * FROM t;
    SELECT * FROM t_repl ORDER BY x;
    SYSTEM FLUSH LOGS query_log;
    SELECT replaceOne(log_comment, '${CLICKHOUSE_DATABASE}_', ''), arraySort(groupUniqArray(http_method))
    FROM system.query_log
    WHERE event_date >= yesterday()
      AND type = 'QueryFinish'
      AND current_database = currentDatabase()
      AND log_comment IN ('${TAG_DIST}', '${TAG_REPL}', '${TAG_URL}')
    GROUP BY log_comment
    ORDER BY log_comment;
    DROP TABLE t_dist;
    DROP TABLE t;
    DROP TABLE t_repl"
