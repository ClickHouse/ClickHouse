#!/usr/bin/env bash

# `SELECT count()` from a view over a table function plans the table function like a read of the view's columns does:
# with parallel replicas, through its cluster variant.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

$CLICKHOUSE_CLIENT -q "CREATE VIEW v_url AS SELECT * FROM url('http://127.0.0.1:${CLICKHOUSE_PORT_HTTP}/?query=SELECT+1', 'TSV', 'a UInt64, b String')"

settings="automatic_parallel_replicas_mode = 0, enable_parallel_replicas = 1, max_parallel_replicas = 3, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost', parallel_replicas_for_cluster_engines = 1"

for query in "SELECT count() FROM v_url" "SELECT a FROM v_url"; do
    $CLICKHOUSE_CLIENT -q "EXPLAIN $query SETTINGS $settings" | grep -c 'ReadFromCluster'
done

$CLICKHOUSE_CLIENT -q "DROP VIEW v_url"
