#!/usr/bin/env bash
# Tags: replica

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -euo pipefail

db="replicated_view_settings_${CLICKHOUSE_TEST_UNIQUE_NAME}"
zk_path="/clickhouse/databases/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/${db}"

cleanup()
{
    ${CLICKHOUSE_CLIENT} --query "DROP DATABASE IF EXISTS ${db} SYNC" >/dev/null 2>&1 || true
    ${CLICKHOUSE_KEEPER_CLIENT} --query "rmr ${zk_path}" >/dev/null 2>&1 || true
}
trap cleanup EXIT

${CLICKHOUSE_CLIENT} --distributed_ddl_output_mode=none --multiquery --query "
    CREATE DATABASE ${db} ENGINE = Replicated('${zk_path}', '{shard}', '{replica}');
    CREATE TABLE ${db}.src (number UInt64) ENGINE = MergeTree ORDER BY number;
    CREATE MATERIALIZED VIEW ${db}.filtered_mv ENGINE = MergeTree ORDER BY number
        AS SELECT number FROM ${db}.src SETTINGS additional_result_filter = 'number % 2 = 0';

    SELECT position(value, 'additional_result_filter') > 0
    FROM system.zookeeper
    WHERE path = '${zk_path}/log' AND startsWith(name, 'query-') AND position(value, 'filtered_mv') > 0;

    INSERT INTO ${db}.src SELECT number FROM numbers(6);
    SELECT arraySort(groupArray(number)) FROM ${db}.filtered_mv;
"
