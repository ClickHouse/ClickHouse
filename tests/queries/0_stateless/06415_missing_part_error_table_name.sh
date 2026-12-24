#!/usr/bin/env bash
# Tags: zookeeper
# The error about a missing part requested through the interserver endpoint must mention the table.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

ZK_PATH="/clickhouse/tables/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/missing_part_error"

$CLICKHOUSE_CLIENT --query "
    CREATE TABLE missing_part_error (id UInt32)
    ENGINE = ReplicatedMergeTree('${ZK_PATH}', 'r1') ORDER BY id"

${CLICKHOUSE_CURL} -sS -G "${CLICKHOUSE_URL_INTERSERVER}" \
    --data-urlencode "endpoint=DataPartsExchange:${ZK_PATH}/replicas/r1" \
    --data-urlencode "part=all_0_0_0" \
    --data-urlencode "compress=false" \
    | grep -oF "No part all_0_0_0 in table ${CLICKHOUSE_DATABASE}.missing_part_error" \
    | sed "s/${CLICKHOUSE_DATABASE}/default/"

$CLICKHOUSE_CLIENT --query "DROP TABLE missing_part_error SYNC"
