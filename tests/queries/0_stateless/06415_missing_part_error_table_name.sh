#!/usr/bin/env bash
# Tags: zookeeper, no-shared-merge-tree
# The error about a missing part requested through the interserver endpoint must mention the table.
# no-shared-merge-tree: `SharedMergeTree` does not serve parts through the `DataPartsExchange` interserver endpoint.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -eo pipefail

$CLICKHOUSE_CLIENT --query "
    CREATE TABLE missing_part_error (id UInt32)
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/missing_part_error', 'r1') ORDER BY id"
trap '$CLICKHOUSE_CLIENT --query "DROP TABLE missing_part_error SYNC"' EXIT

endpoint=$($CLICKHOUSE_CLIENT --query "
    SELECT concat(if(value = '1', concat(zookeeper_name, ':'), ''), replica_path)
    FROM system.replicas CROSS JOIN system.replicated_merge_tree_settings
    WHERE database = currentDatabase() AND table = 'missing_part_error'
      AND name = 'enable_the_endpoint_id_with_zookeeper_name_prefix'")

${CLICKHOUSE_CURL} -sS -G "${CLICKHOUSE_URL_INTERSERVER}" \
    --data-urlencode "endpoint=DataPartsExchange:${endpoint}" \
    --data-urlencode "part=all_0_0_0" \
    --data-urlencode "compress=false" \
    | grep -oF "No part all_0_0_0 in table ${CLICKHOUSE_DATABASE}.missing_part_error" \
    | sed "s/${CLICKHOUSE_DATABASE}/default/"
