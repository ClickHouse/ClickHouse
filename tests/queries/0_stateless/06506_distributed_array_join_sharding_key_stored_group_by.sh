#!/usr/bin/env bash
# GROUP BY must merge the groups of the shards when a sharding key stored by an old server has arrayJoin

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

WORKING_DIR="${CLICKHOUSE_TMP:?}/${CLICKHOUSE_TEST_UNIQUE_NAME:?}"
rm -rf "${WORKING_DIR}"
mkdir -p "${WORKING_DIR}"

cat > "${WORKING_DIR}/config.xml" <<'XML'
<clickhouse>
    <remote_servers>
        <two_shards>
            <shard><replica><host>127.0.0.1</host><port>9000</port></replica></shard>
            <shard><replica><host>127.0.0.2</host><port>9000</port></replica></shard>
        </two_shards>
    </remote_servers>
</clickhouse>
XML

# the alias stays in the key as written only without the normalization of function names
LOCAL="${CLICKHOUSE_LOCAL} --path ${WORKING_DIR} --config-file ${WORKING_DIR}/config.xml --normalize_function_names 0"

$LOCAL -q "
CREATE DATABASE db;
CREATE TABLE db.d (k UInt32, arr Array(UInt32)) ENGINE = Distributed('two_shards', 'db', 'dst', k);
"

merges_groups()
{
    $LOCAL -q "
        SELECT '$1', countIf(explain LIKE '%MergingAggregated%')
        FROM (EXPLAIN SELECT $2, count() FROM db.d GROUP BY $2)
        SETTINGS optimize_skip_unused_shards = 1, optimize_distributed_group_by_sharding_key = 1,
            allow_nondeterministic_optimize_skip_unused_shards = 1"
}

merges_groups 'k' 'k'

sed -i "s/, k)\$/, arrayJoin(arr))/" "${WORKING_DIR}/metadata/db/d.sql"
merges_groups 'arrayJoin(arr)' 'arr'

sed -i "s/, arrayJoin(arr))\$/, unnest(arr))/" "${WORKING_DIR}/metadata/db/d.sql"
merges_groups 'unnest(arr)' 'arr'

rm -rf "${WORKING_DIR}"
