#!/usr/bin/env bash
# Tags: zookeeper

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A `Replicated` database rejects explicit `zookeeper_path` and `replica_name` of `ReplicatedMergeTree` in a full-definition
# ATTACH, like CREATE. RESTORE keeps the arguments stored in the backup.
db="${CLICKHOUSE_DATABASE}_replicated"
trap '${CLICKHOUSE_CLIENT} -q "DROP DATABASE IF EXISTS ${db}; DROP TABLE IF EXISTS src SYNC"' EXIT
${CLICKHOUSE_CLIENT} -q "
CREATE DATABASE ${db} ENGINE = Replicated('/clickhouse/databases/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/${db}', '{shard}', '{replica}')"

client=(${CLICKHOUSE_CLIENT} --send_logs_level=error --distributed_ddl_output_mode=none
    --database_replicated_allow_replicated_engine_arguments=0 --database_replicated_allow_explicit_uuid=1)
"${client[@]}" -q "
ATTACH TABLE ${db}.attached UUID '$(${CLICKHOUSE_CLIENT} -q "SELECT generateUUIDv4()")' (x UInt32)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/attached/{shard}', '{replica}') ORDER BY x" 2>&1 \
    | grep -o -m1 "It's not allowed to specify explicit zookeeper_path"

${CLICKHOUSE_CLIENT} --send_logs_level=error --database_replicated_allow_replicated_engine_arguments=1 -m -q "
CREATE TABLE src (x UInt32) ENGINE = ReplicatedMergeTree('/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/src/{shard}', '{replica}') ORDER BY x;
BACKUP TABLE src TO Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}') FORMAT Null;
DROP TABLE src SYNC;
"
"${client[@]}" -q "
RESTORE TABLE src AS ${db}.restored FROM Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}') FORMAT Null"

${CLICKHOUSE_CLIENT} -q "
SELECT name, position(engine_full, '/src/{shard}') > 0 FROM system.tables WHERE database = '${db}' ORDER BY name"
