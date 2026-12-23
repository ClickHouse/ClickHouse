#!/usr/bin/env bash

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

db="${CLICKHOUSE_DATABASE}_detached"
other="${CLICKHOUSE_DATABASE}_other"

${CLICKHOUSE_CLIENT} -q "
DROP DATABASE IF EXISTS ${db} SYNC;
DROP DATABASE IF EXISTS ${other} SYNC;
CREATE DATABASE ${db} ENGINE = Atomic;
CREATE TABLE ${db}.t (x UInt8) ENGINE = MergeTree ORDER BY x;
INSERT INTO ${db}.t VALUES (42);
CREATE DATABASE ${other} ENGINE = Atomic;
"
db_uuid=$(${CLICKHOUSE_CLIENT} -q "SELECT uuid FROM system.databases WHERE name = '${db}'")
other_uuid=$(${CLICKHOUSE_CLIENT} -q "SELECT uuid FROM system.databases WHERE name = '${other}'")
new_uuid=$(${CLICKHOUSE_CLIENT} -q "SELECT generateUUIDv4()")

${CLICKHOUSE_CLIENT} -q "DETACH DATABASE ${db}"

echo "-- an unused UUID"
${CLICKHOUSE_CLIENT} -q "ATTACH DATABASE ${db} UUID '${new_uuid}' ENGINE = Atomic" 2>&1 | grep -o -m1 'INCORRECT_QUERY'
echo "-- the UUID of another database"
${CLICKHOUSE_CLIENT} -q "ATTACH DATABASE ${db} UUID '${other_uuid}' ENGINE = Atomic" 2>&1 | grep -o -m1 'INCORRECT_QUERY'
${CLICKHOUSE_CLIENT} -q "SELECT count() FROM system.databases WHERE name = '${other}' AND uuid = '${other_uuid}'"
echo "-- the own UUID"
${CLICKHOUSE_CLIENT} -q "ATTACH DATABASE ${db} UUID '${db_uuid}' ENGINE = Atomic; SELECT x FROM ${db}.t"
echo "-- the short syntax"
${CLICKHOUSE_CLIENT} -q "DETACH DATABASE ${db}; ATTACH DATABASE ${db}; SELECT x FROM ${db}.t"

${CLICKHOUSE_CLIENT} -q "DROP DATABASE ${db} SYNC; DROP DATABASE ${other} SYNC"
