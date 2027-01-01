#!/usr/bin/env bash
# Tags: no-parallel

# A dictionary whose source calls `dictGet` on another dictionary is rebuilt from that one's new version
# after `SYSTEM START RELOAD DICTIONARIES` and `SYSTEM RELOAD DICTIONARIES`, even when that one takes longer
# to reload than the one-second wait between the cancellation checks of `dictGet`.
# dict_c is the same as dict_b, but runs its source query in other threads (`dictionary_use_async_executor`).

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -e -o pipefail

# Reloads are stopped server-wide: never leave them stopped, even when the test fails.
trap '$CLICKHOUSE_CLIENT --query "SYSTEM START RELOAD DICTIONARIES"' EXIT

$CLICKHOUSE_CLIENT <<EOF
CREATE TABLE ${CLICKHOUSE_DATABASE}.src_a (id UInt64, val Int64) ENGINE = MergeTree ORDER BY id;
INSERT INTO ${CLICKHOUSE_DATABASE}.src_a VALUES (1, 100), (2, 100);

-- Takes 2 s to load, so the reload of dict_b calls dictGet on it while it is still reloading.
CREATE DICTIONARY ${CLICKHOUSE_DATABASE}.dict_a (id UInt64, val Int64 DEFAULT -1)
PRIMARY KEY id
SOURCE(CLICKHOUSE(HOST 'localhost' PORT tcpPort() USER 'default'
    QUERY 'SELECT id, val FROM ${CLICKHOUSE_DATABASE}.src_a WHERE sleepEachRow(1) = 0'))
LAYOUT(FLAT())
LIFETIME(0);

CREATE DICTIONARY ${CLICKHOUSE_DATABASE}.dict_b (id UInt64, val Int64 DEFAULT -1)
PRIMARY KEY id
SOURCE(CLICKHOUSE(HOST 'localhost' PORT tcpPort() USER 'default'
    QUERY 'SELECT number + 1 AS id, dictGetInt64(\'${CLICKHOUSE_DATABASE}.dict_a\', \'val\', id) AS val FROM numbers(2)'))
LAYOUT(FLAT())
LIFETIME(0);

CREATE DICTIONARY ${CLICKHOUSE_DATABASE}.dict_c (id UInt64, val Int64 DEFAULT -1)
PRIMARY KEY id
SOURCE(CLICKHOUSE(HOST 'localhost' PORT tcpPort() USER 'default'
    QUERY 'SELECT number + 1 AS id, dictGetInt64(\'${CLICKHOUSE_DATABASE}.dict_a\', \'val\', id) AS val FROM numbers(2)'))
LAYOUT(HASHED())
LIFETIME(0)
SETTINGS(dictionary_use_async_executor = 1, max_threads = 2);
EOF

# Loads dict_b and dict_c, and dict_a through them.
$CLICKHOUSE_CLIENT --query "SELECT dictGetInt64('${CLICKHOUSE_DATABASE}.dict_b', 'val', toUInt64(1)), dictGetInt64('${CLICKHOUSE_DATABASE}.dict_c', 'val', toUInt64(1))"

function wait_for_reloads()
{
    for ((i = 0; i < 100; ++i)); do
        if [ "$($CLICKHOUSE_CLIENT --query "SELECT countIf(status = 'LOADED') FROM system.dictionaries WHERE database = '${CLICKHOUSE_DATABASE}'")" == "3" ]; then
            return
        fi
        sleep 0.5
    done
}

# The reloads are blocked while stopped, then requeued together.
$CLICKHOUSE_CLIENT --query "SYSTEM STOP RELOAD DICTIONARIES"
$CLICKHOUSE_CLIENT --query "ALTER TABLE ${CLICKHOUSE_DATABASE}.src_a UPDATE val = 200 WHERE 1 SETTINGS mutations_sync = 2"
$CLICKHOUSE_CLIENT --query "SYSTEM RELOAD DICTIONARY '${CLICKHOUSE_DATABASE}.dict_a'"
$CLICKHOUSE_CLIENT --query "SYSTEM RELOAD DICTIONARY '${CLICKHOUSE_DATABASE}.dict_b'"
$CLICKHOUSE_CLIENT --query "SYSTEM RELOAD DICTIONARY '${CLICKHOUSE_DATABASE}.dict_c'"
$CLICKHOUSE_CLIENT --query "SYSTEM START RELOAD DICTIONARIES"
wait_for_reloads
$CLICKHOUSE_CLIENT --query "SELECT 'start', dictGetInt64('${CLICKHOUSE_DATABASE}.dict_a', 'val', toUInt64(1)), dictGetInt64('${CLICKHOUSE_DATABASE}.dict_b', 'val', toUInt64(1)), dictGetInt64('${CLICKHOUSE_DATABASE}.dict_c', 'val', toUInt64(1))"

# The same with a plain bulk reload: `dictGet` does not make dict_b and dict_c depend on dict_a in its reload order.
$CLICKHOUSE_CLIENT --query "ALTER TABLE ${CLICKHOUSE_DATABASE}.src_a UPDATE val = 300 WHERE 1 SETTINGS mutations_sync = 2"
$CLICKHOUSE_CLIENT --query "SYSTEM RELOAD DICTIONARIES"
wait_for_reloads
$CLICKHOUSE_CLIENT --query "SELECT 'reload', dictGetInt64('${CLICKHOUSE_DATABASE}.dict_a', 'val', toUInt64(1)), dictGetInt64('${CLICKHOUSE_DATABASE}.dict_b', 'val', toUInt64(1)), dictGetInt64('${CLICKHOUSE_DATABASE}.dict_c', 'val', toUInt64(1))"

$CLICKHOUSE_CLIENT --query "DROP DICTIONARY ${CLICKHOUSE_DATABASE}.dict_b"
$CLICKHOUSE_CLIENT --query "DROP DICTIONARY ${CLICKHOUSE_DATABASE}.dict_c"
$CLICKHOUSE_CLIENT --query "DROP DICTIONARY ${CLICKHOUSE_DATABASE}.dict_a"
$CLICKHOUSE_CLIENT --query "DROP TABLE ${CLICKHOUSE_DATABASE}.src_a"
