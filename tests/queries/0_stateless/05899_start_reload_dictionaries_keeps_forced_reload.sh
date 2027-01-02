#!/usr/bin/env bash
# Tags: no-parallel, no-fasttest

# A periodic update and a forced reload blocked by SYSTEM STOP RELOAD DICTIONARIES, in either order, leave a forced
# reload owed: after SYSTEM START RELOAD DICTIONARIES the dictionary is reloaded in full, not incrementally.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -e -o pipefail

CHECK_FAILPOINT=external_loader_pause_before_checking_modified
LOAD_FAILPOINT=external_loader_pause_before_loading

# Reloads are stopped server-wide: never leave them stopped, even when the test fails.
trap '$CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT $CHECK_FAILPOINT"; $CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT $LOAD_FAILPOINT"; $CLICKHOUSE_CLIENT --query "SYSTEM START RELOAD DICTIONARIES"' EXIT

# With `UPDATE_FIELD`, a periodic update reads only the rows updated since the last load, while a forced reload reads all of them.
$CLICKHOUSE_CLIENT <<EOF
CREATE TABLE ${CLICKHOUSE_DATABASE}.src (id UInt64, val Int64, updated DateTime) ENGINE = MergeTree ORDER BY id;
INSERT INTO ${CLICKHOUSE_DATABASE}.src VALUES (1, 100, '2000-01-01 00:00:00');

CREATE DICTIONARY ${CLICKHOUSE_DATABASE}.dict (id UInt64, val Int64, updated DateTime)
PRIMARY KEY id
SOURCE(CLICKHOUSE(HOST 'localhost' PORT tcpPort() USER 'default' TABLE 'src' DB '${CLICKHOUSE_DATABASE}' UPDATE_FIELD 'updated'))
LAYOUT(FLAT())
LIFETIME(MIN 1 MAX 1);

SELECT dictGet('${CLICKHOUSE_DATABASE}.dict', 'val', toUInt64(1));
EOF

# Past its lifetime, so the next periodic check considers the dictionary.
sleep 2

$CLICKHOUSE_CLIENT <<EOF
-- Hold a periodic check before it asks the source whether it was modified.
SYSTEM ENABLE FAILPOINT ${CHECK_FAILPOINT};
SYSTEM WAIT FAILPOINT ${CHECK_FAILPOINT} PAUSE;
SYSTEM STOP RELOAD DICTIONARIES;

-- A change that only a full reload sees: the row keeps its old update time.
TRUNCATE TABLE ${CLICKHOUSE_DATABASE}.src;
INSERT INTO ${CLICKHOUSE_DATABASE}.src VALUES (1, 200, '2000-01-01 00:00:00');

-- A forced reload, blocked.
SYSTEM RELOAD DICTIONARY ${CLICKHOUSE_DATABASE}.dict;
SELECT dictGet('${CLICKHOUSE_DATABASE}.dict', 'val', toUInt64(1));

-- The held check now starts a periodic update.
SYSTEM ENABLE FAILPOINT ${LOAD_FAILPOINT};
SYSTEM NOTIFY FAILPOINT ${CHECK_FAILPOINT};
SYSTEM WAIT FAILPOINT ${LOAD_FAILPOINT} PAUSE;
SYSTEM START RELOAD DICTIONARIES;
SYSTEM NOTIFY FAILPOINT ${LOAD_FAILPOINT};
EOF

function wait_loaded()
{
    for _ in {1..300}; do
        [ "$($CLICKHOUSE_CLIENT --query "SELECT status FROM system.dictionaries WHERE database = '${CLICKHOUSE_DATABASE}' AND name = '$1'")" = "LOADED" ] && return
        sleep 0.1
    done
}

wait_loaded dict
$CLICKHOUSE_CLIENT --query "SELECT dictGet('${CLICKHOUSE_DATABASE}.dict', 'val', toUInt64(1))"

# The other order: the periodic update is blocked first, then a forced reload is requested.
$CLICKHOUSE_CLIENT <<EOF
CREATE TABLE ${CLICKHOUSE_DATABASE}.src2 (id UInt64, val Int64, updated DateTime) ENGINE = MergeTree ORDER BY id;
INSERT INTO ${CLICKHOUSE_DATABASE}.src2 VALUES (1, 100, '2000-01-01 00:00:00');

CREATE DICTIONARY ${CLICKHOUSE_DATABASE}.dict2 (id UInt64, val Int64, updated DateTime)
PRIMARY KEY id
SOURCE(CLICKHOUSE(HOST 'localhost' PORT tcpPort() USER 'default' TABLE 'src2' DB '${CLICKHOUSE_DATABASE}' UPDATE_FIELD 'updated'))
LAYOUT(FLAT())
LIFETIME(MIN 1 MAX 1);

SELECT dictGet('${CLICKHOUSE_DATABASE}.dict2', 'val', toUInt64(1));

-- Hold a periodic update before it checks the blocker, then let it go once reloads are stopped.
SYSTEM ENABLE FAILPOINT ${LOAD_FAILPOINT};
SYSTEM WAIT FAILPOINT ${LOAD_FAILPOINT} PAUSE;
SYSTEM STOP RELOAD DICTIONARIES;
SYSTEM DISABLE FAILPOINT ${LOAD_FAILPOINT};
EOF

# The periodic update has given up as blocked.
wait_loaded dict2

$CLICKHOUSE_CLIENT <<EOF
TRUNCATE TABLE ${CLICKHOUSE_DATABASE}.src2;
INSERT INTO ${CLICKHOUSE_DATABASE}.src2 VALUES (1, 200, '2000-01-01 00:00:00');

-- A forced reload, blocked like the periodic update before it.
SYSTEM RELOAD DICTIONARY ${CLICKHOUSE_DATABASE}.dict2;
SYSTEM START RELOAD DICTIONARIES;
EOF

wait_loaded dict2
$CLICKHOUSE_CLIENT --query "SELECT dictGet('${CLICKHOUSE_DATABASE}.dict2', 'val', toUInt64(1))"

$CLICKHOUSE_CLIENT --query "DROP DICTIONARY ${CLICKHOUSE_DATABASE}.dict2"
$CLICKHOUSE_CLIENT --query "DROP TABLE ${CLICKHOUSE_DATABASE}.src2"
$CLICKHOUSE_CLIENT --query "DROP DICTIONARY ${CLICKHOUSE_DATABASE}.dict"
$CLICKHOUSE_CLIENT --query "DROP TABLE ${CLICKHOUSE_DATABASE}.src"
