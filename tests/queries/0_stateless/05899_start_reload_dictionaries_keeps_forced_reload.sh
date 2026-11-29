#!/usr/bin/env bash
# Tags: no-parallel, no-fasttest

# A periodic update started while a forced reload is blocked by SYSTEM STOP RELOAD DICTIONARIES does not turn it
# into an incremental one: after SYSTEM START RELOAD DICTIONARIES the dictionary is reloaded in full.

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

for _ in {1..300}; do
    [ "$($CLICKHOUSE_CLIENT --query "SELECT status FROM system.dictionaries WHERE database = '${CLICKHOUSE_DATABASE}' AND name = 'dict'")" = "LOADED" ] && break
    sleep 0.1
done
$CLICKHOUSE_CLIENT --query "SELECT dictGet('${CLICKHOUSE_DATABASE}.dict', 'val', toUInt64(1))"
