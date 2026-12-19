#!/usr/bin/env bash
# Tags: no-replicated-database, no-shared-merge-tree
# The database must retain its Atomic settings and the runtime attach requires non-replicated MergeTree.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=error
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

EAGER_DB=$CLICKHOUSE_DATABASE_1
LAZY_DB=$CLICKHOUSE_DATABASE_2
COLD_UUID=$($CLICKHOUSE_CLIENT -q 'SELECT generateUUIDv4()')
HOT_UUID=$($CLICKHOUSE_CLIENT -q 'SELECT generateUUIDv4()')
AUTO_UUID=$($CLICKHOUSE_CLIENT -q 'SELECT generateUUIDv4()')

$CLICKHOUSE_CLIENT --multiline -q "
DROP DATABASE IF EXISTS $EAGER_DB SYNC;
DROP DATABASE IF EXISTS $LAZY_DB SYNC;
CREATE DATABASE $EAGER_DB ENGINE = Atomic;
CREATE DATABASE $LAZY_DB ENGINE = Atomic SETTINGS lazy_load_tables = 1;

ATTACH TABLE $EAGER_DB.archive UUID '$COLD_UUID' (n UInt64) ENGINE = MergeTree ORDER BY n SETTINGS lazy_load = 1;
ATTACH TABLE $LAZY_DB.hot UUID '$HOT_UUID' (n UInt64) ENGINE = MergeTree ORDER BY n SETTINGS lazy_load = 0;
ATTACH TABLE $LAZY_DB.inherited UUID '$AUTO_UUID' (n UInt64) ENGINE = MergeTree ORDER BY n SETTINGS lazy_load = 'auto';
SELECT name, engine FROM system.tables WHERE database IN ('$EAGER_DB', '$LAZY_DB') ORDER BY name;
INSERT INTO $EAGER_DB.archive VALUES (42);

DETACH DATABASE $EAGER_DB;
ATTACH DATABASE $EAGER_DB;
DETACH DATABASE $LAZY_DB;
ATTACH DATABASE $LAZY_DB;
SELECT name, engine FROM system.tables WHERE database IN ('$EAGER_DB', '$LAZY_DB') ORDER BY name;
SELECT n FROM $EAGER_DB.archive;

ALTER TABLE $EAGER_DB.archive MODIFY SETTING lazy_load = 0;
DETACH DATABASE $EAGER_DB;
ATTACH DATABASE $EAGER_DB;
SELECT engine FROM system.tables WHERE database = '$EAGER_DB' AND name = 'archive';

ALTER TABLE $LAZY_DB.hot RESET SETTING lazy_load;
DETACH DATABASE $LAZY_DB;
ATTACH DATABASE $LAZY_DB;
SELECT engine FROM system.tables WHERE database = '$LAZY_DB' AND name = 'hot';

DROP DATABASE $EAGER_DB SYNC;
DROP DATABASE $LAZY_DB SYNC;
"
