#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

$CLICKHOUSE_LOCAL --config-file <(echo '<clickhouse/>') -q "
    CREATE DATABASE src ENGINE = Atomic;
    CREATE DICTIONARY src.d (id UInt64, v String) PRIMARY KEY id SOURCE(NULL()) LAYOUT(FLAT()) LIFETIME(0);
    CREATE DATABASE lookup_db ENGINE = Dictionary COMMENT 'it''s a comment';

    BACKUP ALL TO Memory('all_db') FORMAT Null;
    BACKUP DATABASE lookup_db TO Memory('only_lookup') FORMAT Null;
    DROP DATABASE lookup_db SYNC;
    DROP DATABASE src SYNC;

    RESTORE DATABASE lookup_db FROM Memory('all_db') FORMAT Null;
    RESTORE DATABASE lookup_db AS lookup_only FROM Memory('only_lookup') FORMAT Null;
    SELECT name, engine, comment FROM system.databases WHERE name IN ('lookup_db', 'lookup_only') ORDER BY name FORMAT TSVRaw;
    SELECT count() FROM system.tables WHERE database = 'lookup_db';

    RESTORE DATABASE src FROM Memory('all_db') FORMAT Null;
    SELECT count() FROM system.tables WHERE database = 'lookup_db';
"
