#!/usr/bin/env bash
# Tags: no-ordinary-database, no-replicated-database
# no-ordinary-database: `ATTACH TABLE ... UUID` needs an `Atomic` database.
# no-replicated-database: a refreshable view with a non-replicated target is refused in a Replicated database.

# `ATTACH` with a full definition logs a warning that it is not recommended, which is expected here.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=error
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A target ordered by an expression named like one of its columns, stored without `allow_suspicious_indices`
# as by an earlier version. `ATTACH` replays a stored definition, so it skips the check of a fresh one,
# and every refresh copies that definition into a temporary table, which must be accepted as well.
uuid=$($CLICKHOUSE_CLIENT -q "SELECT generateUUIDv4()")
$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS rmv;
    DROP TABLE IF EXISTS tgt;
    DROP TABLE IF EXISTS src;
    CREATE TABLE src (s String) ENGINE = MergeTree ORDER BY s;
    INSERT INTO src VALUES ('HeLLo'), ('WoRLD');
"
$CLICKHOUSE_CLIENT -q "ATTACH TABLE tgt UUID '$uuid' (s String, \`lower(s)\` String) ENGINE = MergeTree ORDER BY lower(s)"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.tables WHERE database = currentDatabase() AND name = 'tgt' AND create_table_query LIKE '%allow_suspicious_indices%'"

# A fresh definition is still refused.
$CLICKHOUSE_CLIENT -q "CREATE TABLE tgt_fresh (s String, \`lower(s)\` String) ENGINE = MergeTree ORDER BY lower(s)" 2>&1 | grep -o -m1 "BAD_ARGUMENTS"

$CLICKHOUSE_CLIENT -q "
    CREATE MATERIALIZED VIEW rmv REFRESH EVERY 1 YEAR TO tgt EMPTY AS SELECT s, lower(s) FROM src;
    SYSTEM REFRESH VIEW rmv;
    SYSTEM WAIT VIEW rmv;
"
$CLICKHOUSE_CLIENT -q "SELECT * FROM tgt ORDER BY s"
$CLICKHOUSE_CLIENT -q "SELECT exception FROM system.view_refreshes WHERE database = currentDatabase() AND view = 'rmv'"

$CLICKHOUSE_CLIENT -q "
    DROP TABLE rmv;
    DROP TABLE tgt;
    DROP TABLE src;
"
