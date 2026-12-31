#!/usr/bin/env bash
# A view whose query names a dropped settings profile must not break the load of its database.
# The profile is applied when the query of the view runs, so the view works again once the profile exists.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

db="$CLICKHOUSE_DATABASE_1"
profile="profile_06571_${CLICKHOUSE_DATABASE}"

$CLICKHOUSE_CLIENT -q "
    DROP DATABASE IF EXISTS $db;
    DROP SETTINGS PROFILE IF EXISTS $profile;
    CREATE DATABASE $db ENGINE = Atomic;
    CREATE TABLE $db.a (n UInt64) ENGINE = MergeTree ORDER BY n;
    CREATE TABLE $db.dst (name String, n UInt64, s UInt64) ENGINE = MergeTree ORDER BY name;
    CREATE SETTINGS PROFILE $profile SETTINGS max_block_size = 1000;
"

# Over HTTP, because the client applies the settings of the view's query itself and does not know the profile.
function create_view()
{
    $CLICKHOUSE_CURL -sS "$CLICKHOUSE_URL" -d "CREATE $1 AS
        SELECT '$2' AS name, n, getSetting('max_block_size') AS s FROM $db.a SETTINGS profile = '$profile'"
}
create_view "VIEW $db.v" 'ordinary'
create_view "MATERIALIZED VIEW $db.mv TO $db.dst" 'materialized'
create_view "MATERIALIZED VIEW $db.rmv REFRESH EVERY 10 YEAR APPEND TO $db.dst EMPTY" 'refreshable'

$CLICKHOUSE_CLIENT -q "
    DROP SETTINGS PROFILE $profile;
    DETACH DATABASE $db;
    ATTACH DATABASE $db;

    SELECT 'source', count() FROM $db.a;
    SELECT * FROM $db.v; -- { serverError THERE_IS_NO_PROFILE }

    CREATE SETTINGS PROFILE $profile SETTINGS max_block_size = 1000;
    INSERT INTO $db.a SETTINGS async_insert = 0 VALUES (1);
    SYSTEM REFRESH VIEW $db.rmv;
    SYSTEM WAIT VIEW $db.rmv;
    SELECT * FROM $db.v;
    SELECT DISTINCT * FROM $db.dst ORDER BY name;

    DROP DATABASE $db;
    DROP SETTINGS PROFILE $profile;
"
