#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# shellcheck source=./04836_client_dump_schema.lib
. "$CUR_DIR"/04836_client_dump_schema.lib
exec < /dev/null

db="${D}_cache"
nc="${D}_nc"
cleanup()
{
    drop "$db"
    run "DROP NAMED COLLECTION IF EXISTS $nc"
    rm -rf "$WORK"
}
trap cleanup EXIT

# The only use of the collection is in the inner storage of the materialized view.
run "
CREATE DATABASE $db;
CREATE TABLE $db.src (x UInt32) ENGINE = Memory;
CREATE NAMED COLLECTION $nc AS path = '$CLICKHOUSE_TEST_UNIQUE_NAME', max_size = '1Mi',
    max_file_segment_size = '256Ki', boundary_alignment = '256Ki';
CREATE MATERIALIZED VIEW $db.cached ENGINE = MergeTree ORDER BY x
    SETTINGS disk = disk(type = cache, disk = 'local_disk', name = '$CLICKHOUSE_TEST_UNIQUE_NAME', cache_name = '$nc')
    AS SELECT x FROM $db.src;
"

# Report the collection on the view even when the server masks `cache_name`.
$CLICKHOUSE_CLIENT --format_display_secrets_in_show_and_select=0 --dump-schema="$db" > "$WORK/dump.sql" 2> "$WORK/dump.err"
heads "$WORK/dump.sql"
normalize < "$WORK/dump.err"
