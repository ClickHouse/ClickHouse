#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A projection that `CREATE` refuses can exist in a table of an older version. The table must be restored from a backup and loaded, and it can be
# altered after the projection is dropped. `share_nested_offsets` is changed in the backup, whose files must keep their sizes.

path="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "$path"
mkdir -p "$path/backups"
echo "<clickhouse><backups><allowed_path>$path/backups</allowed_path></backups></clickhouse>" > "$path/config.xml"

$CLICKHOUSE_LOCAL --config-file "$path/config.xml" --path "$path/old" --query "
    CREATE DATABASE d ENGINE = Atomic;
    CREATE TABLE d.t
    (
        host String,
        ver String,
        PROJECTION p (SELECT splitByChar('.', host), splitByChar('.', ver), count() GROUP BY splitByChar('.', host), splitByChar('.', ver))
    )
    ENGINE = MergeTree ORDER BY host SETTINGS share_nested_offsets = 0;
    BACKUP DATABASE d TO File('$path/backups/b') FORMAT Null;
"

sed -i 's/share_nested_offsets = 0/share_nested_offsets = 1/' "$path/backups/b/metadata/d/t.sql"

$CLICKHOUSE_LOCAL --config-file "$path/config.xml" --path "$path/new" --query "
    RESTORE DATABASE d FROM File('$path/backups/b') FORMAT Null;
    DETACH TABLE d.t;
    ATTACH TABLE d.t;
    SELECT extract(create_table_query, 'share_nested_offsets = [01]') FROM system.tables WHERE database = 'd' AND name = 't';
"

$CLICKHOUSE_LOCAL --path "$path/new" --query "ALTER TABLE d.t ADD COLUMN x UInt8" 2>&1 \
    | grep -oE "Projection p is incorrect|'splitByChar\('.', (host|ver)\) Array\(String\)'|'share_nested_offsets = 0'|BAD_ARGUMENTS"

$CLICKHOUSE_LOCAL --path "$path/new" --query "
    ALTER TABLE d.t DROP PROJECTION p;
    ALTER TABLE d.t ADD COLUMN x UInt8;
    INSERT INTO d.t VALUES ('a.example.com', '1.2', 3);
    SELECT * FROM d.t;
"

rm -rf "$path"
