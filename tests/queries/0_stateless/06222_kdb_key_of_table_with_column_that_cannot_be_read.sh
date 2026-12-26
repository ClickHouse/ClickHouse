#!/usr/bin/env bash

# A kdb+ table can have a column that ClickHouse cannot read, such as a column of dictionaries: a table that does not list it
# is read without it. Such a table can have a key (`ORDER BY`) as well: only the files of the columns of the key are looked at
# when the key is checked.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_USER_FILES_UNIQUE:?}"
rm -rf "$DIR"
mkdir -p "$DIR/t"

python3 - "$DIR/t" <<'PYEOF'
import os
import sys

# The columns `id` and `d`. `id` has two longs, 7 and 8, with the attribute s#, and `d` is a list of two dictionaries.
files = {
    '.d': 'ff010b00020000006964006400',
    'id': 'fe20070100000000020000000000000007000000000000000800000000000000',
    'd': 'ff01000002000000630b00010000006b000700010000000100000000000000630b00010000006b000700010000000100000000000000',
}
for name, data in files.items():
    with open(os.path.join(sys.argv[1], name), 'wb') as f:
        f.write(bytes.fromhex(data))
PYEOF

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    CREATE TABLE without_key (id Int64) ENGINE = KDB('$DIR/t');
    SELECT id FROM without_key ORDER BY id;
    CREATE TABLE with_key (id Int64) ENGINE = KDB('$DIR/t') ORDER BY id;
    SELECT id FROM with_key ORDER BY id;
    SELECT count() FROM with_key WHERE id = 8 SETTINGS use_kdb_sort_order = 1;
    SELECT sorting_key FROM system.tables WHERE database = currentDatabase() AND name = 'with_key';

    -- The column that cannot be read is still not a column of a table, and not a column of a key.
    CREATE TABLE with_all (id Int64, d String) ENGINE = KDB('$DIR/t') ORDER BY id;
    SELECT d FROM with_all; -- { serverError NOT_IMPLEMENTED }
    CREATE TABLE with_wrong_key (id Int64, d String) ENGINE = KDB('$DIR/t') ORDER BY d; -- { serverError NOT_IMPLEMENTED }
    CREATE TABLE inferred ENGINE = KDB('$DIR/t'); -- { serverError NOT_IMPLEMENTED }
"

# A test drops the tables that it creates.
$CLICKHOUSE_CLIENT -q "
    DROP TABLE with_all;
    DROP TABLE with_key;
    DROP TABLE without_key;
"

rm -rf "$DIR"
