#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A table that an older server stored with a named expression in its sorting key (`ORDER BY (c0 AS x, c1)`) still loads,
# see 05301_storage_key_alias_stored_definition. When ALTER TABLE ... MODIFY ORDER BY changes the sorting key of such
# a table, the old key becomes a previous one, with the name in it. The table is loaded with it, a column that
# the previous key reads is not renamed while a data part has that key, and after that the previous key is replaced
# with an empty one, so the stored definition never refers to a column that the table does not have.
#
# Such a definition can no longer be written through SQL, so the stored metadata of a table created without the name
# is edited into the form the older server wrote.

WORKING_DIR="${CLICKHOUSE_TMP:?}/${CLICKHOUSE_TEST_UNIQUE_NAME:?}"
rm -rf "${WORKING_DIR}"
mkdir -p "${WORKING_DIR}"

LOCAL="$CLICKHOUSE_LOCAL --path ${WORKING_DIR} --allow_experimental_modify_sorting_key 1 --force_primary_key_reverse_order 0"

$LOCAL -q "
CREATE DATABASE db;
CREATE TABLE db.t (c0 Int64, c1 Int64, c2 Int64) ENGINE = MergeTree ORDER BY (c0, c1)
SETTINGS merge_parts_with_previous_sorting_key = 0;
INSERT INTO db.t VALUES (1, 1, 30), (2, 2, 20), (3, 3, 10);
"

metadata_file=$(grep -rl 'ENGINE = MergeTree' "${WORKING_DIR}" --include='t.sql')
sed -i 's/^ORDER BY (c0, c1)$/ORDER BY (c0 AS x, c1)/' "${metadata_file}"
# Without this the queries below would run against an unmodified definition.
grep -c -F 'ORDER BY (c0 AS x, c1)' "${metadata_file}"

$LOCAL -q "
SELECT sorting_key FROM system.tables WHERE database = 'db' AND name = 't';

SELECT '-- the key with the name becomes a previous key';
ALTER TABLE db.t MODIFY ORDER BY c2;
SELECT sorting_key, position(create_table_query, 'PREVIOUS ORDER BY (c0 AS x, c1)') > 0
FROM system.tables WHERE database = 'db' AND name = 't';
SELECT name, sorting_key_version FROM system.parts WHERE database = 'db' AND table = 't' AND active;

SELECT '-- a column that the previous key reads is not renamed while a data part has the key';
ALTER TABLE db.t RENAME COLUMN c0 TO c9; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
"

# The table is loaded with the previous key again.
$LOCAL -q "
SELECT '-- the table is loaded, and the part is read with its primary index';
SELECT c0, c1, c2 FROM db.t WHERE c0 = 2;
SELECT c0, c1, c2 FROM db.t ORDER BY c2;

SELECT '-- after the part is rewritten, the column is renamed, and the previous key becomes empty';
OPTIMIZE TABLE db.t FINAL;
ALTER TABLE db.t RENAME COLUMN c0 TO c9;
SELECT sorting_key, position(create_table_query, 'PREVIOUS ORDER BY tuple()') > 0, position(create_table_query, 'c0') > 0
FROM system.tables WHERE database = 'db' AND name = 't';
"

$LOCAL -q "
SELECT '-- the table is loaded';
SELECT c9, c1, c2 FROM db.t ORDER BY c2;
"

rm -rf "${WORKING_DIR}"
