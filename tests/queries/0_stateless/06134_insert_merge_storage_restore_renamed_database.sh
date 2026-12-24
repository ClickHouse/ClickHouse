#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: needs the backups to a `File` destination

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A `Merge` table with a qualified `table_to_write` must be restorable under another database name:
# the database in `table_to_write` is renamed together with `db_name`.
# A `REGEXP` `db_name` is not renamed, so `table_to_write` cannot follow it: such a restore is refused,
# otherwise the restored table would write into the source database.

src="${CLICKHOUSE_DATABASE}_merge_src"
dst="${CLICKHOUSE_DATABASE}_merge_restored"
dst_regexp="${CLICKHOUSE_DATABASE}_merge_restored_regexp"
backup_name="${CLICKHOUSE_DATABASE}_merge_qualified_table_to_write"
backup_name_regexp="${CLICKHOUSE_DATABASE}_merge_qualified_table_to_write_regexp"

$CLICKHOUSE_CLIENT -m -q "
DROP DATABASE IF EXISTS $src;
DROP DATABASE IF EXISTS $dst;
DROP DATABASE IF EXISTS $dst_regexp;
CREATE DATABASE $src;
CREATE TABLE $src.dst (a UInt64) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE $src.m_literal (a UInt64) ENGINE = Merge('$src', '^dst\$', '$src.dst');
CREATE TABLE $src.m_unqualified (a UInt64) ENGINE = Merge('$src', '^dst\$', 'dst');
CREATE TABLE $src.m_auto (a UInt64) ENGINE = Merge('$src', '^dst\$', auto);
INSERT INTO $src.m_literal VALUES (1);
"

$CLICKHOUSE_CLIENT -q "BACKUP DATABASE $src TO File('$backup_name') FORMAT Null"
$CLICKHOUSE_CLIENT -q "RESTORE DATABASE $src AS $dst FROM File('$backup_name') FORMAT Null"

$CLICKHOUSE_CLIENT -q "CREATE TABLE $src.m_regexp (a UInt64) ENGINE = Merge(REGEXP('^$src\$'), '^dst\$', '$src.dst')"
$CLICKHOUSE_CLIENT -q "BACKUP DATABASE $src TO File('$backup_name_regexp') FORMAT Null"
$CLICKHOUSE_CLIENT -q "RESTORE DATABASE $src AS $dst_regexp FROM File('$backup_name_regexp') FORMAT Null" 2>&1 | grep -o -m1 "WRONG_DDL_RENAMING_SETTINGS"

$CLICKHOUSE_CLIENT -m -q "
INSERT INTO $dst.m_literal VALUES (2);
INSERT INTO $dst.m_unqualified VALUES (3);
INSERT INTO $dst.m_auto VALUES (4);
SELECT a FROM $dst.dst ORDER BY a;
SELECT '--';
SELECT a FROM $src.dst ORDER BY a;
DROP DATABASE $dst;
DROP DATABASE IF EXISTS $dst_regexp;
DROP DATABASE $src;
"
