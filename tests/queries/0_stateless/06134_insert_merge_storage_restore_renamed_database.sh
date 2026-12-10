#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: needs the backups to a `File` destination

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A `Merge` table with a qualified `table_to_write` must be restorable under another database name:
# the database in `table_to_write` is renamed together with `db_name`.
# A `REGEXP` `db_name` is not renamed, so `table_to_write` is kept as is and still points to the source database.

src="${CLICKHOUSE_DATABASE}_merge_src"
dst="${CLICKHOUSE_DATABASE}_merge_restored"
backup_name="${CLICKHOUSE_DATABASE}_merge_qualified_table_to_write"

$CLICKHOUSE_CLIENT -m -q "
DROP DATABASE IF EXISTS $src;
DROP DATABASE IF EXISTS $dst;
CREATE DATABASE $src;
CREATE TABLE $src.dst (a UInt64) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE $src.m_literal (a UInt64) ENGINE = Merge('$src', '^dst\$', '$src.dst');
CREATE TABLE $src.m_unqualified (a UInt64) ENGINE = Merge('$src', '^dst\$', 'dst');
CREATE TABLE $src.m_auto (a UInt64) ENGINE = Merge('$src', '^dst\$', auto);
CREATE TABLE $src.m_regexp (a UInt64) ENGINE = Merge(REGEXP('^$src\$'), '^dst\$', '$src.dst');
INSERT INTO $src.m_literal VALUES (1);
"

$CLICKHOUSE_CLIENT -q "BACKUP DATABASE $src TO File('$backup_name') FORMAT Null"
$CLICKHOUSE_CLIENT -q "RESTORE DATABASE $src AS $dst FROM File('$backup_name') FORMAT Null"

$CLICKHOUSE_CLIENT -m -q "
INSERT INTO $dst.m_literal VALUES (2);
INSERT INTO $dst.m_unqualified VALUES (3);
INSERT INTO $dst.m_auto VALUES (4);
INSERT INTO $dst.m_regexp VALUES (5);
SELECT a FROM $dst.dst ORDER BY a;
SELECT '--';
SELECT a FROM $src.dst ORDER BY a;
DROP DATABASE $dst;
DROP DATABASE $src;
"
