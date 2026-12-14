#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: needs the backups to a `File` destination

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A `Merge` table with a `REGEXP` `db_name` matching its database and `table_to_write` `auto` cannot be restored
# under another database name: the regular expression is not renamed, so the restored table would write into the
# source database. A regular expression which does not match the renamed database does not prevent the restore.

src="${CLICKHOUSE_DATABASE}_merge_src"
dst="${CLICKHOUSE_DATABASE}_merge_restored"
dst_other="${CLICKHOUSE_DATABASE}_merge_restored_other"
backup_name="${CLICKHOUSE_DATABASE}_merge_regexp_auto"
backup_name_other="${CLICKHOUSE_DATABASE}_merge_regexp_auto_other"
backup_name_tables="${CLICKHOUSE_DATABASE}_merge_regexp_auto_tables"

$CLICKHOUSE_CLIENT -m -q "
DROP DATABASE IF EXISTS $src;
DROP DATABASE IF EXISTS $dst;
DROP DATABASE IF EXISTS $dst_other;
CREATE DATABASE $src;
CREATE TABLE $src.dst (a UInt64) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE $src.m_other (a UInt64) ENGINE = Merge(REGEXP('^${CLICKHOUSE_DATABASE}\$'), '^nothing\$', auto);
"

$CLICKHOUSE_CLIENT -q "BACKUP DATABASE $src TO File('$backup_name_other') FORMAT Null"
$CLICKHOUSE_CLIENT -q "RESTORE DATABASE $src AS $dst_other FROM File('$backup_name_other') FORMAT Null"
$CLICKHOUSE_CLIENT -q "EXISTS TABLE $dst_other.m_other"

$CLICKHOUSE_CLIENT -q "CREATE TABLE $src.m (a UInt64) ENGINE = Merge(REGEXP('^$src\$'), '^dst\$', auto)"
$CLICKHOUSE_CLIENT -q "BACKUP DATABASE $src TO File('$backup_name') FORMAT Null"
$CLICKHOUSE_CLIENT -q "RESTORE DATABASE $src AS $dst FROM File('$backup_name') FORMAT Null" 2>&1 | grep -o -m1 "WRONG_DDL_RENAMING_SETTINGS"
$CLICKHOUSE_CLIENT -q "EXISTS TABLE $dst.m"

# The same for the tables restored individually under another database name.
$CLICKHOUSE_CLIENT -q "CREATE DATABASE $dst"
$CLICKHOUSE_CLIENT -q "BACKUP TABLE $src.dst, TABLE $src.m TO File('$backup_name_tables') FORMAT Null"
$CLICKHOUSE_CLIENT -q "RESTORE TABLE $src.dst AS $dst.dst, TABLE $src.m AS $dst.m FROM File('$backup_name_tables') FORMAT Null" 2>&1 | grep -o -m1 "WRONG_DDL_RENAMING_SETTINGS"
$CLICKHOUSE_CLIENT -q "EXISTS TABLE $dst.m"

$CLICKHOUSE_CLIENT -m -q "
INSERT INTO $src.m VALUES (1);
SELECT a FROM $src.dst ORDER BY a;
DROP DATABASE IF EXISTS $dst;
DROP DATABASE $dst_other;
DROP DATABASE $src;
"
