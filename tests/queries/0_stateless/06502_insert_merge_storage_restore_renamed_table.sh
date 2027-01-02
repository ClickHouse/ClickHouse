#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The database argument of a `Merge` table follows only the renaming of the whole database. When its `table_to_write`
# is renamed individually (`RESTORE TABLE db.t AS other_db.t`, or within the same database), the restored `Merge` table
# would keep writing into the source table: such a restore is refused.

src="${CLICKHOUSE_DATABASE}_merge_src"
copy="${CLICKHOUSE_DATABASE}_merge_copy"
backup="${CLICKHOUSE_DATABASE}_merge_restore_renamed_table"

# `Memory` backups exist only in the session that made them, so everything runs in one session.
${CLICKHOUSE_CLIENT/--send_logs_level=${CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL}/--send_logs_level=fatal} --ignore-error -m -q "
DROP DATABASE IF EXISTS $src;
DROP DATABASE IF EXISTS $copy;
CREATE DATABASE $src;
CREATE DATABASE $copy;
CREATE TABLE $src.dst (a UInt64) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE $src.m (a UInt64) ENGINE = Merge('$src', '^dst\$', 'dst');
CREATE TABLE $src.m_qualified (a UInt64) ENGINE = Merge('$src', '^dst\$', '$src.dst');
CREATE TABLE $src.m_auto (a UInt64) ENGINE = Merge('$src', '^dst\$', auto);
BACKUP TABLE $src.dst, TABLE $src.m, TABLE $src.m_qualified, TABLE $src.m_auto TO Memory('$backup') FORMAT Null;

-- Into another database, and within the same database.
RESTORE TABLE $src.dst AS $copy.dst, TABLE $src.m AS $copy.m FROM Memory('$backup') FORMAT Null;
RESTORE TABLE $src.dst AS $src.dst2, TABLE $src.m AS $src.m2 FROM Memory('$backup') FORMAT Null;
RESTORE TABLE $src.dst AS $copy.dst, TABLE $src.m_qualified AS $copy.m_qualified FROM Memory('$backup') FORMAT Null;
RESTORE TABLE $src.dst AS $src.dst2, TABLE $src.m_qualified AS $src.m_qualified2 FROM Memory('$backup') FORMAT Null;
DROP TABLE IF EXISTS $copy.dst;
DROP TABLE IF EXISTS $src.dst2;

-- Restoring only the Merge table, or a Merge table with auto, keeps reading and writing the same database.
RESTORE TABLE $src.m AS $copy.m FROM Memory('$backup') FORMAT Null;
RESTORE TABLE $src.dst AS $copy.dst, TABLE $src.m_auto AS $copy.m_auto FROM Memory('$backup') FORMAT Null;
INSERT INTO $copy.m VALUES (1);
INSERT INTO $copy.m_auto VALUES (2);
SELECT a FROM $src.dst ORDER BY a;
SELECT '--';
SELECT count() FROM $copy.dst;
DROP DATABASE $copy;
DROP DATABASE $src;
" 2>&1 | grep -v -F "(query: " | grep -o -E "WRONG_DDL_RENAMING_SETTINGS|^[0-9]+$|^--$"
