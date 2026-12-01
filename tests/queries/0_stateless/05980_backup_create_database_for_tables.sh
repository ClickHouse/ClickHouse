#!/usr/bin/env bash
# Tags: no-fasttest

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

db="db_${CLICKHOUSE_TEST_UNIQUE_NAME}"
backup="Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}')"

${CLICKHOUSE_CLIENT} -m --query "
drop database if exists ${db} sync;
create database ${db} comment 'carried by backup';
create table ${db}.kept (id Int) engine = MergeTree order by id;
create table ${db}.other (id Int) engine = MergeTree order by id;
insert into ${db}.kept values (7);
"

# Without the setting a BACKUP TABLE stores no CREATE DATABASE, so RESTORE ALL into a server
# where the database is gone fails with UNKNOWN_DATABASE. The setting stores it.
${CLICKHOUSE_CLIENT} --query "
backup table ${db}.kept to ${backup} settings backup_create_database_for_tables = 1;
" | grep -o "BACKUP_CREATED"

${CLICKHOUSE_CLIENT} --query "drop database ${db} sync"

${CLICKHOUSE_CLIENT} --query "restore all from ${backup}" | grep -o "RESTORED"

# The database is recreated from the stored definition (comment carried through), with only the
# backed-up table and its data; the sibling table is not in the backup.
${CLICKHOUSE_CLIENT} -m --query "
select comment from system.databases where name = '${db}';
select id from ${db}.kept order by id;
select name from system.tables where database = '${db}' order by name;
"

${CLICKHOUSE_CLIENT} --query "drop database ${db} sync"
