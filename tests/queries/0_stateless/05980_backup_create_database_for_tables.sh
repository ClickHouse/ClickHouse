#!/usr/bin/env bash
# Tags: no-fasttest

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

db="db_${CLICKHOUSE_TEST_UNIQUE_NAME}"
user="user_${CLICKHOUSE_TEST_UNIQUE_NAME}"
backup() { echo "Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}_$1')"; }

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
backup table ${db}.kept to $(backup roundtrip) settings backup_create_database_for_tables = 1;
" | grep -o "BACKUP_CREATED"

${CLICKHOUSE_CLIENT} --query "drop database ${db} sync"

${CLICKHOUSE_CLIENT} --query "restore all from $(backup roundtrip)" | grep -o "RESTORED"

# The database is recreated from the stored definition (comment carried through), with only the
# backed-up table and its data; the sibling table is not in the backup.
${CLICKHOUSE_CLIENT} -m --query "
select comment from system.databases where name = '${db}';
select id from ${db}.kept order by id;
select name from system.tables where database = '${db}' order by name;
"

# The stored CREATE DATABASE can carry engine credentials, so the setting requires BACKUP on the
# whole database, not just the table.
${CLICKHOUSE_CLIENT} -m --query "
drop user if exists ${user};
create user ${user};
grant backup on ${db}.kept to ${user};
grant cluster on *.* to ${user};
grant write on DISK to ${user};
"

# The check runs on both the local and the ON CLUSTER entrypoints (the latter checks on the
# initiator before dispatching, since workers run with full access).
echo "table grant + setting: rejected"
${CLICKHOUSE_CLIENT} --user "${user}" --query "
backup table ${db}.kept to $(backup denied) settings backup_create_database_for_tables = 1;
" 2>&1 | grep -m1 -o "ACCESS_DENIED"

echo "table grant + setting on cluster: rejected"
${CLICKHOUSE_CLIENT} --user "${user}" --query "
backup table ${db}.kept on cluster test_shard_localhost to $(backup denied_cluster) settings backup_create_database_for_tables = 1;
" 2>&1 | grep -m1 -o "ACCESS_DENIED"

echo "table grant, no setting: allowed"
${CLICKHOUSE_CLIENT} --user "${user}" --query "
backup table ${db}.kept to $(backup nodef);
" | grep -o "BACKUP_CREATED"

echo "database grant + setting: allowed"
${CLICKHOUSE_CLIENT} --query "grant backup on ${db}.* to ${user}"
${CLICKHOUSE_CLIENT} --user "${user}" --query "
backup table ${db}.kept to $(backup allowed) settings backup_create_database_for_tables = 1;
" | grep -o "BACKUP_CREATED"

echo "database grant + setting on cluster: allowed"
${CLICKHOUSE_CLIENT} --user "${user}" --query "
backup table ${db}.kept on cluster test_shard_localhost to $(backup allowed_cluster) settings backup_create_database_for_tables = 1;
" | grep -m1 -o "BACKUP_CREATED"

${CLICKHOUSE_CLIENT} -m --query "
drop user ${user};
drop database ${db} sync;
"
