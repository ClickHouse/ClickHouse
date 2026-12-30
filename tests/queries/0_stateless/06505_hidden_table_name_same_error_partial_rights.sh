#!/usr/bin/env bash
# Tags: zookeeper

# A user who can see a name is told that it does not exist. A right on another object, for example on dictionaries, does not make a table visible.
# https://github.com/ClickHouse/ClickHouse/issues/137026, https://github.com/ClickHouse/ClickHouse/issues/135488

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./06505_hidden_name.lib
. "$CUR_DIR"/06505_hidden_name.lib

u_show="u_show_$u"
u_drop_view="u_drop_view_$u"
u_drop_dictionary="u_drop_dictionary_$u"
u_show_dictionaries="u_show_dictionaries_$u"
u_alter_delete="u_alter_delete_$u"
u_alter_update="u_alter_update_$u"
all_users="$u_show, $u_drop_view, $u_drop_dictionary, $u_show_dictionaries, $u_alter_delete, $u_alter_update"

function cleanup()
{
    drop_objects "
        DROP DATABASE IF EXISTS $hid;
        DROP USER IF EXISTS $all_users;
    "
}
trap cleanup EXIT

${CLICKHOUSE_CLIENT} -mq "
    CREATE DATABASE $hid;
    CREATE TABLE $hid.hid_mt (x UInt8, s String) ENGINE = MergeTree ORDER BY x SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
    CREATE TABLE $hid.hid_mem (x UInt8) ENGINE = Memory;
    CREATE VIEW $hid.hid_view AS SELECT 1 AS x;
    CREATE DICTIONARY $hid.hid_dict (x UInt64, v UInt8) PRIMARY KEY x SOURCE(CLICKHOUSE(TABLE 'hid_mem' DB '$hid')) LIFETIME(0) LAYOUT(FLAT());

    CREATE USER $all_users IDENTIFIED WITH no_password;
    GRANT ALL ON $own.* TO $all_users;
    GRANT CLUSTER ON *.* TO $u_show;
    GRANT SHOW TABLES ON $hid.*, SHOW TABLES ON $absent_db.* TO $u_show;
    GRANT DROP VIEW ON $hid.* TO $u_drop_view;
    GRANT DROP DICTIONARY ON $hid.*, DROP DICTIONARY ON $absent_db.* TO $u_drop_dictionary;
    GRANT SHOW DICTIONARIES ON $hid.* TO $u_show_dictionaries;
    GRANT ALTER DELETE ON $hid.* TO $u_alter_delete;
    GRANT ALTER UPDATE ON $hid.* TO $u_alter_update;
"

section "A user who can see the names is told that they do not exist"
start codes "$u_show" "SELECT count() FROM %D.%T"
start codes "$u_show" "SELECT 1 IN (SELECT x FROM %D.%T)"
start codes "$u_show" "SELECT count() FROM (SELECT * FROM loop(%D.%T) LIMIT 1) WHERE 0"
start codes "$u_show" "INSERT INTO %D.%T SELECT 1, '' WHERE 0"
start codes "$u_show" "DELETE FROM %D.%T WHERE 0"
start codes "$u_show" "ALTER TABLE %D.%T UPDATE _row_exists = 0 WHERE 0"
start codes "$u_show" "ALTER TABLE %D.%T ON CLUSTER test_shard_localhost MODIFY QUERY SELECT 1 AS x FORMAT Null" hid_view
start codes "$u_show" "DESCRIBE TABLE %D.%T FORMAT Null"
start codes "$u_show" "SYSTEM START MERGES %D.%T"
start codes "$u_show" "TRUNCATE TABLE %D.%T"
start codes "$u_show" "TRUNCATE TABLE IF EXISTS %D.%T"
start codes "$u_show" "SHOW TABLES FROM %D LIKE 'nothing'"

section "A right to delete or to update"
for user in "$u_alter_delete" "$u_alter_update"
do
    for table in hid_mt hid_mem
    do
        start codes "$user" "ALTER TABLE %D.%T UPDATE _row_exists = 0 WHERE 0" $table
        start codes "$user" "UPDATE %D.%T SET _row_exists = 0 WHERE 0" $table
        start codes "$user" "ALTER TABLE %D.%T DELETE WHERE 0" $table
    done
done

section "A right on dictionaries does not make a table visible"
for user in "$u_drop_dictionary" "$u_show_dictionaries"
do
    # The missing database is visible only to the first user, so it is not compared.
    for template in "DROP TABLE %D.%T" "DROP DICTIONARY %D.%T" "TRUNCATE TABLE %D.%T" "DROP TABLE IF EXISTS %D.%T" "DROP VIEW IF EXISTS %D.%T"
    do
        start compare "$user" "$template" "$hid hid_mt" "$hid hid_view" "$hid absent_table"
    done
    start codes "$user" "DROP TABLE %D.%T"
done
start codes "$u_show_dictionaries" "DROP DICTIONARY %D.%T" hid_dict

section "A right to drop a view or a dictionary, but not a table"
finish
codes "$u_drop_view" "DROP TABLE %D.%T" hid_view
${CLICKHOUSE_CURL} -sS "$CLICKHOUSE_URL" -d "CREATE VIEW $hid.hid_view AS SELECT 1 AS x"
codes "$u_drop_view" "DROP VIEW %D.%T" hid_view
codes "$u_drop_view" "DROP TABLE %D.%T" hid_mt
codes "$u_drop_dictionary" "DROP TABLE %D.%T" hid_dict
codes "$u_drop_dictionary" "DROP DICTIONARY %D.%T" hid_dict

check_hidden_tables
