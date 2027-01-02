#!/usr/bin/env bash
# Tags: no-fasttest, no-ordinary-database, no-replicated-database, shard, zookeeper
#       no-fasttest: the functions over a TimeSeries table need the PromQL parser.
#       no-ordinary-database: KeeperMap.
#       no-replicated-database: such a database runs a CREATE TABLE query without the user, so the names in it are not checked.

# A user without any right on a name gets the same answer whether the table (or the database) exists or not.
# https://github.com/ClickHouse/ClickHouse/issues/137026, https://github.com/ClickHouse/ClickHouse/issues/135488

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./06505_hidden_name.lib
. "$CUR_DIR"/06505_hidden_name.lib

u_none="u_none_$u"

function cleanup()
{
    drop_objects "
        DROP DATABASE IF EXISTS $hid;
        DROP USER IF EXISTS $u_none;
    "
}
trap cleanup EXIT

${CLICKHOUSE_CLIENT} --allow_experimental_time_series_table 1 -mq "
    CREATE DATABASE $hid;
    CREATE TABLE $hid.hid_mt (x UInt8, s String) ENGINE = MergeTree ORDER BY x;
    CREATE TABLE $hid.hid_mem (x UInt8) ENGINE = Memory;
    CREATE TABLE $hid.hid_set (x UInt8) ENGINE = Set;
    CREATE TABLE $hid.hid_join (x UInt8, v UInt8) ENGINE = Join(ANY, LEFT, x);
    CREATE TABLE $hid.hid_ts ENGINE = TimeSeries;
    CREATE TABLE $hid.hid_km (x UInt8, s UInt8) ENGINE = KeeperMap('/$CLICKHOUSE_DATABASE/06505') PRIMARY KEY x;
    CREATE VIEW $hid.hid_view AS SELECT 1 AS x;
    CREATE VIEW $hid.hid_param AS SELECT {p:UInt8} AS x;
    CREATE DICTIONARY $hid.hid_dict (x UInt64, v UInt8) PRIMARY KEY x SOURCE(CLICKHOUSE(TABLE 'hid_mem' DB '$hid')) LIFETIME(0) LAYOUT(FLAT());

    CREATE TABLE $own.sink (x UInt8) ENGINE = Memory;
    CREATE TABLE $own.own_join (x UInt8, v UInt8) ENGINE = Join(ANY, LEFT, x) SETTINGS join_use_nulls = 1;

    CREATE USER $u_none IDENTIFIED WITH no_password;
    GRANT ALL ON $own.* TO $u_none;
    GRANT CREATE TEMPORARY TABLE, TABLE ENGINE, REMOTE, CLUSTER ON *.* TO $u_none;
"

tables="hid_mt hid_mem hid_set hid_join hid_ts hid_view hid_param hid_dict"

section "Read"
# shellcheck disable=SC2086
same "$u_none" "SELECT * FROM %D.%T" $tables
same "$u_none" "SELECT count() FROM %D.%T"
same "$u_none" "SELECT * FROM %D.%T PREWHERE x"
same "$u_none" "SELECT * FROM %D.%T SETTINGS enable_table_namespaces = 1"
same "$u_none" "EXPLAIN SELECT * FROM %D.%T"
same "$u_none" "EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT * FROM %D.%T"
same "$u_none" "SELECT * FROM viewIfPermitted(SELECT x FROM %D.%T ELSE null('x UInt8'))"
same "$u_none" "SELECT 1 IN (%D.%T)" hid_mt hid_set
same "$u_none" "SELECT 1 IN %D.%T" hid_mt hid_set
same "$u_none" "SELECT joinGet(%D.%T, 'v', 1)" hid_join hid_mt
same "$u_none" "SELECT joinGet('%D.%T', 'v', 1)" hid_join hid_mt
same "$u_none" "SELECT * FROM loop(%D.%T)" hid_mt hid_dict
same "$u_none" "SELECT * FROM loop('%D', '%T')"
same "$u_none" "SELECT * FROM %D.%T(p = 1)" hid_param hid_view hid_mt
same "$u_none" "DESCRIBE %D.%T(p = 1)" hid_param hid_view hid_mt
same "$u_none" "CREATE VIEW $own.v AS SELECT * FROM %D.%T"
same "$u_none" "CREATE TABLE $own.c ENGINE = Memory AS SELECT * FROM %D.%T"
same "$u_none" "SELECT * FROM prometheusQuery(%D.%T, 'up', time = 0)" hid_ts hid_mt
same "$u_none" "SELECT * FROM prometheusQuery(database = '%D', table = '%T', query = 'up', time = 0)" hid_ts hid_mt
same "$u_none" "SELECT * FROM timeSeriesSelector(%D.%T, 'up', min_time = 0, max_time = 1)" hid_ts hid_mt
same "$u_none" "SELECT * FROM timeSeriesSamples(%D.%T)" hid_ts hid_mt
same "$u_none" "SELECT * FROM timeSeriesFindMetricFamilies(%D.%T)" hid_ts hid_mt

section "A name without a database"
current_database="$hid"
for template in "SELECT * FROM %T" "SELECT * FROM %T SETTINGS enable_table_namespaces = 1" "SELECT 1 IN (%T)" "INSERT INTO %T VALUES (1)" "DROP TABLE IF EXISTS %T"
do
    start compare "$u_none" "$template" "$hid hid_mt" "$hid hid_view" "$hid absent_table"
done
# The columns are not known yet when the sharding key is analyzed.
for template in "SELECT count() FROM remote('127.0.0.{1,2}', $own, sink, x IN (1, 2))" "SELECT count() FROM cluster('test_cluster_two_shards', $own.sink, x IN (1, 2))"
do
    start result "$u_none" "$template" "$hid hid_mt"
done
same "$u_none" "SELECT %T IN (1, 2) FROM $own.sink"
current_database="$own"
same "$u_none" "SELECT %D.%T IN (1, 2) FROM $own.sink"
same "$u_none" "SELECT %D.%T IN (1, 2) FROM $own.sink SETTINGS enable_table_namespaces = 1"

section "Write"
same "$u_none" "INSERT INTO %D.%T VALUES (1)" hid_mt hid_view hid_dict
same "$u_none" "INSERT INTO %D.%T SELECT 1"
same "$u_none" "INSERT INTO $own.sink SELECT x FROM %D.%T"
same "$u_none" "DELETE FROM %D.%T WHERE 1" hid_mt hid_mem hid_view

section "Alter and update"
for on_cluster in "" " ON CLUSTER test_shard_localhost"
do
    same "$u_none" "ALTER TABLE %D.%T$on_cluster UPDATE _row_exists = 0 WHERE 1" hid_mt hid_mem hid_km
    same "$u_none" "UPDATE %D.%T$on_cluster SET _row_exists = 0 WHERE 1" hid_mt hid_mem hid_km
    same "$u_none" "ALTER TABLE %D.%T$on_cluster UPDATE s = '' WHERE x" hid_mt hid_mem hid_km
    same "$u_none" "ALTER TABLE %D.%T$on_cluster DELETE WHERE 1" hid_mt hid_view hid_km
    same "$u_none" "ALTER TABLE %D.%T$on_cluster ADD COLUMN z UInt8 DEFAULT x" hid_mt hid_mem hid_dict
    same "$u_none" "ALTER TABLE %D.%T$on_cluster MODIFY QUERY SELECT 1" hid_mt hid_view
done

section "Describe"
same "$u_none" "DESCRIBE TABLE %D.%T" hid_mt hid_ts hid_view hid_dict
same "$u_none" "SHOW CREATE TABLE %D.%T" hid_mt hid_view hid_dict
same "$u_none" "SHOW CREATE VIEW %D.%T" hid_view hid_mt
same "$u_none" "SHOW CREATE DICTIONARY %D.%T" hid_dict hid_mt

section "Drop"
for if_exists in "" "IF EXISTS "
do
    same "$u_none" "DROP TABLE ${if_exists}%D.%T" hid_mt hid_view hid_dict
    same "$u_none" "DROP VIEW ${if_exists}%D.%T" hid_mt hid_view hid_dict
    same "$u_none" "DROP DICTIONARY ${if_exists}%D.%T" hid_mt hid_view hid_dict
    same "$u_none" "DETACH TABLE ${if_exists}%D.%T" hid_mt hid_view hid_dict
    same "$u_none" "TRUNCATE TABLE ${if_exists}%D.%T" hid_mt hid_view hid_dict
    same_database "$u_none" "DROP DATABASE ${if_exists}%D"
    same_database "$u_none" "DETACH DATABASE ${if_exists}%D"
    same_database "$u_none" "TRUNCATE DATABASE ${if_exists}%D"
    same_database "$u_none" "TRUNCATE ALL TABLES FROM ${if_exists}%D"
done

section "Databases"
same_database "$u_none" "SHOW TABLES FROM %D"
same_database "$u_none" "SHOW FULL TABLES FROM %D LIKE '%'"
same_database "$u_none" "SHOW DICTIONARIES FROM %D"
same_database "$u_none" "SELECT * FROM merge('%D', 'hid')"

section "SYSTEM"
same "$u_none" "SYSTEM STOP MERGES %D.%T"
same "$u_none" "SYSTEM START MOVES %D.%T"
same "$u_none" "SYSTEM SYNC REPLICA %D.%T"
same "$u_none" "SYSTEM RESTART REPLICA %D.%T"
same "$u_none" "SYSTEM FLUSH DISTRIBUTED %D.%T"
same "$u_none" "SYSTEM LOAD PRIMARY KEY %D.%T"
same "$u_none" "SYSTEM WAIT LOADING PARTS %D.%T"
same "$u_none" "SYSTEM REFRESH VIEW %D.%T" hid_view hid_mt
same "$u_none" "SYSTEM STOP VIEW %D.%T" hid_view hid_mt

section "Names in the definition of a table"
ttl="CREATE TABLE $own.ttl (d DateTime, x UInt8) ENGINE = MergeTree ORDER BY x TTL d DELETE WHERE"
same "$u_none" "$ttl x IN (SELECT x FROM %D.%T)" hid_mt hid_set
same "$u_none" "$ttl x IN %D.%T" hid_mt hid_set
same "$u_none" "$ttl joinGet(%D.%T, 'v', x)" hid_join hid_mt
same "$u_none" "$ttl dictGet(%D.%T, 'v', x)" hid_dict hid_mt
same "$u_none" "CREATE TABLE $own.dist (x UInt8) ENGINE = Distributed('test_shard_localhost', '$own', 'sink', x IN %D.%T)" hid_mt hid_set
same "$u_none" "CREATE TABLE $own.dist (x UInt8) ENGINE = Distributed('test_shard_localhost', '$own', 'sink', x IN (SELECT x FROM %D.%T))" hid_mt hid_set

section "The engine that decides which settings of CREATE TABLE belong to it"
settings="&default_table_engine=Memory"
same "$u_none" "CREATE TABLE $own.c AS %D.%T SETTINGS max_compress_block_size = 'abc'" hid_mt hid_mem hid_view
same "$u_none" "CREATE TABLE $own.c AS %D.%T SETTINGS max_compress_block_size = 65536" hid_mt hid_mem hid_view
settings=""
start result "$u_none" "CREATE TABLE $own.like_own_join AS %D.%T SETTINGS join_use_nulls = 1" "$own own_join" "a table that the user can see"
finish
${CLICKHOUSE_CURL} -sS "$CLICKHOUSE_URL" -d "SELECT engine_full FROM system.tables WHERE database = '$own' AND name = 'like_own_join'"

check_hidden_tables
