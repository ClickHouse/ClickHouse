#!/usr/bin/env bash
# Tags: no-fasttest, shard
#       no-fasttest: the functions over a TimeSeries table need the PromQL parser.

# A user without any right on a name gets the same answer whether the table (or the database) exists or not.
# https://github.com/ClickHouse/ClickHouse/issues/137026, https://github.com/ClickHouse/ClickHouse/issues/135488

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

own="${CLICKHOUSE_DATABASE}"
hid="${CLICKHOUSE_DATABASE}_hid"
absent_db="${CLICKHOUSE_DATABASE}_nodb"
u="${CLICKHOUSE_TEST_UNIQUE_NAME}"
u_none="u_none_$u"
u_show="u_show_$u"
u_full="u_full_$u"
u_drop_view="u_drop_view_$u"
u_drop_dictionary="u_drop_dictionary_$u"
u_show_dictionaries="u_show_dictionaries_$u"
all_users="$u_none, $u_show, $u_full, $u_drop_view, $u_drop_dictionary, $u_show_dictionaries"

function cleanup()
{
    ${CLICKHOUSE_CLIENT} -mq "
        DROP DATABASE IF EXISTS $hid;
        DROP USER IF EXISTS $all_users;
    "
}
cleanup
trap cleanup EXIT

${CLICKHOUSE_CLIENT} --allow_experimental_time_series_table 1 -mq "
    CREATE DATABASE $hid;
    CREATE TABLE $hid.hid_mt (x UInt8, s String) ENGINE = MergeTree ORDER BY x;
    CREATE TABLE $hid.hid_mem (x UInt8) ENGINE = Memory;
    CREATE TABLE $hid.hid_set (x UInt8) ENGINE = Set;
    CREATE TABLE $hid.hid_join (x UInt8, v UInt8) ENGINE = Join(ANY, LEFT, x);
    CREATE TABLE $hid.hid_ts ENGINE = TimeSeries;
    CREATE VIEW $hid.hid_view AS SELECT 1 AS x;
    CREATE VIEW $hid.hid_param AS SELECT {p:UInt8} AS x;
    CREATE DICTIONARY $hid.hid_dict (x UInt64, v UInt8) PRIMARY KEY x SOURCE(CLICKHOUSE(TABLE 'hid_mem' DB '$hid')) LIFETIME(0) LAYOUT(FLAT());

    CREATE TABLE $own.sink (x UInt8) ENGINE = Memory;

    CREATE USER $all_users IDENTIFIED WITH no_password;
    GRANT ALL ON $own.* TO $all_users;
    GRANT CREATE TEMPORARY TABLE, TABLE ENGINE, REMOTE ON *.* TO $all_users;
    GRANT SHOW TABLES ON $hid.* TO $u_show;
    GRANT SHOW TABLES ON $absent_db.* TO $u_show;
    GRANT ALL ON $hid.* TO $u_full;
    GRANT ALL ON $absent_db.* TO $u_full;
    GRANT DROP VIEW ON $hid.* TO $u_drop_view;
    GRANT DROP DICTIONARY ON $hid.* TO $u_drop_dictionary;
    GRANT DROP DICTIONARY ON $absent_db.* TO $u_drop_dictionary;
    GRANT SHOW DICTIONARIES ON $hid.* TO $u_show_dictionaries;
"

separator="~~~ the end of an answer ~~~"

# The current database of the requests.
current_database="$own"

# answers USER TEMPLATE NAME...
# Runs the statement for each 'database table' name and prints the answers, one per line. %D and %T of the template are the
# database and the table; in the answers they are replaced with {name}.
function answers()
{
    local user=$1 template=$2 name db table query args=() line n=0 answer=""
    shift 2
    local names=("$@")
    for name in "${names[@]}"
    do
        read -r db table <<< "$name"
        query=${template//%D/$db}
        query=${query//%T/$table}
        args+=(${args:+--next} -sS "${CLICKHOUSE_URL/database=$own/database=$current_database}&user=$user&allow_experimental_time_series_table=1" --data-binary "$query" -w "\n$separator\n")
    done
    ${CLICKHOUSE_CURL} "${args[@]}" 2>&1 | while IFS= read -r line
    do
        if [[ "$line" == "$separator" ]]
        then
            read -r db table <<< "${names[$n]}"
            # shellcheck disable=SC2001
            answer=$(sed "s/ (version .*//; s/_subquery[0-9]*/_subquery/" <<< "$answer")
            [[ -n "$table" ]] && answer=${answer//$table/{table\}}
            echo "${answer//$db/{database\}}"
            answer=""
            n=$((n + 1))
        elif [[ -n "$line" ]]
        then
            answer+="$line"
        fi
    done
}

# The code of an error, or the result.
function code()
{
    grep -o -E '\([A-Z_]+\)$' <<< "$1" | tr -d '()' | grep . || echo "${1:-ok}"
}

# same USER TEMPLATE [HIDDEN_TABLE]...
# Compares the whole answers for the hidden tables, for a missing table and for a table of a missing database.
function same()
{
    local user=$1 template=$2 names=() table distinct
    shift 2
    [[ $# == 0 ]] && set -- hid_mt
    for table in "$@"
    do
        names+=("$hid $table")
    done
    names+=("$hid absent_table" "$absent_db $1")
    distinct=$(answers "$user" "$template" "${names[@]}" | sort -u)
    if [[ $(wc -l <<< "$distinct") != 1 ]]
    then
        echo "DIFFERENT: $template"
        paste -d'|' <(printf '    %s \n' "${names[@]#"$CLICKHOUSE_DATABASE"_}") <(answers "$user" "$template" "${names[@]}")
        return
    fi
    if grep -q -E 'MergeTree|Memory|TimeSeries|[0-9a-f]{8}-[0-9a-f]{4}|/store/|/data/' <<< "$distinct"
    then
        echo "TELLS ABOUT THE OBJECT: $template: $distinct"
        return
    fi
    echo "$(code "$distinct"): $template"
}

# The same for a database.
function same_database()
{
    local user=$1 template=$2 distinct
    distinct=$(answers "$user" "$template" "$hid" "$absent_db" | sort -u)
    if [[ $(wc -l <<< "$distinct") == 1 ]]
    then
        echo "$(code "$distinct"): $template"
    else
        echo "DIFFERENT: $template"
        answers "$user" "$template" "$hid" "$absent_db" | sed 's/^/    /'
    fi
}

# codes USER TEMPLATE [TABLE]: the answers for a table, for a missing table and for a table of a missing database.
function codes()
{
    local user=$1 template=$2 table=${3:-hid_mt} answer result=""
    while IFS= read -r answer
    do
        result+="$(code "$answer") | "
    done < <(answers "$user" "$template" "$hid $table" "$hid absent_table" "$absent_db $table")
    echo "${result% | }: $template"
}

tables="hid_mt hid_mem hid_set hid_join hid_ts hid_view hid_param hid_dict"

echo "-- Read"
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
same "$u_none" "SELECT * FROM prometheusQuery(%D.%T, 'up', 0)" hid_ts hid_mt
same "$u_none" "SELECT * FROM timeSeriesSelector(%D.%T, 'up', min_time = 0, max_time = 1)" hid_ts hid_mt
same "$u_none" "SELECT * FROM timeSeriesSamples(%D.%T)" hid_ts hid_mt

echo "-- A name without a database"
current_database="$hid"
for template in "SELECT * FROM %T" "SELECT * FROM %T SETTINGS enable_table_namespaces = 1" "SELECT 1 IN (%T)" "INSERT INTO %T VALUES (1)" "DROP TABLE IF EXISTS %T"
do
    distinct=$(answers "$u_none" "$template" "$hid hid_mt" "$hid hid_view" "$hid absent_table" | sort -u)
    [[ $(wc -l <<< "$distinct") == 1 ]] && echo "$(code "$distinct"): $template" || printf 'DIFFERENT: %s\n%s\n' "$template" "$distinct"
done
current_database="$own"

echo "-- Write"
# shellcheck disable=SC2086
same "$u_none" "INSERT INTO %D.%T VALUES (1)" $tables
same "$u_none" "INSERT INTO %D.%T SELECT 1"
same "$u_none" "INSERT INTO $own.sink SELECT x FROM %D.%T"
same "$u_none" "DELETE FROM %D.%T WHERE 1" hid_mt hid_mem hid_view

echo "-- Describe"
# shellcheck disable=SC2086
same "$u_none" "DESCRIBE TABLE %D.%T" $tables
# shellcheck disable=SC2086
same "$u_none" "SHOW CREATE TABLE %D.%T" $tables
same "$u_none" "SHOW CREATE VIEW %D.%T" hid_view hid_mt
same "$u_none" "SHOW CREATE DICTIONARY %D.%T" hid_dict hid_mt

echo "-- Drop"
for if_exists in "" "IF EXISTS "
do
    # shellcheck disable=SC2086
    same "$u_none" "DROP TABLE ${if_exists}%D.%T" $tables
    # shellcheck disable=SC2086
    same "$u_none" "DROP VIEW ${if_exists}%D.%T" $tables
    # shellcheck disable=SC2086
    same "$u_none" "DROP DICTIONARY ${if_exists}%D.%T" $tables
    same "$u_none" "DETACH TABLE ${if_exists}%D.%T" hid_mt hid_view hid_dict
    same "$u_none" "TRUNCATE TABLE ${if_exists}%D.%T" hid_mt hid_view hid_dict
    same_database "$u_none" "DROP DATABASE ${if_exists}%D"
    same_database "$u_none" "DETACH DATABASE ${if_exists}%D"
    same_database "$u_none" "TRUNCATE DATABASE ${if_exists}%D"
    same_database "$u_none" "TRUNCATE ALL TABLES FROM ${if_exists}%D"
done

echo "-- Databases"
same_database "$u_none" "SHOW TABLES FROM %D"
same_database "$u_none" "SHOW FULL TABLES FROM %D LIKE '%'"
same_database "$u_none" "SHOW DICTIONARIES FROM %D"
same_database "$u_none" "SELECT * FROM merge('%D', 'hid')"

echo "-- SYSTEM"
same "$u_none" "SYSTEM STOP MERGES %D.%T"
same "$u_none" "SYSTEM START MOVES %D.%T"
same "$u_none" "SYSTEM SYNC REPLICA %D.%T"
same "$u_none" "SYSTEM RESTART REPLICA %D.%T"
same "$u_none" "SYSTEM FLUSH DISTRIBUTED %D.%T"
same "$u_none" "SYSTEM LOAD PRIMARY KEY %D.%T"
same "$u_none" "SYSTEM WAIT LOADING PARTS %D.%T"
same "$u_none" "SYSTEM REFRESH VIEW %D.%T" hid_view hid_mt
same "$u_none" "SYSTEM STOP VIEW %D.%T" hid_view hid_mt

echo "-- Names in the definition of a table"
ttl="CREATE TABLE $own.ttl (d DateTime, x UInt8) ENGINE = MergeTree ORDER BY x TTL d DELETE WHERE"
same "$u_none" "$ttl x IN (SELECT x FROM %D.%T)" hid_mt hid_set
same "$u_none" "$ttl x IN %D.%T" hid_mt hid_set
same "$u_none" "$ttl joinGet(%D.%T, 'v', x)" hid_join hid_mt
same "$u_none" "$ttl dictGet(%D.%T, 'v', x)" hid_dict hid_mt
same "$u_none" "CREATE TABLE $own.dist (x UInt8) ENGINE = Distributed('test_shard_localhost', '$own', 'sink', x IN %D.%T)" hid_mt hid_set
same "$u_none" "CREATE TABLE $own.dist (x UInt8) ENGINE = Distributed('test_shard_localhost', '$own', 'sink', x IN (SELECT x FROM %D.%T))" hid_mt hid_set

echo "-- A user who can see the names is told that they do not exist"
for user in "$u_show" "$u_full"
do
    codes "$user" "SELECT count() FROM %D.%T"
    codes "$user" "SELECT 1 IN (SELECT x FROM %D.%T)"
    codes "$user" "SELECT count() FROM (SELECT * FROM loop(%D.%T) LIMIT 1) WHERE 0"
    codes "$user" "INSERT INTO %D.%T SELECT 1, '' WHERE 0"
    codes "$user" "DELETE FROM %D.%T WHERE 0"
    codes "$user" "DESCRIBE TABLE %D.%T FORMAT Null"
    codes "$user" "SYSTEM START MERGES %D.%T"
    codes "$user" "TRUNCATE TABLE %D.%T"
    codes "$user" "TRUNCATE TABLE IF EXISTS %D.%T"
    codes "$user" "SHOW TABLES FROM %D LIKE 'nothing'"
done

echo "-- A right on dictionaries does not make a table visible"
for user in "$u_drop_dictionary" "$u_show_dictionaries"
do
    # The missing database is visible only to the first user.
    names=("$hid hid_mt" "$hid hid_view" "$hid absent_table")
    for template in "DROP TABLE %D.%T" "DROP DICTIONARY %D.%T" "TRUNCATE TABLE %D.%T" "DROP TABLE IF EXISTS %D.%T" "DROP VIEW IF EXISTS %D.%T"
    do
        distinct=$(answers "$user" "$template" "${names[@]}" | sort -u)
        [[ $(wc -l <<< "$distinct") == 1 ]] && echo "$(code "$distinct"): $template" || printf 'DIFFERENT: %s\n%s\n' "$template" "$distinct"
    done
    codes "$user" "DROP TABLE %D.%T"
done
codes "$u_show_dictionaries" "DROP DICTIONARY %D.%T" hid_dict

echo "-- A right to drop a view or a dictionary, but not a table"
codes "$u_drop_view" "DROP TABLE %D.%T" hid_view
${CLICKHOUSE_CLIENT} -mq "CREATE VIEW $hid.hid_view AS SELECT 1 AS x"
codes "$u_drop_view" "DROP VIEW %D.%T" hid_view
codes "$u_drop_view" "DROP TABLE %D.%T" hid_mt
codes "$u_drop_dictionary" "DROP TABLE %D.%T" hid_dict
codes "$u_drop_dictionary" "DROP DICTIONARY %D.%T" hid_dict

echo "-- Nothing hidden was changed"
${CLICKHOUSE_CLIENT} -q "SELECT name FROM system.tables WHERE database = '$hid' AND name LIKE 'hid%' ORDER BY name"
