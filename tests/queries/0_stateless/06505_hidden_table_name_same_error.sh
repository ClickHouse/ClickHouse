#!/usr/bin/env bash
# Tags: no-fasttest, no-ordinary-database, shard, zookeeper
#       no-fasttest: the functions over a TimeSeries table need the PromQL parser.
#       no-ordinary-database: KeeperMap.

# A user without any right on a name gets the same answer whether the table (or the database) exists or not.
# https://github.com/ClickHouse/ClickHouse/issues/137026, https://github.com/ClickHouse/ClickHouse/issues/135488

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

own="${CLICKHOUSE_DATABASE}"
hid="${CLICKHOUSE_DATABASE}_hid"
absent_db="${CLICKHOUSE_DATABASE}_nodb"
lake_db="${CLICKHOUSE_DATABASE}_lake"
replicated_db="${CLICKHOUSE_DATABASE}_replicated"
u="${CLICKHOUSE_TEST_UNIQUE_NAME}"
u_none="u_none_$u"
u_show="u_show_$u"
u_full="u_full_$u"
u_drop_view="u_drop_view_$u"
u_drop_dictionary="u_drop_dictionary_$u"
u_show_dictionaries="u_show_dictionaries_$u"
u_alter_delete="u_alter_delete_$u"
u_alter_update="u_alter_update_$u"
u_no_cluster="u_no_cluster_$u"
u_limited="u_limited_$u"
u_roles="u_roles_$u"
r_hid="r_hid_$u"
r_none="r_none_$u"
all_users="$u_none, $u_show, $u_full, $u_drop_view, $u_drop_dictionary, $u_show_dictionaries, $u_alter_delete, $u_alter_update, $u_no_cluster"

output_file="${CLICKHOUSE_TMP}/$u.output"
local_dir="${CLICKHOUSE_TMP}/$u.local"

function cleanup()
{
    rm -rf "$local_dir" "$output_file".*
    # The view is dropped before its definer.
    ${CLICKHOUSE_CLIENT} -mq "
        DROP VIEW IF EXISTS $own.definer_secret;
        DROP DATABASE IF EXISTS $hid;
        DROP DATABASE IF EXISTS $lake_db;
        DROP DATABASE IF EXISTS $replicated_db;
        DROP USER IF EXISTS $all_users, $u_limited, $u_roles;
        DROP ROLE IF EXISTS $r_hid, $r_none;
    "
}
trap cleanup EXIT

# Distributed tables over clusters with a secret: the shards read as the user who runs the query.
secret_names=("$hid hid_mt" "$hid absent_table" "$absent_db hid_mt")
secret_tables=""
for name in "${secret_names[@]}"
do
    read -r db table <<< "$name"
    secret_tables+="
        CREATE TABLE $own.shards_${db}_$table (x String) ENGINE = Distributed('test_cluster_interserver_secret', '$db', '$table');
        CREATE TABLE $own.replicas_${db}_$table (x String) ENGINE = Distributed('test_cluster_one_shard_two_replicas', '$db', '$table');"
done

${CLICKHOUSE_CLIENT} --distributed_ddl_output_mode none --allow_experimental_time_series_table 1 --allow_database_iceberg 1 -mq "
    CREATE DATABASE $replicated_db ENGINE = Replicated('/test/$CLICKHOUSE_DATABASE/06505', 's1', 'r1');
    CREATE TABLE $replicated_db.repl_mt (x UInt8) ENGINE = MergeTree ORDER BY x;
    CREATE VIEW $replicated_db.repl_view AS SELECT 1 AS x;
    CREATE DICTIONARY $replicated_db.repl_dict (x UInt64, v UInt8) PRIMARY KEY x SOURCE(NULL()) LIFETIME(0) LAYOUT(FLAT());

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

    -- Nothing listens on the port, so a lookup in this database fails.
    ATTACH DATABASE $lake_db ENGINE = DataLakeCatalog('http://127.0.0.1:1/v1') SETTINGS catalog_type = 'rest', warehouse = 'w', auth_header = 'Authorization: Bearer a';

    CREATE TABLE $own.sink (x UInt8) ENGINE = Memory;
    CREATE TABLE $own.own_join (x UInt8, v UInt8) ENGINE = Join(ANY, LEFT, x) SETTINGS join_use_nulls = 1;
    CREATE TABLE $own.dist_$lake_db (x UInt8) ENGINE = Distributed('test_shard_localhost', '$lake_db', 'some_table');
    CREATE TABLE $own.dist_$absent_db (x UInt8) ENGINE = Distributed('test_shard_localhost', '$absent_db', 'some_table');
    -- A Distributed table warns about an empty name of the database.
    SET send_logs_level = 'error';
    CREATE TABLE $own.dist_current (x UInt8) ENGINE = Distributed('test_shard_localhost', '', 'shadowed');
    CREATE TABLE $hid.shadowed (x String) ENGINE = MergeTree ORDER BY x;
    INSERT INTO $hid.shadowed VALUES ('10'), ('2');
    CREATE TABLE $own.shards_rows (x UInt8) ENGINE = Distributed('test_cluster_interserver_secret', '$hid', 'shadowed');

    CREATE USER $all_users IDENTIFIED WITH no_password;
    GRANT ALL ON $own.* TO $all_users;
    GRANT CREATE TEMPORARY TABLE, TABLE ENGINE, REMOTE, CLUSTER ON *.* TO $all_users;
    REVOKE CLUSTER ON *.* FROM $u_no_cluster, $u_drop_dictionary;
    GRANT SHOW TABLES ON $hid.* TO $u_show;
    GRANT SHOW TABLES ON $absent_db.* TO $u_show;
    GRANT ALL ON $hid.* TO $u_full;
    GRANT ALL ON $absent_db.* TO $u_full;
    GRANT DROP VIEW ON $hid.* TO $u_drop_view;
    GRANT DROP DICTIONARY ON $hid.* TO $u_drop_dictionary;
    GRANT DROP DICTIONARY ON $absent_db.* TO $u_drop_dictionary;
    GRANT DROP DICTIONARY ON $replicated_db.* TO $u_drop_dictionary;
    GRANT SHOW DICTIONARIES ON $hid.* TO $u_show_dictionaries;
    GRANT ALTER DELETE ON $hid.* TO $u_alter_delete;
    GRANT ALTER UPDATE ON $hid.* TO $u_alter_update;

    CREATE USER $u_limited IDENTIFIED WITH plaintext_password BY 'full', plaintext_password BY 'limited' GRANTS (SELECT ON $own.*);
    GRANT SELECT ON $own.*, SELECT ON $hid.* TO $u_limited;
    CREATE ROLE $r_hid, $r_none;
    GRANT SELECT ON $hid.* TO $r_hid;
    CREATE USER $u_roles IDENTIFIED WITH no_password;
    GRANT SELECT ON $own.* TO $u_roles;
    GRANT $r_hid, $r_none TO $u_roles;
    SET DEFAULT ROLE $r_hid TO $u_roles;

    $secret_tables
    CREATE VIEW $own.definer_secret DEFINER = $u_none SQL SECURITY DEFINER AS SELECT x FROM $own.shards_${hid}_hid_mt ORDER BY x;
"

separator="~~~ the end of an answer ~~~"

# The current database and more settings of the requests.
current_database="$own"
settings=""

# answers USER TEMPLATE NAME...
# Runs the statement for each 'database table' name and prints the answers, one per line, or 'ok' for an empty one. %D and %T of
# the template are the database and the table; in the answers they are replaced with {name}.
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
        args+=(${args:+--next} -sS "${CLICKHOUSE_URL/database=$own/database=$current_database}&user=$user&allow_experimental_time_series_table=1&enable_lightweight_update=1$settings" --data-binary "$query" -w "\n$separator\n")
    done
    ${CLICKHOUSE_CURL} "${args[@]}" 2>&1 | while IFS= read -r line
    do
        if [[ "$line" == "$separator" ]]
        then
            read -r db table <<< "${names[$n]}"
            # shellcheck disable=SC2001
            answer=$(sed "s/ (version .*//; s/_subquery[0-9]*/_subquery/" <<< "$answer")
            [[ -n "$table" ]] && answer=${answer//$table/{table\}}
            answer=${answer//$db/{database\}}
            echo "${answer:-ok}"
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
    grep -o -E '\([A-Z_]+\)$' <<< "$1" | tr -d '()' | grep . || echo "$1"
}

# start FUNCTION...: runs the function in the background, eight at a time. `finish` prints the outputs in the order of the calls.
# In a build with a sanitizer the first error of each kind takes more than a second, because its stack trace is not in the cache.
started=0
function start()
{
    "$@" > "$output_file.$started" &
    started=$((started + 1))
    ((started % 8 != 0)) || wait
}

function finish()
{
    local i
    wait
    for ((i = 0; i < started; i++))
    do
        cat "$output_file.$i"
    done
    started=0
}

function section()
{
    finish
    echo "-- $1"
}

# compare USER TEMPLATE NAME...: one line if the whole answers for all the names are equal, or the different answers.
function compare()
{
    local user=$1 template=$2 all distinct
    shift 2
    all=$(answers "$user" "$template" "$@")
    distinct=$(sort -u <<< "$all")
    if [[ $(wc -l <<< "$distinct") != 1 ]]
    then
        echo "DIFFERENT: $template"
        paste -d'|' <(printf '    %s \n' "${@#"$CLICKHOUSE_DATABASE"_}") - <<< "$all"
    elif grep -q -E 'MergeTree|Memory|TimeSeries|[0-9a-f]{8}-[0-9a-f]{4}|/store/|/data/' <<< "$distinct"
    then
        echo "TELLS ABOUT THE OBJECT: $template: $distinct"
    else
        echo "$(code "$distinct"): $template"
    fi
}

# same USER TEMPLATE [HIDDEN_TABLE]...: compares the hidden tables, a missing table and a table of a missing database.
function same()
{
    local user=$1 template=$2 names=() table
    shift 2
    [[ $# == 0 ]] && set -- hid_mt
    for table in "$@"
    do
        names+=("$hid $table")
    done
    start compare "$user" "$template" "${names[@]}" "$hid absent_table" "$absent_db $1"
}

function same_database()
{
    start compare "$1" "$2" "$hid" "$absent_db"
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

# result USER TEMPLATE NAME [DESCRIPTION]
function result()
{
    echo "$(code "$(answers "$1" "$2" "$3")"): ${4:-$2}"
}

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
same "$u_none" "SELECT * FROM prometheusQuery(%D.%T, 'up', 0)" hid_ts hid_mt
same "$u_none" "SELECT * FROM timeSeriesSelector(%D.%T, 'up', min_time = 0, max_time = 1)" hid_ts hid_mt
same "$u_none" "SELECT * FROM timeSeriesSamples(%D.%T)" hid_ts hid_mt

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

section "A database on a server that does not answer"
# This database is not created on the server, because there it breaks every other query that reads system.tables.
mkdir -p "$local_dir"
cat > "$local_dir/users.xml" <<EOF
<clickhouse>
    <profiles><default></default></profiles>
    <quotas><default></default></quotas>
    <users>
        <default>
            <password></password>
            <networks><ip>::/0</ip></networks>
            <grants><query>GRANT SELECT ON default.*</query></grants>
        </default>
    </users>
</clickhouse>
EOF
${CLICKHOUSE_LOCAL} --path "$local_dir/data" -q "CREATE DATABASE remote_db ENGINE = Remote('127.0.0.1:1', 'db', 'default', '')"
for db in remote_db absent_db
do
    echo "
        SELECT * FROM $db.some_table;
        DESCRIBE $db.some_table(p = 1);
        EXPLAIN SYNTAX SELECT * FROM $db.some_table(p = 1);
        ALTER TABLE $db.some_table DELETE WHERE 1;
        UPDATE $db.some_table SET x = 1 WHERE 1;"
done > "$local_dir/queries.sql"
# Each answer is there twice.
${CLICKHOUSE_LOCAL} --path "$local_dir/data" --ignore-error --queries-file "$local_dir/queries.sql" -- --users_config="$local_dir/users.xml" 2>&1 \
    | grep -v -E '^(Received exception|\(query: )' | sed 's/DB::Exception: //; s/remote_db\|absent_db/{database}/g' | LC_ALL=C sort | uniq -c | sed 's/^ *//'

settings="&prefer_localhost_replica=1"
for template in \
    "SELECT * FROM %D.%T" \
    "SELECT x FROM $own.dist_%D ORDER BY x" \
    "SELECT x FROM $own.dist_%D GROUP BY x" \
    "SELECT DISTINCT x FROM $own.dist_%D" \
    "CREATE TABLE %D.%T (x UInt8) SETTINGS max_compress_block_size = 65536" \
    "CREATE TABLE $own.c2 AS %D.%T SETTINGS max_compress_block_size = 65536"
do
    start compare "$u_none" "$template" "$lake_db some_table" "$absent_db some_table"
done

# The shard refuses the name. This server does not look it up to compare the types of the columns, so an ordered read gives the answer
# of a plain read.
function same_as_plain_read()
{
    local prefix=$1 template plain ordered
    shift
    # Any of the two shards or replicas can be the first to answer.
    plain=$(answers "$u_none" "SELECT x FROM $own.${prefix}_%D_%T" "${secret_names[@]}" | sed 's/127\.0\.0\.2/127.0.0.1/g')
    echo "$(code "$(head -n1 <<< "$plain")"): $(head -n1 <<< "$plain" | grep -o 'Received from 127'): $prefix"
    for template in "$@"
    do
        ordered=$(answers "$u_none" "${template//%N/$own.${prefix}_%D_%T}" "${secret_names[@]}" | sed 's/127\.0\.0\.2/127.0.0.1/g')
        [[ "$ordered" == "$plain" ]] || printf 'DIFFERENT: %s over %s\n%s\n%s\n' "$template" "$prefix" "$plain" "$ordered"
    done
}

section "A cluster with a secret"
# A shard is read over the network. This server does not make its plan.
settings="&serialize_query_plan=0&prefer_localhost_replica=0"
start same_as_plain_read "shards" "SELECT x FROM %N ORDER BY x"
start same_as_plain_read "replicas" "SELECT x FROM %N ORDER BY x" "SELECT x FROM %N GROUP BY x" "SELECT DISTINCT x FROM %N"
settings="&serialize_query_plan=0&prefer_localhost_replica=1&automatic_parallel_replicas_mode=0"
settings+="&enable_parallel_replicas=1&max_parallel_replicas=2&parallel_replicas_for_non_replicated_merge_tree=1&cluster_for_parallel_replicas=test_cluster_one_shard_two_replicas"
start same_as_plain_read "replicas" "SELECT x FROM %N ORDER BY x"
settings="&serialize_query_plan=0&prefer_localhost_replica=0"
start result "$u_full" "SELECT x FROM $own.shards_%D_%T ORDER BY x" "$hid hid_mt" "a user with a right on the table"
start result "$u_full" "SELECT x FROM $own.definer_secret" "$hid hid_mt" "the shards read as the user, but this server reads as the definer, who has no right"

# The shards sort the strings '10', '2' and can read them, because they use more rights of the user than this server does.
settings="&serialize_query_plan=0&prefer_localhost_replica=0&password=limited"
start result "$u_limited" "SELECT x FROM $own.shards_rows ORDER BY x" "$hid shadowed" "the shards do not know the limit of the login"
settings="&serialize_query_plan=0&prefer_localhost_replica=0&role=$r_none&push_external_roles_in_interserver_queries=0"
start result "$u_roles" "SELECT x FROM $own.shards_rows ORDER BY x" "$hid shadowed" "the shards do not know the current role"
settings=""

section "A temporary table is read instead of a table of the current database"
for current_database in "$hid" "$own"
do
    settings="&prefer_localhost_replica=1&session_id=${u}_$current_database"
    result "$u_none" "CREATE TEMPORARY TABLE shadowed (x UInt8) ENGINE = Memory AS SELECT 7" "$hid"
    for template in "SELECT x FROM $own.dist_current" "SELECT x FROM $own.dist_current ORDER BY x" "SELECT DISTINCT x FROM $own.dist_current"
    do
        result "$u_none" "$template" "$hid"
    done
done
# The shard would sort the strings '10', '2' of the temporary table. With parallel replicas it leaves GROUP BY and DISTINCT to the
# initiator, unless the setting forbids that.
current_database="$own"
settings="&prefer_localhost_replica=1&distributed_group_by_no_merge=1&session_id=${u}_strings"
result "$u_none" "CREATE TEMPORARY TABLE shadowed (x String) ENGINE = Memory AS SELECT arrayJoin(['10', '2'])" "$hid"
echo "$(${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&user=$u_none$settings" -d "SELECT x FROM $own.dist_current" | sort | paste -sd ' '): SELECT x FROM $own.dist_current"
errors=""
for template in "SELECT x FROM $own.dist_current ORDER BY x" "SELECT x FROM $own.dist_current GROUP BY x" "SELECT DISTINCT x FROM $own.dist_current"
do
    answer=$(answers "$u_none" "$template" "$hid")
    echo "$(code "$answer"): $template"
    errors+="$answer"
done
echo "errors with the internal name of the temporary table: $(grep -c '_tmp_' <<< "$errors")"
settings=""

for settings in "" "&ignore_on_cluster_for_replicated_database=1"
do
    section "ON CLUSTER and a Replicated database $settings"
    for user in "$u_none" "$u_no_cluster"
    do
        for template in "DROP TABLE %D.%T" "DROP VIEW %D.%T" "TRUNCATE TABLE %D.%T" "TRUNCATE TABLE IF EXISTS %D.%T" "RENAME TABLE %D.%T TO %D.renamed"
        do
            template+=" ON CLUSTER test_shard_localhost"
            start compare "$user" "$template" "$replicated_db repl_mt" "$replicated_db repl_view" "$replicated_db absent_table" "$absent_db repl_mt"
        done
    done
    # A right on dictionaries does not make a table visible.
    start compare "$u_drop_dictionary" "TRUNCATE TABLE %D.%T ON CLUSTER test_shard_localhost" "$replicated_db repl_mt" "$replicated_db absent_table"
done
finish
settings+="&distributed_ddl_output_mode=none"
result "$u_drop_dictionary" "DROP DICTIONARY %D.%T ON CLUSTER test_shard_localhost" "$replicated_db repl_dict" "a dictionary that the user can drop"
${CLICKHOUSE_CURL} -sS "$CLICKHOUSE_URL" -d "SELECT name FROM system.tables WHERE database = '$replicated_db' ORDER BY name"
settings=""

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
codes "$u_drop_view" "DROP TABLE %D.%T" hid_view
${CLICKHOUSE_CURL} -sS "$CLICKHOUSE_URL" -d "CREATE VIEW $hid.hid_view AS SELECT 1 AS x"
codes "$u_drop_view" "DROP VIEW %D.%T" hid_view
codes "$u_drop_view" "DROP TABLE %D.%T" hid_mt
codes "$u_drop_dictionary" "DROP TABLE %D.%T" hid_dict
codes "$u_drop_dictionary" "DROP DICTIONARY %D.%T" hid_dict

section "Nothing hidden was changed"
${CLICKHOUSE_CURL} -sS "$CLICKHOUSE_URL" -d "SELECT name FROM system.tables WHERE database = '$hid' AND name LIKE 'hid%' ORDER BY name"
