#!/usr/bin/env bash
# Tags: no-fasttest, shard, zookeeper
#       no-fasttest: DataLakeCatalog.

# A user without any right on a name gets the same answer whether the table exists or not, also when the name belongs to a table on a shard,
# to a database on another server or to a Replicated database.
# https://github.com/ClickHouse/ClickHouse/issues/137026, https://github.com/ClickHouse/ClickHouse/issues/135488

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./06505_hidden_name.lib
. "$CUR_DIR"/06505_hidden_name.lib

lake_db="${CLICKHOUSE_DATABASE}_lake"
replicated_db="${CLICKHOUSE_DATABASE}_replicated"
u_none="u_none_$u"
u_full="u_full_$u"
u_no_cluster="u_no_cluster_$u"
u_drop_dictionary="u_drop_dictionary_$u"
u_create_dictionary="u_create_dictionary_$u"
u_limited="u_limited_$u"
u_roles="u_roles_$u"
r_hid="r_hid_$u"
r_none="r_none_$u"

local_dir="${CLICKHOUSE_TMP}/$u.local"

function cleanup()
{
    rm -rf "$local_dir"
    drop_objects "
        DROP DATABASE IF EXISTS $hid;
        DROP DATABASE IF EXISTS $lake_db;
        DROP DATABASE IF EXISTS $replicated_db;
        DROP USER IF EXISTS $u_none, $u_full, $u_no_cluster, $u_drop_dictionary, $u_create_dictionary, $u_limited, $u_roles;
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

${CLICKHOUSE_CLIENT} --distributed_ddl_output_mode none --allow_database_iceberg 1 -mq "
    CREATE DATABASE $replicated_db ENGINE = Replicated('/test/$CLICKHOUSE_DATABASE/06505', 's1', 'r1');
    CREATE TABLE $replicated_db.repl_mt (x UInt8) ENGINE = MergeTree ORDER BY x;
    CREATE VIEW $replicated_db.repl_view AS SELECT 1 AS x;
    CREATE DICTIONARY $replicated_db.repl_dict (x UInt64, v UInt8) PRIMARY KEY x SOURCE(NULL()) LIFETIME(0) LAYOUT(FLAT());

    CREATE DATABASE $hid;
    CREATE TABLE $hid.hid_mt (x UInt8, s String) ENGINE = MergeTree ORDER BY x;
    CREATE DICTIONARY $hid.hid_dict (x UInt64, v UInt8) PRIMARY KEY x SOURCE(NULL()) LIFETIME(0) LAYOUT(FLAT());

    -- Nothing listens on the port, so a lookup in this database fails.
    ATTACH DATABASE $lake_db ENGINE = DataLakeCatalog('http://127.0.0.1:1/v1') SETTINGS catalog_type = 'rest', warehouse = 'w', auth_header = 'Authorization: Bearer a';

    CREATE TABLE $own.dist_$lake_db (x UInt8) ENGINE = Distributed('test_shard_localhost', '$lake_db', 'some_table');
    CREATE TABLE $own.dist_$absent_db (x UInt8) ENGINE = Distributed('test_shard_localhost', '$absent_db', 'some_table');
    -- A Distributed table warns about an empty name of the database.
    SET send_logs_level = 'error';
    CREATE TABLE $own.dist_current (x UInt8) ENGINE = Distributed('test_shard_localhost', '', 'shadowed');
    CREATE TABLE $hid.shadowed (x String) ENGINE = MergeTree ORDER BY x;
    INSERT INTO $hid.shadowed VALUES ('10'), ('2');
    CREATE TABLE $own.shards_rows (x UInt8) ENGINE = Distributed('test_cluster_interserver_secret', '$hid', 'shadowed');

    CREATE USER $u_none, $u_full, $u_no_cluster, $u_drop_dictionary IDENTIFIED WITH no_password;
    GRANT ALL ON $own.* TO $u_none, $u_full, $u_no_cluster, $u_drop_dictionary;
    GRANT CREATE TEMPORARY TABLE, TABLE ENGINE, REMOTE ON *.* TO $u_none, $u_full, $u_no_cluster, $u_drop_dictionary;
    GRANT CLUSTER ON *.* TO $u_none, $u_full;
    GRANT ALL ON $hid.* TO $u_full;
    GRANT DROP DICTIONARY ON $replicated_db.* TO $u_drop_dictionary;
    CREATE USER $u_create_dictionary IDENTIFIED WITH no_password;
    GRANT CREATE DICTIONARY ON $hid.*, CLUSTER ON *.* TO $u_create_dictionary;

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

function server_that_does_not_answer()
{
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
            UPDATE $db.some_table SET x = 1 WHERE 1;
            CREATE OR REPLACE TABLE $db.some_table (x UInt8) ENGINE = Memory;
            CREATE OR REPLACE VIEW $db.some_table AS SELECT 1;"
    done > "$local_dir/queries.sql"
    # Each answer is there twice.
    ${CLICKHOUSE_LOCAL} --path "$local_dir/data" --ignore-error --queries-file "$local_dir/queries.sql" -- --users_config="$local_dir/users.xml" 2>&1 \
        | grep -v -E '^(Received exception|\(query: )' | sed 's/DB::Exception: //; s/remote_db\|absent_db/{database}/g' | LC_ALL=C sort | uniq -c | sed 's/^ *//'
}

section "A database on a server that does not answer"
start server_that_does_not_answer
settings="&prefer_localhost_replica=1"
for template in \
    "SELECT * FROM %D.%T" \
    "SELECT x FROM $own.dist_%D ORDER BY x" \
    "SELECT x FROM $own.dist_%D GROUP BY x" \
    "SELECT DISTINCT x FROM $own.dist_%D" \
    "CREATE TABLE %D.%T (x UInt8) SETTINGS max_compress_block_size = 65536" \
    "CREATE TABLE $own.c2 AS %D.%T SETTINGS max_compress_block_size = 65536" \
    "CREATE OR REPLACE TABLE %D.%T (x UInt8) ENGINE = Memory" \
    "REPLACE TABLE %D.%T (x UInt8) ENGINE = Memory" \
    "CREATE OR REPLACE VIEW %D.%T AS SELECT 1"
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
finish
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

section "A dictionary is replaced only with the right to drop it"
finish
definition="(x UInt64, v UInt8) PRIMARY KEY x SOURCE(NULL()) LIFETIME(0) LAYOUT(FLAT())"
for template in "CREATE OR REPLACE DICTIONARY %D.%T" "REPLACE DICTIONARY %D.%T" "CREATE OR REPLACE DICTIONARY %D.%T ON CLUSTER test_shard_localhost" "REPLACE DICTIONARY %D.%T ON CLUSTER test_shard_localhost"
do
    echo "$template: $(answers "$u_create_dictionary" "$template $definition" "$hid hid_dict" | sed "s/DB::Exception: //; s/$u_create_dictionary/{user}/g")"
done
