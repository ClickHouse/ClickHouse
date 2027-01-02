#!/usr/bin/env bash
# An error about a table or a dictionary that is given by its UUID does not name an object that the user cannot see.

# The server log would add stack traces to the errors.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

HIDDEN="${CLICKHOUSE_DATABASE}_hidden"
OWN="${CLICKHOUSE_DATABASE}_own"
USER_PREFIX="u_${CLICKHOUSE_TEST_UNIQUE_NAME}"
USERS=(nobody tenant column reader show_all dict_get show_dicts dict_reader)

function cleanup()
{
    ${CLICKHOUSE_CLIENT} -mq "
        DROP DATABASE IF EXISTS ${OWN} SYNC;
        DROP DATABASE IF EXISTS ${HIDDEN} SYNC;
        $(printf "DROP USER IF EXISTS ${USER_PREFIX}_%s;" "${USERS[@]}")
    "
}
cleanup
trap cleanup EXIT

${CLICKHOUSE_CLIENT} -mq "
    CREATE DATABASE ${HIDDEN} ENGINE = Atomic;
    CREATE TABLE ${HIDDEN}.mt (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY a;
    INSERT INTO ${HIDDEN}.mt VALUES (1, 1);
    CREATE TABLE ${HIDDEN}.lg (a UInt64) ENGINE = Log;
    CREATE VIEW ${HIDDEN}.vw AS SELECT 1 AS a;
    CREATE DICTIONARY ${HIDDEN}.dict (id UInt64, v String) PRIMARY KEY id
        SOURCE(CLICKHOUSE(QUERY 'SELECT 1 AS id, \'one\' AS v')) LAYOUT(FLAT()) LIFETIME(0);

    CREATE TABLE ${HIDDEN}.parts (key UInt64, value UInt64) ENGINE = MergeTree ORDER BY key
        SETTINGS distributed_index_analysis_min_parts_to_activate = 0, distributed_index_analysis_min_indexes_bytes_to_activate = 0;
    SYSTEM STOP MERGES ${HIDDEN}.parts;
    $(printf "INSERT INTO ${HIDDEN}.parts SELECT number + %s0000, number FROM numbers(10000);" {0..5})

    CREATE DATABASE ${OWN} ENGINE = Atomic;
    CREATE TABLE ${OWN}.t (a UInt64) ENGINE = MergeTree ORDER BY a;

    $(printf "CREATE USER ${USER_PREFIX}_%s IDENTIFIED WITH no_password;" "${USERS[@]}")
    GRANT CREATE TEMPORARY TABLE, CLUSTER, TABLE ENGINE ON *.* TO ${USER_PREFIX}_tenant;
    GRANT SELECT, INSERT ON ${OWN}.t TO ${USER_PREFIX}_tenant;
    GRANT ALTER DELETE ON ${OWN}.t TO ${USER_PREFIX}_tenant;
    GRANT CREATE VIEW, CREATE TABLE, dictGet ON ${OWN}.* TO ${USER_PREFIX}_tenant;
    GRANT dictGet ON default.* TO ${USER_PREFIX}_tenant;
    GRANT SELECT(a) ON ${HIDDEN}.mt TO ${USER_PREFIX}_column;
    GRANT SELECT(key) ON ${HIDDEN}.parts TO ${USER_PREFIX}_column;
    GRANT SELECT ON ${HIDDEN}.mt TO ${USER_PREFIX}_reader;
    GRANT SELECT ON ${HIDDEN}.lg TO ${USER_PREFIX}_reader;
    GRANT SELECT ON ${HIDDEN}.parts TO ${USER_PREFIX}_reader;
    GRANT SHOW TABLES, CREATE TEMPORARY TABLE ON *.* TO ${USER_PREFIX}_show_all;
    GRANT TABLE ENGINE ON Memory TO ${USER_PREFIX}_show_all;
    GRANT dictGet ON ${HIDDEN}.dict TO ${USER_PREFIX}_dict_get;
    GRANT CREATE TABLE ON ${OWN}.* TO ${USER_PREFIX}_dict_get;
    GRANT TABLE ENGINE ON MergeTree TO ${USER_PREFIX}_dict_get;
    GRANT SHOW DICTIONARIES ON ${HIDDEN}.* TO ${USER_PREFIX}_show_dicts;
    GRANT SELECT ON ${HIDDEN}.dict TO ${USER_PREFIX}_dict_reader;
    GRANT CREATE TEMPORARY TABLE ON *.* TO ${USER_PREFIX}_dict_reader;
"

function uuid_of()
{
    ${CLICKHOUSE_CLIENT} --query "SELECT uuid FROM system.tables WHERE database = '$1' AND name = '$2'"
}
MT=$(uuid_of "${HIDDEN}" mt)
LG=$(uuid_of "${HIDDEN}" lg)
VW=$(uuid_of "${HIDDEN}" vw)
DICT=$(uuid_of "${HIDDEN}" dict)
ONE=$(uuid_of system one)
DB=$(${CLICKHOUSE_CLIENT} --query "SELECT uuid FROM system.databases WHERE name = '${HIDDEN}'")
UNKNOWN=$(${CLICKHOUSE_CLIENT} --query "SELECT generateUUIDv4()")

# Runs the query for one UUID, which stands for `@`, and prints the result or the code and the message of the error.
# Usage: answer USER UUID QUERY [CLIENT OPTIONS]
function answer()
{
    ${CLICKHOUSE_CLIENT} --user "${USER_PREFIX}_$1" "${@:4}" --query "${3//@/$2}" 2>&1 \
        | sed -n -E \
            -e 's/^.*There was an error on \[[^]]*\]: Code: ([0-9]+)\. DB::Exception: (.*)$/\1: \2/' \
            -e 's/^Code: ([0-9]+)\. DB::Exception: Received from [^ ]+ DB::Exception: (.*)$/\1: \2/' \
            -e 's/(: In scope .*)?\. \([A-Z_]+\).*$//' \
            -e "s/$2/UUID/g; s/${USER_PREFIX}_//g; s/${HIDDEN}/hidden_db/g; s/${OWN}/own_db/g; s/${CLICKHOUSE_DATABASE}/current_db/g" \
            -e '/^[0-9]+/p; /hidden_db/p' \
        | uniq
}

# The different answers for all the UUIDs: a table of each kind, the database and a UUID that nothing has.
function answers()
{
    local uuid
    for uuid in "$MT" "$LG" "$VW" "$DICT" "$DB" "$UNKNOWN"; do answer "$1" "$uuid" "${@:2}"; done | sort -u
}

ANALYZE="SELECT count() FROM mergeTreeAnalyzeIndexesUUID('@')"

echo "-- mergeTreeAnalyzeIndexesUUID without a right on the table: one answer"
answers nobody "$ANALYZE"
answers nobody "EXPLAIN QUERY TREE $ANALYZE"
answers nobody "SELECT count() FROM viewIfPermitted(SELECT part_name FROM mergeTreeAnalyzeIndexesUUID('@') ELSE null('part_name String'))"

echo "-- the UUID of another table after the name of an own table"
answers tenant "DESCRIBE TABLE ${OWN}.t UUID '@'"
answers tenant "CREATE MATERIALIZED VIEW ${OWN}.mv TO ${OWN}.t UUID '@' AS SELECT 1::UInt64 AS a"
echo "-- the same on a host that runs the query without the user"
answers tenant "CREATE MATERIALIZED VIEW ${OWN}.mv ON CLUSTER test_shard_localhost TO ${OWN}.t UUID '@' AS SELECT 1::UInt64 AS a" \
    --distributed_ddl_output_mode throw

echo "-- a dictionary without a right on it: one answer"
answers nobody "SELECT dictGet('@', 'v', 1::UInt64)"
answers tenant "SELECT * FROM dictionary('@')"
answers tenant "SELECT dictHas('@', 1::UInt64)"
echo "-- the same for a UUID in upper case"
for uuid in "$DICT" "$UNKNOWN"; do answer tenant "$(echo "$uuid" | tr 'a-f' 'A-F')" "SELECT dictHas('@', 1::UInt64)"; done | sort -u
echo "-- the same when the query is stored and executed later without the user"
answers tenant "ALTER TABLE ${OWN}.t DELETE WHERE dictHas('@', a) SETTINGS mutations_sync = 2"
answers tenant "CREATE TABLE ${OWN}.c (a UInt64, h UInt8 MATERIALIZED dictHas('@', a), s String MATERIALIZED dictGet('@', 'v', a::Dynamic))
    ENGINE = MergeTree ORDER BY a"
answers tenant "CREATE TABLE ${OWN}.e ON CLUSTER test_shard_localhost (id UInt64, v String) ENGINE = Dictionary('@')" \
    --distributed_ddl_output_mode throw
answers tenant "CREATE TABLE ${OWN}.f (id UInt64, v String) AS dictionary('@')"

echo "-- the queries of these users in the query log, and those that have the hidden database in the missing privileges"
${CLICKHOUSE_CLIENT} -mq "
    SYSTEM FLUSH LOGS query_log;
    SELECT count() > 0, countIf(arrayExists(x -> position(x, '${HIDDEN}') > 0, missing_privileges))
    FROM system.query_log
    WHERE current_database = currentDatabase() AND event_date >= yesterday() AND event_time >= now() - 600
        AND type = 'ExceptionBeforeStart' AND user IN ('${USER_PREFIX}_nobody', '${USER_PREFIX}_tenant');
"

echo "-- a user with a right on the object gets the result or the exact error"
answer reader "$MT" "$ANALYZE"
answer reader "$LG" "$ANALYZE"
answer column "$MT" "$ANALYZE"
answer show_all "$UNKNOWN" "$ANALYZE"
answer show_all "$UNKNOWN" "SELECT dictGet('@', 'v', 1::UInt64)"
echo "-- the UUID of a temporary table is like a UUID that no table has"
answer show_all "$UNKNOWN" "CREATE TEMPORARY TABLE tmp UUID '@' (a UInt64);
    SELECT 1, name FROM system.tables WHERE is_temporary AND uuid = '@'; $ANALYZE"
echo "-- a user with a right on the dictionary"
answer dict_get "$DICT" "$ANALYZE"
answer dict_get "$DICT" "SELECT 1, dictGet('@', 'v', 1::UInt64)"
answer dict_get "$DICT" "CREATE TABLE ${OWN}.d (a UInt64, h UInt8 MATERIALIZED dictHas('@', a)) ENGINE = MergeTree ORDER BY a"
${CLICKHOUSE_CLIENT} -mq "INSERT INTO ${OWN}.d VALUES (1), (2); SELECT a, h FROM ${OWN}.d ORDER BY a"
answer dict_reader "$DICT" "SELECT * FROM dictionary('@')"
echo "-- SELECT on this table is given to everyone, without SHOW TABLES"
answer nobody "$ONE" "$ANALYZE"
echo "-- SHOW DICTIONARIES on the database shows its dictionary and not its table"
answer show_dicts "$DICT" "$ANALYZE"
answer show_dicts "$LG" "$ANALYZE"

echo "-- distributed index analysis: the replica runs the function as the user, who needs SELECT on the whole table"
# The second replica (127.0.0.2) is not guaranteed to be up, and one that cannot be reached is counted as unavailable.
# The statistics and the query condition cache would leave one part for the analysis, and only one replica gets it.
for user in reader column; do
    query_id="${CLICKHOUSE_TEST_UNIQUE_NAME}_${user}_${RANDOM}${RANDOM}"
    answer "$user" "$UNKNOWN" "SELECT count(), sum(key) FROM ${HIDDEN}.parts WHERE key < 1000
        SETTINGS enable_parallel_replicas = 0, cluster_for_parallel_replicas = 'test_cluster_one_shard_two_replicas', max_parallel_replicas = 10,
            distributed_index_analysis = 1, distributed_index_analysis_for_non_shared_merge_tree = 1,
            use_statistics_for_part_pruning = 0, use_query_condition_cache = 0" \
        --query_id "$query_id"
    ${CLICKHOUSE_CLIENT} -mq "
        SYSTEM FLUSH LOGS query_log;
        WITH ProfileEvents['DistributedIndexAnalysisReplicaUnavailable'] AS unavailable, ProfileEvents['DistributedIndexAnalysisReplicaFallback'] AS refused
        SELECT '$user', ProfileEvents['DistributedIndexAnalysisScheduledReplicas'] + unavailable > 1, if('$user' = 'column', refused + unavailable, refused) > 0
        FROM system.query_log
        WHERE current_database = currentDatabase() AND event_date >= yesterday() AND query_id = '$query_id' AND type = 'QueryFinish';
    "
done
