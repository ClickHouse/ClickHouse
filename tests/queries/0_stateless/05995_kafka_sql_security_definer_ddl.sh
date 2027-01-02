#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database, no-random-detach
# Tag no-fasttest: Kafka is not available in fast tests
# Tag no-replicated-database: users are not replicated, so the definers exist on one replica only
# Tag no-random-detach: the tables reattached before `RESTORE` get its settings, so with
#   `restore_replace_external_engines_to_null = 1` a `Kafka` table with `SQL SECURITY` is attached as `Null` and fails

# DDL and access control of `SQL SECURITY` on the Kafka engine. No broker is contacted, since no
# materialized view reads the tables, and the direct `SELECT`s are refused before they connect.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

u="u_${CLICKHOUSE_DATABASE}"
nc="nc_${CLICKHOUSE_DATABASE}"
kafka_settings="kafka_broker_list = '127.0.0.1:9092', kafka_topic_list = 't', kafka_group_name = 'g', kafka_format = 'JSONEachRow'"
# The source and the format of the tables with a named collection, which can't come from the collection with a definer.
source="kafka_broker_list = '127.0.0.1:9092', kafka_topic_list = 't', kafka_format = 'ProtobufSingle'"

cleanup()
{
    for t in k k2 k3 k4 k_none k_src k_src_over k_nc0 k_nc1 k_nc2 k_nc3 k_nc4 k_nc5 k_nc6 k_nc7 k_nc8 k_nc9 k_nc10 k_nc11 k_bl1 k_bl2 k_creator k_bk; do
        $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS $t SYNC" 2>/dev/null
    done
    $CLICKHOUSE_CLIENT -q "DROP NAMED COLLECTION IF EXISTS ${nc}_schema" 2>/dev/null
    $CLICKHOUSE_CLIENT -q "DROP NAMED COLLECTION IF EXISTS ${nc}_plain" 2>/dev/null
    $CLICKHOUSE_CLIENT -q "DROP NAMED COLLECTION IF EXISTS ${nc}_kschema" 2>/dev/null
    $CLICKHOUSE_CLIENT -q "DROP NAMED COLLECTION IF EXISTS ${nc}_string" 2>/dev/null
    $CLICKHOUSE_CLIENT -q "DROP NAMED COLLECTION IF EXISTS ${nc}_file" 2>/dev/null
    $CLICKHOUSE_CLIENT -q "DROP NAMED COLLECTION IF EXISTS ${nc}_src" 2>/dev/null
    $CLICKHOUSE_CLIENT -q "DROP NAMED COLLECTION IF EXISTS ${nc}_bs" 2>/dev/null
    $CLICKHOUSE_CLIENT -q "DROP NAMED COLLECTION IF EXISTS ${nc}_bl" 2>/dev/null
    $CLICKHOUSE_CLIENT -q "DROP USER IF EXISTS ${u}_def, ${u}_def2, ${u}_def3, ${u}_def4, ${u}_def5, ${u}_def6, ${u}_def7, ${u}_creator, ${u}_eph, '${u}_eph:definer'" 2>/dev/null
}
trap cleanup EXIT

# Prints the expected error code if the command fails with it and with a message containing the
# given text, or the whole output otherwise.
expect_error()
{
    local code=$1
    local text=$2
    shift 2
    local out
    out=$("$@" 2>&1)
    if [[ "$out" == *"($code)"* && "$out" == *"$text"* ]]; then echo "$code"; else echo "unexpected: $out"; fi
}

has_definer()
{
    $CLICKHOUSE_CLIENT -q "
        SELECT position(create_table_query, 'DEFINER = $2 SQL SECURITY DEFINER') > 0
        FROM system.tables WHERE database = currentDatabase() AND name = '$1'"
}

$CLICKHOUSE_CLIENT -q "
    CREATE USER ${u}_def, ${u}_def2, ${u}_def3, ${u}_def4, ${u}_def5, ${u}_def6, ${u}_def7, ${u}_creator;
    GRANT CREATE TABLE ON ${CLICKHOUSE_DATABASE}.* TO ${u}_creator;
    GRANT KAFKA ON *.* TO ${u}_creator;
"

echo "-- naming another user needs SET DEFINER"
expect_error ACCESS_DENIED "SET DEFINER" $CLICKHOUSE_CLIENT --user "${u}_creator" -q "
    CREATE TABLE k_creator (x String) ENGINE = Kafka SETTINGS $kafka_settings DEFINER = ${u}_def SQL SECURITY DEFINER"
$CLICKHOUSE_CLIENT --user "${u}_creator" -q "
    CREATE TABLE k_creator (x String) ENGINE = Kafka SETTINGS $kafka_settings SQL SECURITY DEFINER"
has_definer k_creator "${u}_creator"
$CLICKHOUSE_CLIENT -q "DROP TABLE k_creator SYNC"

echo "-- CREATE, a definer cannot be dropped while a table uses it"
$CLICKHOUSE_CLIENT -q "CREATE TABLE k (x String) ENGINE = Kafka SETTINGS $kafka_settings DEFINER = ${u}_def SQL SECURITY DEFINER"
has_definer k "${u}_def"
expect_error HAVE_DEPENDENT_OBJECTS "" $CLICKHOUSE_CLIENT -q "DROP USER ${u}_def"

echo "-- ALTER moves the dependency"
$CLICKHOUSE_CLIENT -q "ALTER TABLE k MODIFY SQL SECURITY DEFINER DEFINER = ${u}_def2"
has_definer k "${u}_def2"
$CLICKHOUSE_CLIENT -q "DROP USER ${u}_def" && echo "dropped"

echo "-- the definer survives DETACH and ATTACH"
$CLICKHOUSE_CLIENT -q "DETACH TABLE k PERMANENTLY"
$CLICKHOUSE_CLIENT -q "ATTACH TABLE k"
has_definer k "${u}_def2"
expect_error HAVE_DEPENDENT_OBJECTS "" $CLICKHOUSE_CLIENT -q "DROP USER ${u}_def2"

echo "-- SQL SECURITY NONE is not supported"
expect_error BAD_ARGUMENTS "SQL SECURITY NONE is not supported" $CLICKHOUSE_CLIENT -q "ALTER TABLE k MODIFY SQL SECURITY NONE"
expect_error BAD_ARGUMENTS "SQL SECURITY NONE is not supported" $CLICKHOUSE_CLIENT -q "CREATE TABLE k_none (x String) ENGINE = Kafka SETTINGS $kafka_settings SQL SECURITY NONE"

echo "-- SQL SECURITY INVOKER removes the definer"
$CLICKHOUSE_CLIENT -q "ALTER TABLE k MODIFY SQL SECURITY INVOKER"
$CLICKHOUSE_CLIENT -q "SELECT position(create_table_query, 'SQL SECURITY INVOKER') > 0 FROM system.tables WHERE database = currentDatabase() AND name = 'k'"
$CLICKHOUSE_CLIENT -q "DROP USER ${u}_def2" && echo "dropped"

echo "-- offsets in Keeper"
$CLICKHOUSE_CLIENT --allow_kafka_offsets_storage_in_keeper 1 -q "
    CREATE TABLE k2 (x String) ENGINE = Kafka
    SETTINGS $kafka_settings,
             kafka_keeper_path = '/clickhouse/${CLICKHOUSE_DATABASE}/${CLICKHOUSE_TEST_UNIQUE_NAME}',
             kafka_replica_name = 'r1'
    DEFINER = ${u}_def3 SQL SECURITY DEFINER"
has_definer k2 "${u}_def3"
$CLICKHOUSE_CLIENT -q "ALTER TABLE k2 MODIFY COMMENT 'c'"
$CLICKHOUSE_CLIENT -q "SELECT comment FROM system.tables WHERE database = currentDatabase() AND name = 'k2'"
expect_error HAVE_DEPENDENT_OBJECTS "" $CLICKHOUSE_CLIENT -q "DROP USER ${u}_def3"
$CLICKHOUSE_CLIENT -q "ALTER TABLE k2 MODIFY SQL SECURITY DEFINER DEFINER = ${u}_def6"
has_definer k2 "${u}_def6"
$CLICKHOUSE_CLIENT -q "DROP USER ${u}_def3" && echo "dropped"
expect_error HAVE_DEPENDENT_OBJECTS "" $CLICKHOUSE_CLIENT -q "DROP USER ${u}_def6"
$CLICKHOUSE_CLIENT -q "ALTER TABLE k2 MODIFY SQL SECURITY INVOKER"
$CLICKHOUSE_CLIENT -q "SELECT position(create_table_query, 'SQL SECURITY INVOKER') > 0 FROM system.tables WHERE database = currentDatabase() AND name = 'k2'"
$CLICKHOUSE_CLIENT -q "DROP USER ${u}_def6" && echo "dropped"
$CLICKHOUSE_CLIENT -q "DROP TABLE k2 SYNC"

echo "-- DROP TABLE releases the definer"
$CLICKHOUSE_CLIENT -q "CREATE TABLE k3 (x String) ENGINE = Kafka SETTINGS $kafka_settings DEFINER = ${u}_def5 SQL SECURITY DEFINER"
$CLICKHOUSE_CLIENT -q "DROP TABLE k3 SYNC"
$CLICKHOUSE_CLIENT -q "DROP USER ${u}_def5" && echo "dropped"
# The definer of an ephemeral user is stored as a copy, which is removed when no table uses it any more.
$CLICKHOUSE_CLIENT -q "CREATE USER ${u}_eph IN memory"
$CLICKHOUSE_CLIENT -q "CREATE TABLE k3 (x String) ENGINE = Kafka SETTINGS $kafka_settings DEFINER = ${u}_eph SQL SECURITY DEFINER"
$CLICKHOUSE_CLIENT --allow_kafka_offsets_storage_in_keeper 1 -q "
    CREATE TABLE k4 (x String) ENGINE = Kafka
    SETTINGS $kafka_settings,
             kafka_keeper_path = '/clickhouse/${CLICKHOUSE_DATABASE}/${CLICKHOUSE_TEST_UNIQUE_NAME}_k4',
             kafka_replica_name = 'r1'
    DEFINER = ${u}_eph SQL SECURITY DEFINER"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.users WHERE name = '${u}_eph:definer'"
$CLICKHOUSE_CLIENT -q "DROP TABLE k3 SYNC"
$CLICKHOUSE_CLIENT -q "DROP TABLE k4 SYNC"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.users WHERE name = '${u}_eph:definer'"

echo "-- a named collection that sets the schema"
$CLICKHOUSE_CLIENT -q "
    CREATE NAMED COLLECTION ${nc}_schema AS kafka_group_name = 'g', format_schema_source = 'query', format_schema = 'SELECT 1'"
expect_error BAD_ARGUMENTS "\`format_schema\` from the named collection" $CLICKHOUSE_CLIENT -q "
    CREATE TABLE k_nc1 (x String) ENGINE = Kafka(${nc}_schema) SETTINGS $source DEFINER = ${u}_def4 SQL SECURITY DEFINER"
expect_error BAD_ARGUMENTS "\`format_schema\` from the named collection" $CLICKHOUSE_CLIENT -q "
    ATTACH TABLE k_nc0 UUID '$($CLICKHOUSE_CLIENT -q "SELECT generateUUIDv4()")' (x String)
    ENGINE = Kafka(${nc}_schema) SETTINGS $source DEFINER = ${u}_def4 SQL SECURITY DEFINER"
$CLICKHOUSE_CLIENT -q "CREATE TABLE k_nc1 (x String) ENGINE = Kafka(${nc}_schema) SETTINGS $source"
expect_error BAD_ARGUMENTS "\`format_schema\` from the named collection" $CLICKHOUSE_CLIENT -q "ALTER TABLE k_nc1 MODIFY SQL SECURITY DEFINER DEFINER = ${u}_def4"
$CLICKHOUSE_CLIENT -q "
    CREATE NAMED COLLECTION ${nc}_kschema AS kafka_group_name = 'g', format_schema_source = 'query', kafka_schema = 'SELECT 1'"
expect_error BAD_ARGUMENTS "\`kafka_schema\` from the named collection" $CLICKHOUSE_CLIENT -q "
    CREATE TABLE k_nc3 (x String) ENGINE = Kafka(${nc}_kschema) SETTINGS $source DEFINER = ${u}_def4 SQL SECURITY DEFINER"

echo "-- a value in the table definition wins over the named collection"
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE k_nc4 (x String) ENGINE = Kafka(${nc}_kschema)
    SETTINGS $source, format_schema_source = 'query', format_schema = 'SELECT 2'
    DEFINER = ${u}_def4 SQL SECURITY DEFINER"
has_definer k_nc4 "${u}_def4"
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE k_nc5 (x String) ENGINE = Kafka(${nc}_kschema, kafka_schema = 'SELECT 2')
    SETTINGS $source, format_schema_source = 'query'
    DEFINER = ${u}_def4 SQL SECURITY DEFINER"
has_definer k_nc5 "${u}_def4"
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE k_nc6 (x String) ENGINE = Kafka(${nc}_schema)
    SETTINGS $source, format_schema_source = 'query', format_schema = 'SELECT 2'
    DEFINER = ${u}_def4 SQL SECURITY DEFINER"
has_definer k_nc6 "${u}_def4"
# The collection's `format_schema` wins over the table's `kafka_schema`.
expect_error BAD_ARGUMENTS "\`format_schema\` from the named collection" $CLICKHOUSE_CLIENT -q "
    CREATE TABLE k_nc7 (x String) ENGINE = Kafka(${nc}_schema)
    SETTINGS $source, format_schema_source = 'query', kafka_schema = 'SELECT 2'
    DEFINER = ${u}_def4 SQL SECURITY DEFINER"

echo "-- a collection schema is refused for any format_schema_source: the consumer reads the source live"
# Even with a file or string source the schema is refused, because the server's `format_schema_source` can be changed to
# `query` on the running server, which would then run the collection's schema as the definer without this guard re-running.
expect_error BAD_ARGUMENTS "\`format_schema\` from the named collection" $CLICKHOUSE_CLIENT -q "
    CREATE TABLE k_nc8 (x String) ENGINE = Kafka(${nc}_schema)
    SETTINGS $source, format_schema_source = 'file'
    DEFINER = ${u}_def4 SQL SECURITY DEFINER"
$CLICKHOUSE_CLIENT -q "
    CREATE NAMED COLLECTION ${nc}_string AS kafka_group_name = 'g', format_schema_source = 'string', format_schema = 'SELECT 1'"
expect_error BAD_ARGUMENTS "\`format_schema\` from the named collection" $CLICKHOUSE_CLIENT -q "CREATE TABLE k_nc9 (x String) ENGINE = Kafka(${nc}_string) SETTINGS $source DEFINER = ${u}_def4 SQL SECURITY DEFINER"
# Neither sets it: the server's default is `file`.
$CLICKHOUSE_CLIENT -q "
    CREATE NAMED COLLECTION ${nc}_file AS kafka_group_name = 'g', format_schema = 'SELECT 1'"
expect_error BAD_ARGUMENTS "\`format_schema\` from the named collection" $CLICKHOUSE_CLIENT -q "CREATE TABLE k_nc10 (x String) ENGINE = Kafka(${nc}_file) SETTINGS $source DEFINER = ${u}_def4 SQL SECURITY DEFINER"
# Without a definer the table is accepted; a later MODIFY SQL SECURITY DEFINER is refused.
$CLICKHOUSE_CLIENT -q "CREATE TABLE k_nc11 (x String) ENGINE = Kafka(${nc}_file) SETTINGS $source"
expect_error BAD_ARGUMENTS "\`format_schema\` from the named collection" $CLICKHOUSE_CLIENT -q "ALTER TABLE k_nc11 MODIFY SQL SECURITY DEFINER DEFINER = ${u}_def4"
# clickhouse-local applies command-line settings to its global context, which the consumer inherits.
local_nc="CREATE NAMED COLLECTION nc AS kafka_group_name = 'g', format_schema = 'SELECT 1', kafka_broker_list = '127.0.0.1:9092' OVERRIDABLE;"
expect_error BAD_ARGUMENTS "\`format_schema\` from the named collection" $CLICKHOUSE_LOCAL -q "$local_nc CREATE TABLE k (x String) ENGINE = Kafka(nc) SETTINGS $source SQL SECURITY DEFINER"
expect_error BAD_ARGUMENTS "\`format_schema\` from the named collection" $CLICKHOUSE_LOCAL --format_schema_source query -q "
    $local_nc CREATE TABLE k (x String) ENGINE = Kafka(nc) SETTINGS $source SQL SECURITY DEFINER"
expect_error BAD_ARGUMENTS "\`format_schema\` from the named collection" $CLICKHOUSE_LOCAL --format_schema_source query -q "
    $local_nc CREATE TABLE k (x String) ENGINE = Kafka(nc) SETTINGS $source; ALTER TABLE k MODIFY SQL SECURITY DEFINER"

echo "-- the source or the format from the named collection"
$CLICKHOUSE_CLIENT -q "CREATE NAMED COLLECTION ${nc}_src AS $source, kafka_group_name = 'g'"
expect_error BAD_ARGUMENTS "\`kafka_broker_list\` from the named collection" $CLICKHOUSE_CLIENT -q "
    CREATE TABLE k_src (x String) ENGINE = Kafka(${nc}_src) DEFINER = ${u}_def4 SQL SECURITY DEFINER"
expect_error BAD_ARGUMENTS "\`kafka_format\` from the named collection" $CLICKHOUSE_CLIENT -q "
    CREATE TABLE k_src (x String) ENGINE = Kafka(${nc}_src, kafka_broker_list = '127.0.0.1:9092')
    SETTINGS kafka_topic_list = 't' DEFINER = ${u}_def4 SQL SECURITY DEFINER"
$CLICKHOUSE_CLIENT -q "CREATE TABLE k_src (x String) ENGINE = Kafka(${nc}_src)"
expect_error BAD_ARGUMENTS "\`kafka_broker_list\` from the named collection" $CLICKHOUSE_CLIENT -q "ALTER TABLE k_src MODIFY SQL SECURITY DEFINER DEFINER = ${u}_def4"
# Set in the table definition, as an override of the collection or in SETTINGS.
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE k_src_over (x String) ENGINE = Kafka(${nc}_src, kafka_broker_list = '127.0.0.1:9092', kafka_topic_list = 't')
    SETTINGS kafka_format = 'ProtobufSingle' DEFINER = ${u}_def4 SQL SECURITY DEFINER"
has_definer k_src_over "${u}_def4"

echo "-- a named collection without the source and the format"
$CLICKHOUSE_CLIENT -q "
    CREATE NAMED COLLECTION ${nc}_plain AS kafka_group_name = 'g'"
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE k_nc2 (x String) ENGINE = Kafka(${nc}_plain)
    SETTINGS $source, format_schema_source = 'query', kafka_schema = 'SELECT 1'
    DEFINER = ${u}_def4 SQL SECURITY DEFINER"
has_definer k_nc2 "${u}_def4"

echo "-- the collection sets the schema later: the table loads, the definer cannot be set again"
# Its `format_schema` wins over the table's `kafka_schema`.
$CLICKHOUSE_CLIENT -q "ALTER NAMED COLLECTION ${nc}_plain SET format_schema = 'SELECT 2'"
$CLICKHOUSE_CLIENT -q "DETACH TABLE k_nc2 PERMANENTLY"
$CLICKHOUSE_CLIENT -q "ATTACH TABLE k_nc2"
has_definer k_nc2 "${u}_def4"
expect_error BAD_ARGUMENTS "\`format_schema\` from the named collection" $CLICKHOUSE_CLIENT -q "ALTER TABLE k_nc2 MODIFY SQL SECURITY DEFINER DEFINER = ${u}_def4"

echo "-- a SQL named collection that overrides the broker list of a table with a definer"
# The check of `CREATE` does not look at the properties of librdkafka, so the broker list is checked when a consumer is
# built. A direct `SELECT` builds one, and the check refuses it before it connects.
bl_source="kafka_broker_list = '127.0.0.1:9092', kafka_topic_list = 't', kafka_format = 'JSONEachRow'"
direct_select="SETTINGS stream_like_engine_allow_direct_select = 1"
$CLICKHOUSE_CLIENT -q "CREATE NAMED COLLECTION ${nc}_bs AS kafka_group_name = 'g', \`kafka.bootstrap_servers\` = '127.0.0.2:9092'"
$CLICKHOUSE_CLIENT -q "CREATE TABLE k_bl1 (x String) ENGINE = Kafka(${nc}_bs) SETTINGS $bl_source DEFINER = ${u}_def4 SQL SECURITY DEFINER"
expect_error BAD_ARGUMENTS "sets the Kafka broker list" $CLICKHOUSE_CLIENT -q "SELECT * FROM k_bl1 $direct_select"
# Set by `ALTER NAMED COLLECTION` while the table exists.
$CLICKHOUSE_CLIENT -q "CREATE NAMED COLLECTION ${nc}_bl AS kafka_group_name = 'g'"
$CLICKHOUSE_CLIENT -q "CREATE TABLE k_bl2 (x String) ENGINE = Kafka(${nc}_bl) SETTINGS $bl_source DEFINER = ${u}_def4 SQL SECURITY DEFINER"
$CLICKHOUSE_CLIENT -q "ALTER NAMED COLLECTION ${nc}_bl SET \`kafka.metadata_broker_list\` = '127.0.0.2:9092'"
expect_error BAD_ARGUMENTS "sets the Kafka broker list" $CLICKHOUSE_CLIENT -q "SELECT * FROM k_bl2 $direct_select"

echo "-- RESTORE with restore_replace_external_engines_to_null: a Null table without the clause"
backup="Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}')"
$CLICKHOUSE_CLIENT -q "CREATE TABLE k_bk (x String) ENGINE = Kafka SETTINGS $kafka_settings DEFINER = ${u}_def7 SQL SECURITY DEFINER"
$CLICKHOUSE_CLIENT -q "BACKUP TABLE ${CLICKHOUSE_DATABASE}.k_bk TO $backup FORMAT Null"
$CLICKHOUSE_CLIENT -q "DROP TABLE k_bk SYNC"
# The definer is gone on the target: a Null table does not need it.
$CLICKHOUSE_CLIENT -q "DROP USER ${u}_def7"
$CLICKHOUSE_CLIENT -q "RESTORE TABLE ${CLICKHOUSE_DATABASE}.k_bk FROM $backup SETTINGS restore_replace_external_engines_to_null = 1, allow_different_table_def = 1 FORMAT Null"
$CLICKHOUSE_CLIENT -q "SELECT engine, position(create_table_query, 'SQL SECURITY') > 0 FROM system.tables WHERE database = currentDatabase() AND name = 'k_bk'"
