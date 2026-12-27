#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database
# no-fasttest: the Kafka engine is not built in fasttest
# no-replicated-database: named collections created by SQL are not replicated

CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A Kafka table that stores its offsets in Keeper takes `kafka_keeper_path` and `kafka_replica_name` from a named
# collection. Only a value with the `{database}` or `{table}` macro is stored in the table definition, unfolded.
# No broker is needed: the tables are only created and attached.
# Detached `PERMANENTLY`, so that a table an interrupted run leaves detached is not loaded later without its collection.

name="${CLICKHOUSE_TEST_UNIQUE_NAME}"
keeper="/clickhouse/test/${name}"

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "
        DROP TABLE IF EXISTS kafka_a; DROP TABLE IF EXISTS kafka_b; DROP TABLE IF EXISTS kafka_c; DROP TABLE IF EXISTS kafka_c_renamed;
        DROP TABLE IF EXISTS kafka_d; DROP TABLE IF EXISTS kafka_e;
        DROP NAMED COLLECTION IF EXISTS ${name}_a; DROP NAMED COLLECTION IF EXISTS ${name}_b; DROP NAMED COLLECTION IF EXISTS ${name}_c;
        DROP NAMED COLLECTION IF EXISTS ${name}_d; DROP NAMED COLLECTION IF EXISTS ${name}_e;"
}
trap cleanup EXIT

client="$CLICKHOUSE_CLIENT --allow_kafka_offsets_storage_in_keeper=1"
common="kafka_broker_list = '127.0.0.1:1', kafka_topic_list = 'topic', kafka_group_name = 'group', kafka_format = 'JSONEachRow'"

$client -q "
    CREATE NAMED COLLECTION ${name}_a AS ${common},
        kafka_keeper_path = '${keeper}/a' NOT OVERRIDABLE, kafka_replica_name = 'r1' NOT OVERRIDABLE;
    CREATE NAMED COLLECTION ${name}_b AS ${common},
        kafka_keeper_path = '${keeper}/b' NOT OVERRIDABLE, kafka_replica_name = 'r1' NOT OVERRIDABLE;
    CREATE NAMED COLLECTION ${name}_c AS ${common}, kafka_keeper_path = '${keeper}/c/{database}/{table}', kafka_replica_name = 'r1';
    CREATE NAMED COLLECTION ${name}_d AS ${common}, kafka_keeper_path = '${keeper}/d', kafka_replica_name = 'r1';
    CREATE NAMED COLLECTION ${name}_e AS ${common}, kafka_keeper_path = '${keeper}/e/{table}' NOT OVERRIDABLE, kafka_replica_name = 'r1';"

function print_table()
{
    $client -q "
        SELECT name, replaceAll(replaceAll(engine_full, '${name}', 'NAME'), currentDatabase(), 'DB')
        FROM system.tables WHERE database = currentDatabase() AND name = '$1' FORMAT TSVRaw"
}

# Both keys from the collection, without a SETTINGS clause.
$client -q "CREATE TABLE kafka_a (x UInt64) ENGINE = Kafka(${name}_a)"
$client -q "DETACH TABLE kafka_a PERMANENTLY"
$client -q "ATTACH TABLE kafka_a"
print_table kafka_a

# Both keys from the collection, with a SETTINGS clause: they are not copied into it.
$client -q "CREATE TABLE kafka_b (x UInt64) ENGINE = Kafka(${name}_b) SETTINGS kafka_num_consumers = 1"
$client -q "DETACH TABLE kafka_b PERMANENTLY"
$client -q "ATTACH TABLE kafka_b"
print_table kafka_b

# The unfolded path is stored, so the table keeps it after a rename.
$client -q "CREATE TABLE kafka_c (x UInt64) ENGINE = Kafka(${name}_c)"
$client -q "RENAME TABLE kafka_c TO kafka_c_renamed"
$client -q "DETACH TABLE kafka_c_renamed PERMANENTLY"
$client -q "ATTACH TABLE kafka_c_renamed"
print_table kafka_c_renamed

# A full ATTACH is refused.
uuid=$($client -q "SELECT generateUUIDv4()")
$client -q "ATTACH TABLE kafka_d UUID '${uuid}' (x UInt64) ENGINE = Kafka(${name}_d)" 2>&1 | grep -o -m1 'SUPPORT_IS_DISABLED'

# The unfolded path would have to be stored, but the collection does not allow overriding it.
$client -q "CREATE TABLE kafka_e (x UInt64) ENGINE = Kafka(${name}_e)" 2>&1 | grep -o -m1 'BAD_ARGUMENTS'
$client -q "SELECT count() FROM system.tables WHERE database = currentDatabase() AND name = 'kafka_e'"
