#!/usr/bin/env bash
# Tags: zookeeper, no-replicated-database
# Tag no-replicated-database: a named collection belongs to one server, and `ON CLUSTER` is not allowed for a table of a `Replicated` database.

# A new `CREATE TABLE ... AS remote(...)` is stored as a table of the `Remote` engine also with `ON CLUSTER` and
# with a named collection. The engine's table holds its collection.
# The table is loaded after the dictionary of its sharding key, and a table function that is its target is
# a referential dependency of it.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

collection="nc_${CLICKHOUSE_DATABASE}"

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS t_on_cluster"
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS t_collection"
    $CLICKHOUSE_CLIENT -q "DROP NAMED COLLECTION IF EXISTS ${collection}"
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS t_dict_key"
    $CLICKHOUSE_CLIENT -q "DROP DICTIONARY IF EXISTS d"
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS t_dict_target"
    $CLICKHOUSE_CLIENT -q "DROP DICTIONARY IF EXISTS d2"
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS dict_src"
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS own"
}
cleanup
trap cleanup EXIT

function show_definition()
{
    $CLICKHOUSE_CLIENT -q "
        SELECT create_table_query FROM system.tables
        WHERE database = currentDatabase() AND name = '$1' FORMAT TSVRaw
    " | sed "s/${CLICKHOUSE_DATABASE}/db/g"
}

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE own (s String) ENGINE = MergeTree ORDER BY s;
    INSERT INTO own VALUES ('mine');

    CREATE NAMED COLLECTION ${collection} AS
        host = '127.0.0.1', database = '${CLICKHOUSE_DATABASE}', table = 'own', user = 'default';
"

echo "--- ON CLUSTER"
$CLICKHOUSE_CLIENT --distributed_ddl_output_mode=none -q "
    CREATE TABLE t_on_cluster ON CLUSTER test_shard_localhost AS remote('127.0.0.1', ${CLICKHOUSE_DATABASE}.own)
"
show_definition t_on_cluster
$CLICKHOUSE_CLIENT -q "SELECT * FROM t_on_cluster"

echo "--- named collection"
$CLICKHOUSE_CLIENT -q "CREATE TABLE t_collection AS remote(${collection}, password = '')"
show_definition t_collection
$CLICKHOUSE_CLIENT -q "SELECT * FROM t_collection"
$CLICKHOUSE_CLIENT -q "DROP NAMED COLLECTION ${collection}" 2>&1 | grep -o -m1 "NAMED_COLLECTION_IS_USED"

echo "--- sharding key over a dictionary"
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE dict_src (x UInt64, v UInt32) ENGINE = MergeTree ORDER BY x;

    CREATE DICTIONARY d (x UInt64, v UInt32) PRIMARY KEY x
        SOURCE(CLICKHOUSE(TABLE 'dict_src')) LAYOUT(FLAT()) LIFETIME(0);

    CREATE TABLE t_dict_key
        AS remote('127.0.0.1', ${CLICKHOUSE_DATABASE}, 'dict_src', dictGet('${CLICKHOUSE_DATABASE}.d', 'v', x));
"
show_definition t_dict_key
$CLICKHOUSE_CLIENT -q "
    SELECT loading_dependencies_table FROM system.tables
    WHERE database = currentDatabase() AND name = 't_dict_key'
"

echo "--- table function as the target"
$CLICKHOUSE_CLIENT -q "
    CREATE DICTIONARY d2 (x UInt64, v UInt32) PRIMARY KEY x
        SOURCE(CLICKHOUSE(TABLE 'dict_src')) LAYOUT(FLAT()) LIFETIME(0);

    CREATE TABLE t_dict_target AS remote('127.0.0.1', dictionary('${CLICKHOUSE_DATABASE}.d2'));
"
show_definition t_dict_target
$CLICKHOUSE_CLIENT --check_referential_table_dependencies=1 -q "DROP DICTIONARY ${CLICKHOUSE_DATABASE}.d2" 2>&1 \
    | grep -o -m1 "HAVE_DEPENDENT_OBJECTS"
