#!/usr/bin/env bash
# Tags: zookeeper, no-replicated-database
# Tag no-replicated-database: a named collection belongs to one server, and `ON CLUSTER` is not allowed for a table of a `Replicated` database.

# A new `CREATE TABLE ... AS remote(...)` is stored as a table of the `Remote` engine also with `ON CLUSTER` and
# with a named collection. The engine's table holds its collection.
# The table is loaded after the dictionary of its sharding key, and a table function that is its target is
# a referential dependency of it. The functions in the target add no loading dependency:
# a dictionary of its `dictGet` can be one of the remote server.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

collection="nc_${CLICKHOUSE_DATABASE}"

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS t_on_cluster"
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS t_collection"
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS t_dict_in_target"
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS t_dict_in_target_alias"
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS t_dict_in_target_collection"
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS t_dict_in_target_literal_key"
    $CLICKHOUSE_CLIENT -q "DROP DICTIONARY IF EXISTS d3"
    $CLICKHOUSE_CLIENT -q "DROP NAMED COLLECTION IF EXISTS ${collection}"
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS t_dict_key"
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS t_dict_key_comparison"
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

    -- A sharding key that looks like the \`database\` key of a named collection. \`format\` is also a table function.
    CREATE TABLE t_dict_key_comparison (x UInt64, database String)
        ENGINE = Remote('192.0.2.1', 'default', 'dict_src', database = format('{}', dictGet('${CLICKHOUSE_DATABASE}.d', 'v', x)));
"
show_definition t_dict_key
$CLICKHOUSE_CLIENT -q "
    SELECT name, loading_dependencies_table FROM system.tables
    WHERE database = currentDatabase() AND name IN ('t_dict_key', 't_dict_key_comparison') ORDER BY name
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

echo "--- dictGet in the target"
$CLICKHOUSE_CLIENT -q "
    CREATE DICTIONARY d3 (x UInt64, v UInt32) PRIMARY KEY x
        SOURCE(CLICKHOUSE(TABLE 'dict_src')) LAYOUT(FLAT()) LIFETIME(0);

    CREATE TABLE t_dict_in_target (v UInt32)
        ENGINE = Remote('192.0.2.1', values('v UInt32', dictGet('${CLICKHOUSE_DATABASE}.d3', 'v', 1)));
    -- timeSeriesData is an alias
    CREATE TABLE t_dict_in_target_alias (v UInt32)
        ENGINE = Remote('192.0.2.1', timeSeriesData(dictGet('${CLICKHOUSE_DATABASE}.d3', 'v', 1)));
    CREATE TABLE t_dict_in_target_collection (v UInt32)
        ENGINE = Remote(${collection}, host = '192.0.2.1', database = values('v UInt32', dictGet('${CLICKHOUSE_DATABASE}.d3', 'v', 1)));
    CREATE TABLE t_dict_in_target_literal_key (v UInt32)
        ENGINE = Remote(${collection}, host = '192.0.2.1', 'database' = values('v UInt32', dictGet('${CLICKHOUSE_DATABASE}.d3', 'v', 1)));

    DROP DICTIONARY d3;
    SELECT count() FROM system.dictionaries WHERE database = currentDatabase() AND name = 'd3';
"
