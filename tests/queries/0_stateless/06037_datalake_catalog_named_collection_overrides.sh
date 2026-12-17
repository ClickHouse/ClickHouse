#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: DataLakeCatalog is not built in the fast test

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The database is not connected to a catalog: a definition that is attached is not validated against it.
ENDPOINT="http://127.0.0.1:1"
LOCKED_NC="locked_nc_${CLICKHOUSE_DATABASE}"
PLAIN_NC="plain_nc_${CLICKHOUSE_DATABASE}"
LOCKED_DB="locked_db_${CLICKHOUSE_DATABASE}"

CLIENT="$CLICKHOUSE_CLIENT --allow_database_iceberg=1 --allow_database_unity_catalog=1"

cleanup()
{
    $CLICKHOUSE_CLIENT -q "DROP DATABASE IF EXISTS ${LOCKED_DB} SYNC"
    $CLICKHOUSE_CLIENT -q "DROP NAMED COLLECTION IF EXISTS ${LOCKED_NC}"
    $CLICKHOUSE_CLIENT -q "DROP NAMED COLLECTION IF EXISTS ${PLAIN_NC}"
}
trap cleanup EXIT
cleanup

$CLIENT -q "CREATE NAMED COLLECTION ${LOCKED_NC} AS url = '${ENDPOINT}', catalog_type = 'rest', warehouse = 'prod', catalog_credential = 'old:secret' NOT OVERRIDABLE"
$CLIENT -q "CREATE NAMED COLLECTION ${PLAIN_NC} AS url = '${ENDPOINT}', catalog_type = 'unity', warehouse = 'prod', use_unity_catalog_v2 = false"

echo "--- SETTINGS of CREATE cannot replace a NOT OVERRIDABLE key"
$CLIENT -q "CREATE DATABASE ${LOCKED_DB} ENGINE = DataLakeCatalog(${LOCKED_NC}) SETTINGS catalog_credential = 'attacker'" 2>&1 | grep -o "Override not allowed for 'catalog_credential'" | head -1

$CLIENT -q "ATTACH DATABASE ${LOCKED_DB} ENGINE = DataLakeCatalog(${LOCKED_NC})"

echo "--- ALTER cannot replace a NOT OVERRIDABLE key"
$CLIENT -q "ALTER DATABASE ${LOCKED_DB} MODIFY SETTING catalog_credential = 'new:secret'" 2>&1 | grep -o "Override not allowed for 'catalog_credential'" | head -1

echo "--- a database that uses the collection blocks DROP NAMED COLLECTION"
$CLIENT -q "DROP NAMED COLLECTION ${LOCKED_NC}" 2>&1 | grep -o "NAMED_COLLECTION_IS_USED" | head -1
$CLIENT -q "SELECT count() FROM system.named_collections WHERE name = '${LOCKED_NC}'"

echo "--- table settings are refused in the arguments of a collection form as in SETTINGS"
$CLIENT -q "CREATE DATABASE ${LOCKED_DB}_2 ENGINE = DataLakeCatalog(${PLAIN_NC}, paimon_incremental_read = true)" 2>&1 | grep -o "Table setting \`paimon_incremental_read\` cannot be set for a \`DataLakeCatalog\` database" | head -1
$CLIENT -q "CREATE DATABASE ${LOCKED_DB}_2 ENGINE = DataLakeCatalog('${ENDPOINT}') SETTINGS catalog_type = 'unity', warehouse = 'prod', use_unity_catalog_v2 = false, paimon_incremental_read = true" 2>&1 | grep -o "Table setting \`paimon_incremental_read\` cannot be set for a \`DataLakeCatalog\` database" | head -1

echo "--- the collection can be dropped once nothing uses it"
$CLIENT -q "DROP DATABASE ${LOCKED_DB} SYNC"
$CLIENT -q "DROP NAMED COLLECTION ${LOCKED_NC}"
$CLIENT -q "SELECT count() FROM system.named_collections WHERE name = '${LOCKED_NC}'"
