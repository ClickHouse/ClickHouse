#!/usr/bin/env bash
# Tags: no-replicated-database
# Tag no-replicated-database: a named collection that is created by a query exists only on the server
# that the test talks to, so the other replicas of a Replicated database cannot create the table.

# A table that is created from the `oracle` table function with a named collection depends on the collection:
# the collection cannot be dropped while the table exists.
# Nothing listens on the port 1, and nothing connects to it here.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

COLLECTION="oracle_${CLICKHOUSE_TEST_UNIQUE_NAME}"
TABLE="${CLICKHOUSE_DATABASE}.oracle_from_collection"

$CLICKHOUSE_CLIENT --enable_oracle 1 -q "
    DROP NAMED COLLECTION IF EXISTS $COLLECTION;
    CREATE NAMED COLLECTION $COLLECTION AS
        host = '127.0.0.1', port = 1, service_name = 'service', user = 'user', password = 'password', table = 'numbers';
    CREATE TABLE $TABLE (id Int32) AS oracle($COLLECTION)"

$CLICKHOUSE_CLIENT -q "DROP NAMED COLLECTION $COLLECTION" 2>&1 | grep -o -E "\([A-Z_]+\)$" | head -n 1
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.named_collections WHERE name = '$COLLECTION'"

$CLICKHOUSE_CLIENT -q "
    DROP TABLE $TABLE;
    DROP NAMED COLLECTION $COLLECTION"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.named_collections WHERE name = '$COLLECTION'"
