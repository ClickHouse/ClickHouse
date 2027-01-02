#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-replicated-database
# no-fasttest: named collections are stored in SQL, which the fast test does not set up.
# no-replicated-database: the test creates `Replicated` databases itself and renames one.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The setting `collection_name` of a `Replicated` database is stored in its `CREATE DATABASE` metadata, and
# the database reads the collection at every start. Dropping the collection under it would keep the
# database from loading at the next start, so the database holds the collection like a database engine
# that takes it as an argument.

NC="nc_${CLICKHOUSE_TEST_UNIQUE_NAME}"
DB="${CLICKHOUSE_DATABASE}_replicated"
ZK_PATH="/test/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/${CLICKHOUSE_TEST_UNIQUE_NAME}"

cleanup()
{
    ${CLICKHOUSE_CLIENT} -m -q "
    DROP DATABASE IF EXISTS ${DB} SYNC;
    DROP DATABASE IF EXISTS ${DB}_renamed SYNC;
    DROP DATABASE IF EXISTS ${DB}_stale SYNC;
    DROP NAMED COLLECTION IF EXISTS ${NC};"
}
trap cleanup EXIT

${CLICKHOUSE_CLIENT} -m -q "
CREATE NAMED COLLECTION ${NC} AS cluster_username = 'default', cluster_password = '';
CREATE DATABASE ${DB} ENGINE = Replicated('${ZK_PATH}/db', 's1', 'r1') SETTINGS collection_name = '${NC}';
"

echo "--- a Replicated database with collection_name holds the collection ---"
${CLICKHOUSE_CLIENT} -m -q "
SET check_named_collection_dependencies = true;
DROP NAMED COLLECTION ${NC}; -- { serverError NAMED_COLLECTION_IS_USED }
SELECT count() FROM system.named_collections WHERE name = '${NC}';
"

echo "--- the renamed database still holds it ---"
${CLICKHOUSE_CLIENT} -m -q "
RENAME DATABASE ${DB} TO ${DB}_renamed;
SET check_named_collection_dependencies = true;
DROP NAMED COLLECTION ${NC}; -- { serverError NAMED_COLLECTION_IS_USED }
SELECT count() FROM system.named_collections WHERE name = '${NC}';
"

echo "--- a detached database holds it too ---"
${CLICKHOUSE_CLIENT} -m -q "
DETACH DATABASE ${DB}_renamed;
SET check_named_collection_dependencies = true;
DROP NAMED COLLECTION ${NC}; -- { serverError NAMED_COLLECTION_IS_USED }
ATTACH DATABASE ${DB}_renamed;
DROP DATABASE ${DB}_renamed SYNC;
"

echo "--- an attached database whose replica is not in Keeper holds it ---"
UUID=$(${CLICKHOUSE_CLIENT} -q "SELECT generateUUIDv4()")
${CLICKHOUSE_CLIENT} -m -q "
ATTACH DATABASE ${DB}_stale UUID '${UUID}' ENGINE = Replicated('${ZK_PATH}/stale', 's1', 'r1') SETTINGS collection_name = '${NC}';
SET check_named_collection_dependencies = true;
DROP NAMED COLLECTION ${NC}; -- { serverError NAMED_COLLECTION_IS_USED }
DROP DATABASE ${DB}_stale SYNC;
"

echo "--- dropping the databases releases it ---"
${CLICKHOUSE_CLIENT} -m -q "
SET check_named_collection_dependencies = true;
DROP NAMED COLLECTION ${NC};
SELECT count() FROM system.named_collections WHERE name = '${NC}';
"
