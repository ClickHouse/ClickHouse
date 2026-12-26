#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel
# no-fasttest: named collections are stored in SQL, which the fast test does not set up.
# no-parallel: the failpoints are process-global and would fail the `DROP DATABASE` or `DETACH` of any concurrently running test.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A `DROP DATABASE` that fails to remove the `CREATE DATABASE` metadata records the dependencies of the
# database on named collections as detached ones, because the metadata can be replayed by a later
# `ATTACH DATABASE`. Those entries are allocated before the drop: if the allocation fails (simulated by the
# failpoint), the drop must fail while it can still be undone, rather than when the metadata is left behind
# without anything protecting the collection it references.

NC="nc_${CLICKHOUSE_DATABASE}"
DB="${CLICKHOUSE_DATABASE}_s3"

function cleanup()
{
    ${CLICKHOUSE_CLIENT} -m -q "
    SYSTEM DISABLE FAILPOINT named_collection_detached_dependency_insert_fail;
    SYSTEM DISABLE FAILPOINT drop_database_fail_before_metadata_removal;
    " 2>/dev/null ||:
}
trap cleanup EXIT

${CLICKHOUSE_CLIENT} -m -q "
CREATE NAMED COLLECTION ${NC} AS url = 'http://localhost:1/';
CREATE DATABASE ${DB} ENGINE = S3(${NC});
"

echo "--- recording the entries fails: the drop is undone ---"
${CLICKHOUSE_CLIENT} -q "SYSTEM ENABLE FAILPOINT drop_database_fail_before_metadata_removal"
${CLICKHOUSE_CLIENT} -q "SYSTEM ENABLE FAILPOINT named_collection_detached_dependency_insert_fail"
${CLICKHOUSE_CLIENT} -q "DROP DATABASE ${DB}" 2>&1 | grep -o -F "FAULT_INJECTED" | head -n 1
${CLICKHOUSE_CLIENT} -q "SYSTEM DISABLE FAILPOINT named_collection_detached_dependency_insert_fail"
${CLICKHOUSE_CLIENT} -q "SELECT count() FROM system.databases WHERE name = '${DB}'"
${CLICKHOUSE_CLIENT} -m -q "
SET check_named_collection_dependencies = true;
DROP NAMED COLLECTION ${NC}; -- { serverError NAMED_COLLECTION_IS_USED }
"

echo "--- the metadata removal fails: the surviving metadata still holds the collection ---"
${CLICKHOUSE_CLIENT} -q "DROP DATABASE ${DB}" 2>&1 | grep -o -F "FAULT_INJECTED" | head -n 1
${CLICKHOUSE_CLIENT} -q "SYSTEM DISABLE FAILPOINT drop_database_fail_before_metadata_removal"
${CLICKHOUSE_CLIENT} -q "SELECT count() FROM system.databases WHERE name = '${DB}'"
${CLICKHOUSE_CLIENT} -m -q "
SET check_named_collection_dependencies = true;
DROP NAMED COLLECTION ${NC}; -- { serverError NAMED_COLLECTION_IS_USED }
"

echo "--- the database is attached back and the collection is released once it is dropped ---"
${CLICKHOUSE_CLIENT} -m -q "
ATTACH DATABASE ${DB};
DROP DATABASE ${DB};
SET check_named_collection_dependencies = true;
DROP NAMED COLLECTION ${NC};
SELECT count() FROM system.named_collections WHERE name = '${NC}';
"
