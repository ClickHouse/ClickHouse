#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel
# no-fasttest: named collections are stored in SQL, which the fast test does not set up.
# no-parallel: the `detach_database_fail_on_shutdown` failpoint is process-global and would fail the
# `DETACH DATABASE` or `DROP DATABASE` of any concurrently running test.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# When the shutdown of a database throws, `DETACH DATABASE` or `DROP DATABASE` has already erased it
# from the catalog, but its `CREATE DATABASE` metadata survives and is replayed by `ATTACH DATABASE`
# or the next server start, so the named collection it references must stay protected.

NC="nc_${CLICKHOUSE_DATABASE}"
DB="${CLICKHOUSE_DATABASE}_s3"

function cleanup()
{
    ${CLICKHOUSE_CLIENT} -q "SYSTEM DISABLE FAILPOINT detach_database_fail_on_shutdown" 2>/dev/null ||:
}
trap cleanup EXIT

${CLICKHOUSE_CLIENT} -m -q "
CREATE NAMED COLLECTION ${NC} AS url = 'http://localhost:1/';
CREATE DATABASE ${DB} ENGINE = S3(${NC});
"

for query in "DETACH DATABASE" "DROP DATABASE"
do
    echo "--- ${query} fails on shutdown ---"
    ${CLICKHOUSE_CLIENT} -q "SYSTEM ENABLE FAILPOINT detach_database_fail_on_shutdown"
    ${CLICKHOUSE_CLIENT} -q "${query} ${DB}" 2>&1 | grep -o -F "FAULT_INJECTED" | head -n 1
    ${CLICKHOUSE_CLIENT} -q "SYSTEM DISABLE FAILPOINT detach_database_fail_on_shutdown"
    ${CLICKHOUSE_CLIENT} -q "SELECT count() FROM system.databases WHERE name = '${DB}'"

    echo "--- the collection is still protected ---"
    ${CLICKHOUSE_CLIENT} -m -q "
    SET check_named_collection_dependencies = true;
    DROP NAMED COLLECTION ${NC}; -- { serverError NAMED_COLLECTION_IS_USED }
    "

    echo "--- the database can be attached back ---"
    ${CLICKHOUSE_CLIENT} -q "ATTACH DATABASE ${DB}"
    ${CLICKHOUSE_CLIENT} -q "SELECT count() FROM system.databases WHERE name = '${DB}'"
done

echo "--- the collection is released once the database is really dropped ---"
${CLICKHOUSE_CLIENT} -m -q "
DROP DATABASE ${DB};
SET check_named_collection_dependencies = true;
DROP NAMED COLLECTION ${NC};
SELECT count() FROM system.named_collections WHERE name = '${NC}';
"
