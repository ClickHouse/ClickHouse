#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel, no-replicated-database
# no-fasttest: the test enables failpoints, so it must run alone, and tests that run alone are kept out of the fast test.
# no-parallel: the failpoints are global, so a concurrent `RENAME DATABASE` or `DETACH` of another test could trigger them.
# no-replicated-database: SQL named collections are local to a server, so the replicas of the test database cannot resolve the collection when they execute the replicated `CREATE TABLE`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `RENAME DATABASE` moves the dependencies on named collections, including the detached ones, to the new
# name. Recording the entries under the new name can fail (an allocation failure, simulated by the failpoint).
# It must fail before the rename is published, otherwise the entries under the old name would be left behind
# and keep refusing `DROP NAMED COLLECTION` after the renamed database is dropped.

NC="nc_${CLICKHOUSE_DATABASE}"
DB="${CLICKHOUSE_DATABASE}_rename_src"
DB2="${CLICKHOUSE_DATABASE}_rename_dst"

function cleanup()
{
    ${CLICKHOUSE_CLIENT} -m -q "
    SYSTEM DISABLE FAILPOINT named_collection_detached_dependency_insert_fail;
    DROP DATABASE IF EXISTS ${DB};
    DROP DATABASE IF EXISTS ${DB2};
    DROP NAMED COLLECTION IF EXISTS ${NC};
    "
}
trap cleanup EXIT

${CLICKHOUSE_CLIENT} -m -q "
CREATE NAMED COLLECTION ${NC} AS url = 'http://localhost:11111/test.csv', format = 'CSV', structure = 'x UInt8';
CREATE DATABASE ${DB} ENGINE = Atomic;
CREATE TABLE ${DB}.t (x UInt8) ENGINE = URL(${NC});
-- The detached entry of the table stays after it is attached back.
DETACH TABLE ${DB}.t;
ATTACH TABLE ${DB}.t;

SYSTEM ENABLE FAILPOINT named_collection_detached_dependency_insert_fail;
RENAME DATABASE ${DB} TO ${DB2}; -- { serverError FAULT_INJECTED }
SYSTEM DISABLE FAILPOINT named_collection_detached_dependency_insert_fail;
SELECT name FROM system.databases WHERE name IN ('${DB}', '${DB2}') ORDER BY name;

SET check_named_collection_dependencies = 1;
DROP NAMED COLLECTION ${NC}; -- { serverError NAMED_COLLECTION_IS_USED }
SELECT 'protected after the failed rename';

RENAME DATABASE ${DB} TO ${DB2};
DROP NAMED COLLECTION ${NC}; -- { serverError NAMED_COLLECTION_IS_USED }
SELECT 'protected after the rename';

DROP TABLE ${DB2}.t SYNC;
DROP DATABASE ${DB2};
DROP NAMED COLLECTION ${NC};
SELECT count() FROM system.named_collections WHERE name = '${NC}';
" 2>&1 | sed "s/${CLICKHOUSE_DATABASE}/default/g"
