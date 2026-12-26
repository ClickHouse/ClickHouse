#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel, no-replicated-database
# no-fasttest: the test enables failpoints, so it must run alone, and tests that run alone are kept out of the fast test.
# no-parallel: the failpoints are global, so a concurrent `DETACH` of another test could trigger them.
# no-replicated-database: SQL named collections are local to a server, so the replicas of the test database cannot resolve the collection when they execute the replicated `CREATE TABLE`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `DETACH TABLE` moves the dependencies of the table on named collections to the detached ones. If allocating
# the detached entries throws (an allocation failure, simulated by the failpoint), the table stays attached and
# its collection must stay protected. The entries are allocated in both indexes before the table is detached,
# so a later failure cannot leave a half-recorded entry which the cleanup of `DROP TABLE` cannot find.

NC="nc_${CLICKHOUSE_DATABASE}"

function cleanup()
{
    ${CLICKHOUSE_CLIENT} -m -q "
    SYSTEM DISABLE FAILPOINT named_collection_detached_dependency_insert_fail;
    "
}
trap cleanup EXIT

${CLICKHOUSE_CLIENT} -m -q "
SET check_named_collection_dependencies = 1;
CREATE NAMED COLLECTION ${NC} AS url = 'http://localhost:11111/test.csv', format = 'CSV', structure = 'x UInt8';
CREATE TABLE t (x UInt8) ENGINE = URL(${NC});

SYSTEM ENABLE FAILPOINT named_collection_detached_dependency_insert_fail;
DETACH TABLE t; -- { serverError FAULT_INJECTED }
DROP NAMED COLLECTION ${NC}; -- { serverError NAMED_COLLECTION_IS_USED }
SELECT 'protected after a failure before recording';

DETACH TABLE t;
DROP NAMED COLLECTION ${NC}; -- { serverError NAMED_COLLECTION_IS_USED }
SELECT 'protected while detached';

ATTACH TABLE t;
DROP TABLE t SYNC;
DROP NAMED COLLECTION ${NC};
SELECT count() FROM system.named_collections WHERE name = '${NC}';
"
