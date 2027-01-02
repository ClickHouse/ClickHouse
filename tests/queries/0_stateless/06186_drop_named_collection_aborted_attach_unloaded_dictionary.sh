#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel, no-replicated-database
# no-fasttest: named collections are stored in SQL, which the fast test does not set up.
# no-parallel: the `database_attach_table_fail_after_removing_detached_permanently_flag` failpoint is
# process-global and would make the short `ATTACH` of any concurrently running test fail.
# no-replicated-database: `SYSTEM ENABLE FAILPOINT` is process-local, but the test cluster executes
# the `ATTACH DICTIONARY` on all replicas.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A dictionary that was never loaded registers no named collection dependency. If a short
# `ATTACH DICTIONARY` of a permanently detached one fails after the permanent-detach flag is removed,
# its metadata is attached at the next start, so the collection of its source must stay protected.

NC="nc_${CLICKHOUSE_DATABASE}"

${CLICKHOUSE_CLIENT} -m -q "
CREATE NAMED COLLECTION ${NC} AS host = '127.0.0.1', port = 1, user = 'default', password = '', db = 'default', table = 'missing';
CREATE DICTIONARY d (id UInt64, value String) PRIMARY KEY id SOURCE(CLICKHOUSE(NAME ${NC})) LAYOUT(FLAT()) LIFETIME(0) SETTINGS(dictionary_lazy_load = 1);
DETACH DICTIONARY d PERMANENTLY;
"

${CLICKHOUSE_CLIENT} -q "SYSTEM ENABLE FAILPOINT database_attach_table_fail_after_removing_detached_permanently_flag"
${CLICKHOUSE_CLIENT} -q "ATTACH DICTIONARY d" 2>&1 | grep -o -m1 "FAULT_INJECTED"
${CLICKHOUSE_CLIENT} -q "SYSTEM DISABLE FAILPOINT database_attach_table_fail_after_removing_detached_permanently_flag"

${CLICKHOUSE_CLIENT} -q "DROP NAMED COLLECTION ${NC}" 2>&1 | grep -o -m1 "NAMED_COLLECTION_IS_USED"

${CLICKHOUSE_CLIENT} -m -q "
ATTACH DICTIONARY d;
DROP DICTIONARY d;
DROP NAMED COLLECTION ${NC};
SELECT count() FROM system.named_collections WHERE name = '${NC}';
"
