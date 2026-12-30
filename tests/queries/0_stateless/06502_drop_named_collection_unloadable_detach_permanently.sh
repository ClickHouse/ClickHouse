#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: the `URL` engine is not built in the fast test.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The startup load records the collections of a table as dependencies of a detached table and keeps them
# when the load fails. `DETACH TABLE ... PERMANENTLY` of such a table must remove them: the table
# is not loaded at startup any more, so it must not keep blocking `DROP NAMED COLLECTION`.

dir="${CLICKHOUSE_TMP:?}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "$dir"

${CLICKHOUSE_LOCAL} --path "$dir" -m -q "
CREATE NAMED COLLECTION nc AS url = 'http://localhost:8123', format = 'CSV';
CREATE TABLE t_detach (x UInt8) ENGINE = URL(nc);
SET check_named_collection_dependencies = 0;
DROP NAMED COLLECTION nc;
"

# The table fails to load, as the collection is missing at startup.
${CLICKHOUSE_LOCAL} --path "$dir" -m -q "
SELECT * FROM t_detach; -- { serverError ASYNC_LOAD_WAIT_FAILED }
CREATE NAMED COLLECTION nc AS url = 'http://localhost:8123', format = 'CSV';
SET check_named_collection_dependencies = 1;
DROP NAMED COLLECTION nc; -- { serverError NAMED_COLLECTION_IS_USED }
DETACH TABLE t_detach PERMANENTLY;
DROP NAMED COLLECTION nc;
SELECT count() FROM system.named_collections WHERE name = 'nc';
"

rm -rf "$dir"
