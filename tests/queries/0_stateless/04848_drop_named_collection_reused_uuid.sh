#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel, no-replicated-database, no-ordinary-database
# no-fasttest: named collections are stored in SQL, which the fast test does not set up.
# no-parallel: the `create_table_pause_before_commit` failpoint is process-global and would pause the
# first `CREATE TABLE` of any concurrently running test.
# no-replicated-database: `SYSTEM ENABLE FAILPOINT` is process-local, but the test cluster executes
# the paused `CREATE TABLE` on all replicas; explicit UUIDs are also forbidden there.
# no-ordinary-database: explicit table UUIDs need an `Atomic` database.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `CREATE TABLE ... UUID` can reuse the UUID of a failed create under a different table name. The failed
# create removes the dependencies it registered under its exact name and UUID, and neither that cleanup
# nor a later `DROP NAMED COLLECTION` of the collection of the failed create may touch the dependency
# that an in-flight create reusing the UUID registered under its own name: otherwise the collection it
# uses could be dropped from under the committed table.

OLD_NC="old_nc_${CLICKHOUSE_DATABASE}"
NEW_NC="new_nc_${CLICKHOUSE_DATABASE}"

drop_log="${CLICKHOUSE_TMP}/drop_${CLICKHOUSE_DATABASE}.log"

function cleanup()
{
    ${CLICKHOUSE_CLIENT} -q "SYSTEM DISABLE FAILPOINT create_table_pause_before_commit" 2>/dev/null ||:
}
trap cleanup EXIT

uuid=$(${CLICKHOUSE_CLIENT} -q "SELECT generateUUIDv4()")

echo "--- a failed CREATE TABLE ... UUID ---"
# The collection resolves during the engine argument resolution (the dependency is registered), and the
# storage constructor then rejects the unknown format: the create fails and removes the dependency it
# registered under its name and the explicit UUID.
${CLICKHOUSE_CLIENT} -m -q "
CREATE NAMED COLLECTION ${OLD_NC} AS url = 'http://localhost:8123', format = 'ThisFormatDoesNotExist';
CREATE TABLE old_t UUID '${uuid}' (x UInt32) ENGINE = URL(${OLD_NC}); -- { serverError UNKNOWN_FORMAT }
"

echo "--- DROP of the old collection during an in-flight CREATE reusing the UUID ---"
${CLICKHOUSE_CLIENT} -m -q "
CREATE NAMED COLLECTION ${NEW_NC} AS url = 'http://localhost:8123', format = 'CSV';
SYSTEM ENABLE FAILPOINT create_table_pause_before_commit;
"

# The create registers its dependency on the new collection under (new_t, uuid) and pauses just before
# committing the table.
${CLICKHOUSE_CLIENT} -q "CREATE TABLE new_t UUID '${uuid}' (x UInt32) ENGINE = URL(${NEW_NC})" &
create_pid=$!

${CLICKHOUSE_CLIENT} -q "SYSTEM WAIT FAILPOINT create_table_pause_before_commit PAUSE"

# Nothing uses the old collection any more, so the drop succeeds - and it must not remove anything
# recorded under the UUID, which the in-flight create of `new_t` is reusing.
${CLICKHOUSE_CLIENT} -q "DROP NAMED COLLECTION ${OLD_NC}" > "$drop_log" 2>&1
cat "$drop_log"

${CLICKHOUSE_CLIENT} -q "SYSTEM DISABLE FAILPOINT create_table_pause_before_commit"
wait "$create_pid"

echo "--- the committed table still protects its collection ---"
${CLICKHOUSE_CLIENT} -m -q "
SELECT count() FROM system.named_collections WHERE name = '${OLD_NC}';
SELECT count() FROM system.tables WHERE database = currentDatabase() AND name = 'new_t';
DROP NAMED COLLECTION ${NEW_NC}; -- { serverError NAMED_COLLECTION_IS_USED }
SELECT count() FROM system.named_collections WHERE name = '${NEW_NC}';
DROP TABLE new_t;
DROP NAMED COLLECTION ${NEW_NC};
SELECT count() FROM system.named_collections WHERE name = '${NEW_NC}';
"
