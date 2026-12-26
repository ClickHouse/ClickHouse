#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel
# Tag no-fasttest: needs Protobuf and CapnProto support
# Tag no-parallel: enables a server-wide failpoint and clears the server-wide schema cache
#
# A schema given by `format_schema_source` 'string' or 'query' is handed to the Protobuf and CapnProto
# importers from memory, and only the result of a 'query' schema is stored in the cache.
# `SYSTEM CLEAR FORMAT SCHEMA CACHE` during a query that looked up a 'query' schema does not fail it, removes
# the stored result, and the next lookup uses the new result of the schema query.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

FAILPOINT=format_schema_cache_pause_after_lookup
CACHE_DIR="$CLICKHOUSE_SCHEMA_FILES/__cache__"
ERR="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.err"
IMPORTED_C="${CLICKHOUSE_TEST_UNIQUE_NAME}_imported.capnp"

count_cached() { ls -1 "$CACHE_DIR" 2>/dev/null | wc -l; }

# An early failure must not leave a server-wide failpoint enabled for the tests that run after this one.
cleanup() {
    ${CLICKHOUSE_CLIENT} --query "SYSTEM DISABLE FAILPOINT ${FAILPOINT}" 2>/dev/null
    rm -f "$ERR"
    rm -f "${CLICKHOUSE_SCHEMA_FILES}/${IMPORTED_C}"
}
trap cleanup EXIT

# Starts the statement in the background and returns once it is paused at the failpoint.
pause_at() {
    ${CLICKHOUSE_CLIENT} --query "SYSTEM ENABLE FAILPOINT $1"
    ${CLICKHOUSE_CLIENT} --query "$2" 2> "$ERR" &
    paused_pid=$!
    ${CLICKHOUSE_CLIENT} --query "SYSTEM WAIT FAILPOINT $1 PAUSE"
}

# Resumes the paused statement and sets `ok` to 1 if it succeeded.
resume() {
    ${CLICKHOUSE_CLIENT} --query "SYSTEM DISABLE FAILPOINT $1"
    if wait "$paused_pid"; then ok=1; else ok=0; fi
}

# The schemas are resolved on the server, so the formats run in `File` tables there: a client-side
# `SELECT ... FORMAT Protobuf` would use the client's own working directory instead.
${CLICKHOUSE_CLIENT} --query "SYSTEM CLEAR FORMAT SCHEMA CACHE"

# 'string', CapnProto, importing a schema file of `format_schema_path` relative to the cache directory.
printf '@0xd9c8f3e4b5a6c7da;\nstruct Inner { s @0 :Text; }\n' > "${CLICKHOUSE_SCHEMA_FILES}/${IMPORTED_C}"
${CLICKHOUSE_CLIENT} --query "
CREATE TABLE dest_i (inner Tuple(s String)) ENGINE = File(CapnProto)
SETTINGS format_schema_source = 'string',
         format_schema = '@0xd9c8f3e4b5a6c7db;\nusing I = import \"../${IMPORTED_C}\";\nstruct M { inner @0 :I.Inner; }',
         format_schema_message_name = 'M'"

if ${CLICKHOUSE_CLIENT} --query "INSERT INTO dest_i SETTINGS async_insert = 0 VALUES (tuple('hello'))" 2> "$ERR"; then ok=1; else ok=0; fi
echo "string: query with an import succeeded: $ok"
echo "string: cached files: $(count_cached)"

# 'query', Protobuf: the schema query result changes while a query that looked up the old result is paused.
MESSAGE_Q="Mq_${CLICKHOUSE_DATABASE}"
${CLICKHOUSE_CLIENT} --query "CREATE TABLE schema_06070 (s String) ENGINE = Memory"
${CLICKHOUSE_CLIENT} --query "INSERT INTO schema_06070 VALUES ('syntax = \"proto3\"; message ${MESSAGE_Q} { uint64 a = 1; }')"
for column in a b; do
    ${CLICKHOUSE_CLIENT} --query "
    CREATE TABLE dest_q_${column} (${column} UInt64) ENGINE = File(Protobuf)
    SETTINGS format_schema_source = 'query',
             format_schema = 'SELECT s FROM ${CLICKHOUSE_DATABASE}.schema_06070',
             format_schema_message_name = '${MESSAGE_Q}'"
done

pause_at "$FAILPOINT" "INSERT INTO dest_q_a SETTINGS async_insert = 0 VALUES (1)"
echo "query: cached files while the query runs: $(count_cached)"
${CLICKHOUSE_CLIENT} --query "TRUNCATE TABLE schema_06070"
${CLICKHOUSE_CLIENT} --query "INSERT INTO schema_06070 VALUES ('syntax = \"proto3\"; message ${MESSAGE_Q} { uint64 b = 1; }')"
${CLICKHOUSE_CLIENT} --query "SYSTEM CLEAR FORMAT SCHEMA CACHE"
echo "query: cached files after a clear during the query: $(count_cached)"
resume "$FAILPOINT"
echo "query: query that looked up the old schema succeeded: $ok"
if ${CLICKHOUSE_CLIENT} --query "INSERT INTO dest_q_b SETTINGS async_insert = 0 VALUES (2)" 2> "$ERR"; then ok=1; else ok=0; fi
echo "query: query after the clear uses the new schema: $ok"

${CLICKHOUSE_CLIENT} --query "DROP TABLE dest_i, dest_q_a, dest_q_b, schema_06070"
