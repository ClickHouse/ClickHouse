#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel
# Tag no-fasttest: needs Protobuf and CapnProto support
# Tag no-parallel: enables server-wide failpoints and clears the server-wide schema cache
#
# A schema given by `format_schema_source` 'string' or 'query' is looked up once and handed to the
# Protobuf and CapnProto importers from memory. `SYSTEM CLEAR FORMAT SCHEMA CACHE` between the lookup
# and the import must not fail the query, must still remove every cache entry, and the next lookup of a
# 'query' schema must use the new result of the schema query. A staging file of a publish in progress
# is not a cache entry, so the clear keeps it. A publish that started before a clear does not land after
# it.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

FAILPOINT_LOOKUP=format_schema_cache_pause_after_lookup
FAILPOINT_PUBLISH=format_schema_cache_pause_before_publish
CACHE_DIR="$CLICKHOUSE_SCHEMA_FILES/__cache__"
ERR="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.err"
IMPORTED_C="${CLICKHOUSE_TEST_UNIQUE_NAME}_imported.capnp"

count_cached() { ls -1 "$CACHE_DIR" 2>/dev/null | wc -l; }
# Counts staging files only, so a published schema cannot satisfy the assert on its own.
count_temp() { ls -1 "$CACHE_DIR"/*.tmp 2>/dev/null | wc -l; }

# An early failure must not leave a server-wide failpoint enabled for the tests that run after this one.
disable_failpoints() {
    ${CLICKHOUSE_CLIENT} --query "SYSTEM DISABLE FAILPOINT ${FAILPOINT_LOOKUP}" 2>/dev/null
    ${CLICKHOUSE_CLIENT} --query "SYSTEM DISABLE FAILPOINT ${FAILPOINT_PUBLISH}" 2>/dev/null
    rm -f "$ERR"
    rm -f "${CLICKHOUSE_SCHEMA_FILES}/${IMPORTED_C}"
}
trap disable_failpoints EXIT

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
# `SELECT ... FORMAT Protobuf` would use the client's own working directory instead. Every schema is
# unique to the test database, so it is not cached already.

# 'query': the schema query result changes while a query that looked up the old result is paused.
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

${CLICKHOUSE_CLIENT} --query "SYSTEM CLEAR FORMAT SCHEMA CACHE"
pause_at "$FAILPOINT_LOOKUP" "INSERT INTO dest_q_a SETTINGS async_insert = 0 VALUES (1)"
${CLICKHOUSE_CLIENT} --query "TRUNCATE TABLE schema_06070"
${CLICKHOUSE_CLIENT} --query "INSERT INTO schema_06070 VALUES ('syntax = \"proto3\"; message ${MESSAGE_Q} { uint64 b = 1; }')"
${CLICKHOUSE_CLIENT} --query "SYSTEM CLEAR FORMAT SCHEMA CACHE"
echo "query: cached files after a clear during a query: $(count_cached)"
resume "$FAILPOINT_LOOKUP"
echo "query: query that looked up the old schema succeeded: $ok"
if ${CLICKHOUSE_CLIENT} --query "INSERT INTO dest_q_b SETTINGS async_insert = 0 VALUES (2)" 2> "$ERR"; then ok=1; else ok=0; fi
echo "query: query after the clear uses the new schema: $ok"

# 'string', Protobuf.
MESSAGE_S="Ms_${CLICKHOUSE_DATABASE}"
${CLICKHOUSE_CLIENT} --query "
CREATE TABLE dest_s (s String) ENGINE = File(ProtobufSingle)
SETTINGS format_schema_source = 'string',
         format_schema = 'syntax = \"proto3\"; message ${MESSAGE_S} { string s = 1; }',
         format_schema_message_name = '${MESSAGE_S}'"

pause_at "$FAILPOINT_LOOKUP" "INSERT INTO dest_s SETTINGS async_insert = 0 VALUES ('hello')"
${CLICKHOUSE_CLIENT} --query "SYSTEM CLEAR FORMAT SCHEMA CACHE"
echo "string: cached files after a clear during a query: $(count_cached)"
resume "$FAILPOINT_LOOKUP"
echo "string: query succeeded: $ok"

# 'string', CapnProto. The comment makes the schema, and so its cache file, unique to the test database.
${CLICKHOUSE_CLIENT} --query "
CREATE TABLE dest_c (s String) ENGINE = File(CapnProto)
SETTINGS format_schema_source = 'string',
         format_schema = '@0xd9c8f3e4b5a6c7d8; # ${CLICKHOUSE_DATABASE}\nstruct M { s @0 :Text; }',
         format_schema_message_name = 'M'"

pause_at "$FAILPOINT_LOOKUP" "INSERT INTO dest_c SETTINGS async_insert = 0 VALUES ('hello')"
${CLICKHOUSE_CLIENT} --query "SYSTEM CLEAR FORMAT SCHEMA CACHE"
echo "capnp: cached files after a clear during a query: $(count_cached)"
resume "$FAILPOINT_LOOKUP"
echo "capnp: query succeeded: $ok"

# 'string', CapnProto, nested deeper than the parser depth limit: the depth check reads the schema the
# parser gets, not the deleted file.
DEEP_TYPE=$(python3 -c "print('List(' * 1100 + 'Int32' + ')' * 1100)")
${CLICKHOUSE_CLIENT} --query "
CREATE TABLE dest_d (data Array(Int32)) ENGINE = File(CapnProto)
SETTINGS format_schema_source = 'string',
         format_schema = '@0xd9c8f3e4b5a6c7d9; # ${CLICKHOUSE_DATABASE}\nstruct M { data @0 :${DEEP_TYPE}; }',
         format_schema_message_name = 'M'"

pause_at "$FAILPOINT_LOOKUP" "INSERT INTO dest_d SETTINGS async_insert = 0 VALUES ([1])"
${CLICKHOUSE_CLIENT} --query "SYSTEM CLEAR FORMAT SCHEMA CACHE"
resume "$FAILPOINT_LOOKUP"
if grep -q 'nested too deeply: the limit is' "$ERR"; then fired=1; else fired=0; fi
echo "capnp deep: depth guard fired after a clear: $fired"

# A staging file that a publish is about to rename into place.
MESSAGE_T="Mt_${CLICKHOUSE_DATABASE}"
${CLICKHOUSE_CLIENT} --query "
CREATE TABLE dest_t (s String) ENGINE = File(ProtobufSingle)
SETTINGS format_schema_source = 'string',
         format_schema = 'syntax = \"proto3\"; message ${MESSAGE_T} { string s = 1; }',
         format_schema_message_name = '${MESSAGE_T}'"

pause_at "$FAILPOINT_PUBLISH" "INSERT INTO dest_t SETTINGS async_insert = 0 VALUES ('world')"
${CLICKHOUSE_CLIENT} --query "SYSTEM CLEAR FORMAT SCHEMA CACHE"
echo "staging: staged files kept while publishing: $(count_temp)"
resume "$FAILPOINT_PUBLISH"
echo "staging: query succeeded: $ok"

# 'query': a query that looked up the old result and is still publishing it when the cache is cleared must not
# bring the old result back for later lookups.
MESSAGE_R="Mr_${CLICKHOUSE_DATABASE}"
${CLICKHOUSE_CLIENT} --query "CREATE TABLE schema_r_06070 (s String) ENGINE = Memory"
${CLICKHOUSE_CLIENT} --query "INSERT INTO schema_r_06070 VALUES ('syntax = \"proto3\"; message ${MESSAGE_R} { uint64 a = 1; }')"
for column in a b; do
    ${CLICKHOUSE_CLIENT} --query "
    CREATE TABLE dest_r_${column} (${column} UInt64) ENGINE = File(Protobuf)
    SETTINGS format_schema_source = 'query',
             format_schema = 'SELECT s FROM ${CLICKHOUSE_DATABASE}.schema_r_06070',
             format_schema_message_name = '${MESSAGE_R}'"
done

${CLICKHOUSE_CLIENT} --query "SYSTEM CLEAR FORMAT SCHEMA CACHE"
pause_at "$FAILPOINT_PUBLISH" "INSERT INTO dest_r_a SETTINGS async_insert = 0 VALUES (1)"
${CLICKHOUSE_CLIENT} --query "TRUNCATE TABLE schema_r_06070"
${CLICKHOUSE_CLIENT} --query "INSERT INTO schema_r_06070 VALUES ('syntax = \"proto3\"; message ${MESSAGE_R} { uint64 b = 1; }')"
${CLICKHOUSE_CLIENT} --query "SYSTEM CLEAR FORMAT SCHEMA CACHE"
resume "$FAILPOINT_PUBLISH"
echo "query publish: query that looked up the old schema succeeded: $ok"
echo "query publish: cached files after it finished: $(count_cached)"
if ${CLICKHOUSE_CLIENT} --query "INSERT INTO dest_r_b SETTINGS async_insert = 0 VALUES (2)" 2> "$ERR"; then ok=1; else ok=0; fi
echo "query publish: query after the clear uses the new schema: $ok"

# 'string', CapnProto, importing a schema file of `format_schema_path`: the import resolves on disk next to the
# in-memory entry, also after a clear.
printf '@0xd9c8f3e4b5a6c7da;\nstruct Inner { s @0 :Text; }\n' > "${CLICKHOUSE_SCHEMA_FILES}/${IMPORTED_C}"
${CLICKHOUSE_CLIENT} --query "
CREATE TABLE dest_i (inner Tuple(s String)) ENGINE = File(CapnProto)
SETTINGS format_schema_source = 'string',
         format_schema = '@0xd9c8f3e4b5a6c7db; # ${CLICKHOUSE_DATABASE}\nusing I = import \"../${IMPORTED_C}\";\nstruct M { inner @0 :I.Inner; }',
         format_schema_message_name = 'M'"

pause_at "$FAILPOINT_LOOKUP" "INSERT INTO dest_i SETTINGS async_insert = 0 VALUES (tuple('hello'))"
${CLICKHOUSE_CLIENT} --query "SYSTEM CLEAR FORMAT SCHEMA CACHE"
resume "$FAILPOINT_LOOKUP"
echo "capnp import: query succeeded: $ok"
