#!/usr/bin/env bash
# Tags: zookeeper
# Tag zookeeper: the storage under test is UserDefinedSQLObjectsZooKeeperStorage, so the test Keeper is required

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# What CREATE FUNCTION does when the Keeper node of the function already exists while the server does
# not hold that function in its in-memory set. The replicated storage of user-defined SQL objects is
# chosen by the server setting user_defined_zookeeper_path (src/Functions/UserDefined/
# createUserDefinedSQLObjectsStorage.cpp), which no stateless server config sets, so the test drives
# clickhouse-local with a config file of its own, as
# tests/integration/test_replicated_user_defined_functions/configs/config.xml does for the server.
#
# The function_*.sql node below holds something that is not a CREATE FUNCTION query, which is what a
# node written by a different version or a half-finished restore looks like. Such a node is skipped
# while the objects are loaded, so the in-memory set stays empty while Keeper keeps the node: the
# three documented forms of the statement then have to decide the conflict in the storage itself.
# Because the node is unloadable, a name that is taken in Keeper defines no function anywhere, so
# `count() FROM system.functions` is 0 for as long as no statement stores a definition of its own:
# it turns to 1 exactly when a definition was accepted, in this process or in Keeper.
#
# Expected behaviour: docs/reference/statements/create/function.mdx -- the syntax is
# `CREATE [OR REPLACE] FUNCTION name ...`, "The name of a function must be unique among user defined
# and system functions" and "If any restriction is violated then an exception is raised".

FN="f_${CLICKHOUSE_DATABASE}"
ZK_ROOT="/test_06068_udf_${CLICKHOUSE_DATABASE}"
CONF="${CLICKHOUSE_TMP}/06068_udf_zookeeper_${CLICKHOUSE_DATABASE}.xml"

# The same credentials as the server, so that both reach the same nodes. sessions_path keeps the
# session node of clickhouse-local inside the root of this test: the default /clickhouse/sessions
# belongs to the server, and every clickhouse-local has the same all-zero server UUID.
IDENTITY=""
if [ -n "${CLICKHOUSE_KEEPER_IDENTITY}" ]; then
    IDENTITY="<identity>${CLICKHOUSE_KEEPER_IDENTITY}</identity>"
fi

cat > "${CONF}" <<EOF
<clickhouse>
    <zookeeper>
        <node><host>${CLICKHOUSE_HOST}</host><port>${CLICKHOUSE_PORT_KEEPER}</port></node>
        ${IDENTITY}
        <sessions_path>${ZK_ROOT}/sessions</sessions_path>
        <session_timeout_ms>60000</session_timeout_ms>
        <operation_timeout_ms>60000</operation_timeout_ms>
    </zookeeper>
    <user_defined_zookeeper_path>${ZK_ROOT}</user_defined_zookeeper_path>
</clickhouse>
EOF

COUNT_FN="SELECT 'defined: ' || toString(count()) FROM system.functions WHERE name = '${FN}'"

# A leftover root would make the first create below fail, so the test cleans before it starts.
${CLICKHOUSE_KEEPER_CLIENT} -q "rmr ${ZK_ROOT}" > /dev/null 2>&1
${CLICKHOUSE_KEEPER_CLIENT} -q "create ${ZK_ROOT} 'user defined objects'"
${CLICKHOUSE_KEEPER_CLIENT} -q "create ${ZK_ROOT}/function_${FN}.sql 'SELECT 1'"

# IF NOT EXISTS sees the name taken in Keeper and stores nothing, without an error: the count stays 0,
# so the submitted definition was not registered in this process either. The plain form of the very
# same statement must then still refuse the name.
$CLICKHOUSE_LOCAL --config-file "${CONF}" -q "
    CREATE FUNCTION IF NOT EXISTS ${FN} AS x -> x + 1;
    SELECT 'if not exists: no error';
    ${COUNT_FN};
    CREATE FUNCTION ${FN} AS x -> x + 1;
" 2>&1 | grep -oE 'if not exists: no error|defined: [0-9]+|FUNCTION_ALREADY_EXISTS'

# A new process loads the name from Keeper again. The count is still 0, so neither of the two
# statements above wrote a definition of its own into the node: it still holds the unloadable
# payload that the fixture put there.
$CLICKHOUSE_LOCAL --config-file "${CONF}" -q "${COUNT_FN}"

# OR REPLACE is the documented way out: it overwrites the node, and the function is usable at once.
$CLICKHOUSE_LOCAL --config-file "${CONF}" -q "
    CREATE OR REPLACE FUNCTION ${FN} AS x -> x + 7;
    SELECT ${FN}(1);
"

# The replaced definition is what the next process loads from Keeper.
$CLICKHOUSE_LOCAL --config-file "${CONF}" -q "${COUNT_FN}; SELECT ${FN}(1)"

${CLICKHOUSE_KEEPER_CLIENT} -q "rmr ${ZK_ROOT}"
rm -f "${CONF}"
