#!/usr/bin/env bash
# Tags: no-shared-merge-tree
# Tag no-shared-merge-tree: the accepted cases assert `NO_ZOOKEEPER`, the error of a `ReplicatedMergeTree` path that
# passed all the macro guards in `clickhouse-local`. The private jobs replace the engine with `SharedMergeTree`,
# which reports another error there, so the reference cannot hold for both engines.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `Macros::expand` (src/Common/Macros.cpp) guards macro substitution with a recursion limit of
# 10 levels, a length limit of 65536 bytes, and the rule that `{database}`, `{table}` and
# `{uuid}` are built-in substitutions of a replicated table's parameters only. The behaviour
# source is docs/reference/engines/table-engines/mergetree-family/replication.mdx: "The two
# built-in substitutions {database} and {table} can be used, they expand into the table name
# and the database name respectively (unless these macros are defined in the `macros` section)".
# The server test config defines no special macro and no chain of macros, so the two limits and
# the disabled built-ins need a `macros` section of our own; `clickhouse-local` takes one with
# --config-file. Every path below starts with `/x/` and stays short unless the case under test
# makes it long, so that a path which passes all guards reaches ZooKeeper (NO_ZOOKEEPER) and no
# two cases share an outcome.

special=$CLICKHOUSE_TMP/macros_special_${CLICKHOUSE_DATABASE}.xml
plain=$CLICKHOUSE_TMP/macros_plain_${CLICKHOUSE_DATABASE}.xml

function cleanup()
{
    rm -f "${special}" "${plain}"
}
trap cleanup EXIT

# An explicit <database> macro turns the built-in unfolding of {database}, {table} and {uuid}
# off; its value names a macro that does not exist, so the expanded path shows which of the two
# meanings of {database} was used. m1..m12 is a chain of 12 substitutions, m11 is one link of
# it, and muuid holds {uuid} inside another macro.
cat > "$special" <<'EOF'
<clickhouse>
    <macros>
        <database>{nomacro}</database>
        <m1>{m2}</m1>
        <m2>{m3}</m2>
        <m3>{m4}</m3>
        <m4>{m5}</m4>
        <m5>{m6}</m5>
        <m6>{m7}</m6>
        <m7>{m8}</m7>
        <m8>{m9}</m8>
        <m9>{m10}</m9>
        <m10>{m11}</m10>
        <m11>{m12}</m11>
        <m12>leaf</m12>
        <muuid>{uuid}</muuid>
    </macros>
</clickhouse>
EOF

# No special macro here, so {database} and {table} keep their built-in meaning.
cat > "$plain" <<'EOF'
<clickhouse>
    <macros>
        <unrelated>value</unrelated>
    </macros>
</clickhouse>
EOF

# print the name of the error code and nothing else
function code()
{
    sed -n 's/^.*(\([A-Z_0-9]*\))$/\1/p' | head -1
}

# The chain needs 10 substitutions before it reaches `leaf`, so only the recursion limit stops
# it: '/x/{m12}' alone is accepted and reaches ZooKeeper.
echo "-- a chain of macros deeper than 10 substitutions is rejected"
$CLICKHOUSE_LOCAL --config-file "$special" -q \
    "CREATE TABLE t (a UInt8) ENGINE = ReplicatedMergeTree('/x/{m1}', 'r') ORDER BY a" 2>&1 | code
echo "-- a chain that ends inside the limit is accepted"
$CLICKHOUSE_LOCAL --config-file "$special" -q \
    "CREATE TABLE t (a UInt8) ENGINE = ReplicatedMergeTree('/x/{m12}', 'r') ORDER BY a" 2>&1 | code

# {m11} is one link, so the substitution ends at level 2 and only the length limit can stop it.
echo "-- a substitution result longer than 65536 bytes is rejected"
$CLICKHOUSE_LOCAL --config-file "$special" -q \
    "CREATE TABLE t (a UInt8) ENGINE = ReplicatedMergeTree(concat('/x/{m11}', repeat('a', 70000)), 'r') ORDER BY a" 2>&1 | code
echo "-- the same length without a macro left to expand is accepted"
$CLICKHOUSE_LOCAL --config-file "$special" -q \
    "CREATE TABLE t (a UInt8) ENGINE = ReplicatedMergeTree(concat('/x/leaf', repeat('a', 70000)), 'r') ORDER BY a" 2>&1 | code

echo "-- {server_uuid} is not initialized outside a server application"
$CLICKHOUSE_LOCAL --config-file "$special" -q \
    "CREATE TABLE t (a UInt8) ENGINE = ReplicatedMergeTree('/x/{server_uuid}', 'r') ORDER BY a" 2>&1 | code

echo "-- {uuid} kept inside another macro is rejected even when the UUID is given explicitly"
$CLICKHOUSE_LOCAL --config-file "$special" -q \
    "CREATE TABLE t UUID '00000000-1111-2222-3333-444444444444' (a UInt8) ENGINE = ReplicatedMergeTree('/x/{muuid}', 'r') ORDER BY a" 2>&1 | code

# With the explicit <database> macro in the config, {database} must expand to its value
# '{nomacro}', which no macro defines, and not to the name of the current database: the built-in
# meaning would give '/x/default/t' and reach ZooKeeper instead.
echo "-- an explicit <database> macro replaces the built-in meaning of {database}"
$CLICKHOUSE_LOCAL --config-file "$special" -q \
    "CREATE TABLE t (a UInt8) ENGINE = ReplicatedMergeTree('/x/{database}/{table}', 'r') ORDER BY a" 2>&1 | code
echo "-- without such a macro the built-in {database} and {table} expand and the path is accepted"
$CLICKHOUSE_LOCAL --config-file "$plain" -q \
    "CREATE TABLE t (a UInt8) ENGINE = ReplicatedMergeTree('/x/{database}/{table}', 'r') ORDER BY a" 2>&1 | code

echo "-- the built-in {database} and {table} are not supported in a cluster name"
$CLICKHOUSE_LOCAL --config-file "$plain" -q "SHOW CLUSTER '{database}'" 2>&1 | code
$CLICKHOUSE_LOCAL --config-file "$plain" -q "SHOW CLUSTER '{table}'" 2>&1 | code
