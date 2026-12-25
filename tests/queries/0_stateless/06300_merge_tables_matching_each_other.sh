#!/usr/bin/env bash

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# Two Merge tables that match each other must fail at the first re-entry of a walk over their source tables,
# not after thousands of levels at the stack size check. Each case runs in its own clickhouse-local, so the
# cycle is not visible to other tests. `merge0` sorts first, so the metadata of `merge1` comes from it.
# The bound on `DatabaseTablesEnumerated` (one event per database listing) tells the two apart.

CLUSTER_CONFIG="${CLICKHOUSE_TMP}/06300_cluster.xml"
cat > "${CLUSTER_CONFIG}" <<'XML'
<clickhouse>
    <remote_servers>
        <test_06300_one_shard>
            <shard>
                <replica>
                    <host>127.0.0.1</host>
                    <port>9000</port>
                </replica>
            </shard>
        </test_06300_one_shard>
    </remote_servers>
</clickhouse>
XML

function check()
{
    local first_table=$1
    local bound=$2
    shift 2
    local stderr_file="${CLICKHOUSE_TMP}/06300_stderr.txt"
    $CLICKHOUSE_LOCAL "$@" --ignore-error --query "
        ${first_table};
        CREATE TABLE merge1 (x UInt64) ENGINE = Merge(currentDatabase(), '^merge[0-9]$');
        CREATE TABLE merge2 (x UInt64) ENGINE = Merge(currentDatabase(), '^merge[0-9]$');
        SELECT * FROM merge1;
        SELECT value < ${bound} FROM system.events WHERE event = 'DatabaseTablesEnumerated';
    " 2>"${stderr_file}"
    grep -o -m1 'TOO_DEEP_RECURSION' "${stderr_file}"
    rm -f "${stderr_file}"
}

# The cycle is reached by `isRemote`, a walk of `traverseTablesUntilImpl`.
check "CREATE TABLE merge0 (x UInt64) ENGINE = Memory" 50

# `merge0` is remote, so `isRemote` stops at it and the cycle is reached by `getQueryProcessingStage`.
check "CREATE TABLE merge0 (x UInt64) ENGINE = Distributed(test_06300_one_shard, currentDatabase(), data)" 100 --config-file="${CLUSTER_CONFIG}"

rm -f "${CLUSTER_CONFIG}"
