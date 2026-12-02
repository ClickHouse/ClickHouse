#!/usr/bin/env bash
# Tags: zookeeper
# Tag zookeeper: every command of this test talks to Keeper through clickhouse-keeper-client, so the test is skipped where no Keeper is reachable instead of failing.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `get_stat '[path]'` returns the stat of a node, by default of the current one
# (docs/concepts/features/tools-and-utilities/clickhouse-keeper-client.mdx, the command list).
# The zxids and the two timestamps of a node are not predictable, so they are dropped here; the
# version counters, the data length and the number of children that are left are exact for the
# nodes this test writes itself.

path="/test-keeper-client-get-stat-$CLICKHOUSE_DATABASE"

function get_stat()
{
    $CLICKHOUSE_KEEPER_CLIENT -q "$1" | grep -vE '^(cZxid|mZxid|pZxid|ctime|mtime) '
}

$CLICKHOUSE_KEEPER_CLIENT -q "rmr '$path'" >& /dev/null

$CLICKHOUSE_KEEPER_CLIENT -q "create '$path' 'root'"

echo "-- a node that was only created, by its absolute path"
get_stat "get_stat '$path'"

$CLICKHOUSE_KEEPER_CLIENT -q "set '$path' 'root2'; create '$path/A' 'a'; create '$path/B' 'bb'"

echo "-- the same node after one set and two children, by the working directory"
get_stat "cd '$path'; get_stat"

echo "-- a child of it, by a relative path"
get_stat "cd '$path'; get_stat 'B'"

$CLICKHOUSE_KEEPER_CLIENT -q "rmr '$path'"
