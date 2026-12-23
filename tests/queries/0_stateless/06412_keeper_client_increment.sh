#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

path="/test-keeper-client-increment-$CLICKHOUSE_DATABASE"
placeholder="{the_new_value_of_the_counter}"

$CLICKHOUSE_KEEPER_CLIENT -q "rmr '$path'" >& /dev/null

$CLICKHOUSE_KEEPER_CLIENT -q "touch '$path'"

echo "The node is created with the value 0, and then it is incremented"
$CLICKHOUSE_KEEPER_CLIENT -q "increment '$path/counter'"
$CLICKHOUSE_KEEPER_CLIENT -q "increment '$path/counter'"
$CLICKHOUSE_KEEPER_CLIENT -q "increment '$path/counter'"
$CLICKHOUSE_KEEPER_CLIENT -q "get '$path/counter'"

echo "A node with a number that was created by something else"
$CLICKHOUSE_KEEPER_CLIENT -q "create '$path/number' '-2'"
$CLICKHOUSE_KEEPER_CLIENT -q "increment '$path/number'"
$CLICKHOUSE_KEEPER_CLIENT -q "increment '$path/number'"
$CLICKHOUSE_KEEPER_CLIENT -q "increment '$path/number'"

echo "A node with something else is not changed"
$CLICKHOUSE_KEEPER_CLIENT -q "create '$path/text' 'abc'"
$CLICKHOUSE_KEEPER_CLIENT -q "increment '$path/text'" 2>&1 | grep -o -m1 "Bad arguments"
$CLICKHOUSE_KEEPER_CLIENT -q "get '$path/text'"

echo "The parent of the node must exist"
$CLICKHOUSE_KEEPER_CLIENT -q "increment '$path/no_parent/counter'" 2>&1 | grep -o -m1 "No node"

echo "The new value is in the path and in the value of a node that is created by the same transaction"
$CLICKHOUSE_KEEPER_CLIENT -q "increment '$path/counter' '$placeholder' '$path/node-$placeholder' 'the value is $placeholder'"
$CLICKHOUSE_KEEPER_CLIENT -q "get '$path/node-3'"
$CLICKHOUSE_KEEPER_CLIENT -q "increment '$path/counter' '$placeholder' '$path/node-$placeholder'"
$CLICKHOUSE_KEEPER_CLIENT -q "exists '$path/node-4'"

echo "The value is not allocated if the transaction fails"
$CLICKHOUSE_KEEPER_CLIENT -q "create '$path/node-5' 'created before'"
$CLICKHOUSE_KEEPER_CLIENT -q "increment '$path/counter' '$placeholder' '$path/node-$placeholder' 'created by the transaction'" 2>&1 | grep -o -m1 "Node exists"
$CLICKHOUSE_KEEPER_CLIENT -q "get '$path/counter'"
$CLICKHOUSE_KEEPER_CLIENT -q "get '$path/node-5'"

echo "A placeholder that is shorter than the longest value is refused"
$CLICKHOUSE_KEEPER_CLIENT -q "increment '$path/counter' '{short}' '$path/node-{short}'" 2>&1 | grep -o -m1 "must be at least 20 bytes long"
$CLICKHOUSE_KEEPER_CLIENT -q "get '$path/counter'"

echo "The delta: several numbers are allocated, the new value is the last of them, and the first number of a new node is 0"
$CLICKHOUSE_KEEPER_CLIENT -q "increment '$path/by_five' 5"
$CLICKHOUSE_KEEPER_CLIENT -q "increment '$path/by_five' 5"
$CLICKHOUSE_KEEPER_CLIENT -q "increment '$path/by_five'"
$CLICKHOUSE_KEEPER_CLIENT -q "increment '$path/by_five' 10 '$placeholder' '$path/last-$placeholder'"
$CLICKHOUSE_KEEPER_CLIENT -q "exists '$path/last-20'"
$CLICKHOUSE_KEEPER_CLIENT -q "increment '$path/by_five' 0" 2>&1 | grep -o -m1 "must be at least 1"
$CLICKHOUSE_KEEPER_CLIENT -q "get '$path/by_five'"

echo "The nodes"
$CLICKHOUSE_KEEPER_CLIENT -q "ls '$path'" | tr ' ' '\n' | sort

echo "Concurrent transactions get different values, one after another"
$CLICKHOUSE_KEEPER_CLIENT -q "touch '$path/concurrent'"
function allocate()
{
    for _ in {1..10}
    do
        $CLICKHOUSE_KEEPER_CLIENT -q "increment '$path/concurrent_counter' '$placeholder' '$path/concurrent/$placeholder' 'the value is $placeholder'"
    done
}
values=$({ allocate & allocate & allocate & allocate & wait; } | sort -n | tr '\n' ' ')
[ "$values" == "$(seq 0 39 | tr '\n' ' ')" ] && echo "The values are from 0 to 39" || echo "Unexpected values: $values"
nodes=$($CLICKHOUSE_KEEPER_CLIENT -q "ls '$path/concurrent'" | tr ' ' '\n' | sort -n | tr '\n' ' ')
[ "$nodes" == "$(seq 0 39 | tr '\n' ' ')" ] && echo "The nodes are from 0 to 39" || echo "Unexpected nodes: $nodes"
$CLICKHOUSE_KEEPER_CLIENT -q "get '$path/concurrent/39'"
$CLICKHOUSE_KEEPER_CLIENT -q "get '$path/concurrent_counter'"

$CLICKHOUSE_KEEPER_CLIENT -q "rmr '$path'"
