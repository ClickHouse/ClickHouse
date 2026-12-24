#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the RabbitMQ engine is not built in the fast test.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# Without `rabbitmq_queue_base` the names of the queues and exchanges of a RabbitMQ table are derived from
# the names of its database and table, so renaming such a table (or its database) is refused.

d1="${CLICKHOUSE_DATABASE}_1"
d2="${CLICKHOUSE_DATABASE}_2"
d3="${CLICKHOUSE_DATABASE}_3"
o="${CLICKHOUSE_DATABASE}_ordinary"

function run()
{
    local label=$1
    local reply
    if reply=$($CLICKHOUSE_CLIENT --send_logs_level fatal --allow_deprecated_database_ordinary 1 -q "$2" 2>&1); then
        echo "$label: OK"
    else
        echo "$label: $(grep -o -m1 'NOT_IMPLEMENTED' <<< "$reply")"
    fi
}

function cleanup()
{
    for db in "$d1" "$d2" "$d3" "$o"; do
        $CLICKHOUSE_CLIENT --send_logs_level fatal -q "DROP DATABASE IF EXISTS $db SYNC"
    done
}

cleanup
$CLICKHOUSE_CLIENT -q "CREATE DATABASE $d1 ENGINE = Atomic"
$CLICKHOUSE_CLIENT -q "CREATE DATABASE $d2 ENGINE = Atomic"
$CLICKHOUSE_CLIENT --send_logs_level fatal --allow_deprecated_database_ordinary 1 -q "CREATE DATABASE $o ENGINE = Ordinary"

# A full-definition ATTACH does not need the broker, and nothing listens on port 1.
# The UUIDs are generated because the flaky check runs this test concurrently with itself.
settings="rabbitmq_host_port = '127.0.0.1:1', rabbitmq_username = 'u', rabbitmq_password = 'p',
    rabbitmq_exchange_name = 'e', rabbitmq_format = 'JSONEachRow'"
function attach()
{
    local table=$1
    local uuid=$2
    local extra=$3
    $CLICKHOUSE_CLIENT --send_logs_level fatal -q "ATTACH TABLE $table $uuid (c0 UInt64) ENGINE = RabbitMQ SETTINGS $settings $extra"
}

attach "$d1.rmq" "UUID '$($CLICKHOUSE_CLIENT -q "SELECT generateUUIDv4()")'" ""
attach "$d1.rmq_base" "UUID '$($CLICKHOUSE_CLIENT -q "SELECT generateUUIDv4()")'" ", rabbitmq_queue_base = 'q'"
$CLICKHOUSE_CLIENT -q "CREATE TABLE $d1.other (c0 UInt64) ENGINE = Memory"

run "rename table" "RENAME TABLE $d1.rmq TO $d1.rmq_renamed"
run "move to another database" "RENAME TABLE $d1.rmq TO $d2.rmq"
run "exchange tables" "EXCHANGE TABLES $d1.rmq AND $d1.other"
run "rename database" "RENAME DATABASE $d1 TO $d3"
$CLICKHOUSE_CLIENT -q "SELECT name FROM system.tables WHERE database = '$d1' ORDER BY name"

run "rename table with queue base" "RENAME TABLE $d1.rmq_base TO $d1.rmq_base_renamed"
run "move table with queue base" "RENAME TABLE $d1.rmq_base_renamed TO $d2.rmq_base"
run "rename database with queue base" "RENAME DATABASE $d2 TO $d3"

# `rabbitmq_queue_consume = 1` skips the broker setup, so `CREATE` does not need the broker either.
# These statements create the table under a temporary name and publish it with a rename.
run "create or replace table" "CREATE OR REPLACE TABLE $d1.rmq_new (c0 UInt64) ENGINE = RabbitMQ SETTINGS $settings, rabbitmq_queue_consume = 1"
run "replace table" "REPLACE TABLE $d1.rmq (c0 UInt64) ENGINE = RabbitMQ SETTINGS $settings, rabbitmq_queue_consume = 1, rabbitmq_queue_base = 'q2'"
run "create or replace table with queue base" "CREATE OR REPLACE TABLE $d1.rmq_new (c0 UInt64) ENGINE = RabbitMQ SETTINGS $settings, rabbitmq_queue_consume = 1, rabbitmq_queue_base = 'q3'"
$CLICKHOUSE_CLIENT -q "SELECT name FROM system.tables WHERE database = '$d1' ORDER BY name"

attach "$o.rmq" "" ""
attach "$o.rmq_base" "" ", rabbitmq_queue_base = 'q'"
run "ordinary: rename table" "RENAME TABLE $o.rmq TO $o.rmq_renamed"
$CLICKHOUSE_CLIENT -q "SELECT name FROM system.tables WHERE database = '$o' ORDER BY name"
run "ordinary: rename table with queue base" "RENAME TABLE $o.rmq_base TO $o.rmq_base_renamed"

cleanup
