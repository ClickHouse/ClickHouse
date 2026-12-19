#!/usr/bin/env bash

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# Tables are loaded on threads that run no query; the scalar subquery of the TTL is planned there.
LOCAL="$CLICKHOUSE_LOCAL --path=${CLICKHOUSE_TMP:?}/data --make_distributed_plan=1 --distributed_plan_execute_locally=1"

$LOCAL -q "CREATE DATABASE db ENGINE = Atomic;
CREATE TABLE db.t_build (k UInt64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO db.t_build SELECT number FROM numbers(10);"

$LOCAL -q "CREATE TABLE db.t_ttl (d DateTime, x UInt64) ENGINE = MergeTree ORDER BY tuple()
    TTL d + INTERVAL 1 YEAR WHERE x < (SELECT sum(k) FROM db.t_build);
SELECT count() FROM system.events WHERE event = 'DistributedPlanLocalExecution' AND value > 0;
INSERT INTO db.t_ttl VALUES ('2100-01-01 00:00:00', 1);"

$LOCAL -q "SELECT count() FROM db.t_ttl; SELECT getSetting('make_distributed_plan');"

# The plan built at table load runs locally even without the fallback: it is not a part of the user's query.
$LOCAL --distributed_plan_fallback_to_local_execution=0 -q "SELECT x FROM db.t_ttl"
