#!/usr/bin/env bash

# ALTER DELETE must not drop a part without matching rows when background tasks run with make_distributed_plan.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# Command-line settings of clickhouse-local also apply to the background context that runs mutations.
${CLICKHOUSE_LOCAL} --make_distributed_plan 1 --distributed_plan_execute_locally 1 -q "
    CREATE TABLE no_match (key UInt64) ENGINE = MergeTree ORDER BY key;
    INSERT INTO no_match VALUES (1), (2);
    INSERT INTO no_match VALUES (3), (4);
    ALTER TABLE no_match DELETE WHERE key >= 3 SETTINGS mutations_sync = 1;
    SELECT groupArray(key) FROM (SELECT key FROM no_match ORDER BY key) SETTINGS make_distributed_plan = 0;

    CREATE TABLE partial_match (key UInt64) ENGINE = MergeTree ORDER BY key;
    INSERT INTO partial_match VALUES (1), (2), (3);
    INSERT INTO partial_match VALUES (4), (5);
    ALTER TABLE partial_match DELETE WHERE key IN (1, 4, 5) SETTINGS mutations_sync = 1;
    SELECT groupArray(key) FROM (SELECT key FROM partial_match ORDER BY key) SETTINGS make_distributed_plan = 0;
"
