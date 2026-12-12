#!/usr/bin/env bash
# Tags: race

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The function `joinGet` checked the types of its arguments against the `HashJoin` of a `Join` table without a lock,
# while `TRUNCATE` and `ALTER ... DELETE` replace this `HashJoin` and destroy the previous one.
# It led to a use-after-free: a segfault or exceptions about a table structure that never changed.

# The types are checked for the key columns one by one,
# so a table with many keys makes the check long enough to overlap with the replacement.
NUM_KEYS=100

columns=""
keys=""
arguments=""
for i in $(seq 1 $NUM_KEYS)
do
    columns+="k$i String, "
    keys+=", k$i"
    arguments+=", ''"
done

$CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS join_get_race"
$CLICKHOUSE_CLIENT -q "CREATE TABLE join_get_race (${columns}v UInt64) ENGINE = Join(ANY, LEFT${keys})"

TIMELIMIT=10

# The readers must not see any errors about the arguments of `joinGet`.
$CLICKHOUSE_BENCHMARK -d 0 -t $TIMELIMIT -c 8 --continue_on_errors <<< "SELECT joinGet('join_get_race', 'v'${arguments}) FORMAT Null" 2>&1 \
    | grep -o -E 'POSITION_OUT_OF_BOUND|NUMBER_OF_ARGUMENTS_DOESNT_MATCH|TYPE_MISMATCH|NO_SUCH_COLUMN_IN_TABLE|LOGICAL_ERROR' | sort -u &
$CLICKHOUSE_BENCHMARK -d 0 -t $TIMELIMIT -c 1 --continue_on_errors <<< "TRUNCATE TABLE join_get_race" > /dev/null 2>&1 &
$CLICKHOUSE_BENCHMARK -d 0 -t $TIMELIMIT -c 1 --continue_on_errors <<< "ALTER TABLE join_get_race DELETE WHERE 1" > /dev/null 2>&1 &
wait

# Every loop must have completed some queries, otherwise nothing was tested.
$CLICKHOUSE_CLIENT -q "SYSTEM FLUSH LOGS query_log"
$CLICKHOUSE_CLIENT -q "
    SELECT countIf(query LIKE 'SELECT joinGet%') > 0, countIf(query LIKE 'TRUNCATE%') > 0, countIf(query LIKE 'ALTER%') > 0
    FROM system.query_log
    WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryFinish'"

# The server is alive and the table works.
$CLICKHOUSE_CLIENT -q "INSERT INTO join_get_race (k1, v) VALUES ('', 42)"
$CLICKHOUSE_CLIENT -q "SELECT joinGet('join_get_race', 'v'${arguments})"

$CLICKHOUSE_CLIENT -q "DROP TABLE join_get_race"
