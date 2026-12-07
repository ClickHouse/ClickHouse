#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `leader_election_session_timeout` must be at least three times `leader_election_heartbeat_interval`. The settings
# are in seconds and can have a fraction, so the rule is checked on the exact values, not on whole seconds:
# with 1.9 and 3 the leader would consider its lease valid for 3.8 seconds, and another server would take it after 3.
# The error of this rule is told from the other errors of such a `CREATE` by its message: on a disk that does not
# support `leader_election` the query fails in any case.
function try_intervals()
{
    echo "heartbeat interval $1, session timeout $2:"
    $CLICKHOUSE_CLIENT --query "
        CREATE TABLE t_leader_election_fractional_intervals (x UInt64) ENGINE = MergeTree ORDER BY x
        SETTINGS leader_election = true, leader_election_heartbeat_interval = $1, leader_election_session_timeout = $2" 2>&1 \
        | grep -o -F "must be at least 3x" | head -n 1
    $CLICKHOUSE_CLIENT --query "DROP TABLE IF EXISTS t_leader_election_fractional_intervals"
}

try_intervals 1.9 3
try_intervals 1.1 3
try_intervals 2 5.999
try_intervals 1 3
try_intervals 1.5 4.5
