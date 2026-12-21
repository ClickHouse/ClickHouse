#!/usr/bin/env bash

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# The trace log of the join order estimate has the statistics of the paths of a `JSON` column that the query reads,
# and of all paths only if it reads the column: a user allowed to read one path does not see the others.

user="user_${CLICKHOUSE_DATABASE}"

$CLICKHOUSE_CLIENT --query "
    DROP TABLE IF EXISTS t_json_paths;
    DROP USER IF EXISTS $user;
    CREATE TABLE t_json_paths (k UInt64, j JSON(allowed UInt64) STATISTICS(basic, uniq_v2)) ENGINE = MergeTree ORDER BY k;
    INSERT INTO t_json_paths SELECT number, concat('{\"allowed\":', toString(number % 2), ',\"private\":\"', toString(number % 3), '\"}')
        FROM numbers(100) SETTINGS materialize_statistics_on_insert = 1;
    CREATE USER $user IDENTIFIED WITH no_password;
    GRANT SELECT(k, \`j.allowed\`) ON ${CLICKHOUSE_DATABASE}.t_json_paths TO $user;
"

SETTINGS="use_statistics = 1, query_plan_optimize_join_order_limit = 10, min_marks_per_part_to_load_statistics = 0, enable_parallel_replicas = 0"

# The names of `j` and its paths in the estimated statistics.
function columns()
{
    grep -F 'estimate statistics t_json_paths:' | grep -oE '(\[|, )j[a-z_.]*: [0-9]+' | sed -E 's/^(\[|, )//; s/: [0-9]+$//' | sort -u
}

echo "user"
$CLICKHOUSE_CLIENT --user "$user" --query "
    SELECT count() FROM t_json_paths AS a INNER JOIN t_json_paths AS b ON a.k = b.k WHERE a.j.allowed = 0 SETTINGS $SETTINGS
" --send_logs_level='trace' --send_logs_source_regexp='optimizeJoin' 2>&1 >/dev/null | columns

echo "default"
$CLICKHOUSE_CLIENT --query "
    SELECT a.j FROM t_json_paths AS a INNER JOIN t_json_paths AS b ON a.k = b.k WHERE a.j.allowed = 0 SETTINGS $SETTINGS
" --send_logs_level='trace' --send_logs_source_regexp='optimizeJoin' 2>&1 >/dev/null | columns

$CLICKHOUSE_CLIENT --query "
    DROP TABLE t_json_paths;
    DROP USER $user;
"
