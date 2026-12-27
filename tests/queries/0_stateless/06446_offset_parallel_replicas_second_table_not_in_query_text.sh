#!/usr/bin/env bash
# https://github.com/ClickHouse/ClickHouse/issues/146893
# The query sent to the shards reads a second table, but its text alone does not show it.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

$CLICKHOUSE_CLIENT --query "
    DROP TABLE IF EXISTS t_offset_pr_hidden_main;
    DROP TABLE IF EXISTS t_offset_pr_hidden_other;

    CREATE TABLE t_offset_pr_hidden_main (k UInt32, id UInt32) ENGINE = MergeTree ORDER BY (k, intHash32(id)) SAMPLE BY intHash32(id);
    INSERT INTO t_offset_pr_hidden_main SELECT number % 20, number FROM numbers(1000);

    CREATE TABLE t_offset_pr_hidden_other (k UInt32) ENGINE = MergeTree ORDER BY k;
    INSERT INTO t_offset_pr_hidden_other VALUES (4), (5), (100);
"

FROM="FROM remote('127.0.0.{2|3},127.0.0.{4|5}', currentDatabase(), t_offset_pr_hidden_main)"
SETTINGS="SETTINGS enable_parallel_replicas = 1, max_parallel_replicas = 2, automatic_parallel_replicas_mode = 0,
    parallel_replicas_for_non_replicated_merge_tree = 1, prefer_localhost_replica = 0, use_hedged_requests = 0,
    parallel_replicas_mode = 'sampling_key'"

$CLICKHOUSE_CLIENT --query "
    SELECT 'IN in additional_table_filters', count() $FROM
    $SETTINGS, additional_table_filters = {'$CLICKHOUSE_DATABASE.t_offset_pr_hidden_main': 'k IN (SELECT k FROM $CLICKHOUSE_DATABASE.t_offset_pr_hidden_other)'}"

# The qualified name is the real table, not the external one.
echo 7 | $CLICKHOUSE_CLIENT --query "
    SELECT 'IN of a table with the name of an external table', count() $FROM
    WHERE k IN (SELECT k FROM $CLICKHOUSE_DATABASE.t_offset_pr_hidden_other)
    $SETTINGS" --external --file=- --name="$CLICKHOUSE_DATABASE.t_offset_pr_hidden_other" --structure='k UInt32'

$CLICKHOUSE_CLIENT --query "
    DROP TABLE t_offset_pr_hidden_other;
    DROP TABLE t_offset_pr_hidden_main;
"
