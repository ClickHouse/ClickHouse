#!/usr/bin/env bash
# Tags: no-fasttest
# `INSERT SELECT` with `parallel_distributed_insert_select = 2` is executed by every replica on its share of the data.
# An aggregate function hidden in an SQL UDF passes the check of the query text, so the plan has to catch the merge of the
# aggregation, otherwise every replica would insert its own partial result.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

function_name="$CLICKHOUSE_DATABASE"_06177_sum
$CLICKHOUSE_CLIENT -m -q "
DROP FUNCTION IF EXISTS $function_name;
CREATE FUNCTION $function_name AS x -> sum(x);

CREATE TABLE t_06177_source (n UInt64) ENGINE = MergeTree ORDER BY n;
INSERT INTO t_06177_source SELECT number FROM numbers(1000);
CREATE TABLE t_06177_target (x UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_06177_target', '1') ORDER BY x;

SET enable_parallel_replicas = 1, max_parallel_replicas = 3, parallel_replicas_for_non_replicated_merge_tree = 1,
    cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost', automatic_parallel_replicas_mode = 0,
    parallel_distributed_insert_select = 2;

INSERT INTO t_06177_target SELECT $function_name(n) FROM t_06177_source SETTINGS parallel_replicas_local_plan = 0;
SELECT count(), sum(x) FROM t_06177_target;
TRUNCATE TABLE t_06177_target;
INSERT INTO t_06177_target SELECT $function_name(n) FROM t_06177_source SETTINGS parallel_replicas_local_plan = 1;
SELECT count(), sum(x) FROM t_06177_target;

DROP FUNCTION $function_name;
DROP TABLE t_06177_target SYNC;
"
