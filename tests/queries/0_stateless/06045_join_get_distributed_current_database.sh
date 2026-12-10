#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `joinGet` resolves its table name on the server that evaluates it. A shard or a parallel replica evaluates it in a
# session whose current database is `default`, so an unqualified name must be bound to the database of the initiator.

$CLICKHOUSE_CLIENT -q "
DROP TABLE IF EXISTS distributed_data;
DROP TABLE IF EXISTS data;
DROP TABLE IF EXISTS join_table;

CREATE TABLE join_table (k UInt64, v String) ENGINE = Join(ANY, LEFT, k);
INSERT INTO join_table VALUES (1, 'one'), (2, 'two');

CREATE TABLE data (k UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO data VALUES (1), (2), (3);

CREATE TABLE distributed_data AS data ENGINE = Distributed(test_cluster_two_shards, currentDatabase(), data, rand());

-- Both shards are addresses of this server; force real connections, whose current database is default.
SET prefer_localhost_replica = 0;

SELECT k, joinGet('join_table', 'v', k) FROM distributed_data ORDER BY ALL;
SELECT k, joinGet(join_table, 'v', k) FROM distributed_data ORDER BY ALL;
SELECT k, joinGetOrNull('join_table', 'v', k) FROM distributed_data ORDER BY ALL;
SELECT count() FROM distributed_data WHERE joinGet('join_table', 'v', k) = 'one';
SELECT joinGet('join_table', 'v', k) AS v, count() FROM distributed_data GROUP BY v ORDER BY v;
SELECT k, joinGet('join_table', 'v', k) FROM cluster(test_cluster_two_shards, currentDatabase(), data) ORDER BY ALL;
SELECT k, arrayMap(x -> joinGet('join_table', 'v', x), [k]) FROM distributed_data ORDER BY ALL;

-- Parallel replicas without the local plan: every replica is a connection whose current database is default.
SELECT k, joinGet('join_table', 'v', k) FROM data ORDER BY ALL
SETTINGS enable_parallel_replicas = 2, max_parallel_replicas = 3, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost',
    parallel_replicas_for_non_replicated_merge_tree = 1, parallel_replicas_local_plan = 0, automatic_parallel_replicas_mode = 0,
    parallel_replicas_plan_based = 0;
SELECT k, joinGet('join_table', 'v', k) FROM data ORDER BY ALL
SETTINGS enable_parallel_replicas = 2, max_parallel_replicas = 3, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost',
    parallel_replicas_for_non_replicated_merge_tree = 1, parallel_replicas_local_plan = 0, automatic_parallel_replicas_mode = 0,
    parallel_replicas_plan_based = 1;

-- Binding the name does not change the name of the column.
SELECT joinGet('join_table', 'v', k) FROM distributed_data ORDER BY ALL LIMIT 1 FORMAT TSVWithNames;
SELECT joinGet('join_table', 'v', k) FROM data ORDER BY ALL LIMIT 1 FORMAT TSVWithNames;

-- A user-defined function whose name only starts with joinGet keeps its argument as written.
DROP FUNCTION IF EXISTS joinGet_${CLICKHOUSE_DATABASE};
CREATE FUNCTION joinGet_${CLICKHOUSE_DATABASE} AS (s) -> concat('<', s, '>');
SELECT joinGet_${CLICKHOUSE_DATABASE}('join_table');
DROP FUNCTION joinGet_${CLICKHOUSE_DATABASE};

DROP TABLE distributed_data;
DROP TABLE data;
DROP TABLE join_table;
"

# A current database whose name has a dot: a bound name would not parse back, so the names are left as written and a
# local query still finds them.
DOT_DB="${CLICKHOUSE_DATABASE}.dot"
$CLICKHOUSE_CLIENT -q "
DROP DATABASE IF EXISTS \`$DOT_DB\`;
CREATE DATABASE \`$DOT_DB\`;
CREATE TABLE \`$DOT_DB\`.dict_source (k UInt64, v String) ENGINE = MergeTree ORDER BY k;
INSERT INTO \`$DOT_DB\`.dict_source VALUES (1, 'one');
CREATE DICTIONARY \`$DOT_DB\`.dict (k UInt64, v String) PRIMARY KEY k SOURCE(CLICKHOUSE(TABLE 'dict_source' DB '$DOT_DB')) LIFETIME(0) LAYOUT(HASHED());
CREATE TABLE \`$DOT_DB\`.join_table (k UInt64, v String) ENGINE = Join(ANY, LEFT, k);
INSERT INTO \`$DOT_DB\`.join_table VALUES (1, 'one');
USE \`$DOT_DB\`;
SELECT dictGet('dict', 'v', toUInt64(1)), joinGet('join_table', 'v', toUInt64(1));
DROP DATABASE \`$DOT_DB\`;
"
