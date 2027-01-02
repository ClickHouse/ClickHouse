#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: Parquet

# A `Merge` read gives its children one shared set for each default `x IN table`. With lazy materialization of a
# file read, the main pass and the lazy reread of each child have to use these sets too, so that both are evaluated
# with one snapshot of the table, and the set is built once for the query.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

FILE_NAME="${CLICKHOUSE_DATABASE}_06297.parquet"

$CLICKHOUSE_CLIENT --multiquery "
SET enable_parallel_replicas = 0;
SET query_plan_optimize_lazy_materialization = 1, query_plan_max_limit_for_lazy_materialization = 0, query_plan_optimize_lazy_materialization_for_file = 1;
SET max_threads = 1;

CREATE TABLE keys_default_set_merge_lazy (p UInt64) ENGINE = MergeTree ORDER BY p;
INSERT INTO keys_default_set_merge_lazy VALUES (1);

INSERT INTO FUNCTION file('${FILE_NAME}', 'Parquet', 'p UInt64')
SELECT number FROM numbers(1000) SETTINGS engine_file_truncate_on_insert = 1;

-- \`a\` and \`b\` do not read a column of the file, so \`b\` is deferred to the lazy reread.
CREATE TABLE f_default_set_merge_lazy (p UInt64, a UInt8 DEFAULT 1 IN keys_default_set_merge_lazy, b UInt8 DEFAULT 1 IN keys_default_set_merge_lazy)
ENGINE = File(Parquet, '${FILE_NAME}');

SELECT trim(explain) FROM (EXPLAIN actions = 1 SELECT p, a, b FROM f_default_set_merge_lazy WHERE a = 1 ORDER BY p LIMIT 10)
WHERE explain LIKE '%Lazily read columns%';

CREATE VIEW v_default_set_merge_lazy_1 AS SELECT p, a, b FROM f_default_set_merge_lazy WHERE a = 1 ORDER BY p LIMIT 10;
CREATE VIEW v_default_set_merge_lazy_2 AS SELECT p, a, b FROM f_default_set_merge_lazy WHERE a = 1 ORDER BY p LIMIT 10;

SELECT count(), sum(a), sum(b) FROM merge(currentDatabase(), '^v_default_set_merge_lazy_[12]\$')
SETTINGS log_comment = 'default_set_06297_merge_lazy';

SYSTEM FLUSH LOGS query_log;

SELECT ProfileEvents['SetsBuiltFromSubquery']
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = 'default_set_06297_merge_lazy';

DROP VIEW v_default_set_merge_lazy_1;
DROP VIEW v_default_set_merge_lazy_2;
DROP TABLE f_default_set_merge_lazy;
DROP TABLE keys_default_set_merge_lazy;
"
