#!/usr/bin/env bash

# A parallel build ends in steps that the build streams run on their own threads: they insert the last round together, or
# hand the blocks over to `grace_hash` when it does not fit.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

SET_THRESHOLD="SET query_plan_join_swap_table = 'false', enable_join_runtime_filters = 0;
SET max_bytes_ratio_before_external_join = 0, max_bytes_before_external_join = '1Gi';"

$CLICKHOUSE_CLIENT -q "$SET_THRESHOLD
SELECT 'fits', count(), sum(r.v)
FROM (SELECT number AS k FROM numbers(1000)) AS l
INNER JOIN (SELECT number AS k, number AS v FROM numbers_mt(2000000)) AS r ON l.k = r.k
SETTINGS max_threads = 8;

SELECT 'spills', count(), sum(r.v)
FROM (SELECT number AS k FROM numbers(1000)) AS l
INNER JOIN (SELECT number AS k, number AS v FROM numbers_mt(2000000)) AS r ON l.k = r.k
SETTINGS max_threads = 8, max_bytes_before_external_join = '20Mi';

-- The probe side is empty, so the build stops before it is complete.
SELECT 'empty probe side', count()
FROM (SELECT number AS k FROM numbers(0)) AS l
INNER JOIN (SELECT number AS k, number AS v FROM numbers_mt(2000000)) AS r ON l.k = r.k
SETTINGS max_threads = 8;

SELECT 'limit', count() FROM
(
    SELECT r.v
    FROM (SELECT number AS k FROM numbers(1000000)) AS l
    INNER JOIN (SELECT number AS k, number AS v FROM numbers_mt(2000000)) AS r ON l.k = r.k
    LIMIT 10
)
SETTINGS max_threads = 8;

-- Three joins build at once on two threads, so a build stream must wait for its step without holding a thread.
SELECT 'three joins', count(), sum(c.v)
FROM (SELECT number AS k FROM numbers(1000)) AS a
INNER JOIN (SELECT number AS k FROM numbers_mt(500000)) AS b ON a.k = b.k
INNER JOIN (SELECT number AS k FROM numbers_mt(500000)) AS d ON a.k = d.k
INNER JOIN (SELECT number AS k, number AS v FROM numbers_mt(500000)) AS c ON a.k = c.k
SETTINGS max_threads = 2;"

# An exception while the build streams insert the last round fails the query. The failpoint is process-wide, so the query
# runs in its own `clickhouse-local`.
$CLICKHOUSE_LOCAL -q "SYSTEM ENABLE FAILPOINT hash_join_throw_before_round_block_insert;
$SET_THRESHOLD
SELECT count()
FROM (SELECT number AS k FROM numbers(1000)) AS l
INNER JOIN (SELECT number AS k, number AS v FROM numbers_mt(2000000)) AS r ON l.k = r.k
SETTINGS max_threads = 8;" 2>&1 | grep -o -m1 'FAULT_INJECTED'

# A `Join` table frees the blocks of a failed insert whose rows did not reach the tables.
$CLICKHOUSE_LOCAL -q "CREATE TABLE j (k UInt64, v UInt64) ENGINE = Join(ANY, LEFT, k) SETTINGS persistent = 0;
INSERT INTO j SELECT number, number FROM numbers(1000);
SYSTEM ENABLE FAILPOINT hash_join_throw_before_round_block_insert;
INSERT INTO j SELECT number + 1000, number FROM numbers(1000000) SETTINGS max_block_size = 1000000; -- { serverError FAULT_INJECTED }
SELECT 'failed insert', total_rows, total_bytes < 1000000 FROM system.tables WHERE database = currentDatabase() AND name = 'j';
INSERT INTO j VALUES (2000000, 2000000);
SELECT 'next insert', count(), sum(v) FROM j SETTINGS optimize_trivial_count_query = 0;"
