#!/usr/bin/env bash
# Tags: no-fasttest, long
# no-fasttest: ast_fuzzer_runs / ast_fuzzer_oracle are EXPERIMENTAL-tier settings and
#              are not allowed when `allow_feature_tier=0` (the Fast test default).
# long: the codec round-trip oracle runs on a random 1/50 of the checked queries.
#
# The codec round-trip oracle seeds and drops its own fixture tables. Caller settings must not
# change that: with non-waiting async inserts the seed rows must still be committed before the
# reads, and with `ignore_drop_queries_probability = 1` the fixture tables must still be dropped.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

$CLICKHOUSE_CLIENT --query "
    CREATE TABLE t (v Int64) ENGINE = MergeTree ORDER BY v;
    INSERT INTO t SELECT number FROM numbers(100);
"

codec_reads()
{
    $CLICKHOUSE_CLIENT --query "
        SYSTEM FLUSH LOGS query_log;
        SELECT count() FROM system.query_log
        WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryFinish'
            AND is_internal AND query LIKE 'SELECT * FROM \\\\_\\\\_oracle\\\\_fx\\\\_codec\\\\_%'"
}

rounds=$(for _ in $(seq 1 50); do echo "SELECT v FROM t WHERE v > 10;"; done)
mismatches=0
for _ in $(seq 1 20)
do
    batch_mismatches=$($CLICKHOUSE_CLIENT --ignore-error --query "
        SET send_logs_level = 'none';
        SET async_insert = 1, async_insert_select_as_async_insert = 1, wait_for_async_insert = 0;
        SET ignore_drop_queries_probability = 1;
        SET ast_fuzzer_runs = 1, ast_fuzzer_oracle = 1;
        $rounds
    " 2>&1 >/dev/null | grep -c 'oracle mismatch')
    mismatches=$((mismatches + batch_mismatches))
    if [[ $(codec_reads) -gt 0 ]]
    then
        break
    fi
done

echo "oracle mismatches: $mismatches"
$CLICKHOUSE_CLIENT --query "
    SELECT 'codec oracle read its fixtures', count() > 0, countIf(result_rows != 500) FROM system.query_log
    WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryFinish'
        AND is_internal AND query LIKE 'SELECT * FROM \\\\_\\\\_oracle\\\\_fx\\\\_codec\\\\_%';
    SELECT 'fixture tables left', count() FROM system.tables
    WHERE database = currentDatabase() AND name LIKE '\\\\_\\\\_oracle\\\\_fx\\\\_%';
"
