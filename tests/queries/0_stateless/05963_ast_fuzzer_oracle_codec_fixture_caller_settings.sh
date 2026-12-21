#!/usr/bin/env bash
# Tags: no-fasttest, long, no-replicated-database
# no-fasttest: ast_fuzzer_runs / ast_fuzzer_oracle are EXPERIMENTAL-tier settings and
#              are not allowed when `allow_feature_tier=0` (the Fast test default).
# long: the codec round-trip oracle runs on a random 1/50 of the checked queries.
# no-replicated-database: `OracleFixture` refuses to create tables in a Replicated database.
#
# The codec round-trip oracle seeds and drops its own fixture tables. Caller settings must not
# change that: with non-waiting async inserts the seed rows must still be committed before the
# reads, with `ignore_drop_queries_probability = 1` the fixture tables must still be dropped, and
# with `create_if_not_exists = 1` a fixture CREATE must still create (and then drop) its table, and
# with `max_table_size_to_drop = 1` the populated fixture tables must still be dropped.
# A caller that may create tables but not drop them must not get any fixture table created.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `ast_fuzzer_oracles` runs only the oracles this test checks: every self-seeded oracle runs on a random
# 1/40 to 1/50 of the queries whatever they are, and creates and drops tables of its own.

# The codec probe does not depend on the fuzzed query. A seed without a table leaves the other
# oracles nothing to check, so a query costs little more than its probe, when one runs.
rounds=$(for _ in $(seq 1 500); do echo "SELECT 1;"; done)

codec_reads()
{
    $CLICKHOUSE_CLIENT --query "
        SYSTEM FLUSH LOGS query_log;
        SELECT count() FROM system.query_log
        WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryFinish'
            AND is_internal AND query LIKE 'SELECT * FROM \\\\_\\\\_oracle\\\\_fx\\\\_codec\\\\_%'"
}

mismatches=0
for _ in $(seq 1 4)
do
    batch_mismatches=$($CLICKHOUSE_CLIENT --ignore-error --query "
        SET send_logs_level = 'none';
        SET async_insert = 1, async_insert_select_as_async_insert = 1, wait_for_async_insert = 0;
        SET ignore_drop_queries_probability = 1;
        SET create_if_not_exists = 1;
        SET max_table_size_to_drop = 1, max_partition_size_to_drop = 1;
        SET ast_fuzzer_runs = 1, ast_fuzzer_oracle = 1, ast_fuzzer_oracles = 'CodecRoundtrip';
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

# A caller without the DROP grant: the fixture must not create tables it could not clean up.
user="user_05963_${CLICKHOUSE_DATABASE}"
$CLICKHOUSE_CLIENT --query "
    DROP USER IF EXISTS $user;
    CREATE USER $user IDENTIFIED WITH no_password;
    GRANT SELECT, INSERT, CREATE TABLE ON ${CLICKHOUSE_DATABASE}.* TO $user;
    GRANT TABLE ENGINE ON MergeTree TO $user;
    GRANT SELECT ON system.* TO $user;
"
$CLICKHOUSE_CLIENT --user "$user" --ignore-error --query "
    SET send_logs_level = 'none';
    SET ast_fuzzer_runs = 1, ast_fuzzer_oracle = 1, ast_fuzzer_oracles = 'CodecRoundtrip';
    $rounds
" >/dev/null 2>&1
$CLICKHOUSE_CLIENT --query "
    SELECT 'fixture tables left without the DROP grant', count() FROM system.tables
    WHERE database = currentDatabase() AND name LIKE '\\\\_\\\\_oracle\\\\_fx\\\\_%';
    DROP USER $user;
"
