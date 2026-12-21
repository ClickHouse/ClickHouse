#!/usr/bin/env bash
# Tags: no-fasttest, long, no-replicated-database
# no-fasttest: ast_fuzzer_runs / ast_fuzzer_oracle are EXPERIMENTAL-tier settings and
#              are not allowed when `allow_feature_tier=0` (the Fast test default).
# long: the fixture oracles run on a random 1/40 to 1/50 of the checked queries.
# no-replicated-database: `OracleFixture` refuses to create tables in a Replicated database.
#
# The fixture oracles read their tables back under the settings of the fixture, not of the caller:
# a caller with `apply_deleted_mask = 0` sees the rows a lightweight DELETE removed, and one with
# `apply_patch_parts = 0` does not see a lightweight UPDATE. Neither may make the DELETE or the
# UPDATE probe report a mismatch. Nor may a settings profile (which the fixture keeps) that changes
# the TabSeparated text the oracles compare, such as CRLF line ends, make the scalar probes report one,
# or one that changes what a query means, such as the default strictness of a join, the join probes.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `ast_fuzzer_oracles` runs only the oracles this test checks: every self-seeded oracle runs on a random
# 1/40 to 1/50 of the queries whatever they are, and creates and drops tables of its own.

# The fixture probes do not depend on the fuzzed query. A seed without a table leaves the other
# oracles nothing to check, so a query costs little more than its probes, when any run.
rounds=$(for _ in $(seq 1 200); do echo "SELECT 1;"; done)

# The number of DELETE mutations the DELETE probe ran in this database.
delete_probes()
{
    $CLICKHOUSE_CLIENT --query "
        SYSTEM FLUSH LOGS query_log;
        SELECT count() FROM system.query_log
        WHERE event_date >= yesterday() AND type = 'QueryFinish' AND is_internal
            AND current_database = currentDatabase() AND startsWith(query, 'DELETE FROM __oracle_fx_del_')"
}

mismatches=0
for _ in $(seq 1 10)
do
    batch_mismatches=$($CLICKHOUSE_CLIENT --ignore-error --query "
        SET send_logs_level = 'none';
        SET apply_deleted_mask = 0, apply_patch_parts = 0;
        SET ast_fuzzer_runs = 1, ast_fuzzer_oracle = 1, ast_fuzzer_oracles = 'DeleteMutation,UpdateMutation,LightweightUpdate';
        $rounds
    " 2>&1 >/dev/null | grep -c 'oracle mismatch')
    mismatches=$((mismatches + batch_mismatches))
    [[ $(delete_probes) -gt 0 ]] && break
done

echo "oracle mismatches: $mismatches"
echo "DELETE probe ran: $([[ $(delete_probes) -gt 0 ]] && echo 1 || echo 0)"
$CLICKHOUSE_CLIENT --query "
    SELECT 'fixture tables left', count() FROM system.tables
    WHERE database = currentDatabase() AND name LIKE '\\\\_\\\\_oracle\\\\_fx\\\\_%';
"

# A settings profile that changes the TabSeparated output (CRLF line ends, NULL, decimals, booleans) and
# the meaning of queries (ANY joins taking the last row, NULLs of joins and of IN, the columns of `*`,
# bare UNION).
profile="profile_05969_${CLICKHOUSE_DATABASE}"
user="user_05969_${CLICKHOUSE_DATABASE}"
$CLICKHOUSE_CLIENT --query "
    DROP USER IF EXISTS $user;
    DROP SETTINGS PROFILE IF EXISTS $profile;
    CREATE SETTINGS PROFILE $profile SETTINGS output_format_tsv_crlf_end_of_line = 1, format_tsv_null_representation = 'NULL',
        output_format_decimal_trailing_zeros = 1, bool_true_representation = 'yes', bool_false_representation = 'no',
        join_default_strictness = 'ANY', join_any_take_last_row = 1, join_use_nulls = 1, transform_null_in = 1,
        asterisk_include_materialized_columns = 1, union_default_mode = 'DISTINCT';
    CREATE USER $user IDENTIFIED WITH no_password SETTINGS PROFILE $profile;
    GRANT SELECT, INSERT, ALTER, CREATE TABLE, DROP TABLE ON ${CLICKHOUSE_DATABASE}.* TO $user;
    GRANT TABLE ENGINE ON MergeTree TO $user;
    GRANT SELECT ON system.* TO $user;
"

# Whether the materialized-column, the correlated-subquery and the join-order probes each created a table
# in this database.
profile_probes()
{
    $CLICKHOUSE_CLIENT --query "
        SYSTEM FLUSH LOGS query_log;
        SELECT countIf(startsWith(query, 'CREATE TABLE __oracle_fx_matcol_')) > 0
            AND countIf(startsWith(query, 'CREATE TABLE __oracle_fx_corrsub_')) > 0
            AND countIf(startsWith(query, 'CREATE TABLE __oracle_fx_joinorder_')) > 0
        FROM system.query_log
        WHERE event_date >= yesterday() AND type = 'QueryFinish' AND is_internal AND current_database = currentDatabase()"
}

profile_mismatches=0
for _ in $(seq 1 10)
do
    batch_mismatches=$($CLICKHOUSE_CLIENT --user "$user" --ignore-error --query "
        SET send_logs_level = 'none';
        SET ast_fuzzer_runs = 1, ast_fuzzer_oracle = 1, ast_fuzzer_oracles = 'MaterializedColumn,SequenceFunnel,Cardinality,PivotContainment,CorrelatedSubquery,JoinOrderSweep';
        $rounds
    " 2>&1 >/dev/null | grep -c 'oracle mismatch')
    profile_mismatches=$((profile_mismatches + batch_mismatches))
    [[ $(profile_probes) -eq 1 ]] && break
done

echo "settings profile: oracle mismatches $profile_mismatches, probes ran $(profile_probes)"
$CLICKHOUSE_CLIENT --query "
    SELECT 'fixture tables left', count() FROM system.tables
    WHERE database = currentDatabase() AND name LIKE '\\\\_\\\\_oracle\\\\_fx\\\\_%';
    DROP USER $user;
    DROP SETTINGS PROFILE $profile;
"
