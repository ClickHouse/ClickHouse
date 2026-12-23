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
# bare UNION), a `limit`, which also applies to the session in which a dictionary reads its source, and small
# insert blocks, which split the seed of a fixture into many parts that a merge may change under a probe.
profile="profile_05969_${CLICKHOUSE_DATABASE}"
user="user_05969_${CLICKHOUSE_DATABASE}"
$CLICKHOUSE_CLIENT --query "
    DROP USER IF EXISTS $user;
    DROP SETTINGS PROFILE IF EXISTS $profile;
    CREATE SETTINGS PROFILE $profile SETTINGS output_format_tsv_crlf_end_of_line = 1, format_tsv_null_representation = 'NULL',
        output_format_decimal_trailing_zeros = 1, bool_true_representation = 'yes', bool_false_representation = 'no',
        join_default_strictness = 'ANY', join_any_take_last_row = 1, join_use_nulls = 1, transform_null_in = 1,
        asterisk_include_materialized_columns = 1, union_default_mode = 'DISTINCT', limit = 10,
        max_block_size = 50, min_insert_block_size_rows = 50, min_insert_block_size_bytes = 0;
    CREATE USER $user IDENTIFIED WITH no_password SETTINGS PROFILE $profile;
    GRANT SELECT, INSERT, ALTER, CREATE TABLE, DROP TABLE ON ${CLICKHOUSE_DATABASE}.* TO $user;
    GRANT CREATE DICTIONARY, DROP DICTIONARY, dictGet ON ${CLICKHOUSE_DATABASE}.* TO $user;
    GRANT TABLE ENGINE ON MergeTree TO $user;
    GRANT SELECT ON system.* TO $user;
"

# Whether the materialized-column, the correlated-subquery, the join-order, the dictGet and the lightweight-update
# probes each created a table in this database.
profile_probes()
{
    $CLICKHOUSE_CLIENT --query "
        SYSTEM FLUSH LOGS query_log;
        SELECT countIf(startsWith(query, 'CREATE TABLE __oracle_fx_matcol_')) > 0
            AND countIf(startsWith(query, 'CREATE TABLE __oracle_fx_corrsub_')) > 0
            AND countIf(startsWith(query, 'CREATE TABLE __oracle_fx_joinorder_')) > 0
            AND countIf(startsWith(query, 'CREATE TABLE __oracle_fx_dict_')) > 0
            AND countIf(startsWith(query, 'CREATE TABLE __oracle_fx_lwupdate_')) > 0
        FROM system.query_log
        WHERE event_date >= yesterday() AND type = 'QueryFinish' AND is_internal AND current_database = currentDatabase()"
}

profile_mismatches=0
for _ in $(seq 1 10)
do
    batch_mismatches=$($CLICKHOUSE_CLIENT --user "$user" --ignore-error --query "
        SET send_logs_level = 'none';
        SET ast_fuzzer_runs = 1, ast_fuzzer_oracle = 1, ast_fuzzer_oracles = 'MaterializedColumn,SequenceFunnel,Cardinality,PivotContainment,CorrelatedSubquery,JoinOrderSweep,DictGet,LightweightUpdate';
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

# A settings profile with the query-construction settings, which wrap every query of the session: `select = '0'`
# runs `SELECT 0 FROM (<query>)`, so a probe that reads the wrapped query reads 0. They must not reach the fixture
# probes (ARRAY JOIN identity) nor the oracle queries over the fuzzed query (TLP WHERE), which see the wrapped query.
construction_profile="profile_05969_construction_${CLICKHOUSE_DATABASE}"
construction_user="user_05969_construction_${CLICKHOUSE_DATABASE}"
$CLICKHOUSE_CLIENT --query "
    DROP USER IF EXISTS $construction_user;
    DROP SETTINGS PROFILE IF EXISTS $construction_profile;
    CREATE TABLE t_construction (x UInt64, s String) ENGINE = MergeTree ORDER BY x;
    INSERT INTO t_construction SELECT number, toString(number % 7) FROM numbers(100);
    CREATE SETTINGS PROFILE $construction_profile SETTINGS select = '0', filter = '1', order = '1';
    CREATE USER $construction_user IDENTIFIED WITH no_password SETTINGS PROFILE $construction_profile;
    GRANT SELECT, INSERT, ALTER, CREATE TABLE, DROP TABLE ON ${CLICKHOUSE_DATABASE}.* TO $construction_user;
    GRANT TABLE ENGINE ON MergeTree TO $construction_user;
    GRANT SELECT ON system.* TO $construction_user;
"

# Whether the ARRAY JOIN identity probe created its table, and whether TLP WHERE ran its partitions over t_construction.
construction_probes()
{
    $CLICKHOUSE_CLIENT --query "
        SYSTEM FLUSH LOGS query_log;
        SELECT countIf(startsWith(query, 'CREATE TABLE __oracle_fx_arrayjoin_')) > 0
            AND countIf(has(tables, currentDatabase() || '.t_construction') AND query LIKE '%isNull(%') > 0
        FROM system.query_log
        WHERE event_date >= yesterday() AND type = 'QueryFinish' AND is_internal AND current_database = currentDatabase()"
}

construction_rounds=$(for _ in $(seq 1 200); do echo "SELECT x, s FROM t_construction WHERE x % 3 = 1;"; done)
construction_mismatches=0
for _ in $(seq 1 10)
do
    batch_mismatches=$($CLICKHOUSE_CLIENT --user "$construction_user" --ignore-error --query "
        SET send_logs_level = 'none';
        SET ast_fuzzer_runs = 1, ast_fuzzer_oracle = 1, ast_fuzzer_oracles = 'ArrayJoinIdentity,TLPWhere';
        $construction_rounds
    " 2>&1 >/dev/null | grep -c 'oracle mismatch')
    construction_mismatches=$((construction_mismatches + batch_mismatches))
    [[ $(construction_probes) -eq 1 ]] && break
done

echo "query-construction profile: oracle mismatches $construction_mismatches, probes ran $(construction_probes)"
$CLICKHOUSE_CLIENT --query "
    SELECT 'fixture tables left', count() FROM system.tables
    WHERE database = currentDatabase() AND name LIKE '\\\\_\\\\_oracle\\\\_fx\\\\_%';
    DROP USER $construction_user;
    DROP SETTINGS PROFILE $construction_profile;
    DROP TABLE t_construction;
"

# The source of a dictionary reads in a session of its own, with the settings profile of the user again: a `select`
# there would load shifted values (the same number of them). The settings of the dictionary keep the source from it,
# and the probe compares what the dictionary holds with its table before it looks anything up.
dict_profile="profile_05969_dict_${CLICKHOUSE_DATABASE}"
dict_user="user_05969_dict_${CLICKHOUSE_DATABASE}"
$CLICKHOUSE_CLIENT --query "
    DROP USER IF EXISTS $dict_user;
    DROP SETTINGS PROFILE IF EXISTS $dict_profile;
    CREATE TABLE t_dict_profile (id UInt64, val Int64) ENGINE = MergeTree ORDER BY id;
    INSERT INTO t_dict_profile SELECT number, toInt64(number) FROM numbers(10);
    CREATE SETTINGS PROFILE $dict_profile SETTINGS select = 'id, val + 1 AS val';
    CREATE USER $dict_user IDENTIFIED WITH no_password SETTINGS PROFILE $dict_profile;
    GRANT SELECT, INSERT, ALTER, CREATE TABLE, DROP TABLE ON ${CLICKHOUSE_DATABASE}.* TO $dict_user;
    GRANT CREATE DICTIONARY, DROP DICTIONARY, dictGet ON ${CLICKHOUSE_DATABASE}.* TO $dict_user;
    GRANT TABLE ENGINE ON MergeTree TO $dict_user;
    GRANT SELECT ON system.* TO $dict_user;
"

# Whether the dictGet probe got past its content check and looked keys up.
dict_probes()
{
    $CLICKHOUSE_CLIENT --query "
        SYSTEM FLUSH LOGS query_log;
        SELECT count() > 0 FROM system.query_log
        WHERE event_date >= yesterday() AND type = 'QueryFinish' AND is_internal AND current_database = currentDatabase()
            AND startsWith(query, 'SELECT k, dictGet(__oracle_dict_')"
}

dict_rounds=$(for _ in $(seq 1 200); do echo "SELECT id, val FROM t_dict_profile WHERE id > 3;"; done)
dict_mismatches=0
for _ in $(seq 1 10)
do
    batch_mismatches=$($CLICKHOUSE_CLIENT --user "$dict_user" --ignore-error --query "
        SET send_logs_level = 'none';
        SET ast_fuzzer_runs = 1, ast_fuzzer_oracle = 1, ast_fuzzer_oracles = 'DictGet';
        $dict_rounds
    " 2>&1 >/dev/null | grep -c 'oracle mismatch')
    dict_mismatches=$((dict_mismatches + batch_mismatches))
    [[ $(dict_probes) -eq 1 ]] && break
done

echo "dictionary source profile: oracle mismatches $dict_mismatches, probes ran $(dict_probes)"
$CLICKHOUSE_CLIENT --query "
    SELECT 'fixture tables left', count() FROM system.tables
    WHERE database = currentDatabase() AND (name LIKE '\\\\_\\\\_oracle\\\\_fx\\\\_%' OR name LIKE '\\\\_\\\\_oracle\\\\_dict\\\\_%');
    DROP USER $dict_user;
    DROP SETTINGS PROFILE $dict_profile;
    DROP TABLE t_dict_profile;
"
