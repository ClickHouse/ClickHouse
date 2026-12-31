#!/usr/bin/env bash
# Tags: no-fasttest, long, no-replicated-database
# no-fasttest: ast_fuzzer_runs / ast_fuzzer_oracle are EXPERIMENTAL-tier settings and
#              are not allowed when `allow_feature_tier=0` (the Fast test default).
# long: the codec round-trip oracle runs on a random 1/50 of the checked queries.
# no-replicated-database: `OracleFixture` refuses to create tables in a Replicated database.
#
# A row policy of the caller that filters the reads of one fixture table of the codec oracle but not
# of the other makes the two show different rows although they hold the same data. That must not be
# reported as a codec mismatch: the fixture gives up when a row policy filters a table it made, and
# leaves no table behind. Two shapes: a policy on the names of the coded tables, and a policy on the
# whole database. The policies are on the tables of the database of this test only.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `ast_fuzzer_oracles` runs only the oracles this test checks: every self-seeded oracle runs on a random
# 1/40 to 1/50 of the queries whatever they are, and creates and drops tables of its own.

# The codec probe does not depend on the fuzzed query. A seed without a table leaves the other
# oracles nothing to check, so a query costs little more than its probe, when one runs.
rounds=$(for _ in $(seq 1 500); do echo "SELECT 1;"; done)

# The fixture tables of the checks of a query are named after its id (see `OracleFixture::allocName`):
# a codec probe makes `__oracle_fx_codec_<tag>_0_plain` and `..._1_coded`, and `..._2_coded` when it
# inserts again. The client gives each query of a session the same id.
tag_of()
{
    $CLICKHOUSE_CLIENT --query "SELECT leftPad(lower(hex(sipHash64('$1'))), 16, '0')"
}

# The number of times a probe of the queries with the id $1 created its table $2 (`0_plain` or `1_coded`).
creates()
{
    $CLICKHOUSE_CLIENT --query "
        SYSTEM FLUSH LOGS query_log;
        SELECT count() FROM system.query_log
        WHERE event_date >= yesterday() AND type = 'QueryFinish' AND is_internal
            AND current_database = currentDatabase()
            AND startsWith(query, 'CREATE TABLE __oracle_fx_codec_$(tag_of "$1")_$2 ')"
}

# Runs batches of the queries with the oracle and the id $1 until a probe has created its table $2, the
# first one a row policy filters, and prints the number of reported mismatches, whether a probe created
# that table, and the number of fixture tables left.
run_probes()
{
    local mismatches=0 batch_mismatches
    for _ in $(seq 1 4)
    do
        batch_mismatches=$($CLICKHOUSE_CLIENT --query_id "$1" --ignore-error --query "
            SET send_logs_level = 'none';
            SET ast_fuzzer_runs = 1, ast_fuzzer_oracle = 1, ast_fuzzer_oracles = 'CodecRoundtrip';
            $rounds
        " 2>&1 >/dev/null | grep -c 'oracle mismatch')
        mismatches=$((mismatches + batch_mismatches))
        [[ $(creates "$1" "$2") -gt 0 ]] && break
    done
    echo "mismatches $mismatches, $2 created $([[ $(creates "$1" "$2") -gt 0 ]] && echo 1 || echo 0), fixture tables left $(
        $CLICKHOUSE_CLIENT --query "
            SELECT count() FROM system.tables
            WHERE database = currentDatabase() AND name LIKE '\\\\_\\\\_oracle\\\\_fx\\\\_%'")"
}

# A policy on each name of a coded table.
query_id="${CLICKHOUSE_DATABASE}_05966_names"
tag=$(tag_of "$query_id")
$CLICKHOUSE_CLIENT --query "
    CREATE ROW POLICY p_05966_1 ON ${CLICKHOUSE_DATABASE}.__oracle_fx_codec_${tag}_1_coded USING k < 250 TO ALL;
    CREATE ROW POLICY p_05966_2 ON ${CLICKHOUSE_DATABASE}.__oracle_fx_codec_${tag}_2_coded USING k < 250 TO ALL;
"
echo "policy on the table names: $(run_probes "$query_id" 1_coded)"
$CLICKHOUSE_CLIENT --query "
    DROP ROW POLICY p_05966_1 ON ${CLICKHOUSE_DATABASE}.__oracle_fx_codec_${tag}_1_coded;
    DROP ROW POLICY p_05966_2 ON ${CLICKHOUSE_DATABASE}.__oracle_fx_codec_${tag}_2_coded;
"

# A policy on the whole database.
$CLICKHOUSE_CLIENT --query "CREATE ROW POLICY p_05966_db ON ${CLICKHOUSE_DATABASE}.* USING k < 250 TO ALL"
echo "policy on the database: $(run_probes "${CLICKHOUSE_DATABASE}_05966_database" 0_plain)"
$CLICKHOUSE_CLIENT --query "DROP ROW POLICY p_05966_db ON ${CLICKHOUSE_DATABASE}.*"
