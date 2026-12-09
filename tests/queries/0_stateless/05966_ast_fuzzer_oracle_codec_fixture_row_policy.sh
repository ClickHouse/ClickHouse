#!/usr/bin/env bash
# Tags: no-fasttest, long, no-parallel, no-replicated-database
# no-fasttest: ast_fuzzer_runs / ast_fuzzer_oracle are EXPERIMENTAL-tier settings and
#              are not allowed when `allow_feature_tier=0` (the Fast test default).
# long: the codec round-trip oracle runs on a random 1/50 of the checked queries.
# no-parallel: the test predicts the next fixture names from a server-global sequence, and its
#              row policies apply to every user.
# no-replicated-database: `OracleFixture` refuses to create tables in a Replicated database.
#
# A row policy of the caller that filters the reads of one fixture table of the codec oracle but not
# of the other makes the two show different rows although they hold the same data. That must not be
# reported as a codec mismatch: the fixture gives up when a row policy filters a table it made, and
# leaves no table behind. Two shapes: a policy on the predicted names of the next coded tables, and
# a policy on the whole database.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The column is `k`, like in the fixture tables, so that one policy on the whole database applies to both.
$CLICKHOUSE_CLIENT --query "
    CREATE TABLE t (k Int64) ENGINE = MergeTree ORDER BY k;
    INSERT INTO t SELECT number FROM numbers(100);
"

rounds=$(for _ in $(seq 1 50); do echo "SELECT k FROM t WHERE k > 10;"; done)

# The sequence number in the name of the last fixture table the codec oracle read in this test, or -1.
last_codec_sequence()
{
    $CLICKHOUSE_CLIENT --query "
        SYSTEM FLUSH LOGS query_log;
        SELECT if(count() = 0, -1, max(toInt64OrZero(extract(query, '__oracle_fx_codec_([0-9]+)_')))) FROM system.query_log
        WHERE event_date >= yesterday() AND type = 'QueryFinish' AND is_internal
            AND current_database = currentDatabase()
            AND query LIKE 'SELECT * FROM \\\\_\\\\_oracle\\\\_fx\\\\_codec\\\\_%'"
}

# Runs `batches` batches of the queries with the oracle and prints the number of reported mismatches.
run_batches()
{
    local mismatches=0 batch_mismatches
    for _ in $(seq 1 "$1")
    do
        batch_mismatches=$($CLICKHOUSE_CLIENT --ignore-error --query "
            SET send_logs_level = 'none';
            SET ast_fuzzer_runs = 1, ast_fuzzer_oracle = 1;
            $rounds
        " 2>&1 >/dev/null | grep -c 'oracle mismatch')
        mismatches=$((mismatches + batch_mismatches))
    done
    echo "$mismatches"
}

fixture_tables_left()
{
    $CLICKHOUSE_CLIENT --query "
        SELECT count() FROM system.tables
        WHERE database = currentDatabase() AND name LIKE '\\\\_\\\\_oracle\\\\_fx\\\\_%'"
}

before=$(last_codec_sequence)
for _ in $(seq 1 40)
do
    run_batches 1 >/dev/null
    [[ $(last_codec_sequence) -gt $before ]] && break
done
[[ $(last_codec_sequence) -gt $before ]] || echo "no codec probe ran"

# A policy on each of the next coded table names.
start=$(( $(last_codec_sequence) + 1 ))
policies=""
drops=""
for i in $(seq "$start" $(( start + 39 )))
do
    policies="$policies CREATE ROW POLICY p_05966_$i ON ${CLICKHOUSE_DATABASE}.__oracle_fx_codec_${i}_coded USING k < 250 TO ALL;"
    drops="$drops DROP ROW POLICY p_05966_$i ON ${CLICKHOUSE_DATABASE}.__oracle_fx_codec_${i}_coded;"
done
$CLICKHOUSE_CLIENT --query "$policies"
echo "policy on the table names: mismatches $(run_batches 15), fixture tables left $(fixture_tables_left)"
$CLICKHOUSE_CLIENT --query "$drops"

# A policy on the whole database.
$CLICKHOUSE_CLIENT --query "CREATE ROW POLICY p_05966_db ON ${CLICKHOUSE_DATABASE}.* USING k < 250 TO ALL"
echo "policy on the database: mismatches $(run_batches 15), fixture tables left $(fixture_tables_left)"
$CLICKHOUSE_CLIENT --query "DROP ROW POLICY p_05966_db ON ${CLICKHOUSE_DATABASE}.*"
