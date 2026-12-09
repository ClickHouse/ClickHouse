#!/usr/bin/env bash
# Tags: no-fasttest, long, no-parallel, no-replicated-database
# no-fasttest: ast_fuzzer_runs / ast_fuzzer_oracle are EXPERIMENTAL-tier settings and
#              are not allowed when `allow_feature_tier=0` (the Fast test default).
# long: the codec round-trip oracle runs on a random 1/50 of the checked queries.
# no-parallel: the test predicts the next fixture names from a server-global sequence.
# no-replicated-database: `OracleFixture` refuses to create tables in a Replicated database.
#
# The fixture statements name their tables without a database, and the oracle runs them in a
# copy of the caller's session. A temporary table of that session with a fixture's name would
# shadow the fixture table, so the codec oracle would seed and read the caller's table. The
# fixture must not create a table whose name is taken, and must leave the caller's table alone.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

$CLICKHOUSE_CLIENT --query "
    CREATE TABLE t (v Int64) ENGINE = MergeTree ORDER BY v;
    INSERT INTO t SELECT number FROM numbers(100);
"

rounds=$(for _ in $(seq 1 50); do echo "SELECT v FROM t WHERE v > 10;"; done)

# The sequence number in the name of the last fixture table the codec oracle read in this test, or -1 (the
# fixture statements run in the database of the caller). Older rows of `query_log` do not count: the
# sequence starts over when the server restarts.
last_codec_sequence()
{
    $CLICKHOUSE_CLIENT --query "
        SYSTEM FLUSH LOGS query_log;
        SELECT if(count() = 0, -1, max(toInt64OrZero(extract(query, '__oracle_fx_codec_([0-9]+)_')))) FROM system.query_log
        WHERE event_date >= yesterday() AND type = 'QueryFinish' AND is_internal
            AND current_database = currentDatabase()
            AND query LIKE 'SELECT * FROM \\\\_\\\\_oracle\\\\_fx\\\\_codec\\\\_%'"
}

run_until_codec_read()
{
    local before
    before=$(last_codec_sequence)
    for _ in $(seq 1 40)
    do
        $CLICKHOUSE_CLIENT --ignore-error --query "
            SET send_logs_level = 'none';
            SET ast_fuzzer_runs = 1, ast_fuzzer_oracle = 1;
            $rounds
        " >/dev/null 2>&1
        [[ $(last_codec_sequence) -gt $before ]] && return
    done
    echo "no codec probe ran"
}

# Find where the sequence is: after a probe that read its tables `__oracle_fx_codec_<S>_plain`
# and `..._<S+1>_coded`, the next probe allocates S+2 and S+3.
run_until_codec_read
# Other fixture oracles draw from the same sequence, so shadow a range of names of both kinds.
start=$(( $(last_codec_sequence) + 1 ))
window=40

# In one session: shadow the next fixture names with temporary tables, run the oracle, then check
# those temporary tables.
ddl=""
union=""
for i in $(seq "$start" $(( start + window - 1 )))
do
    for kind in plain coded
    do
        name="__oracle_fx_codec_${i}_${kind}"
        ddl="$ddl CREATE TEMPORARY TABLE $name (k UInt64, i Int64, f Float64, s String) ENGINE = Memory;"
        ddl="$ddl INSERT INTO $name VALUES (9999, 9999, 9999, 'saved');"
        union="$union${union:+ UNION ALL }SELECT count() AS c FROM $name"
    done
done
batches=$(for _ in $(seq 1 30); do echo "$rounds"; done)

mismatches=$($CLICKHOUSE_CLIENT --ignore-error --query "
    $ddl
    SET send_logs_level = 'none';
    SET ast_fuzzer_runs = 1, ast_fuzzer_oracle = 1;
    $batches
    SET ast_fuzzer_runs = 0, ast_fuzzer_oracle = 0;
    SELECT 'temporary tables changed', countIf(c != 1) FROM ($union);
" 2>&1 | tee "$CLICKHOUSE_TMP/05964.out" | grep -c 'oracle mismatch')
grep 'temporary tables changed' "$CLICKHOUSE_TMP/05964.out"
echo "oracle mismatches: $mismatches"

$CLICKHOUSE_CLIENT --query "
    SELECT 'fixture tables left', count() FROM system.tables
    WHERE database = currentDatabase() AND name LIKE '\\\\_\\\\_oracle\\\\_fx\\\\_%';
"
