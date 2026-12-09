#!/usr/bin/env bash
# Tags: no-fasttest, long, no-parallel, no-replicated-database
# no-fasttest: ast_fuzzer_runs / ast_fuzzer_oracle are EXPERIMENTAL-tier settings and
#              are not allowed when `allow_feature_tier=0` (the Fast test default).
# long: the codec round-trip oracle runs on a random 1/50 of the checked queries.
# no-parallel: the test predicts the next fixture names from a server-global sequence.
# no-replicated-database: `OracleFixture` refuses to create tables in a Replicated database.
#
# A caller that may write to the plain fixture tables of the codec oracle but not to its coded ones
# must not get a codec mismatch: the INSERT into a coded table fails for lack of a grant, not because
# of the codec. The fixture checks every grant it needs on every name before it creates anything, so
# the probe is skipped and leaves no table behind.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

$CLICKHOUSE_CLIENT --query "
    CREATE TABLE t (v Int64) ENGINE = MergeTree ORDER BY v;
    INSERT INTO t SELECT number FROM numbers(100);
"

rounds=$(for _ in $(seq 1 50); do echo "SELECT v FROM t WHERE v > 10;"; done)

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

before=$(last_codec_sequence)
for _ in $(seq 1 40)
do
    $CLICKHOUSE_CLIENT --ignore-error --query "
        SET send_logs_level = 'none';
        SET ast_fuzzer_runs = 1, ast_fuzzer_oracle = 1;
        $rounds
    " >/dev/null 2>&1
    [[ $(last_codec_sequence) -gt $before ]] && break
done
[[ $(last_codec_sequence) -gt $before ]] || echo "no codec probe ran"

# Grant INSERT on the plain tables of the next probes only.
start=$(( $(last_codec_sequence) + 1 ))
window=40
user="user_05965_${CLICKHOUSE_DATABASE}"
grants=""
for i in $(seq "$start" $(( start + window - 1 )))
do
    grants="$grants GRANT INSERT ON ${CLICKHOUSE_DATABASE}.__oracle_fx_codec_${i}_plain TO $user;"
done
$CLICKHOUSE_CLIENT --query "
    DROP USER IF EXISTS $user;
    CREATE USER $user IDENTIFIED WITH no_password;
    GRANT SELECT, CREATE TABLE, DROP TABLE ON ${CLICKHOUSE_DATABASE}.* TO $user;
    GRANT SELECT ON system.* TO $user;
    $grants
"

mismatches=0
for _ in $(seq 1 15)
do
    batch_mismatches=$($CLICKHOUSE_CLIENT --user "$user" --ignore-error --query "
        SET send_logs_level = 'none';
        SET ast_fuzzer_runs = 1, ast_fuzzer_oracle = 1;
        $rounds
    " 2>&1 >/dev/null | grep -c 'oracle mismatch')
    mismatches=$((mismatches + batch_mismatches))
done
echo "oracle mismatches: $mismatches"

$CLICKHOUSE_CLIENT --query "
    SELECT 'fixture tables left', count() FROM system.tables
    WHERE database = currentDatabase() AND name LIKE '\\\\_\\\\_oracle\\\\_fx\\\\_%';
    DROP USER $user;
"
