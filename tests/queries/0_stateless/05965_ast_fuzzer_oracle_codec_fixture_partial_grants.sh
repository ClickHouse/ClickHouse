#!/usr/bin/env bash
# Tags: no-fasttest, long, no-replicated-database
# no-fasttest: ast_fuzzer_runs / ast_fuzzer_oracle are EXPERIMENTAL-tier settings and
#              are not allowed when `allow_feature_tier=0` (the Fast test default).
# long: the codec round-trip oracle runs on a random 1/50 of the checked queries.
# no-replicated-database: `OracleFixture` refuses to create tables in a Replicated database.
#
# A caller that may write to the plain fixture table of the codec oracle but not to its coded ones
# must not get a codec mismatch: the INSERT into a coded table fails for lack of a grant, not because
# of the codec. The fixture checks every grant it needs on every name before it creates anything, so
# the probe is skipped without creating a table.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `ast_fuzzer_oracles` runs only the oracles this test checks: every self-seeded oracle runs on a random
# 1/40 to 1/50 of the queries whatever they are, and creates and drops tables of its own.

# The fixture tables of the checks of a query are named after its id (see `OracleFixture::allocName`):
# a codec probe makes `__oracle_fx_codec_<tag>_0_plain` and `..._1_coded`, and `..._2_coded` when it
# inserts again. The client gives each query of a session the same id.
query_id="${CLICKHOUSE_DATABASE}_05965"
tag=$($CLICKHOUSE_CLIENT --query "SELECT leftPad(lower(hex(sipHash64('$query_id'))), 16, '0')")

user="user_05965_${CLICKHOUSE_DATABASE}"
$CLICKHOUSE_CLIENT --query "
    DROP USER IF EXISTS $user;
    CREATE USER $user IDENTIFIED WITH no_password;
    GRANT SELECT, CREATE TABLE, DROP TABLE ON ${CLICKHOUSE_DATABASE}.* TO $user;
    GRANT TABLE ENGINE ON MergeTree TO $user;
    GRANT SELECT ON system.* TO $user;
    GRANT INSERT ON ${CLICKHOUSE_DATABASE}.__oracle_fx_codec_${tag}_0_plain TO $user;
"

# The codec probe does not depend on the fuzzed query. A seed without a table leaves the other
# oracles nothing to check, so a query costs little more than its probe, when one runs.
rounds=$(for _ in $(seq 1 1000); do echo "SELECT 1;"; done)

mismatches=$($CLICKHOUSE_CLIENT --user "$user" --query_id "$query_id" --ignore-error --query "
    SET send_logs_level = 'none';
    SET ast_fuzzer_runs = 1, ast_fuzzer_oracle = 1, ast_fuzzer_oracles = 'CodecRoundtrip';
    $rounds
" 2>&1 >/dev/null | grep -c 'oracle mismatch')
echo "oracle mismatches: $mismatches"

$CLICKHOUSE_CLIENT --query "
    SYSTEM FLUSH LOGS query_log;
    SELECT 'fixture tables created', count() FROM system.query_log
    WHERE event_date >= yesterday() AND type IN ('QueryFinish', 'ExceptionWhileProcessing') AND is_internal
        AND current_database = currentDatabase() AND startsWith(query, 'CREATE TABLE __oracle_fx_codec_${tag}_');
    SELECT 'fixture tables left', count() FROM system.tables
    WHERE database = currentDatabase() AND name LIKE '\\\\_\\\\_oracle\\\\_fx\\\\_%';
    DROP USER $user;
"
