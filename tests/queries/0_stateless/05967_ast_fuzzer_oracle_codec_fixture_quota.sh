#!/usr/bin/env bash
# Tags: no-fasttest, long, no-replicated-database
# no-fasttest: ast_fuzzer_runs / ast_fuzzer_oracle are EXPERIMENTAL-tier settings and
#              are not allowed when `allow_feature_tier=0` (the Fast test default).
# long: the codec round-trip oracle runs on a random 1/50 of the checked queries.
# no-replicated-database: `OracleFixture` refuses to create tables in a Replicated database.
#
# The fixture statements are charged to the query quota of the caller, so a probe can use up the
# quota after it has created its tables. Their DROPs must still run: they are not subject to the
# quota. Each session below gets a fresh small quota and runs until it is used up; about one in
# five used it up in the middle of a probe when the DROPs were subject to it.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `ast_fuzzer_oracles` runs only the oracles this test checks: every self-seeded oracle runs on a random
# 1/40 to 1/50 of the queries whatever they are, and creates and drops tables of its own.

user="user_05967_${CLICKHOUSE_DATABASE}"
quota="quota_05967_${CLICKHOUSE_DATABASE}"
$CLICKHOUSE_CLIENT --query "
    DROP USER IF EXISTS $user;
    CREATE USER $user IDENTIFIED WITH no_password;
    GRANT SELECT, INSERT, CREATE TABLE, DROP TABLE ON ${CLICKHOUSE_DATABASE}.* TO $user;
    GRANT TABLE ENGINE ON MergeTree TO $user;
"

# The codec probe does not depend on the fuzzed query. A seed without a table leaves the other
# oracles nothing to check, so a query costs little more than its probe, when one runs.
rounds=$(for _ in $(seq 1 100); do echo "SELECT 1;"; done)

for i in $(seq 1 40)
do
    $CLICKHOUSE_CLIENT --query "
        DROP QUOTA IF EXISTS $quota;
        CREATE QUOTA $quota FOR INTERVAL 1 DAY MAX queries = $((20 + i % 9)) TO $user;
    "
    $CLICKHOUSE_CLIENT --user "$user" --ignore-error --query "
        SET send_logs_level = 'none';
        SET ast_fuzzer_runs = 1, ast_fuzzer_oracle = 1, ast_fuzzer_oracles = 'CodecRoundtrip';
        $rounds
    " >/dev/null 2>&1
done

$CLICKHOUSE_CLIENT --query "
    SELECT 'fixture tables left', count() FROM system.tables
    WHERE database = currentDatabase() AND name LIKE '\\\\_\\\\_oracle\\\\_fx\\\\_%';
    DROP QUOTA $quota;
    DROP USER $user;
"
