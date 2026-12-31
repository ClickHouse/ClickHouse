#!/usr/bin/env bash
# Tags: no-fasttest, long, no-replicated-database
# no-fasttest: ast_fuzzer_runs / ast_fuzzer_oracle are EXPERIMENTAL-tier settings and
#              are not allowed when `allow_feature_tier=0` (the Fast test default).
# long: the codec round-trip oracle runs on a random 1/50 of the checked queries.
# no-replicated-database: `OracleFixture` refuses to create tables in a Replicated database.
#
# The fixture statements name their tables without a database, and the oracle runs them in a
# copy of the caller's session. A temporary table of that session with a fixture's name would
# shadow the fixture table, so the codec oracle would seed and read the caller's table. The
# fixture must not create a table whose name is taken, and must leave the caller's table alone.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `ast_fuzzer_oracles` runs only the oracles this test checks: every self-seeded oracle runs on a random
# 1/40 to 1/50 of the queries whatever they are, and creates and drops tables of its own.

# The fixture tables of the checks of a query are named after its id (see `OracleFixture::allocName`):
# a codec probe makes `__oracle_fx_codec_<tag>_0_plain` and `..._1_coded`, and `..._2_coded` when it
# inserts again. The client gives each query of a session the same id.
query_id="${CLICKHOUSE_DATABASE}_05964"
tag=$($CLICKHOUSE_CLIENT --query "SELECT leftPad(lower(hex(sipHash64('$query_id'))), 16, '0')")

ddl=""
union=""
for i in 0 1 2
do
    for kind in plain coded
    do
        name="__oracle_fx_codec_${tag}_${i}_${kind}"
        ddl="$ddl CREATE TEMPORARY TABLE $name (k UInt64, i Int64, f Float64, s String) ENGINE = Memory;"
        ddl="$ddl INSERT INTO $name VALUES (9999, 9999, 9999, 'saved');"
        union="$union${union:+ UNION ALL }SELECT count() AS c FROM $name"
    done
done

# The codec probe does not depend on the fuzzed query. A seed without a table leaves the other
# oracles nothing to check, so a query costs little more than its probe, when one runs.
rounds=$(for _ in $(seq 1 1000); do echo "SELECT 1;"; done)

# In one session: shadow the fixture names with temporary tables, run the oracle, then check those
# temporary tables.
output=$($CLICKHOUSE_CLIENT --query_id "$query_id" --ignore-error --query "
    $ddl
    SET send_logs_level = 'none';
    SET ast_fuzzer_runs = 1, ast_fuzzer_oracle = 1, ast_fuzzer_oracles = 'CodecRoundtrip';
    $rounds
    SET ast_fuzzer_runs = 0, ast_fuzzer_oracle = 0;
    SELECT 'temporary tables changed', countIf(c != 1) FROM ($union);
" 2>&1)
grep 'temporary tables changed' <<< "$output"
echo "oracle mismatches: $(grep -c 'oracle mismatch' <<< "$output")"

$CLICKHOUSE_CLIENT --query "
    SELECT 'fixture tables left', count() FROM system.tables
    WHERE database = currentDatabase() AND name LIKE '\\\\_\\\\_oracle\\\\_fx\\\\_%';
"
