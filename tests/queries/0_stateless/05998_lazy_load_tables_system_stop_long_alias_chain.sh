#!/usr/bin/env bash
# Tags: no-replicated-database, no-shared-merge-tree
# no-replicated-database: the database engine is replaced, which drops the `lazy_load_tables` setting.
# no-shared-merge-tree: the table engine is replaced.

# `SYSTEM STOP MERGES` naming an `Alias` loads the deferred table at the end of its chain, so that the lock is
# taken. The chain can be longer than the depth bound of stacked proxies.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DB="${CLICKHOUSE_DATABASE}_lazy"
CHAIN_LENGTH=20

cleanup() {
    $CLICKHOUSE_CLIENT -q "DROP DATABASE IF EXISTS \`$DB\` SYNC" 2>/dev/null
}
trap cleanup EXIT
cleanup

{
    echo "CREATE DATABASE \`$DB\` ENGINE = Atomic SETTINGS lazy_load_tables = 1;"
    # Background merges would leave one part before the lock is taken; the explicit `OPTIMIZE` still exercises the lock.
    echo "CREATE TABLE \`$DB\`.target (x UInt64) ENGINE = MergeTree ORDER BY x SETTINGS merge_selector_algorithm = 'Manual';"
    echo "INSERT INTO \`$DB\`.target VALUES (1);"
    echo "INSERT INTO \`$DB\`.target VALUES (2);"
    # An `Alias` cannot be created over an existing `Alias`, so each one is created before the next one of the chain.
    for ((i = 1; i < CHAIN_LENGTH; ++i)); do
        echo "CREATE TABLE \`$DB\`.a$i ENGINE = Alias(\`$DB\`, a$((i + 1)));"
    done
    echo "CREATE TABLE \`$DB\`.a$CHAIN_LENGTH ENGINE = Alias(\`$DB\`, target);"
} | $CLICKHOUSE_CLIENT -m

$CLICKHOUSE_CLIENT -q "DETACH DATABASE \`$DB\` SYNC"
$CLICKHOUSE_CLIENT -q "ATTACH DATABASE \`$DB\`"

$CLICKHOUSE_CLIENT -q "SELECT 'stand-in', is_loaded FROM system.tables WHERE database = '$DB' AND name = 'target'"
$CLICKHOUSE_CLIENT -q "SYSTEM STOP MERGES \`$DB\`.a1"
$CLICKHOUSE_CLIENT -q "SELECT 'stopped', is_loaded FROM system.tables WHERE database = '$DB' AND name = 'target'"

$CLICKHOUSE_CLIENT -q "OPTIMIZE TABLE \`$DB\`.target FINAL" 2>&1 | grep -o -m1 'ABORTED'
$CLICKHOUSE_CLIENT -q "SELECT 'parts', count() FROM system.parts WHERE database = '$DB' AND table = 'target' AND active"

$CLICKHOUSE_CLIENT -q "SYSTEM START MERGES \`$DB\`.a1"
$CLICKHOUSE_CLIENT -q "OPTIMIZE TABLE \`$DB\`.target FINAL"
$CLICKHOUSE_CLIENT -q "SELECT 'parts', count() FROM system.parts WHERE database = '$DB' AND table = 'target' AND active"
