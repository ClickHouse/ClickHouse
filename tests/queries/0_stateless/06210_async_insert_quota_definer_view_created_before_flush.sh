#!/usr/bin/env bash
# Whether asynchronous inserts are batched only with the inserts of the same client identity is decided when they are
# queued. A materialized view with `SQL SECURITY DEFINER`, which charges the quota of its definer in the bucket of the
# client, can be created after the inserts of clients with different quota keys were queued together, but before they
# are flushed. The flush then writes the inserts of every client separately, with its own quota key.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Quotas and users are server-global entities, so scope the names to this test's database.
D=${CLICKHOUSE_DATABASE}
UC="uc_06210_$D"
UD="ud_06210_$D"; QD="qd_06210_$D"

cleanup()
{
    ${CLICKHOUSE_CLIENT} -q "DROP TABLE IF EXISTS $D.mv"
    ${CLICKHOUSE_CLIENT} -q "DROP QUOTA IF EXISTS $QD"
    ${CLICKHOUSE_CLIENT} -q "DROP USER IF EXISTS $UC, $UD"
}
cleanup

${CLICKHOUSE_CLIENT} -q "CREATE TABLE src (x UInt64) ENGINE = Null"
${CLICKHOUSE_CLIENT} -q "CREATE TABLE dst (x UInt64) ENGINE = MergeTree ORDER BY x"
${CLICKHOUSE_CLIENT} -q "CREATE USER $UC, $UD IDENTIFIED WITH no_password"
${CLICKHOUSE_CLIENT} -q "GRANT INSERT ON $D.src TO $UC"
${CLICKHOUSE_CLIENT} -q "GRANT SELECT ON $D.src TO $UD"
${CLICKHOUSE_CLIENT} -q "GRANT INSERT ON $D.dst TO $UD"
${CLICKHOUSE_CLIENT} -q "CREATE QUOTA $QD KEYED BY client_key FOR INTERVAL 100 YEAR MAX written_rows = 1000 TO $UD"

# The inserts are queued for a long time, so that they are still in the queue when the view is created.
SETTINGS="async_insert = 1, wait_for_async_insert = 0, async_insert_use_adaptive_busy_timeout = 0, async_insert_busy_timeout_min_ms = 600000, async_insert_busy_timeout_max_ms = 600000, async_insert_deduplicate = 0"
${CLICKHOUSE_CLIENT} --user "$UC" --quota_key a -q "INSERT INTO src SETTINGS $SETTINGS VALUES (1)"
${CLICKHOUSE_CLIENT} --user "$UC" --quota_key b -q "INSERT INTO src SETTINGS $SETTINGS VALUES (2), (3)"
${CLICKHOUSE_CLIENT} -q "SELECT 'queued batches:', count() FROM system.asynchronous_inserts WHERE database = '$D' AND table = 'src'"

${CLICKHOUSE_CLIENT} -q "CREATE MATERIALIZED VIEW mv TO dst DEFINER = $UD SQL SECURITY DEFINER AS SELECT x FROM src"
${CLICKHOUSE_CLIENT} -q "SYSTEM FLUSH ASYNC INSERT QUEUE src"

${CLICKHOUSE_CLIENT} -q "SELECT quota_key, written_rows FROM system.quotas_usage WHERE quota_name = '$QD' AND written_rows > 0 ORDER BY quota_key"
${CLICKHOUSE_CLIENT} -q "SELECT 'rows:', count() FROM dst"

cleanup
