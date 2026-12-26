#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: the fast test build has no Kafka

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A mutation is executed in the background, where a stream-like table cannot be read,
# so an `ALTER` whose expressions read one is refused when it is submitted.

DIR="${USER_FILES_PATH}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
LAZY_DB="${CLICKHOUSE_DATABASE_1}"
KAFKA_SETTINGS="kafka_broker_list = '127.0.0.1:1', kafka_topic_list = '${CLICKHOUSE_TEST_UNIQUE_NAME}', kafka_group_name = '${CLICKHOUSE_TEST_UNIQUE_NAME}', kafka_format = 'JSONEachRow'"

function cleanup()
{
    $CLICKHOUSE_CLIENT --query "DROP DATABASE IF EXISTS $LAZY_DB" 2>/dev/null
    rm -rf "$DIR"
}
trap cleanup EXIT

mkdir -p "$DIR"

# `--send_logs_level fatal` hides the warnings of the Kafka consumer, which has no broker.
$CLICKHOUSE_CLIENT --send_logs_level fatal --query "
    CREATE TABLE t (x UInt64, arr Array(UInt64)) ENGINE = MergeTree ORDER BY tuple();
    INSERT INTO t VALUES (1, [1]);
    CREATE TABLE rt (x UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/rt', '1') ORDER BY tuple();
    INSERT INTO rt VALUES (1);
    CREATE TABLE file_log (a UInt64) ENGINE = FileLog('$DIR', 'CSV');
    CREATE TABLE kafka (a UInt64) ENGINE = Kafka SETTINGS $KAFKA_SETTINGS;
"

# Reads and mutations that do not read a stream-like table are unchanged.
$CLICKHOUSE_CLIENT --send_logs_level fatal --query "SELECT count() FROM file_log SETTINGS stream_like_engine_allow_direct_select = 1"
$CLICKHOUSE_CLIENT --query "ALTER TABLE t UPDATE x = (SELECT count() FROM numbers(3)) WHERE 1 SETTINGS mutations_sync = 2"
$CLICKHOUSE_CLIENT --query "SELECT x FROM t"

function refused()
{
    local output
    output=$($CLICKHOUSE_CLIENT --send_logs_level fatal --query "$1" 2>&1)
    if grep -qF 'cannot be read in an expression that is executed in the background' <<< "$output" \
        && grep -qF '(QUERY_NOT_ALLOWED)' <<< "$output"; then
        echo "refused: $2"
    else
        echo "not refused: $2"
    fi
}

refused "ALTER TABLE t UPDATE x = (SELECT count() FROM file_log) WHERE 1" "scalar subquery"
refused "ALTER TABLE t UPDATE arr = (SELECT groupArray(a) FROM file_log) WHERE 1" "scalar subquery with an Array result"
refused "ALTER TABLE t DELETE WHERE x IN (SELECT a FROM file_log) SETTINGS stream_like_engine_allow_direct_select = 1" "IN subquery"
refused "DELETE FROM t WHERE x = (SELECT count() FROM file_log) SETTINGS lightweight_delete_mode = 'alter_update'" "lightweight DELETE"
refused "ALTER TABLE t UPDATE x = (SELECT count() FROM kafka) WHERE 1" "Kafka"
refused "ALTER TABLE rt UPDATE x = (SELECT count() FROM file_log) WHERE 1 SETTINGS allow_nondeterministic_mutations = 1" "ReplicatedMergeTree"

# In a database with `lazy_load_tables` the table stays unloaded until it is used.
$CLICKHOUSE_CLIENT --send_logs_level fatal --query "
    CREATE DATABASE $LAZY_DB ENGINE = Atomic SETTINGS lazy_load_tables = 1;
    CREATE TABLE $LAZY_DB.kafka (a UInt64) ENGINE = Kafka SETTINGS $KAFKA_SETTINGS;
    DETACH DATABASE $LAZY_DB;
    ATTACH DATABASE $LAZY_DB;
"
$CLICKHOUSE_CLIENT --query "SELECT engine, is_loaded FROM system.tables WHERE database = '$LAZY_DB' AND name = 'kafka'"
refused "ALTER TABLE t UPDATE x = (SELECT count() FROM $LAZY_DB.kafka) WHERE 1" "Kafka in a lazy database"

$CLICKHOUSE_CLIENT --query "SELECT count() FROM system.mutations WHERE database = currentDatabase() AND NOT is_done"
