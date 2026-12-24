#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database, no-llvm-coverage
# Tag no-fasttest: Depends on S3 and Kafka
# Tag no-replicated-database: the data can be inserted on a different node
# Tag no-llvm-coverage: Kafka consumer is too slow under coverage instrumentation, consumer group rebalancing times out

# `S3Queue` and `Kafka` tables with `SQL SECURITY DEFINER` evaluate the expressions of the `Values` data they consume
# in the background as their definer. The grants are checked in `05981_filelog_definer_values_subquery_access_denied`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A user is a global name, and the flaky check runs several copies of one test at once.
USER="definer_${CLICKHOUSE_TEST_UNIQUE_NAME}_$$"
S3_PATH="test/${CLICKHOUSE_DATABASE}_05982"
KAFKA_TOPIC=$(echo "${CLICKHOUSE_TEST_UNIQUE_NAME}" | tr '_' '-')
KAFKA_BROKER="127.0.0.1:9092"

cleanup()
{
    local exit_code=$?

    trap - EXIT INT TERM
    set +e

    for t in mv_queue mv_kafka queue kafka dst_queue dst_kafka; do
        $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS $t SYNC" 2>/dev/null
    done
    $CLICKHOUSE_CLIENT -q "DROP USER IF EXISTS ${USER}" 2>/dev/null
    timeout 10 rpk topic delete $KAFKA_TOPIC --brokers $KAFKA_BROKER > /dev/null 2>&1

    exit $exit_code
}

trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

wait_for_row()
{
    for _ in $(seq 1 1200); do
        [ "$($CLICKHOUSE_CLIENT -q "SELECT count() FROM $1")" -eq 1 ] && break
        sleep 0.1
    done
    $CLICKHOUSE_CLIENT -q "SELECT v = '${USER}' FROM $1"
}

rpk topic create $KAFKA_TOPIC -p 1 --brokers $KAFKA_BROKER > /dev/null 2>&1
echo "(currentUser())" | timeout 30 rpk topic produce $KAFKA_TOPIC --brokers $KAFKA_BROKER > /dev/null 2>&1

$CLICKHOUSE_CLIENT --send_logs_level=error -q "
    INSERT INTO FUNCTION s3(s3_conn, url = 'http://localhost:11111/${S3_PATH}/a.values', format = RawBLOB)
    SELECT '(currentUser())' SETTINGS s3_truncate_on_insert = 1;
    CREATE USER ${USER};
    CREATE TABLE dst_queue (v String) ENGINE = MergeTree ORDER BY v;
    CREATE TABLE dst_kafka (v String) ENGINE = MergeTree ORDER BY v;
    CREATE TABLE queue (v String)
    ENGINE = S3Queue('http://localhost:11111/${S3_PATH}/*.values', 'Values')
    SETTINGS keeper_path = '/clickhouse/${CLICKHOUSE_DATABASE}/05982_s3queue', mode = 'unordered'
    DEFINER = ${USER} SQL SECURITY DEFINER;
    CREATE TABLE kafka (v String) ENGINE = Kafka
    SETTINGS kafka_broker_list = '$KAFKA_BROKER', kafka_topic_list = '$KAFKA_TOPIC',
             kafka_group_name = '${CLICKHOUSE_TEST_UNIQUE_NAME}_group', kafka_format = 'Values', kafka_flush_interval_ms = 1000
    DEFINER = ${USER} SQL SECURITY DEFINER;
    CREATE MATERIALIZED VIEW mv_queue TO dst_queue AS SELECT v FROM queue;
    CREATE MATERIALIZED VIEW mv_kafka TO dst_kafka AS SELECT v FROM kafka;
"

wait_for_row dst_queue
wait_for_row dst_kafka
