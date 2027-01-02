#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database
# Tag no-fasttest: Kafka is not available in fast tests
# Tag no-replicated-database: named collections created by SQL are not replicated, and the test uses
# a single-partition topic, for which the replicas would compete

# A direct `SELECT` from a `Kafka` table can read subcolumns, also those that `optimize_functions_to_subcolumns`
# reads instead of a function such as `length(s)`, from both the table that keeps its offsets in the brokers
# and the one that keeps them in Keeper.

CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

name="${CLICKHOUSE_TEST_UNIQUE_NAME}"
KAFKA_TOPIC=$(echo "${name}" | tr '_' '-')
KAFKA_BROKER="127.0.0.1:9092"
MESSAGES=3

cleanup()
{
    local exit_code=$?

    trap - EXIT INT TERM
    set +e

    $CLICKHOUSE_CLIENT -q "
        DROP TABLE IF EXISTS ${name}_brokers;
        DROP TABLE IF EXISTS ${name}_keeper;
        DROP NAMED COLLECTION IF EXISTS ${name}_brokers;
        DROP NAMED COLLECTION IF EXISTS ${name}_keeper;" 2>/dev/null
    timeout 10 rpk topic delete "$KAFKA_TOPIC" --brokers "$KAFKA_BROKER" > /dev/null 2>&1

    exit $exit_code
}

trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

# On a loaded runner the broker can be briefly unavailable, so the broker operations are retried
# within a budget that stays below the timeout of the test.
create_topic()
{
    local deadline=$((SECONDS + 60))
    local out
    while [ "$SECONDS" -lt "$deadline" ]; do
        if out=$(timeout 10 rpk topic create "$KAFKA_TOPIC" -p 1 --brokers "$KAFKA_BROKER" 2>&1) \
            || echo "$out" | grep -q "TOPIC_ALREADY_EXISTS"; then
            return 0
        fi
        sleep 1
    done
    echo "Failed to create the topic. The last output of rpk: $out" >&2
    exit 1
}

create_topic

for i in $(seq 1 $MESSAGES); do
    echo "{\"id\": $i, \"s\": \"$(printf 'x%.0s' $(seq 1 "$i"))\", \"arr\": [$(seq 1 "$i" | paste -sd, -)], \"t\": {\"a\": $((i * 10)), \"b\": \"b$i\"}}"
done | timeout 30 rpk topic produce "$KAFKA_TOPIC" --brokers "$KAFKA_BROKER" > /dev/null 2>&1

COLUMNS="id UInt64, s String, arr Array(UInt64), t Tuple(a UInt64, b String)"

$CLICKHOUSE_CLIENT --allow_kafka_offsets_storage_in_keeper 1 -q "
    CREATE NAMED COLLECTION ${name}_brokers AS
        kafka_broker_list = '$KAFKA_BROKER',
        kafka_topic_list = '$KAFKA_TOPIC',
        kafka_group_name = '${name}_brokers',
        kafka_format = 'JSONEachRow',
        \`kafka.auto_offset_reset\` = 'earliest';

    CREATE TABLE ${name}_brokers ($COLUMNS)
    ENGINE = Kafka(${name}_brokers)
    SETTINGS kafka_commit_on_select = 1;

    CREATE NAMED COLLECTION ${name}_keeper AS
        kafka_broker_list = '$KAFKA_BROKER',
        kafka_topic_list = '$KAFKA_TOPIC',
        kafka_group_name = '${name}_keeper',
        kafka_format = 'JSONEachRow',
        \`kafka.auto_offset_reset\` = 'earliest';

    CREATE TABLE ${name}_keeper ($COLUMNS)
    ENGINE = Kafka(${name}_keeper)
    SETTINGS kafka_commit_on_select = 1,
             kafka_keeper_path = '/clickhouse/test/${name}_keeper',
             kafka_replica_name = '{replica}';
"

# Reads the whole topic with direct queries: a query returns what one poll took, and one that finds
# the brokers unavailable returns nothing, so the queries are repeated until all messages are read.
read_topic()
{
    local table=$1
    local deadline=$((SECONDS + 120))
    local total=0 rows="" out

    while [ "$total" -lt "$MESSAGES" ] && [ "$SECONDS" -lt "$deadline" ]; do
        out=$($CLICKHOUSE_CLIENT -q "
            SELECT id, length(s), arr.size0, arr, t.a, t.b FROM ${name}_${table}
            SETTINGS stream_like_engine_allow_direct_select = 1, optimize_functions_to_subcolumns = 1, max_execution_time = 60" 2>/dev/null)
        if [ -z "$out" ]; then
            sleep 1
            continue
        fi
        total=$((total + $(echo "$out" | wc -l)))
        rows+="$out"$'\n'
    done

    echo "--- $table ---"
    echo -n "$rows" | sort -n
}

read_topic brokers
read_topic keeper
