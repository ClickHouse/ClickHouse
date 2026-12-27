#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database
# Tag no-fasttest: Kafka is not available in fast tests
# Tag no-replicated-database: named collections created by SQL are not replicated, and the test uses
# a single-partition topic, for which the replicas would compete

# A poll of a table that keeps its offsets in Keeper takes up to `kafka_poll_max_batch_size` messages, also
# when one fetch brings fewer of them: a fetch is for `fetch.message.max.bytes` of a partition. A direct
# `SELECT` returns the messages of one poll, so its count of rows is how many messages a poll took.
#
# The topic of the test has 50 messages of ten kilobytes, each one in its own batch, and a fetch asks for
# five kilobytes: a broker answers such a fetch with one batch.
# - With polls of 20 messages, three queries return 20, 20 and 10 rows.
# - `queued.max.messages.kbytes` is the limit of the bytes of the messages of a poll: with 25 kilobytes
#   a poll ends with the third message.

CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

name="${CLICKHOUSE_TEST_UNIQUE_NAME}"
KAFKA_TOPIC=$(echo "${name}" | tr '_' '-')
KAFKA_BROKER="127.0.0.1:9092"
MESSAGES=50

cleanup()
{
    local exit_code=$?

    trap - EXIT INT TERM
    set +e

    $CLICKHOUSE_CLIENT -q "
        DROP TABLE IF EXISTS ${name}_writer;
        DROP TABLE IF EXISTS ${name}_by_count;
        DROP TABLE IF EXISTS ${name}_by_bytes;
        DROP NAMED COLLECTION IF EXISTS ${name}_writer;
        DROP NAMED COLLECTION IF EXISTS ${name}_by_count;
        DROP NAMED COLLECTION IF EXISTS ${name}_by_bytes;" 2>/dev/null
    timeout 10 rpk topic delete "$KAFKA_TOPIC" --brokers "$KAFKA_BROKER" > /dev/null 2>&1

    exit $exit_code
}

trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

# On a loaded runner the broker can be briefly unavailable, so every broker operation is retried
# until its result is visible or a budget is exhausted, and the budgets stay below the timeout of the test.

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

# The count of the messages of the topic: the end of its only partition.
topic_end()
{
    local deadline=$((SECONDS + 60))
    local out end
    while [ "$SECONDS" -lt "$deadline" ]; do
        out=$(timeout 10 rpk topic describe "$KAFKA_TOPIC" -p --brokers "$KAFKA_BROKER" 2>&1)
        end=$(echo "$out" | awk 'NR == 1 { for (i = 1; i <= NF; ++i) if ($i == "HIGH-WATERMARK") n = i } $1 == "0" && n { print $n }')
        if [[ "$end" =~ ^[0-9]+$ ]]; then
            echo "$end"
            return 0
        fi
        sleep 1
    done
    echo "Failed to describe the topic. The last output of rpk: $out" >&2
    exit 1
}

create_topic

# `batch.num.messages` of one: every message is given to the producer alone, so it is a batch of its own.
$CLICKHOUSE_CLIENT -q "
    CREATE NAMED COLLECTION ${name}_writer AS
        kafka_broker_list = '$KAFKA_BROKER',
        kafka_topic_list = '$KAFKA_TOPIC',
        kafka_group_name = '${name}_writer',
        kafka_format = 'JSONEachRow',
        \`kafka.batch_num_messages\` = '1';

    CREATE TABLE ${name}_writer (id UInt64, payload String) ENGINE = Kafka(${name}_writer);

    INSERT INTO ${name}_writer SELECT number, repeat('x', 10000) FROM numbers($MESSAGES);
"

echo "--- messages in the topic ---"
topic_end

# Each query commits what it has read, so the next one continues after it.
create_reader()
{
    local reader=$1 properties=$2

    $CLICKHOUSE_CLIENT --allow_kafka_offsets_storage_in_keeper 1 -q "
        CREATE NAMED COLLECTION ${name}_${reader} AS
            kafka_broker_list = '$KAFKA_BROKER',
            kafka_topic_list = '$KAFKA_TOPIC',
            kafka_group_name = '${name}_${reader}',
            kafka_format = 'JSONEachRow',
            \`kafka.auto_offset_reset\` = 'earliest',
            \`kafka.fetch_message_max_bytes\` = '5000'$properties;

        CREATE TABLE ${name}_${reader} (id UInt64, payload String)
        ENGINE = Kafka(${name}_${reader})
        SETTINGS kafka_commit_on_select = 1,
                 kafka_max_block_size = 1000,
                 kafka_poll_max_batch_size = 20,
                 kafka_keeper_path = '/clickhouse/test/${name}_${reader}',
                 kafka_replica_name = '{replica}';
    "
}

# Reads the whole topic with direct queries. Prints the largest count of rows that a query returned, which is
# the largest poll, and what was read in total. A query that finds the brokers unavailable returns nothing and
# is repeated, and a poll that a broker did not answer in the middle is shorter than it could be: neither
# changes what is printed.
read_topic()
{
    local reader=$1
    local deadline=$((SECONDS + 120))
    local total=0 largest=0 rows="" out count

    while [ "$total" -lt "$MESSAGES" ] && [ "$SECONDS" -lt "$deadline" ]; do
        out=$($CLICKHOUSE_CLIENT -q "
            SELECT id, payload FROM ${name}_${reader}
            SETTINGS stream_like_engine_allow_direct_select = 1, max_execution_time = 60" 2>/dev/null)
        if [ -z "$out" ]; then
            sleep 1
            continue
        fi
        count=$(echo "$out" | wc -l)
        [ "$count" -gt "$largest" ] && largest=$count
        total=$((total + count))
        rows+="$out"$'\n'
    done

    echo "the largest poll: $largest"
    echo "$rows" | awk -F'\t' 'NF == 2 { ++total; ids[$1] = 1; if (length($2) != 10000) ++damaged }
        END { print "rows:", total + 0; print "distinct ids:", length(ids); print "damaged payloads:", damaged + 0 }'
}

echo "--- polls of 20 messages ---"
create_reader by_count ""
read_topic by_count

echo "--- polls of 25 kilobytes ---"
create_reader by_bytes ", \`kafka.queued_max_messages_kbytes\` = '25'"
read_topic by_bytes
