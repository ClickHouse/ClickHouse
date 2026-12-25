#!/usr/bin/env bash

# A credential given as an engine argument of a broker engine must not reach `system.query_log`.
# Every statement below is rejected, and none of them needs a broker or an existing named collection:
# masking runs when the statement is formatted for logging, before it is validated. Each positive case is paired with the control that has to stay
# fully visible, and each credential is a distinct `leak05233*` canary, so a leak points straight at
# the site that leaked it.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

PREFIX="05233_${CLICKHOUSE_DATABASE}_$(random_str 8)"
ARMS=0

arm() { # arm <name> <statement>
    ARMS=$((ARMS + 1))
    $CLICKHOUSE_CLIENT --query_id="${PREFIX}_$1" --log_queries=1 -q "$2" > /dev/null 2>&1
}

# `NATS` takes its settings as named overrides of a collection; libnats ends the userinfo at the last '@'.
arm c1_nats_engine_argument  "CREATE TABLE t05233 (x UInt8) ENGINE = NATS(nc05233, nats_url = 'nats://u:pa/leak05233arg@h:4222')"
arm c2_nats_engine_control   "CREATE TABLE t05233 (x UInt8) ENGINE = NATS(nc05233, nats_url = 'localhost:4222')"

# `Kafka` and `RabbitMQ` read their settings as named overrides too. Kafka's legacy positional form
# carries no secret, so its positional arguments stay visible.
arm f1_rabbitmq_engine_argument  "CREATE TABLE t05233 (x UInt8) ENGINE = RabbitMQ(nc05233, rabbitmq_address = 'amqp://u:leak05233rmqarg@h:5672/v')"
arm f2_rabbitmq_engine_password  "CREATE TABLE t05233 (x UInt8) ENGINE = RabbitMQ(nc05233, rabbitmq_password = 'leak05233rmqpw')"
arm f3_rabbitmq_engine_control   "CREATE TABLE t05233 (x UInt8) ENGINE = RabbitMQ(nc05233, rabbitmq_address = 'amqp://h:5672/v')"
arm f4_kafka_engine_password     "CREATE TABLE t05233 (x UInt8) ENGINE = Kafka(nc05233, kafka_sasl_password = 'leak05233kafkapw')"
arm f5_kafka_positional_control  "CREATE TABLE db05233absent.t05233 (x UInt8) ENGINE = Kafka('broker05233:9092', 'topic05233', 'group05233', 'JSONEachRow')"
# That positional form also makes the collection name optional, so a named override can be the first
# argument. The positional beside it stays visible, so this arm is its own over-masking control.
arm f6_kafka_first_argument_secret "CREATE TABLE t05233 (x UInt8) ENGINE = Kafka(kafka_sasl_password = 'leak05233kafkafirst', 'clickhouse')"

for _ in {1..120}; do
    $CLICKHOUSE_CLIENT -q "SYSTEM FLUSH LOGS query_log"
    LOGGED=$($CLICKHOUSE_CLIENT -q "SELECT uniqExact(query_id) FROM system.query_log
        WHERE event_date >= yesterday() AND current_database = currentDatabase() AND query_id LIKE '${PREFIX}\_%'")
    [ "$LOGGED" -ge "$ARMS" ] && break
    sleep 0.5
done

$CLICKHOUSE_CLIENT -q "SELECT replaceOne(query_id, '${PREFIX}_', '') AS arm, max(query)
    FROM system.query_log
    WHERE event_date >= yesterday() AND current_database = currentDatabase() AND query_id LIKE '${PREFIX}\_%'
    GROUP BY arm ORDER BY arm FORMAT TSVRaw"

# No canary in any column that prints the statement or its settings, in any arm.
$CLICKHOUSE_CLIENT -q "SELECT countIf(position(concat(query, formatted_query, toString(Settings)), 'leak05233') > 0)
    FROM system.query_log
    WHERE event_date >= yesterday() AND current_database = currentDatabase() AND query_id LIKE '${PREFIX}\_%'"
