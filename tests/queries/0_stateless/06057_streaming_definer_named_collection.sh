#!/usr/bin/env bash
# Tags: no-fasttest, zookeeper, no-replicated-database
# Tag no-fasttest: the `S3Queue`, `NATS` and `RabbitMQ` engines are not built in the fast test.
# Tag no-replicated-database: a named collection is server-local, so the other replicas of a `Replicated` database
# lack it and the distributed `CREATE` of a table using it times out.

# A streaming table can't have a definer if it takes the source or the format from a named collection, so that
# `ALTER NAMED COLLECTION` can't change what is parsed as the definer. The `Kafka` engine is checked in
# `05995_kafka_sql_security_definer_ddl`. The `NATS` and `RabbitMQ` tables are refused before they connect.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A named collection is a global name, and the flaky check runs several copies of one test at once.
NC="nc_${CLICKHOUSE_TEST_UNIQUE_NAME}_$$"
URL="http://localhost:11111/test/${CLICKHOUSE_DATABASE}_06057/*.csv"

cleanup()
{
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS q_plain SYNC; DROP TABLE IF EXISTS q_over SYNC; DROP TABLE IF EXISTS k_inline SYNC" 2>/dev/null
    $CLICKHOUSE_CLIENT -q "DROP NAMED COLLECTION IF EXISTS ${NC}_s3; DROP NAMED COLLECTION IF EXISTS ${NC}_nats; DROP NAMED COLLECTION IF EXISTS ${NC}_rmq; DROP NAMED COLLECTION IF EXISTS ${NC}_schema; DROP NAMED COLLECTION IF EXISTS ${NC}_kafka_schema" 2>/dev/null
}
trap cleanup EXIT

expect_error()
{
    $CLICKHOUSE_CLIENT "$@" 2>&1 | grep -o -m1 "SQL SECURITY DEFINER cannot be used with \`[a-z_]*\` from the named collection"
}

queue_settings()
{
    echo "SETTINGS mode = 'unordered', keeper_path = '/clickhouse/${CLICKHOUSE_DATABASE}/06057_$1'"
}

$CLICKHOUSE_CLIENT -q "
    CREATE NAMED COLLECTION ${NC}_s3 AS url = '${URL}', format = 'CSV', no_sign_request = 1;
    CREATE NAMED COLLECTION ${NC}_nats AS nats_url = '127.0.0.1:1', nats_subjects = 's', nats_format = 'JSONEachRow';
    CREATE NAMED COLLECTION ${NC}_rmq AS rabbitmq_host_port = '127.0.0.1:1', rabbitmq_exchange_name = 'e', rabbitmq_format = 'JSONEachRow';
    CREATE NAMED COLLECTION ${NC}_schema AS format_schema = 'SELECT 1';
    CREATE NAMED COLLECTION ${NC}_kafka_schema AS kafka_schema = 'SELECT 1';
"

echo "-- S3Queue"
expect_error -q "CREATE TABLE q_def (a String) ENGINE = S3Queue(${NC}_s3) $(queue_settings def) SQL SECURITY DEFINER"
expect_error -q "CREATE TABLE q_def (a String) ENGINE = S3Queue(${NC}_s3, url = '${URL}') $(queue_settings def) SQL SECURITY DEFINER"
$CLICKHOUSE_CLIENT -q "CREATE TABLE q_plain (a String) ENGINE = S3Queue(${NC}_s3) $(queue_settings plain)"
expect_error -q "ALTER TABLE q_plain MODIFY SQL SECURITY DEFINER"
# Both set in the table definition.
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE q_over (a String) ENGINE = S3Queue(${NC}_s3, url = '${URL}', format = 'CSV') $(queue_settings over) SQL SECURITY DEFINER;
    SELECT create_table_query LIKE '%SQL SECURITY DEFINER%' FROM system.tables WHERE database = currentDatabase() AND name = 'q_over'"

echo "-- NATS"
expect_error -q "CREATE TABLE n_def (a String) ENGINE = NATS(${NC}_nats) SQL SECURITY DEFINER"
expect_error -q "CREATE TABLE n_def (a String) ENGINE = NATS(${NC}_nats) SETTINGS nats_url = '127.0.0.1:1', nats_subjects = 's' SQL SECURITY DEFINER"

echo "-- RabbitMQ"
expect_error -q "CREATE TABLE r_def (a String) ENGINE = RabbitMQ(${NC}_rmq) SQL SECURITY DEFINER"
expect_error -q "CREATE TABLE r_def (a String) ENGINE = RabbitMQ(${NC}_rmq, rabbitmq_host_port = '127.0.0.1:1') SQL SECURITY DEFINER"

# A schema from the collection is refused even while `format_schema_source` is `file`: the background consumer reads the
# source live and the server default can be changed to `query` at any time, which would run the schema as the definer.
echo "-- Schema from named collection"
expect_error -q "CREATE TABLE k_schema (a String) ENGINE = Kafka(${NC}_kafka_schema) SETTINGS kafka_broker_list = 'localhost:9092', kafka_topic_list = 't', kafka_group_name = 'g', kafka_format = 'ProtobufSingle', format_schema_source = 'file', format_schema_message_name = 'M' SQL SECURITY DEFINER"
expect_error -q "CREATE TABLE n_schema (a String) ENGINE = NATS(${NC}_schema) SETTINGS nats_url = '127.0.0.1:1', nats_subjects = 's', nats_format = 'ProtobufSingle', format_schema_source = 'file', format_schema_message_name = 'M' SQL SECURITY DEFINER"
expect_error -q "CREATE TABLE r_schema (a String) ENGINE = RabbitMQ(${NC}_schema) SETTINGS rabbitmq_host_port = '127.0.0.1:1', rabbitmq_exchange_name = 'e', rabbitmq_format = 'ProtobufSingle', format_schema_source = 'file', format_schema_message_name = 'M' SQL SECURITY DEFINER"
# An inline schema in the table definition is still accepted with a definer, even with `format_schema_source = 'query'`.
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE k_inline (a String) ENGINE = Kafka SETTINGS kafka_broker_list = 'localhost:9092', kafka_topic_list = 't', kafka_group_name = 'g', kafka_format = 'ProtobufSingle', format_schema_source = 'query', format_schema = 'SELECT 1', format_schema_message_name = 'M' SQL SECURITY DEFINER;
    SELECT create_table_query LIKE '%SQL SECURITY DEFINER%' FROM system.tables WHERE database = currentDatabase() AND name = 'k_inline'"
