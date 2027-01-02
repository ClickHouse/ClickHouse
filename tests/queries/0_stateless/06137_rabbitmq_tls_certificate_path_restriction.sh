#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database, no-random-detach
# Tag no-fasttest: the RabbitMQ engine is not built in the fast test.
# Tag no-replicated-database: named collections are server-global, not database-scoped.
# Tag no-random-detach: step 11 leaves `t11` unattachable until the next `ALTER NAMED COLLECTION`, so a reattach in between fails.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The server opens the TLS paths itself, so they are accepted only from a named collection defined in the server
# configuration file, whose destination the query cannot override. `rabbitmq_config_certificates` holds the server's
# own certificate and key, so they load: a definition which passes reaches the connection to `127.0.0.1:1` and fails
# with `CANNOT_CONNECT_RABBITMQ`.

CA="/etc/clickhouse-server/server.crt"
KEY="/etc/clickhouse-server/server.key"
SQL_COLLECTION="rmq_sql_${CLICKHOUSE_DATABASE}"
MUT_COLLECTION="rmq_mut_${CLICKHOUSE_DATABASE}"
MUT_DATABASE="${CLICKHOUSE_DATABASE}_rmq_mut"
DESTINATION="rabbitmq_host_port = '127.0.0.1:1', rabbitmq_username = 'u', rabbitmq_password = 'p', rabbitmq_exchange_name = 'e', rabbitmq_format = 'JSONEachRow'"

# Prints the name of the error of the statement, or OK. A table loaded from a full definition logs its connection error
# instead of throwing it, so the server logs are not shown.
run()
{
    local output
    output=$(${CLICKHOUSE_CLIENT} --send_logs_level=fatal --database_replicated_allow_explicit_uuid 1 -q "$1" 2>&1)
    if [ -z "${output}" ]; then
        echo "OK"
    else
        grep -o -m1 -E '\([A-Z_]{3,}\)' <<< "${output}" | tr -d '()'
    fi
}

uuid()
{
    # An `Atomic` database attaches a table with a full definition only with its UUID; `Ordinary` has none.
    if [ "$(${CLICKHOUSE_CLIENT} -q "SELECT engine FROM system.databases WHERE name = currentDatabase()")" != "Ordinary" ]; then
        echo "UUID '$(${CLICKHOUSE_CLIENT} -q "SELECT generateUUIDv4()")'"
    fi
}

cleanup()
{
    ${CLICKHOUSE_CLIENT} -m -q "
        DROP DATABASE IF EXISTS ${MUT_DATABASE};
        DROP NAMED COLLECTION IF EXISTS ${SQL_COLLECTION};
        DROP NAMED COLLECTION IF EXISTS ${MUT_COLLECTION};"
}
cleanup
trap cleanup EXIT

echo "1 path in SETTINGS without a collection"
run "CREATE TABLE t1 (key UInt64) ENGINE = RabbitMQ SETTINGS ${DESTINATION}, rabbitmq_secure = 1, rabbitmq_ca_file = '${CA}'"
echo "2 client certificate in SETTINGS without a collection"
run "CREATE TABLE t2 (key UInt64) ENGINE = RabbitMQ SETTINGS ${DESTINATION}, rabbitmq_secure = 1, rabbitmq_client_cert_file = '${CA}', rabbitmq_client_key_file = '${KEY}'"

echo "3 path in a collection created by SQL"
${CLICKHOUSE_CLIENT} -q "CREATE NAMED COLLECTION ${SQL_COLLECTION} AS ${DESTINATION}, rabbitmq_secure = '1', rabbitmq_ca_file = '${CA}'"
run "CREATE TABLE t3 (key UInt64) ENGINE = RabbitMQ(${SQL_COLLECTION})"

echo "4 paths from a collection of the server configuration"
run "CREATE TABLE t4 (key UInt64) ENGINE = RabbitMQ(rabbitmq_config_certificates)"
echo "5 path as an override of the collection"
run "CREATE TABLE t5 (key UInt64) ENGINE = RabbitMQ(rabbitmq_config_certificates, rabbitmq_ca_file = '${CA}')"
echo "6 path in SETTINGS over the collection"
run "CREATE TABLE t6 (key UInt64) ENGINE = RabbitMQ(rabbitmq_config_certificates) SETTINGS rabbitmq_ca_file = '${CA}'"
echo "7 empty path as an override of the collection"
run "CREATE TABLE t7 (key UInt64) ENGINE = RabbitMQ(rabbitmq_config_certificates, rabbitmq_ca_file = '')"
echo "8 host overridden"
run "CREATE TABLE t8 (key UInt64) ENGINE = RabbitMQ(rabbitmq_config_certificates, rabbitmq_host_port = 'attacker:5671')"
echo "9 address in SETTINGS over the collection"
run "CREATE TABLE t9 (key UInt64) ENGINE = RabbitMQ(rabbitmq_config_certificates) SETTINGS rabbitmq_address = 'amqps://u:p@attacker:5671/'"
echo "10 host overridden in a full ATTACH"
run "ATTACH TABLE t10 $(uuid) (key UInt64) ENGINE = RabbitMQ(rabbitmq_config_certificates, rabbitmq_host_port = 'attacker:5671')"

echo "11 collection created by SQL changed under an existing table"
# In a `Memory` database, so that a restart loads neither t11 nor the copies of it by the server-side AST fuzzer when
# the test stops before the path is deleted again: the changed collection would make them fail to load.
${CLICKHOUSE_CLIENT} -q "CREATE DATABASE ${MUT_DATABASE} ENGINE = Memory"
${CLICKHOUSE_CLIENT} -q "CREATE NAMED COLLECTION ${MUT_COLLECTION} AS ${DESTINATION}"
run "ATTACH TABLE ${MUT_DATABASE}.t11 (key UInt64) ENGINE = RabbitMQ(${MUT_COLLECTION})"
run "DETACH TABLE ${MUT_DATABASE}.t11"
${CLICKHOUSE_CLIENT} -q "ALTER NAMED COLLECTION ${MUT_COLLECTION} SET rabbitmq_secure = '1', rabbitmq_ca_file = '${CA}'"
run "ATTACH TABLE ${MUT_DATABASE}.t11"
${CLICKHOUSE_CLIENT} -q "ALTER NAMED COLLECTION ${MUT_COLLECTION} DELETE rabbitmq_ca_file"
run "ATTACH TABLE ${MUT_DATABASE}.t11"
run "DROP TABLE ${MUT_DATABASE}.t11"

echo "12 certificates without TLS"
run "CREATE TABLE t12 (key UInt64) ENGINE = RabbitMQ(rabbitmq_config_certificates, rabbitmq_secure = 0)"
echo "13 client certificate without its key"
run "CREATE TABLE t13 (key UInt64) ENGINE = RabbitMQ(rabbitmq_config_certificate_without_key)"
echo "14 override that is not a destination"
run "CREATE TABLE t14 (key UInt64) ENGINE = RabbitMQ(rabbitmq_config_certificates, rabbitmq_exchange_name = 'other')"
echo "15 unreadable CA"
run "CREATE TABLE t15 (key UInt64) ENGINE = RabbitMQ(rabbitmq_config_unreadable_certificate)"
echo "16 unreadable CA without connecting at CREATE"
run "CREATE TABLE t16 (key UInt64) ENGINE = RabbitMQ(rabbitmq_config_unreadable_certificate, rabbitmq_queue_consume = 1)"
echo "17 unreadable CA in a full ATTACH"
run "ATTACH TABLE t17 $(uuid) (key UInt64) ENGINE = RabbitMQ(rabbitmq_config_unreadable_certificate)"
echo "18 readable files without connecting at CREATE"
run "CREATE TABLE t18 (key UInt64) ENGINE = RabbitMQ(rabbitmq_config_certificates, rabbitmq_queue_consume = 1)"
run "DROP TABLE t18"
