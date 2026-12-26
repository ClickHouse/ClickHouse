#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the RabbitMQ engine is not built in the fast test.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The login and the vhost of `rabbitmq_address` are taken literally (`%` is not an escape), and a stored definition
# loads even when its address fails a check that a new definition gets, also with a CA. Nothing listens on port 1.
literal_settings="rabbitmq_address = 'amqp://u%zz:100%zz@127.0.0.1:1/v%zz', rabbitmq_exchange_name = 'e', rabbitmq_format = 'JSONEachRow'"
invalid_settings="rabbitmq_address = 'amqp://u:p@127.0.0.1:x/', rabbitmq_exchange_name = 'e', rabbitmq_format = 'JSONEachRow'"
invalid_ca_settings="rabbitmq_address = 'amqps://u:p@127.0.0.1:x/', rabbitmq_exchange_name = 'e', rabbitmq_format = 'JSONEachRow', rabbitmq_ca_pem = 'x'"

$CLICKHOUSE_LOCAL -m -q "
    ATTACH TABLE literal UUID '00000000-0000-0000-0000-000000000001' (x UInt64) ENGINE = RabbitMQ SETTINGS ${literal_settings};
    CREATE TABLE invalid (x UInt64) ENGINE = RabbitMQ SETTINGS ${invalid_settings}; -- { serverError BAD_ARGUMENTS }
    ATTACH TABLE invalid UUID '00000000-0000-0000-0000-000000000002' (x UInt64) ENGINE = RabbitMQ SETTINGS ${invalid_settings}; -- { serverError BAD_ARGUMENTS }
    SELECT name FROM system.tables WHERE database = currentDatabase();
"

data="${CLICKHOUSE_TMP:?}/06137_data"
trap 'rm -rf "${data}"' EXIT
mkdir -p "${data}/metadata/legacy"
echo "ATTACH DATABASE legacy ENGINE = Ordinary" > "${data}/metadata/legacy.sql"
echo "ATTACH TABLE literal (x UInt64) ENGINE = RabbitMQ SETTINGS ${literal_settings}" > "${data}/metadata/legacy/literal.sql"
echo "ATTACH TABLE invalid (x UInt64) ENGINE = RabbitMQ SETTINGS ${invalid_settings}" > "${data}/metadata/legacy/invalid.sql"
echo "ATTACH TABLE invalid_ca (x UInt64) ENGINE = RabbitMQ SETTINGS ${invalid_ca_settings}" > "${data}/metadata/legacy/invalid_ca.sql"

$CLICKHOUSE_LOCAL --path="${data}" -m -q "
    SELECT name FROM system.tables WHERE database = 'legacy' ORDER BY name;
    INSERT INTO legacy.invalid VALUES (1); -- { serverError BAD_ARGUMENTS }
    DROP TABLE legacy.invalid;
    DROP TABLE legacy.invalid_ca;
    DROP TABLE legacy.literal;
    SELECT count() FROM system.tables WHERE database = 'legacy';
"
