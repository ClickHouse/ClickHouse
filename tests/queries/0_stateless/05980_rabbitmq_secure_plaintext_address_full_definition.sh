#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the RabbitMQ engine is not built in the fast test.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `rabbitmq_secure = 1` with a plaintext `amqp://` address is rejected for a new definition: a full-definition ATTACH and
# a RESTORE, like CREATE. A stored definition still loads. None of the statements connects to the broker.
settings="rabbitmq_address = 'amqp://u:p@localhost:5672/vhost', rabbitmq_secure = 1, rabbitmq_exchange_name = 'x', rabbitmq_format = 'JSONEachRow'"

# An `Atomic` or `Replicated` database attaches a table with a full definition only with its UUID; `Ordinary` has none.
uuid_clause=""
if [ "$(${CLICKHOUSE_CLIENT} -q "SELECT engine FROM system.databases WHERE name = currentDatabase()")" != "Ordinary" ]; then
    uuid_clause="UUID '$(${CLICKHOUSE_CLIENT} -q "SELECT generateUUIDv4()")'"
fi
${CLICKHOUSE_CLIENT} --send_logs_level=error --database_replicated_allow_explicit_uuid 1 -q "
ATTACH TABLE attached ${uuid_clause} (x UInt64) ENGINE = RabbitMQ SETTINGS ${settings}" 2>&1 | grep -o -m1 'conflicts with the plaintext'

# The stored definition is written as an older version left it, in a clickhouse-local data directory that loads it on start.
data="${CLICKHOUSE_TMP:?}/05980_data"
backup="${CLICKHOUSE_TMP:?}/05980_backup"
trap 'rm -rf "${data}" "${backup}"' EXIT
mkdir -p "${data}/metadata/legacy"
echo "ATTACH DATABASE legacy ENGINE = Ordinary" > "${data}/metadata/legacy.sql"
echo "ATTACH TABLE stored (x UInt64) ENGINE = RabbitMQ SETTINGS ${settings}" > "${data}/metadata/legacy/stored.sql"

$CLICKHOUSE_LOCAL --path="${data}" -m -q "
    SELECT name FROM system.tables WHERE database = 'legacy';
    BACKUP TABLE legacy.stored TO File('${backup}') FORMAT Null;
    RESTORE TABLE legacy.stored AS default.restored FROM File('${backup}') FORMAT Null; -- { serverError BAD_ARGUMENTS }
" -- --backups.allowed_path="${backup}"
