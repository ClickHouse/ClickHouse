#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: the fast test build has no NATS, RabbitMQ, Kafka or Pulsar, whose arguments it then hides whole

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A query-level setting with a credential, given as a named collection override of a streaming engine,
# is hidden like the same setting in the `SETTINGS` clause.
while read -r query; do
    $CLICKHOUSE_FORMAT --oneline --query "$query"
done <<'EOF'
CREATE TABLE t (id UInt64) ENGINE = Kafka(nc, format_avro_schema_registry_url = 'http://user:plain_password@127.0.0.1:8081')
CREATE TABLE t (id UInt64) ENGINE = NATS(nc, format_avro_schema_registry_url = 'http://user:plain_password@127.0.0.1:8081')
CREATE TABLE t (id UInt64) ENGINE = RabbitMQ(nc, format_avro_schema_registry_url = 'http://user:plain_password@127.0.0.1:8081')
CREATE TABLE t (id UInt64) ENGINE = Pulsar(nc, format_avro_schema_registry_url = 'http://user:plain_password@127.0.0.1:8081')
CREATE TABLE t (id UInt64) ENGINE = Kafka(nc, format_avro_schema_registry_url = concat('http://user:plain_password', '@127.0.0.1:8081'))
CREATE TABLE t (id UInt64) ENGINE = Kafka(nc, format_avro_schema_registry_url = 'http://127.0.0.1:8081')
EOF
