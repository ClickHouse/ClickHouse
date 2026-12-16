#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database
# Tag no-fasttest: the s3 table function is not in the fast build.
# Tag no-replicated-database: on a replicated database the DDL runs with no user, so the access check of CREATE DICTIONARY is skipped, https://github.com/ClickHouse/ClickHouse/issues/111561

# Supplying a destination that a named collection does not store would send its stored credentials there,
# so it requires SHOW NAMED COLLECTIONS SECRETS like overriding a stored key.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -e

nc="${CLICKHOUSE_TEST_UNIQUE_NAME}"
user="${nc}_user"

function cleanup()
{
    ${CLICKHOUSE_CLIENT} --multiquery --query "
        DROP DICTIONARY IF EXISTS dict_destination;
        DROP USER IF EXISTS $user;
        DROP NAMED COLLECTION IF EXISTS ${nc}_headers;
        DROP NAMED COLLECTION IF EXISTS ${nc}_url;
        DROP NAMED COLLECTION IF EXISTS ${nc}_url_overridable;
        DROP NAMED COLLECTION IF EXISTS ${nc}_url_plain;
        DROP NAMED COLLECTION IF EXISTS ${nc}_url_header_overridable;
        DROP NAMED COLLECTION IF EXISTS ${nc}_remote_overridable;
        DROP NAMED COLLECTION IF EXISTS ${nc}_s3;
        DROP NAMED COLLECTION IF EXISTS ${nc}_s3_url;
        DROP NAMED COLLECTION IF EXISTS ${nc}_remote;
        DROP NAMED COLLECTION IF EXISTS ${nc}_kafka;
        DROP NAMED COLLECTION IF EXISTS ${nc}_pg;
        DROP TABLE IF EXISTS kafka_destination;
    "
}
trap cleanup EXIT
cleanup

${CLICKHOUSE_CLIENT} --multiquery --query "
    CREATE USER $user;
    GRANT SOURCES, CREATE TEMPORARY TABLE ON *.* TO $user;
    GRANT CREATE DICTIONARY ON ${CLICKHOUSE_DATABASE}.* TO $user;
    GRANT CREATE TABLE ON ${CLICKHOUSE_DATABASE}.* TO $user;
    GRANT SELECT ON system.one TO $user;
    GRANT NAMED COLLECTION ON * TO $user;
    CREATE NAMED COLLECTION ${nc}_headers AS
        \`headers.header.name\` = 'Authorization', \`headers.header.value\` = 'Bearer secret', format = 'TSV', structure = 'x UInt8';
    CREATE NAMED COLLECTION ${nc}_url AS
        url = 'http://127.0.0.1:${CLICKHOUSE_PORT_HTTP}/?query=SELECT+1', \`headers.header.name\` = 'X-Secret', \`headers.header.value\` = 'secret';
    CREATE NAMED COLLECTION ${nc}_url_overridable AS
        url = 'http://127.0.0.1:${CLICKHOUSE_PORT_HTTP}/?query=SELECT+1' OVERRIDABLE, \`headers.header.name\` = 'X-Secret', \`headers.header.value\` = 'secret';
    CREATE NAMED COLLECTION ${nc}_url_plain AS url = 'http://127.0.0.1:${CLICKHOUSE_PORT_HTTP}/?query=SELECT+1';
    CREATE NAMED COLLECTION ${nc}_url_header_overridable AS
        url = 'http://127.0.0.1:${CLICKHOUSE_PORT_HTTP}/?query=SELECT+1',
        \`headers.header.name\` = 'Accept' OVERRIDABLE, \`headers.header.value\` = 'text/plain' OVERRIDABLE;
    CREATE NAMED COLLECTION ${nc}_remote_overridable AS
        host = '127.0.0.1' OVERRIDABLE, user = 'default', password = '', table = 'one', database = 'system';
    CREATE NAMED COLLECTION ${nc}_s3 AS access_key_id = 'key', secret_access_key = 'secret', format = 'TSV', structure = 'x UInt8';
    CREATE NAMED COLLECTION ${nc}_s3_url AS
        url = 'http://127.0.0.1:1/bucket/', access_key_id = 'key', secret_access_key = 'secret', format = 'TSV', structure = 'x UInt8';
    CREATE NAMED COLLECTION ${nc}_remote AS user = 'default', password = 'secret', table = 'one', database = 'system';
    CREATE NAMED COLLECTION ${nc}_kafka AS
        \`kafka.sasl.mechanism\` = 'OAUTHBEARER', \`kafka.sasl.oauthbearer.method\` = 'oidc',
        \`kafka.sasl.oauthbearer.client.id\` = 'client', \`kafka.sasl.oauthbearer.client.secret\` = 'secret';
    CREATE NAMED COLLECTION ${nc}_pg AS host = '127.0.0.1', port = 5432, user = 'u', password = 'secret', db = 'db';
"

while IFS= read -r query; do
    [ -n "$query" ] || continue
    if error=$(${CLICKHOUSE_CLIENT} --user "$user" --query "$query" 2>&1); then
        echo "Expected the secrets privilege to be required: $query"
        exit 1
    fi
    if [[ "$error" != *"SHOW NAMED COLLECTIONS SECRETS ON"* ]]; then
        echo "$error"
        exit 1
    fi
done <<EOF
SELECT * FROM url(${nc}_headers, url = 'http://127.0.0.1:1/')
SELECT * FROM s3(${nc}_s3, url = 'http://127.0.0.1:1/bucket/data')
SELECT * FROM url(${nc}_url_plain, headers('Host' = 'example.com'), format = 'TSV', structure = 'x UInt8')
SELECT * FROM url(${nc}_url_header_overridable, \`headers.header[1].name\` = 'Host', \`headers.header[1].value\` = 'example.com', format = 'TSV', structure = 'x UInt8')
SELECT * FROM remote(${nc}_remote, addresses_expr = '127.0.0.1:1')
SELECT * FROM remote(${nc}_remote, host = '127.0.0.1')
SELECT * FROM remote(${nc}_remote, hostname = '127.0.0.1', port = 1)
SELECT * FROM remote(${nc}_remote_overridable, port = 1)
SELECT * FROM mysql(${nc}_remote_overridable, addresses_expr = '127.0.0.1:1')
CREATE DICTIONARY dict_destination (x UInt8) PRIMARY KEY x SOURCE(HTTP(NAME ${nc}_headers URL 'http://127.0.0.1:1/' FORMAT 'TSV')) LAYOUT(FLAT()) LIFETIME(0)
CREATE DICTIONARY dict_destination (x UInt8) PRIMARY KEY x SOURCE(HTTP(NAME ${nc}_url_plain FORMAT 'TSV' headers(header(name 'Host' value 'example.com')))) LAYOUT(FLAT()) LIFETIME(0)
CREATE DICTIONARY dict_destination (dummy UInt8) PRIMARY KEY dummy SOURCE(CLICKHOUSE(NAME ${nc}_remote secure 1)) LAYOUT(FLAT()) LIFETIME(0)
CREATE DICTIONARY dict_destination (x UInt8) PRIMARY KEY x SOURCE(POSTGRESQL(NAME ${nc}_pg replica(host '127.0.0.1' port 5432 priority 1) TABLE 't')) LAYOUT(FLAT()) LIFETIME(0)
CREATE TABLE kafka_destination (payload String) ENGINE = Kafka(${nc}_kafka, \`kafka.sasl.oauthbearer.token.endpoint.url\` = 'http://127.0.0.1:1/token') SETTINGS kafka_broker_list = 'broker:9092', kafka_topic_list = 'topic', kafka_group_name = 'group', kafka_format = 'JSONEachRow'
CREATE TABLE kafka_destination (payload String) ENGINE = Kafka(${nc}_kafka, \`kafka.bootstrap_servers\` = 'broker:9092') SETTINGS kafka_topic_list = 'topic', kafka_group_name = 'group', kafka_format = 'JSONEachRow'
EOF

echo "absolute file names would replace the stored url"
${CLICKHOUSE_CLIENT} --user "$user" --multiquery --query "
    SELECT * FROM s3(${nc}_s3_url, filename = '//127.0.0.1:2/x'); -- { serverError BAD_ARGUMENTS }
    SELECT * FROM s3(${nc}_s3_url, filename = '/x'); -- { serverError BAD_ARGUMENTS }
"

echo "keys that do not choose the destination"
${CLICKHOUSE_CLIENT} --user "$user" --query "SELECT * FROM url(${nc}_url, format = 'TSV', structure = 'x UInt8')"

echo "a destination explicitly marked OVERRIDABLE"
${CLICKHOUSE_CLIENT} --user "$user" --query "SELECT * FROM url(${nc}_url_overridable, url = 'http://127.0.0.1:${CLICKHOUSE_PORT_HTTP}/?query=SELECT+2', format = 'TSV', structure = 'x UInt8')"
# The collection connects as `default`: the local shard is read in-process, because over TCP the server would connect
# to itself as `default` on behalf of the user, which is refused.
${CLICKHOUSE_CLIENT} --user "$user" --prefer_localhost_replica 1 --query "SELECT * FROM remote(${nc}_remote_overridable, host = 'localhost')"
${CLICKHOUSE_CLIENT} --user "$user" --query "SELECT * FROM url(${nc}_url_header_overridable, \`headers.header.value\` = 'text/csv', format = 'TSV', structure = 'x UInt8')"
