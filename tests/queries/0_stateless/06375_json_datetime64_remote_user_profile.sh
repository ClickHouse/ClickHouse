#!/usr/bin/env bash
# Tags: shard

# A distributed query with a pre-epoch or post-2286 typed `DateTime64` `JSON` constant must
# succeed even when the remote user's profile sets a different `date_time_input_format` than
# the initiator's unchanged default, for both query-text transport (`serialize_query_plan = 0`)
# and serialized table-function plan transport (`serialize_query_plan = 1`).

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

db=${CLICKHOUSE_DATABASE}
user_basic="user06375_basic_${db}"
user_basic_ro="user06375_basic_ro_${db}"

cleanup()
{
    ${CLICKHOUSE_CLIENT} --query "DROP USER IF EXISTS ${user_basic}, ${user_basic_ro}" >/dev/null 2>&1 || true
}
trap cleanup EXIT

${CLICKHOUSE_CLIENT} <<EOSQL
DROP USER IF EXISTS ${user_basic}, ${user_basic_ro};
CREATE USER ${user_basic} SETTINGS date_time_input_format = 'basic';
GRANT SELECT ON system.one TO ${user_basic};
CREATE USER ${user_basic_ro} SETTINGS date_time_input_format = 'basic' READONLY;
GRANT SELECT ON system.one TO ${user_basic_ro};
EOSQL

${CLICKHOUSE_CLIENT} -n <<EOSQL
SET enable_analyzer = 1;
SET date_time_input_format = DEFAULT;

SELECT 'query-text, explicit UTC, pre-epoch, remote user basic';
SELECT toUnixTimestamp64Milli(json.a)
FROM
(
    SELECT materialize(CAST(
        '{"a":"1969-12-31 23:59:58.000"}',
        'JSON(a DateTime64(3, \'UTC\'))')) AS json
    FROM remote('127.0.0.1', system.one, '${user_basic}', '')
)
ORDER BY 1
SETTINGS prefer_localhost_replica = 0, serialize_query_plan = 0;

SELECT 'query-text, explicit UTC, pre-epoch, remote user basic READONLY';
SELECT toUnixTimestamp64Milli(json.a)
FROM
(
    SELECT materialize(CAST(
        '{"a":"1969-12-31 23:59:58.000"}',
        'JSON(a DateTime64(3, \'UTC\'))')) AS json
    FROM remote('127.0.0.1', system.one, '${user_basic_ro}', '')
)
ORDER BY 1
SETTINGS prefer_localhost_replica = 0, serialize_query_plan = 0;

SELECT 'query-text, implicit zone, pre-epoch, remote user basic';
SELECT toUnixTimestamp64Milli(json.a)
FROM
(
    SELECT materialize(CAST(
        '{"a":"1969-12-31T23:59:58.000Z"}',
        'JSON(a DateTime64(3))')) AS json
    FROM remote('127.0.0.1', system.one, '${user_basic}', '')
)
ORDER BY 1
SETTINGS prefer_localhost_replica = 0, serialize_query_plan = 0;

SELECT 'query-text, implicit zone, post-2286, remote user basic';
SELECT toUnixTimestamp64Micro(json.a)
FROM
(
    SELECT materialize(CAST(
        '{"a":"2286-11-20T17:46:40.123456Z"}',
        'JSON(a DateTime64(6))')) AS json
    FROM remote('127.0.0.1', system.one, '${user_basic}', '')
)
ORDER BY 1
SETTINGS prefer_localhost_replica = 0, serialize_query_plan = 0;

SELECT 'query-text, nested scope basic inside outer default, implicit zone, remote user basic';
SELECT toUnixTimestamp64Milli(outer_json.a), toUnixTimestamp64Milli(inner_json.a)
FROM
(
    SELECT materialize(CAST(
        '{"a":"1969-12-31T23:59:58.000Z"}',
        'JSON(a DateTime64(3))')) AS outer_json
    FROM remote('127.0.0.1', system.one, '${user_basic}', '')
) AS l
CROSS JOIN
(
    SELECT materialize(CAST(
        '{"a":"-2.000"}',
        'JSON(a DateTime64(3))')) AS inner_json
    FROM system.one
    SETTINGS date_time_input_format = 'basic'
) AS r
ORDER BY 1, 2
SETTINGS prefer_localhost_replica = 0, serialize_query_plan = 0;

SELECT 'serialize_query_plan, explicit UTC values, remote user basic';
SELECT toUnixTimestamp64Milli(j.a)
FROM remote('127.0.0.1', system.one, '${user_basic}', '') AS r
CROSS JOIN
(
    SELECT j
    FROM values(
        'j JSON(a DateTime64(3, \'UTC\'))',
        CAST('{"a":"1969-12-31 23:59:58.000"}', 'JSON(a DateTime64(3, \'UTC\'))'))
) AS s
ORDER BY 1
SETTINGS prefer_localhost_replica = 0, serialize_query_plan = 1;

SELECT 'serialize_query_plan, implicit zone values, remote user basic';
SELECT toUnixTimestamp64Milli(j.a)
FROM remote('127.0.0.1', system.one, '${user_basic}', '') AS r
CROSS JOIN
(
    SELECT j
    FROM values(
        'j JSON(a DateTime64(3))',
        CAST('{"a":"1969-12-31T23:59:58.000Z"}', 'JSON(a DateTime64(3))'))
) AS s
ORDER BY 1
SETTINGS prefer_localhost_replica = 0, serialize_query_plan = 1;

SELECT 'serialize_query_plan, implicit zone values with inner basic override, remote user basic';
SELECT toUnixTimestamp64Milli(j.a)
FROM remote('127.0.0.1', system.one, '${user_basic}', '') AS r
CROSS JOIN
(
    SELECT j
    FROM values(
        'j JSON(a DateTime64(3))',
        CAST('{"a":"-2.000"}', 'JSON(a DateTime64(3))'))
    SETTINGS date_time_input_format = 'basic'
) AS s
ORDER BY 1
SETTINGS prefer_localhost_replica = 0, serialize_query_plan = 1;
EOSQL
