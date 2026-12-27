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
user_be_ro="user06375_be_ro_${db}"

cleanup()
{
    ${CLICKHOUSE_CLIENT} --query "DROP USER IF EXISTS ${user_basic}, ${user_basic_ro}, ${user_be_ro}" >/dev/null 2>&1 || true
}
trap cleanup EXIT

${CLICKHOUSE_CLIENT} <<EOSQL
DROP USER IF EXISTS ${user_basic}, ${user_basic_ro}, ${user_be_ro};
CREATE USER ${user_basic} SETTINGS date_time_input_format = 'basic';
GRANT SELECT ON system.one TO ${user_basic};
GRANT SELECT ON system.numbers TO ${user_basic};
CREATE USER ${user_basic_ro} SETTINGS date_time_input_format = 'basic' READONLY;
GRANT SELECT ON system.one TO ${user_basic_ro};
GRANT SELECT ON system.numbers TO ${user_basic_ro};
CREATE USER ${user_be_ro} SETTINGS date_time_input_format = 'best_effort' READONLY;
GRANT SELECT ON system.one TO ${user_be_ro};
GRANT SELECT ON system.numbers TO ${user_be_ro};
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

SELECT 'query-text, implicit zone, pre-epoch, remote user basic READONLY';
SELECT toUnixTimestamp64Milli(json.a)
FROM
(
    SELECT materialize(CAST(
        '{"a":"1969-12-31T23:59:58.000Z"}',
        'JSON(a DateTime64(3))')) AS json
    FROM remote('127.0.0.1', system.one, '${user_basic_ro}', '')
)
ORDER BY 1
SETTINGS prefer_localhost_replica = 0, serialize_query_plan = 0;

SELECT 'query-text, implicit zone, post-2286 high-precision, remote user basic READONLY';
SELECT toUnixTimestamp64Micro(json.a)
FROM
(
    SELECT materialize(CAST(
        '{"a":"2286-11-20T17:46:40.123456Z"}',
        'JSON(a DateTime64(6))')) AS json
    FROM remote('127.0.0.1', system.one, '${user_basic_ro}', '')
)
ORDER BY 1
SETTINGS prefer_localhost_replica = 0, serialize_query_plan = 0;

SELECT 'query-text, implicit zone, pre-epoch 1900 high-precision, remote user basic READONLY';
SELECT toUnixTimestamp64Nano(json.a)
FROM
(
    SELECT materialize(CAST(
        '{"a":"1900-01-01T00:00:00.123456789Z"}',
        'JSON(a DateTime64(9))')) AS json
    FROM remote('127.0.0.1', system.one, '${user_basic_ro}', '')
)
ORDER BY 1
SETTINGS prefer_localhost_replica = 0, serialize_query_plan = 0;

SELECT 'query-text, implicit zone, post-2286 high-precision, unoptimized JSON conversion and non-UTC timezone, remote user basic READONLY';
SELECT toUnixTimestamp64Micro(json.a)
FROM
(
    SELECT materialize(CAST(
        '{"a":"2286-11-20T17:46:40.123456Z"}',
        'JSON(a DateTime64(6))')) AS json
    FROM remote('127.0.0.1', system.one, '${user_basic_ro}', '')
)
ORDER BY 1
SETTINGS prefer_localhost_replica = 0, serialize_query_plan = 0, json_use_optimized_type_conversion = 0, session_timezone = 'America/New_York';

SELECT 'query-text, nested Tuple DateTime64(6), remote user basic READONLY';
SELECT toUnixTimestamp64Micro(json.a.1)
FROM
(
    SELECT materialize(CAST(
        '{"a":["2286-11-20T17:46:40.123456Z"]}',
        'JSON(a Tuple(DateTime64(6)))')) AS json
    FROM remote('127.0.0.1', system.one, '${user_basic_ro}', '')
)
ORDER BY 1
SETTINGS prefer_localhost_replica = 0, serialize_query_plan = 0, session_timezone = 'America/New_York';

SELECT 'query-text, DST overlap America/New_York, remote user basic READONLY';
SELECT toUnixTimestamp64Nano(j1.a), toUnixTimestamp64Nano(j2.a)
FROM
(
    SELECT
        materialize(CAST(
            '{"a":"1969-10-26T05:30:00.123456789Z"}',
            'JSON(a DateTime64(9, \'America/New_York\'))')) AS j1,
        materialize(CAST(
            '{"a":"1969-10-26T06:30:00.123456789Z"}',
            'JSON(a DateTime64(9, \'America/New_York\'))')) AS j2
    FROM remote('127.0.0.1', system.one, '${user_basic_ro}', '')
)
ORDER BY 1, 2
SETTINGS prefer_localhost_replica = 0, serialize_query_plan = 0;

SELECT 'pushed-down IN subquery, implicit zone pre-epoch, remote user basic';
SELECT number
FROM view(
    SELECT number
    FROM remote('127.0.0.1', numbers(3), '${user_basic}', ''))
WHERE number IN
(
    SELECT toUnixTimestamp64Milli(materialize(CAST(
        '{"a":"1969-12-31T23:59:58.000Z"}',
        'JSON(a DateTime64(3))')).a) + 2001
)
SETTINGS allow_push_predicate_ast_for_distributed_subqueries = 1,
         prefer_localhost_replica = 0, serialize_query_plan = 0;

SELECT 'pushed-down IN subquery, implicit zone pre-epoch, remote user basic READONLY';
SELECT number
FROM view(
    SELECT number
    FROM remote('127.0.0.1', numbers(3), '${user_basic_ro}', ''))
WHERE number IN
(
    SELECT toUnixTimestamp64Milli(materialize(CAST(
        '{"a":"1969-12-31T23:59:58.000Z"}',
        'JSON(a DateTime64(3))')).a) + 2001
)
SETTINGS allow_push_predicate_ast_for_distributed_subqueries = 1,
         prefer_localhost_replica = 0, serialize_query_plan = 0;

SELECT 'pushed-down IN subquery, implicit zone post-2286 high-precision, remote user basic READONLY';
SELECT number
FROM view(
    SELECT number
    FROM remote('127.0.0.1', numbers(3), '${user_basic_ro}', ''))
WHERE number IN
(
    SELECT toUnixTimestamp64Micro(materialize(CAST(
        '{"a":"2286-11-20T17:46:40.123456Z"}',
        'JSON(a DateTime64(6))')).a) - 10000000000123455
)
SETTINGS allow_push_predicate_ast_for_distributed_subqueries = 1,
         prefer_localhost_replica = 0, serialize_query_plan = 0;

SELECT 'serialize_query_plan, implicit zone post-2286 high-precision values, remote user basic READONLY';
SELECT toUnixTimestamp64Micro(j.a)
FROM remote('127.0.0.1', system.one, '${user_basic_ro}', '') AS r
CROSS JOIN
(
    SELECT j
    FROM values(
        'j JSON(a DateTime64(6))',
        CAST('{"a":"2286-11-20T17:46:40.123456Z"}', 'JSON(a DateTime64(6))'))
) AS s
ORDER BY 1
SETTINGS prefer_localhost_replica = 0, serialize_query_plan = 1;

SELECT 'reverse direction: initiator basic, remote user best_effort READONLY';
SELECT toUnixTimestamp64Milli(j1.a), toUnixTimestamp64Micro(j2.a)
FROM
(
    SELECT
        materialize(CAST('{"a":"-2.000"}', 'JSON(a DateTime64(3))')) AS j1,
        materialize(CAST('{"a":"10000000000.123456"}', 'JSON(a DateTime64(6))')) AS j2
    FROM remote('127.0.0.1', system.one, '${user_be_ro}', '')
)
ORDER BY 1, 2
SETTINGS date_time_input_format = 'basic', prefer_localhost_replica = 0, serialize_query_plan = 0;
EOSQL
