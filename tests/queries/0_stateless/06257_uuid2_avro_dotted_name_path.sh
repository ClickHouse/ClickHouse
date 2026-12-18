#!/usr/bin/env bash
# Tags: no-fasttest
# The `UUID2` paths in the metadata of an Avro file escape the dots in the names, so a column named `t.u` and
# the field `u` of a column `t` keep their own UUID types on a round trip with schema inference.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

$CLICKHOUSE_LOCAL -q "
    SELECT
        '00112233-4455-6677-8899-aabbccddeeff'::UUID2 AS \`t.u\`,
        tuple(x)::Tuple(u UUID) AS t
    FROM (SELECT arrayJoin(['00000000-0000-0001-0000-000000000000', '00000000-0000-0000-0000-000000000001'])::UUID AS x)
    FORMAT Avro" | $CLICKHOUSE_LOCAL --input-format Avro --table t -q "
    DESCRIBE TABLE t SETTINGS describe_compact_output = 1;
    SELECT tupleElement(t, 'u') FROM t ORDER BY t LIMIT 1"

$CLICKHOUSE_LOCAL -q "
    SELECT
        '00112233-4455-6677-8899-aabbccddeeff'::UUID AS \`t.u\`,
        tuple(x)::Tuple(u UUID2) AS t
    FROM (SELECT arrayJoin(['00000000-0000-0001-0000-000000000000', '00000000-0000-0000-0000-000000000001'])::UUID2 AS x)
    FORMAT Avro" | $CLICKHOUSE_LOCAL --input-format Avro --table t -q "
    DESCRIBE TABLE t SETTINGS describe_compact_output = 1;
    SELECT tupleElement(t, 'u') FROM t ORDER BY t LIMIT 1"
