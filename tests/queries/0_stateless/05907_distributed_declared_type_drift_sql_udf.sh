#!/usr/bin/env bash
# Tags: shard

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The body of a SQL UDF in `additional_table_filters` reads the columns of a `Distributed` table in its declared types (05907).
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE t_udf (n UInt8) ENGINE = MergeTree ORDER BY tuple();
    INSERT INTO t_udf VALUES (1), (2);
    CREATE TABLE d_udf (n UInt16) ENGINE = Distributed(test_shard_localhost, currentDatabase(), t_udf);
    CREATE FUNCTION ${CLICKHOUSE_DATABASE}_wide AS () -> bitNot(n) > 65533;
    SELECT arraySort(groupArray(n)) FROM d_udf SETTINGS additional_table_filters = {'d_udf': '${CLICKHOUSE_DATABASE}_wide()'};
    SELECT arraySort(groupArray(n)) FROM d_udf SETTINGS additional_table_filters = {'d_udf': 'NOT ${CLICKHOUSE_DATABASE}_wide()'}, prefer_localhost_replica = 0;
    DROP FUNCTION ${CLICKHOUSE_DATABASE}_wide;
    DROP TABLE d_udf;
    DROP TABLE t_udf;
"
