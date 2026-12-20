#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -e

# A SQL function has a server-wide name. Concurrent runs must not share it.
predicate="ttl_in_${CLICKHOUSE_TEST_UNIQUE_NAME}"
trap '${CLICKHOUSE_CLIENT} --query "DROP FUNCTION IF EXISTS $predicate"' EXIT

${CLICKHOUSE_CLIENT} --multiquery --query "
    CREATE TABLE ttl_src (v UInt64) ENGINE = MergeTree ORDER BY v;
    INSERT INTO ttl_src VALUES (100);

    CREATE FUNCTION $predicate AS (x, tbl) -> x IN tbl;
    CREATE TABLE ttl_udf (d DateTime, v UInt64) ENGINE = MergeTree ORDER BY d
        TTL d + INTERVAL 1 SECOND DELETE WHERE $predicate(v, ttl_src);

    CREATE TEMPORARY TABLE ttl_src (v UInt64);
    INSERT INTO ttl_src VALUES (101);
    CREATE TABLE ttl_shadow (d DateTime, v UInt64) ENGINE = MergeTree ORDER BY d
        TTL d + INTERVAL 1 SECOND DELETE WHERE v IN ttl_src;
    DROP TEMPORARY TABLE ttl_src;

    INSERT INTO ttl_udf SELECT now() - INTERVAL 1 HOUR, number + 100 FROM numbers(2);
    INSERT INTO ttl_shadow SELECT now() - INTERVAL 1 HOUR, number + 100 FROM numbers(2);
    OPTIMIZE TABLE ttl_udf FINAL;
    OPTIMIZE TABLE ttl_shadow FINAL;
    SELECT v FROM ttl_udf;
    SELECT v FROM ttl_shadow;

    DROP TABLE ttl_shadow;
    DROP TABLE ttl_udf;
    DROP TABLE ttl_src;
"
