#!/usr/bin/env bash
# Tags: no-parallel-replicas

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# SQL UDFs are global, so their names carry the database name.
f_scalar="f_watermark_scalar_${CLICKHOUSE_DATABASE}"
f_scalar_not_null="f_watermark_scalar_not_null_${CLICKHOUSE_DATABASE}"
f_in="f_watermark_in_${CLICKHOUSE_DATABASE}"
f_array_join="f_watermark_array_join_${CLICKHOUSE_DATABASE}"

$CLICKHOUSE_CLIENT --enable_streaming_queries 1 --multiquery --query "
CREATE TABLE t (ts DateTime, x UInt64) ENGINE = MergeTree ORDER BY ts
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
INSERT INTO t VALUES ('2025-01-01 00:00:10', 1), ('2025-01-01 00:00:20', 2);
CREATE FUNCTION ${f_scalar} AS (d) -> d - toIntervalSecond((SELECT 5));
CREATE FUNCTION ${f_scalar_not_null} AS (d) -> d - toIntervalSecond(assumeNotNull((SELECT 5)));
CREATE FUNCTION ${f_in} AS (d) -> if(d IN (SELECT ts FROM t), d, d);
CREATE FUNCTION ${f_array_join} AS (d) -> if(arrayJoin([1, 2]) > 0, d, d);

-- A subquery or a table (#139418)
SELECT x FROM t STREAM BOUNDED WATERMARK FOR ts AS (SELECT ts); -- { serverError ILLEGAL_STREAM }
SELECT x FROM t STREAM BOUNDED WATERMARK FOR ts AS if(ts IN (SELECT ts FROM t), ts, ts); -- { serverError ILLEGAL_STREAM }
SELECT x FROM t STREAM BOUNDED WATERMARK FOR ts AS (SELECT ts UNION ALL SELECT ts); -- { serverError ILLEGAL_STREAM }
SELECT x FROM t STREAM BOUNDED WATERMARK FOR ts AS ts - toIntervalSecond((SELECT 5)); -- { serverError ILLEGAL_STREAM }
SELECT x FROM t STREAM BOUNDED WATERMARK FOR ts AS ts - toIntervalSecond(assumeNotNull((SELECT 5))); -- { serverError ILLEGAL_STREAM }
SELECT x FROM t STREAM BOUNDED WATERMARK FOR ts AS ${f_scalar}(ts); -- { serverError ILLEGAL_STREAM }
SELECT x FROM t STREAM BOUNDED WATERMARK FOR ts AS ${f_scalar_not_null}(ts); -- { serverError ILLEGAL_STREAM }
SELECT x FROM t STREAM BOUNDED WATERMARK FOR ts AS ${f_in}(ts); -- { serverError ILLEGAL_STREAM }
SELECT x FROM t STREAM BOUNDED WATERMARK FOR ts AS if((ts, x) IN t, ts, ts); -- { serverError ILLEGAL_STREAM }

-- An aggregate or a window function, or arrayJoin (#139419)
SELECT x FROM t STREAM BOUNDED WATERMARK FOR ts AS max(ts); -- { serverError ILLEGAL_STREAM }
SELECT x FROM t STREAM BOUNDED WATERMARK FOR ts AS max(ts) OVER (); -- { serverError ILLEGAL_STREAM }
SELECT x FROM t STREAM BOUNDED WATERMARK FOR ts AS arrayJoin([ts, ts]); -- { serverError ILLEGAL_STREAM }
SELECT x FROM t STREAM BOUNDED WATERMARK FOR ts AS unnest([ts, ts]); -- { serverError ILLEGAL_STREAM }
SELECT x FROM t STREAM BOUNDED WATERMARK FOR ts AS ${f_array_join}(ts); -- { serverError ILLEGAL_STREAM }
SELECT x FROM t STREAM BOUNDED WATERMARK FOR ts AS arrayElement(arrayMap(arrayJoin, [[ts, ts]]), 1); -- { serverError ILLEGAL_STREAM }
SELECT x FROM t STREAM BOUNDED WATERMARK FOR ts AS arrayElement(arrayMap(${f_array_join}, [ts]), 1); -- { serverError ILLEGAL_STREAM }

-- A row-level expression is still accepted, also when a lambda shadows the name arrayJoin
SELECT x FROM t STREAM BOUNDED WATERMARK FOR ts AS ts - INTERVAL 5 SECOND ORDER BY x;
SELECT x FROM t STREAM BOUNDED WATERMARK FOR ts AS arrayElement(arrayMap((v -> v) AS arrayJoin, [ts]), 1) + toIntervalSecond(arrayJoin(0)) ORDER BY x;

DROP FUNCTION ${f_scalar};
DROP FUNCTION ${f_scalar_not_null};
DROP FUNCTION ${f_in};
DROP FUNCTION ${f_array_join};
"
