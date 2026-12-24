-- Tags: no-parallel-replicas

SET enable_streaming_queries = 1;
SET enable_analyzer = 1;

DROP USER IF EXISTS {CLICKHOUSE_DATABASE:Identifier};
CREATE USER {CLICKHOUSE_DATABASE:Identifier};

CREATE TABLE t_streaming_watermark_grants (id UInt8, ts DateTime64(3), lag UInt8)
ENGINE = MergeTree ORDER BY tuple()
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;

INSERT INTO t_streaming_watermark_grants VALUES (1, '2020-01-01 00:00:10.000', 5);

GRANT SELECT(id) ON t_streaming_watermark_grants TO {CLICKHOUSE_DATABASE:Identifier};

-- The time of a row is the value of its WATERMARK FOR column, so the query needs SELECT on that column.
EXECUTE AS {CLICKHOUSE_DATABASE:Identifier} SELECT id, timeAttribute() FROM t_streaming_watermark_grants STREAM BOUNDED WATERMARK FOR ts AS ts; -- { serverError ACCESS_DENIED }

-- It needs SELECT on the columns of the WATERMARK expression too.
GRANT SELECT(ts) ON t_streaming_watermark_grants TO {CLICKHOUSE_DATABASE:Identifier};
EXECUTE AS {CLICKHOUSE_DATABASE:Identifier} SELECT id FROM t_streaming_watermark_grants STREAM BOUNDED WATERMARK FOR ts AS ts - toIntervalSecond(lag); -- { serverError ACCESS_DENIED }

EXECUTE AS {CLICKHOUSE_DATABASE:Identifier} SELECT id, timeAttribute() FROM t_streaming_watermark_grants STREAM BOUNDED WATERMARK FOR ts AS ts;

DROP USER {CLICKHOUSE_DATABASE:Identifier};
