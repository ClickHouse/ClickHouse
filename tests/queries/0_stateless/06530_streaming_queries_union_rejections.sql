SET enable_streaming_queries = 1;
SET enable_analyzer = 1;

CREATE TABLE t_streaming_union_rejections (x UInt64)
ENGINE = MergeTree ORDER BY x
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;

-- INTERSECT and EXCEPT need all rows of both sides, so a side cannot be an unbounded stream.
SELECT x FROM t_streaming_union_rejections STREAM INTERSECT SELECT x FROM t_streaming_union_rejections; -- { serverError ILLEGAL_STREAM }
SELECT x FROM t_streaming_union_rejections STREAM EXCEPT SELECT x FROM t_streaming_union_rejections; -- { serverError ILLEGAL_STREAM }

-- The result of a union over an unbounded stream cannot be cached, also when the stream itself is read without the cache.
SELECT x FROM t_streaming_union_rejections STREAM SETTINGS use_query_cache = 0 UNION ALL SELECT x FROM t_streaming_union_rejections SETTINGS use_query_cache = 1; -- { serverError ILLEGAL_STREAM }

DROP TABLE t_streaming_union_rejections;
