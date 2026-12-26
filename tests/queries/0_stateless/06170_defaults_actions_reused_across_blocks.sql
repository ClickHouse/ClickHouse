-- The defaults are built once for the blocks that omit the same columns, except those with a stateful function.

SELECT count(), uniqExact(ts) FROM format(JSONEachRow, 'id UInt64, ts DateTime64(9) DEFAULT now64(9)', '
{"id":1}
{"id":2}
{"id":3}
{"id":4}
{"id":5}
{"id":6}
') SETTINGS max_block_size = 2, input_format_parallel_parsing = 0;

SELECT count(), max(r) FROM format(JSONEachRow, 'id UInt64, r UInt64 DEFAULT rowNumberInAllBlocks()', '
{"id":1}
{"id":2}
{"id":3}
{"id":4}
{"id":5}
{"id":6}
') SETTINGS max_block_size = 2, input_format_parallel_parsing = 0;

SELECT id, a, b, d, k FROM format(JSONEachRow, 'id UInt64, a UInt64 DEFAULT id * 2, b String DEFAULT toString(a), tup Tuple(x UInt64, y String) DEFAULT (id, \'y\'), d UInt64 DEFAULT tup.x + 1, k UInt64 DEFAULT 7', '
{"id":1}
{"id":2}
{"id":3,"a":30}
{"id":4,"a":40}
{"id":5,"tup":{"x":50,"y":"z"}}
{"id":6,"tup":{"x":60,"y":"z"}}
{"id":7}
{"id":8}
{"id":9}
{"id":10}
') SETTINGS max_block_size = 2, input_format_parallel_parsing = 0;
