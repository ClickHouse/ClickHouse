-- Tags: no-fasttest
-- Tag no-fasttest: uses the S3 mock server on localhost:11111

INSERT INTO FUNCTION file(currentDatabase() || '/k=abc/f.jsonl', LineAsString, 's String') SETTINGS engine_file_truncate_on_insert = 1 VALUES ('{"c0":1}'), ('{"c0":2,"d":"x"}');
INSERT INTO FUNCTION file(currentDatabase() || '/k=abc/f.csv', LineAsString, 's String') SETTINGS engine_file_truncate_on_insert = 1 VALUES ('1,'), ('2,x');
INSERT INTO FUNCTION file(currentDatabase() || '/k=abc/full.jsonl', LineAsString, 's String') SETTINGS engine_file_truncate_on_insert = 1 VALUES ('{"c0":1,"d":"x"}');
INSERT INTO FUNCTION file(currentDatabase() || '/k=abc/full.csv', LineAsString, 's String') SETTINGS engine_file_truncate_on_insert = 1 VALUES ('1,x');
INSERT INTO FUNCTION file(currentDatabase() || '/nokey/full.jsonl', LineAsString, 's String') SETTINGS engine_file_truncate_on_insert = 1 VALUES ('{"c0":2,"d":"y"}');
INSERT INTO FUNCTION file(currentDatabase() || '/k=abc/q=bad/f.csv', LineAsString, 's String') SETTINGS engine_file_truncate_on_insert = 1 VALUES ('1,');
INSERT INTO FUNCTION file(currentDatabase() || '/k=abc/dotted.csv', LineAsString, 's String') SETTINGS engine_file_truncate_on_insert = 1 VALUES ('1,ok,');
INSERT INTO FUNCTION file(currentDatabase() || '/k=abc/dotted2.csv', LineAsString, 's String') SETTINGS engine_file_truncate_on_insert = 1 VALUES ('1,ok,,zz');
INSERT INTO FUNCTION file(currentDatabase() || '/k=abc/null.jsonl', LineAsString, 's String') SETTINGS engine_file_truncate_on_insert = 1 VALUES ('{"c0":1,"k.null":"file","d1":"x"}');
INSERT INTO FUNCTION file(currentDatabase() || '/k=abc/null2.jsonl', LineAsString, 's String') SETTINGS engine_file_truncate_on_insert = 1 VALUES ('{"c0":1,"d2":"provided"}');
INSERT INTO FUNCTION file(currentDatabase() || '/k=abc/f.parquet', Parquet, 'c0 Int32') SETTINGS engine_file_truncate_on_insert = 1 VALUES (1), (2);
-- Not async: an async insert flush evaluates `currentDatabase()` in the table function arguments without the session database.
INSERT INTO FUNCTION s3(s3_conn, filename = currentDatabase() || '/k=abc/f.jsonl', format = LineAsString, structure = 's String') SETTINGS async_insert = 0, s3_truncate_on_insert = 1 VALUES ('{"c0":1}'), ('{"c0":2,"d":"x"}');

SET use_hive_partitioning = 1;

SELECT * FROM file(currentDatabase() || '/k=abc/f.jsonl', JSONEachRow, 'c0 Int32, k String, d String DEFAULT k') ORDER BY c0;
SELECT d FROM file(currentDatabase() || '/k=abc/f.jsonl', JSONEachRow, 'c0 Int32, k String, d String DEFAULT k') ORDER BY d;
SELECT * FROM file(currentDatabase() || '/k=abc/f.jsonl', JSONEachRow, 'c0 Int32, k String, e String DEFAULT k, d String DEFAULT concat(e, \'!\')') ORDER BY c0;
SELECT * FROM file(currentDatabase() || '/k=abc/f.jsonl', JSONEachRow, 'c0 Int32, k Nullable(String), d String DEFAULT toString(k.null)') ORDER BY c0;
SELECT * FROM file(currentDatabase() || '/k=abc/f.csv', CSV, 'c0 Int32, k String DEFAULT \'none\', d String DEFAULT k') ORDER BY c0;
SELECT * FROM s3(s3_conn, filename = currentDatabase() || '/k=abc/f.jsonl', format = JSONEachRow, structure = 'c0 Int32, k String, d String DEFAULT k') ORDER BY c0;
SELECT * FROM url('http://localhost:11111/test/' || currentDatabase() || '/k=abc/f.jsonl', JSONEachRow, 'c0 Int32, k String, d String DEFAULT k') ORDER BY c0;
-- The top-K filter of `ORDER BY ... LIMIT` over Parquet checks the defaults when the query is planned.
SELECT c0, d FROM file(currentDatabase() || '/k=abc/f.parquet', Parquet, 'c0 Int32, k String, d String DEFAULT k') ORDER BY c0 LIMIT 1 SETTINGS use_top_k_dynamic_filtering = 1;

-- `abc` does not fit `UInt32` and `nokey/` has no `k`: an error only when a row needs a default that reads `k` and the query reads it.
SELECT d FROM file(currentDatabase() || '/k=abc/full.jsonl', JSONEachRow, 'c0 Int32, k UInt32, d String DEFAULT toString(k)');
SELECT c0 FROM file(currentDatabase() || '/k=abc/full.csv', CSV, 'c0 Int32, k UInt32, d String DEFAULT toString(k)');
SELECT count() FROM file(currentDatabase() || '/k=abc/full.csv', CSV, 'c0 Int32, k UInt32, d String DEFAULT toString(k)');
SELECT c0 FROM file(currentDatabase() || '/k=abc/f.csv', CSV, 'c0 Int32, k UInt32, d String DEFAULT toString(k)') ORDER BY c0;
SELECT count() FROM file(currentDatabase() || '/k=abc/f.csv', CSV, 'c0 Int32, k UInt32, d String DEFAULT toString(k)') SETTINGS optimize_count_from_files = 0;
SELECT d, e FROM file(currentDatabase() || '/k=abc/full.jsonl', JSONEachRow, 'c0 Int32, k UInt32, d String DEFAULT toString(k), e UInt8 DEFAULT 1');
SELECT d, e FROM file(currentDatabase() || '/{k=abc,nokey}/full.jsonl', JSONEachRow, 'c0 Int32, k String, d String DEFAULT k, e UInt8 DEFAULT 1') ORDER BY d;
SELECT d FROM file(currentDatabase() || '/k=abc/f.jsonl', JSONEachRow, 'c0 Int32, k UInt32, d String DEFAULT toString(k)'); -- { serverError TYPE_MISMATCH }

-- The path supplies `k`, so its own `DEFAULT` is not evaluated and `q` is not read.
SELECT d FROM file(currentDatabase() || '/k=abc/q=bad/f.csv', CSV, 'c0 Int32, k String DEFAULT toString(q), q UInt32, d String DEFAULT k');

-- `k.value` and `k.null` are columns of their own, not subcolumns of `k`.
SELECT d FROM file(currentDatabase() || '/k=abc/dotted.csv', CSV, 'c0 Int32, k UInt32, `k.value` String, d String DEFAULT `k.value`');
SELECT d1, d2 FROM file(currentDatabase() || '/k=abc/dotted2.csv', CSV, 'c0 Int32, k UInt32, `k.value` String, d1 String DEFAULT `k.value`, d2 String DEFAULT toString(k)');
SELECT d1, d2 FROM file(currentDatabase() || '/k=abc/null.jsonl', JSONEachRow, 'c0 Int32, k Nullable(String), `k.null` String, d1 String DEFAULT k, d2 String DEFAULT `k.null`');
SELECT d1, d2 FROM file(currentDatabase() || '/k=abc/null2.jsonl', JSONEachRow, 'c0 Int32, k Nullable(String), `k.null` String, d1 String DEFAULT k, d2 String DEFAULT `k.null`');
