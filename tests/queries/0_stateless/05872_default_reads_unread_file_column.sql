-- Tags: no-fasttest
-- Tag no-fasttest: Parquet and the S3 mock server on localhost:11111

INSERT INTO FUNCTION file(currentDatabase() || '/external.jsonl', JSONEachRow, 'external UInt32') SETTINGS engine_file_truncate_on_insert = 1 VALUES (1);
INSERT INTO FUNCTION file(currentDatabase() || '/external.parquet', Parquet, 'external UInt32, t Tuple(x UInt32)') SETTINGS engine_file_truncate_on_insert = 1 VALUES (1, tuple(3));
INSERT INTO FUNCTION file(currentDatabase() || '/external.csv', LineAsString, 's String') SETTINGS engine_file_truncate_on_insert = 1 VALUES ('1,');
-- Not async: an async insert flush evaluates `currentDatabase()` in the table function arguments without the session database.
INSERT INTO FUNCTION s3(s3_conn, filename = currentDatabase() || '/external.jsonl', format = JSONEachRow, structure = 'external UInt32') SETTINGS async_insert = 0, s3_truncate_on_insert = 1 VALUES (1);

-- The query does not read the columns that the default of `next` uses.
SELECT next FROM file(currentDatabase() || '/external.jsonl', JSONEachRow, 'id UInt32 DEFAULT 5, next UInt32 DEFAULT id + 1');
SELECT next FROM file(currentDatabase() || '/external.jsonl', JSONEachRow, 'external UInt32, next UInt32 DEFAULT external + 1');
SELECT b FROM file(currentDatabase() || '/external.jsonl', JSONEachRow, 'a UInt32 DEFAULT external + 1, b UInt32 DEFAULT a + 1, external UInt32');
SELECT next FROM file(currentDatabase() || '/external.jsonl', JSONEachRow, 'external UInt32, t Tuple(x UInt32) DEFAULT tuple(external + 2), next UInt32 DEFAULT t.x + 1');
-- The file has `external`, so the default of its input `id` is not evaluated, also for CSV, which reads every column.
SELECT external FROM file(currentDatabase() || '/external.jsonl', JSONEachRow, 'external UInt32 DEFAULT id, id UInt32 DEFAULT toUInt32(materialize(\'bad\'))');
SELECT external FROM file(currentDatabase() || '/external.csv', CSV, 'external UInt32, id UInt32 DEFAULT toUInt32(materialize(\'bad\'))');
SELECT next FROM url('http://localhost:11111/test/' || currentDatabase() || '/external.jsonl', JSONEachRow, 'id UInt32 DEFAULT 5, next UInt32 DEFAULT id + 1');
SELECT next FROM s3(s3_conn, filename = currentDatabase() || '/external.jsonl', format = JSONEachRow, structure = 'id UInt32 DEFAULT 5, next UInt32 DEFAULT id + 1');

-- A name that an alias in the default stands for is not an input: `x` is not read, so its value does not have to parse.
INSERT INTO FUNCTION file(currentDatabase() || '/alias.jsonl', LineAsString, 's String') SETTINGS engine_file_truncate_on_insert = 1 VALUES ('{"x":"bad"}'), ('{"x":7}');
SELECT d FROM file(currentDatabase() || '/alias.jsonl', JSONEachRow, 'x UInt32, d UInt32 DEFAULT (1 AS x) + x') SETTINGS input_format_allow_errors_num = 1;
SELECT d FROM file(currentDatabase() || '/alias.jsonl', JSONEachRow, 'x UInt32, d UInt32 DEFAULT arraySum(arrayMap(v -> (v AS x, x).2, [1]))') SETTINGS input_format_allow_errors_num = 1;
SELECT d FROM file(currentDatabase() || '/alias.jsonl', JSONEachRow, 'x UInt32, d UInt32 DEFAULT (arraySum(arrayMap(v -> (v AS x, x).2, [1])) AS x) + x') SETTINGS input_format_allow_errors_num = 1;
-- With `prefer_column_name_to_alias` the aliases of a lambda body still stand for their names.
SELECT d FROM file(currentDatabase() || '/alias.jsonl', JSONEachRow, 'x UInt32, d UInt32 DEFAULT arraySum(arrayMap(v -> (v AS x, x).2, [1]))') SETTINGS prefer_column_name_to_alias = 1, input_format_allow_errors_num = 1;
SELECT d FROM file(currentDatabase() || '/alias.jsonl', JSONEachRow, 'x UInt32, d UInt32 DEFAULT arraySum(arrayMap(v -> (v AS x) + arraySum(arrayMap(w -> x, [1])), [1]))') SETTINGS prefer_column_name_to_alias = 1, input_format_allow_errors_num = 1;
-- The column is still an input inside the definition of its alias, outside the lambda that defines it, and with `prefer_column_name_to_alias`.
SELECT next FROM file(currentDatabase() || '/external.jsonl', JSONEachRow, 'external UInt32, next UInt32 DEFAULT (external + 1 AS external)');
SELECT next FROM file(currentDatabase() || '/external.jsonl', JSONEachRow, 'external UInt32, next UInt32 DEFAULT arrayMap(v -> (v AS external), [1])[1] + external');
SELECT next FROM file(currentDatabase() || '/external.jsonl', JSONEachRow, 'external UInt32, next UInt32 DEFAULT (10 AS external) + external') SETTINGS prefer_column_name_to_alias = 1;

-- Parquet reads tuple elements on their own.
SELECT next FROM file(currentDatabase() || '/external.parquet', Parquet, 'external UInt32, t Tuple(x UInt32), next UInt32 DEFAULT t.x + external');
SELECT next FROM file(currentDatabase() || '/external.parquet', Parquet, 'external UInt32, t Tuple(x UInt32) DEFAULT tuple(0), next UInt32 DEFAULT t.x + 1');
SELECT t.x, next FROM file(currentDatabase() || '/external.parquet', Parquet, 'external UInt32, t Tuple(x UInt32) DEFAULT tuple(0), next UInt32 DEFAULT t.x + 1');
SELECT u.x FROM file(currentDatabase() || '/external.parquet', Parquet, 'external UInt32, u Tuple(x UInt32) DEFAULT tuple(external + 5)');

-- Lazy materialization defers `m.values`, and the default reads `m.keys` on the main pass.
INSERT INTO FUNCTION file(currentDatabase() || '/map.parquet', Parquet, 'm Map(String, UInt32)') SETTINGS engine_file_truncate_on_insert = 1 VALUES ({'a':1}), ({'a':1,'b':2}), ({'a':1,'b':2,'c':3});
SELECT d, m.values FROM file(currentDatabase() || '/map.parquet', Parquet, 'm Map(String, UInt32), d UInt64 DEFAULT length(m.keys)') ORDER BY d DESC LIMIT 2 SETTINGS query_plan_optimize_lazy_materialization = 1, query_plan_optimize_lazy_materialization_for_file = 1;

-- An explicit PREWHERE reads the input of the default.
SELECT next FROM file(currentDatabase() || '/external.parquet', Parquet, 'external UInt32, next UInt32 DEFAULT external + 1') PREWHERE external = 1;

-- Without defaults for omitted fields the inputs of the defaults are not read: here `x` does not parse.
INSERT INTO FUNCTION file(currentDatabase() || '/off.jsonl', LineAsString, 's String') SETTINGS engine_file_truncate_on_insert = 1 VALUES ('{"d":7,"x":"bad"}'), ('{"x":4}');
SELECT count(), sum(d) FROM file(currentDatabase() || '/off.jsonl', JSONEachRow, 'x UInt32, d UInt32 DEFAULT x + 1') SETTINGS input_format_defaults_for_omitted_fields = 0, input_format_allow_errors_num = 1;
SELECT external FROM file(currentDatabase() || '/external.parquet', Parquet, 'external UInt32 DEFAULT zz + 1, zz UInt32') SETTINGS input_format_defaults_for_omitted_fields = 0, input_format_parquet_allow_missing_columns = 0;
INSERT INTO FUNCTION file(currentDatabase() || '/top_k.parquet', Parquet, 'k UInt64, g UInt64') SETTINGS engine_file_truncate_on_insert = 1 VALUES (1, 7), (2, 3), (3, 9);
SELECT k, g FROM file(currentDatabase() || '/top_k.parquet', Parquet, 'k UInt64, g UInt64 DEFAULT x + 1, x UInt64') ORDER BY k LIMIT 1 SETTINGS input_format_defaults_for_omitted_fields = 0, use_top_k_dynamic_filtering = 1;
-- `t.a.b` is the element `a.b`, not an element of the read `t.a`.
INSERT INTO FUNCTION file(currentDatabase() || '/dotted.parquet', Parquet, 'k UInt64, g UInt64, t Tuple(`a.b` UInt64, a Tuple(c UInt64))') SETTINGS engine_file_truncate_on_insert = 1 VALUES (1, 7, (3, (4)));
SELECT k, g, t.a FROM file(currentDatabase() || '/dotted.parquet', Parquet, 'k UInt64, g UInt64 DEFAULT t.a.b + 1, t Tuple(`a.b` UInt64, a Tuple(c UInt64))') ORDER BY k LIMIT 1 SETTINGS input_format_defaults_for_omitted_fields = 0, use_top_k_dynamic_filtering = 1;
INSERT INTO FUNCTION file(currentDatabase() || '/dotted2.parquet', Parquet, 'k UInt64, g UInt64, t Tuple(`a.b` UInt64, a Tuple(b String))') SETTINGS engine_file_truncate_on_insert = 1 VALUES (1, 7, (3, ('bad')));
SELECT k, g, t.a FROM file(currentDatabase() || '/dotted2.parquet', Parquet, 'k UInt64, g UInt64 DEFAULT t.a.b + 1, t Tuple(`a.b` UInt64, a Tuple(b String))') ORDER BY k LIMIT 1 SETTINGS input_format_defaults_for_omitted_fields = 0, use_top_k_dynamic_filtering = 1;

-- Only a virtual column is requested, so the smallest column `next` is read.
SELECT _file FROM file(currentDatabase() || '/external.jsonl', JSONEachRow, 'next UInt8 DEFAULT id + 1, id UInt32 DEFAULT 5') SETTINGS optimize_count_from_files = 0;

-- A default over a flattened `Nested` `n` reads all of its columns `n.x` and `n.y`.
SET flatten_nested = 1;
INSERT INTO FUNCTION file(currentDatabase() || '/nested.jsonl', LineAsString, 's String') SETTINGS engine_file_truncate_on_insert = 1 VALUES ('{"n.x":[10],"n.y":[20]}');
INSERT INTO FUNCTION file(currentDatabase() || '/nested.parquet', Parquet, '`n.x` Array(UInt32), `n.y` Array(UInt32)') SETTINGS engine_file_truncate_on_insert = 1 VALUES ([10], [20]);
SELECT d FROM file(currentDatabase() || '/nested.jsonl', JSONEachRow, 'n Nested(x UInt32, y UInt32), d String DEFAULT if(empty(n.y), \'\', toJSONString(n))');
SELECT d FROM file(currentDatabase() || '/nested.parquet', Parquet, 'n Nested(x UInt32, y UInt32), d String DEFAULT toJSONString(n)');
SELECT d FROM file(currentDatabase() || '/nested.jsonl', JSONEachRow, '`n.x` Array(UInt32), d String DEFAULT toJSONString(n), `n.y` Array(UInt32)');
INSERT INTO FUNCTION file(currentDatabase() || '/nested2.parquet', Parquet, 'k UInt64, `n.x` Array(UInt32), `n.y` Array(UInt32)') SETTINGS engine_file_truncate_on_insert = 1 VALUES (1, [10], [1]), (2, [20], [99]);
SELECT k, n.y, d FROM file(currentDatabase() || '/nested2.parquet', Parquet, 'k UInt64, n Nested(x UInt32, y UInt32), d String DEFAULT toJSONString(n)') ORDER BY k DESC LIMIT 1 SETTINGS query_plan_optimize_lazy_materialization = 1, query_plan_optimize_lazy_materialization_for_file = 1, query_plan_max_limit_for_lazy_materialization = 0;
INSERT INTO FUNCTION file(currentDatabase() || '/nested_y.jsonl', LineAsString, 's String') SETTINGS engine_file_truncate_on_insert = 1 VALUES ('{"n.y":[20]}');
SELECT d, n.y FROM file(currentDatabase() || '/nested_y.jsonl', JSONEachRow, '`n.x` Array(UInt32) DEFAULT [1], `n.y` Array(UInt32), d String DEFAULT toJSONString(n)');
-- A scalar `n.meta` is not a part of the `Nested` `n`: it is not read for `d`, and `d` does not depend on it.
INSERT INTO FUNCTION file(currentDatabase() || '/nested_meta.jsonl', LineAsString, 's String') SETTINGS engine_file_truncate_on_insert = 1 VALUES ('{"n.x":[10],"n.meta":"bad"}'), ('{"n.x":[20],"n.meta":7}');
SELECT n.x, d FROM file(currentDatabase() || '/nested_meta.jsonl', JSONEachRow, '`n.x` Array(UInt32), `n.meta` UInt32, d String DEFAULT toJSONString(n)') ORDER BY n.x SETTINGS input_format_allow_errors_num = 1;
INSERT INTO FUNCTION file(currentDatabase() || '/nested_dep.jsonl', LineAsString, 's String') SETTINGS engine_file_truncate_on_insert = 1 VALUES ('{"n.x":[10],"d":"provided"}'), ('{"n.x":[20],"n.meta":5}');
SELECT n.x, n.meta, d FROM file(currentDatabase() || '/nested_dep.jsonl', JSONEachRow, '`n.x` Array(UInt32), `n.meta` UInt32 DEFAULT length(d), d String DEFAULT toJSONString(n)') ORDER BY n.x;
-- The columns of `n` are in the declared order, whichever of them the query reads.
INSERT INTO FUNCTION file(currentDatabase() || '/nested_order.jsonl', LineAsString, 's String') SETTINGS engine_file_truncate_on_insert = 1 VALUES ('{"n.x":[10],"n.y":[20]}');
SELECT d FROM file(currentDatabase() || '/nested_order.jsonl', JSONEachRow, 'n Nested(x UInt32, y UInt32), d UInt32 DEFAULT n[1].1');
SELECT n.y, d FROM file(currentDatabase() || '/nested_order.jsonl', JSONEachRow, 'n Nested(x UInt32, y UInt32), d UInt32 DEFAULT n[1].1');
SELECT n.x, d FROM file(currentDatabase() || '/nested_order.jsonl', JSONEachRow, 'n Nested(x UInt32, y UInt32), d UInt32 DEFAULT n[1].1') WHERE d = 10;
SELECT n.y, d FROM file(currentDatabase() || '/nested.parquet', Parquet, 'n Nested(x UInt32, y UInt32), d UInt32 DEFAULT n[1].1');
CREATE TABLE nested_merge_tree (k UInt8, n Nested(x UInt32, y UInt32)) ENGINE = MergeTree ORDER BY k;
INSERT INTO nested_merge_tree VALUES (1, [10], [20]);
ALTER TABLE nested_merge_tree ADD COLUMN d String DEFAULT toJSONString(n);
SELECT n.y, n.x, d FROM nested_merge_tree;
-- Without compound columns in `n`, the default of `d` does not read `n.a.b`.
SET analyzer_compatibility_allow_compound_identifiers_in_unflatten_nested = 0;
SELECT `n.x`, `n.a.b`, d FROM format(JSONEachRow, '`n.x` Array(UInt32), `n.a.b` Array(UInt32) DEFAULT [length(d)], d String DEFAULT toJSONString(n)', '{"n.x":[10],"d":"provided"}\n{"n.x":[20],"n.a.b":[5]}') ORDER BY `n.x`;
CREATE TABLE nested_insert (`n.x` Array(UInt32), `n.a.b` Array(UInt32) DEFAULT [length(d)], d String DEFAULT toJSONString(n)) ENGINE = Memory;
INSERT INTO nested_insert FORMAT JSONEachRow {"n.x":[10],"d":"provided"}, {"n.x":[20],"n.a.b":[5]};

SELECT * FROM nested_insert ORDER BY `n.x`;
INSERT INTO FUNCTION file(currentDatabase() || '/nested_compound.jsonl', LineAsString, 's String') SETTINGS engine_file_truncate_on_insert = 1 VALUES ('{"n.x":[10],"n.a.b":"bad"}'), ('{"n.x":[20],"n.a.b":[1]}');
SELECT n.x, d FROM file(currentDatabase() || '/nested_compound.jsonl', JSONEachRow, '`n.x` Array(UInt32), `n.a.b` Array(UInt32), d String DEFAULT toJSONString(n)') ORDER BY n.x SETTINGS input_format_allow_errors_num = 1;
