-- Issue #131641: the CSV-family *WithNames input formats read a Tuple column back from the flattened header
-- (t.1, nt.a, nst.y.p) that their output formats write.
DROP TABLE IF EXISTS tr;
CREATE TABLE tr (id UInt64, name String, t Tuple(UInt64, String), nt Tuple(a UInt64, b String), nst Tuple(x UInt8, y Tuple(p UInt8, q String))) ENGINE = Memory;
INSERT INTO tr SELECT number, concat('n', toString(number)), (number * 10, concat('s', toString(number))), (number * 100, concat('t', toString(number))), (number, (number + 1, concat('q', toString(number)))) FROM numbers(3);

INSERT INTO FUNCTION file(currentDatabase() || '_05815.csv', 'CSVWithNames') SELECT * FROM tr SETTINGS engine_file_truncate_on_insert = 1;
SELECT * FROM file(currentDatabase() || '_05815.csv', 'CSVWithNames', 'id UInt64, name String, t Tuple(UInt64, String), nt Tuple(a UInt64, b String), nst Tuple(x UInt8, y Tuple(p UInt8, q String))') ORDER BY id;
SELECT * FROM file(currentDatabase() || '_05815.csv', 'CSVWithNames', 'id UInt64, name String, t Tuple(UInt64, String), nt Tuple(a UInt64, b String), nst Tuple(x UInt8, y Tuple(p UInt8, q String))') ORDER BY id SETTINGS input_format_skip_unknown_fields = 0;
SELECT * FROM file(currentDatabase() || '_05815.csv', 'CSV', 'id UInt64, name String, t Tuple(UInt64, String), nt Tuple(a UInt64, b String), nst Tuple(x UInt8, y Tuple(p UInt8, q String))') ORDER BY id;

INSERT INTO FUNCTION file(currentDatabase() || '_05815_types.csv', 'CSVWithNamesAndTypes') SELECT * FROM tr SETTINGS engine_file_truncate_on_insert = 1;
SELECT * FROM file(currentDatabase() || '_05815_types.csv', 'CSVWithNamesAndTypes', 'id UInt64, name String, t Tuple(UInt64, String), nt Tuple(a UInt64, b String), nst Tuple(x UInt8, y Tuple(p UInt8, q String))') ORDER BY id;
SELECT * FROM file(currentDatabase() || '_05815_types.csv', 'CSVWithNamesAndTypes', 'id UInt64, name String, t Tuple(UInt32, String), nt Tuple(a UInt64, b String), nst Tuple(x UInt8, y Tuple(p UInt8, q String))'); -- { serverError INCORRECT_DATA }

INSERT INTO FUNCTION file(currentDatabase() || '_05815_custom.csv', 'CustomSeparatedWithNames') SELECT * FROM tr SETTINGS engine_file_truncate_on_insert = 1, format_custom_escaping_rule = 'CSV', format_custom_field_delimiter = ',';
SELECT * FROM file(currentDatabase() || '_05815_custom.csv', 'CustomSeparatedWithNames', 'id UInt64, name String, t Tuple(UInt64, String), nt Tuple(a UInt64, b String), nst Tuple(x UInt8, y Tuple(p UInt8, q String))') ORDER BY id SETTINGS format_custom_escaping_rule = 'CSV', format_custom_field_delimiter = ',';

INSERT INTO FUNCTION file(currentDatabase() || '_05815_custom_types.csv', 'CustomSeparatedWithNamesAndTypes') SELECT * FROM tr SETTINGS engine_file_truncate_on_insert = 1, format_custom_escaping_rule = 'CSV', format_custom_field_delimiter = ',';
SELECT * FROM file(currentDatabase() || '_05815_custom_types.csv', 'CustomSeparatedWithNamesAndTypes', 'id UInt64, name String, t Tuple(UInt64, String), nt Tuple(a UInt64, b String), nst Tuple(x UInt8, y Tuple(p UInt8, q String))') ORDER BY id SETTINGS format_custom_escaping_rule = 'CSV', format_custom_field_delimiter = ',';

SELECT * FROM file(currentDatabase() || '_05815.csv', 'CSVWithNames', 'ID UInt64, NAME String, T Tuple(UInt64, String), NT Tuple(A UInt64, B String), NST Tuple(X UInt8, Y Tuple(P UInt8, Q String))') ORDER BY ID;
SELECT * FROM file(currentDatabase() || '_05815.csv', 'CSVWithNames', 'ID UInt64, NAME String, T Tuple(UInt64, String), NT Tuple(A UInt64, B String), NST Tuple(X UInt8, Y Tuple(P UInt8, Q String))') ORDER BY ID SETTINGS input_format_column_name_matching_mode = 'ignore_case';
SELECT * FROM format(CSVWithNames, 'id UInt64, t Tuple(UInt64, String), `t.1` UInt64', $$"id","t.1","t.2"
1,5,"x"$$);
SELECT * FROM format(CSVWithNames, 'id UInt64, t Tuple(UInt64, String)', $$"id","t","t.1","t.2"
1,5,6,"x"$$); -- { serverError INCORRECT_DATA }
SELECT * FROM format(CSVWithNames, 'id UInt64, t Tuple(`a.b` UInt8, a Tuple(b UInt8))', $$"id","t.a.b","t.a.b"
1,1,2$$);
SELECT * FROM format(CSV, 'Name String, name String, t Tuple(UInt8)', $$NAME,foo,1$$);
SELECT * FROM format(CSVWithNames, '`t.a` Tuple(b UInt8), t Tuple(a Tuple(b UInt8, c UInt8))', $$"t.a.b","t.a.c"
1,2$$); -- { serverError INCORRECT_DATA }
SELECT * FROM format(CSVWithNames, 'Ta Tuple(a UInt8), tA Tuple(a UInt8)', $$"Ta.a","tA.a"
1,2$$);
SELECT * FROM format(CSVWithNames, 'Ta Tuple(a UInt8), tA Tuple(a UInt8)', $$"ta.a"
1$$); -- { serverError INCORRECT_DATA }
SELECT * FROM format(CSVWithNames, '`t.a` Tuple(b UInt8), t Tuple(a Tuple(b UInt8, c UInt8))', $$"t.a.b","t.a.b","t.a.c"
1,2,3$$) SETTINGS input_format_with_names_use_header = 0;
SELECT * FROM format(CSV, 'Ta Tuple(a String), tA Tuple(a String)', $$ta.a,x$$);
SELECT * FROM format(CSV, '`t.a` Tuple(b String), t Tuple(a Tuple(b String))', $$t.a.b,x$$);
SELECT * FROM format(CSV, '`T.a` String, `t.A` String, t Tuple(a String)', $$t.a,x,y$$);
SELECT * FROM format(CSV, '`T.A` String, t Tuple(a String)', $$t.a,t$$);
SELECT * FROM format(CSV, '`T.A` String, t Tuple(a String)', $$t.a,T.A$$);
SELECT * FROM format(CSV, 'Ta Tuple(a String), tA Tuple(a String)', $$ta.a,Ta,tA
x,y,z$$);
SELECT * FROM format(CSV, 't Tuple(a String)', $$T.A$$) SETTINGS input_format_csv_detect_header = 1;
SELECT * FROM format(CSV, 'x String, t Tuple(a String)', $$x,T.A$$) SETTINGS input_format_csv_detect_header = 1;
SELECT * FROM format(CSV, 't Tuple(a String)', $$T.A$$) SETTINGS input_format_csv_detect_header = 1, input_format_column_name_matching_mode = 'ignore_case';
SELECT * FROM format(CSVWithNamesAndTypes, 't Tuple(a SimpleAggregateFunction(sum, Nullable(UInt64)), b String)', $$"t.a","t.b"
"Nullable(SimpleAggregateFunction(sum, UInt64))","String"
1,"x"$$);
SELECT * FROM format(CSVWithNamesAndTypes, 'x UInt8, t Tuple(a UInt8, b String)', $$"x","t.a","t.b"
"UInt8","Tuple(a UInt8, b String)"
1,5,"z"$$); -- { serverError INCORRECT_DATA }
SELECT * FROM format(CSVWithNames, 't Tuple(a UInt8, A UInt8)', $$"t.a","t.A"
1,2$$);
SELECT * FROM format(CSVWithNames, 't Tuple(A UInt8, a UInt8)', $$"t.a","t.A"
1,2$$); -- { serverError INCORRECT_DATA }
SELECT * FROM format(CSVWithNames, 't Tuple(A UInt8, a UInt8)', $$"t.a","t.A"
1,2$$) SETTINGS input_format_column_name_matching_mode = 'ignore_case'; -- { serverError INCORRECT_DATA }

-- An element name that is also another column's name is resolved against all the columns, whichever ones are selected.
INSERT INTO FUNCTION file(currentDatabase() || '_05815_names.csv', 'LineAsString', 'line String') SELECT arrayJoin(['id,t.1,t.2', '1,5,"x"']) SETTINGS engine_file_truncate_on_insert = 1;
SELECT * FROM file(currentDatabase() || '_05815_names.csv', 'CSVWithNames', 'id UInt64, t Tuple(UInt64, String), `t.1` UInt64');
SELECT t FROM file(currentDatabase() || '_05815_names.csv', 'CSVWithNames', 'id UInt64, t Tuple(UInt64, String), `t.1` UInt64');
SELECT t FROM file(currentDatabase() || '_05815_names.csv', 'CSVWithNames', 'id UInt64, t Tuple(UInt64, String), `T.1` UInt64');
SELECT t FROM file(currentDatabase() || '_05815_names.csv', 'CSVWithNames', 'id UInt64, t Tuple(UInt64, String), `T.1` UInt64') SETTINGS input_format_column_name_matching_mode = 'match_case';
SELECT t FROM file(currentDatabase() || '_05815_names.csv', 'CustomSeparatedWithNames', 'id UInt64, t Tuple(UInt64, String), `t.1` UInt64') SETTINGS format_custom_escaping_rule = 'CSV', format_custom_field_delimiter = ',';
INSERT INTO FUNCTION file(currentDatabase() || '_05815_names_types.csv', 'LineAsString', 'line String') SELECT arrayJoin(['id,t.1,t.2', 'UInt64,UInt64,String', '1,5,"x"']) SETTINGS engine_file_truncate_on_insert = 1;
SELECT t FROM file(currentDatabase() || '_05815_names_types.csv', 'CSVWithNamesAndTypes', 'id UInt64, t Tuple(UInt64, String), `t.1` UInt64');
-- With `aggregate_function_input_format` = 'value' an AggregateFunction column can be read as a Tuple.
SELECT finalizeAggregation(t), `t.1` FROM file(currentDatabase() || '_05815_names.csv', 'CSVWithNames', 'id UInt64, t AggregateFunction(any, Tuple(UInt64, String)), `t.1` UInt64') SETTINGS aggregate_function_input_format = 'value';
SELECT finalizeAggregation(t) FROM file(currentDatabase() || '_05815_names.csv', 'CSVWithNames', 'id UInt64, t AggregateFunction(any, Tuple(UInt64, String)), `t.1` UInt64') SETTINGS aggregate_function_input_format = 'value';
SELECT finalizeAggregation(t) FROM file(currentDatabase() || '_05815_names.csv', 'CSVWithNames', 'id UInt64, t AggregateFunction(argMin, UInt64, String), `t.1` UInt64') SETTINGS aggregate_function_input_format = 'value';
SELECT finalizeAggregation(t) FROM file(currentDatabase() || '_05815_names.csv', 'CustomSeparatedWithNames', 'id UInt64, t AggregateFunction(any, Tuple(UInt64, String)), `t.1` UInt64') SETTINGS aggregate_function_input_format = 'value', format_custom_escaping_rule = 'CSV', format_custom_field_delimiter = ',';
SELECT finalizeAggregation(t) FROM file(currentDatabase() || '_05815_names.csv', 'CSVWithNames', 'id UInt64, t AggregateFunction(any, Tuple(UInt64, String))') SETTINGS aggregate_function_input_format = 'value';
INSERT INTO FUNCTION file(currentDatabase() || '_05815_ambiguous.csv', 'LineAsString', 'line String') SELECT arrayJoin(['ta.a', '1']) SETTINGS engine_file_truncate_on_insert = 1;
SELECT Ta FROM file(currentDatabase() || '_05815_ambiguous.csv', 'CSVWithNames', 'Ta Tuple(a UInt8), tA Tuple(a UInt8)'); -- { serverError INCORRECT_DATA }
-- Otherwise only the selected columns are read: the malformed values of the others are not parsed.
INSERT INTO FUNCTION file(currentDatabase() || '_05815_subset.csv', 'LineAsString', 'line String') SELECT arrayJoin(['id,t.1,t.2', 'not a number,5,"x"']) SETTINGS engine_file_truncate_on_insert = 1;
SELECT t FROM file(currentDatabase() || '_05815_subset.csv', 'CSVWithNames', 'id UInt64, t Tuple(UInt64, String)');
INSERT INTO FUNCTION file(currentDatabase() || '_05815_subset.tsv', 'LineAsString', 'line String') SELECT arrayJoin(['id\tt', '1\tnot a tuple']) SETTINGS engine_file_truncate_on_insert = 1;
SELECT id FROM file(currentDatabase() || '_05815_subset.tsv', 'CustomSeparatedWithNames', 'id UInt64, t Tuple(UInt64, String), `t.1` UInt64');
-- A column read from the path is not in the file, so its name does not collide.
INSERT INTO FUNCTION file(currentDatabase() || '_05815/t.a=9/data.csv', 'LineAsString', 'line String') SELECT arrayJoin(['t.a,t.b,x', '1,"q",not a number']) SETTINGS engine_file_truncate_on_insert = 1;
SELECT t FROM file(currentDatabase() || '_05815/t.a=9/data.csv', 'CSVWithNames', 't Tuple(a UInt8, b String), x UInt8, `t.a` UInt8') SETTINGS use_hive_partitioning = 1;

DROP TABLE tr;
