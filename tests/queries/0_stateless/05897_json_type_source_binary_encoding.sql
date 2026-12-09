-- The binary encoding of a JSON type with the source is its source followed by the object, so a value keeps both
-- through aggregate states, RowBinary and the shared variant of Dynamic.

SELECT 'aggregate states';
SELECT v, v.__source FROM
(
    SELECT finalizeAggregation(CAST(unhex(hex(anyState(j))), 'AggregateFunction(any, JSON(with_source=1))')) AS v
    FROM (SELECT materialize('{ "b" : "x", "a" : 1 }'::JSON(with_source=1)) AS j)
);
SELECT v, v.__source FROM
(
    SELECT finalizeAggregation(CAST(unhex(hex(argMaxState(j, n))), 'AggregateFunction(argMax, JSON(with_source=1), UInt64)')) AS v
    FROM (SELECT materialize('{ "a" : 1 }'::JSON(with_source=1)) AS j, number AS n FROM numbers(1))
);
SELECT v[1], v[1].__source FROM
(
    SELECT finalizeAggregation(CAST(unhex(hex(anyState([j]))), 'AggregateFunction(any, Array(JSON(with_source=1)))')) AS v
    FROM (SELECT materialize('{ "a" : 1 }'::JSON(with_source=1)) AS j)
);

-- The object is not parsed from the source again, so it keeps what the settings of the insert gave and the types
-- of dynamic values a source created from an object cannot carry.
SELECT 'object is kept';
DROP TABLE IF EXISTS t_json_source_binary_encoding;
CREATE TABLE t_json_source_binary_encoding (s AggregateFunction(any, JSON(with_source=1, n UInt64))) ENGINE = AggregatingMergeTree ORDER BY tuple();
INSERT INTO t_json_source_binary_encoding SELECT anyState(materialize('{"n":"invalid"}'::JSON(with_source=1, n UInt64)))
SETTINGS type_json_skip_invalid_typed_paths = 1;
SELECT finalizeAggregation(s).n, finalizeAggregation(s).__source FROM t_json_source_binary_encoding;
DROP TABLE t_json_source_binary_encoding;

SELECT dynamicType(v.a), v.__source FROM
(
    SELECT finalizeAggregation(CAST(unhex(hex(anyState(j))), 'AggregateFunction(any, JSON(with_source=1))')) AS v
    FROM (SELECT materialize('{"a":"42"}'::JSON(with_source=1)) AS j)
)
SETTINGS input_format_json_try_infer_numbers_from_strings = 1;
SELECT dynamicType(v.a), v.__source FROM
(
    SELECT finalizeAggregation(CAST(unhex(hex(anyState(j))), 'AggregateFunction(any, JSON(with_source=1))')) AS v
    FROM (SELECT CAST(materialize('{"a":1.0}'::JSON) AS JSON(with_source=1)) AS j)
);

SELECT 'RowBinary';
SELECT j, j.__source FROM format(RowBinary, 'j JSON(with_source=1)', formatRow('RowBinary', '{ "b" : "x", "a" : 1 }'::JSON(with_source=1)));
SELECT dynamicType(j.a), j.__source FROM format(RowBinary, 'j JSON(with_source=1)', formatRow('RowBinary', CAST('{"a":1.0}'::JSON AS JSON(with_source=1))));
-- As a string only the source is written, and it is parsed when read.
SELECT hex(formatRow('RowBinary', '{ "a" : 1 }'::JSON(with_source=1))) SETTINGS output_format_binary_write_json_as_string = 1;
SELECT j, j.__source FROM format(RowBinary, 'j JSON(with_source=1)', formatRow('RowBinary', '{ "b" : "x", "a" : 1 }'::JSON(with_source=1)))
SETTINGS output_format_binary_write_json_as_string = 1, input_format_binary_read_json_as_string = 1;

SELECT 'shared variant of Dynamic';
SELECT d, d.`JSON(with_source=1)`.__source, isDynamicElementInSharedData(d)
FROM (SELECT materialize('{ "a" : 1 }'::JSON(with_source=1))::Dynamic(max_types=0) AS d);

-- A `Field` has no source, so the text is created from the object.
SELECT 'Field';
SELECT v[1], v[1].__source FROM
(
    SELECT finalizeAggregation(CAST(unhex(hex(groupArrayInsertAtState(j, 0))), 'AggregateFunction(groupArrayInsertAt, JSON(with_source=1), UInt8)')) AS v
    FROM (SELECT materialize('{ "a" : 1 }'::JSON(with_source=1)) AS j)
);
SELECT toString((SELECT materialize('{ "a" : 1 }'::JSON(with_source=1))::Dynamic(max_types=0)));
