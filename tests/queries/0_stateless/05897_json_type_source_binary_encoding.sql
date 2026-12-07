-- The binary encoding of a JSON type with the source is its source, so a value keeps its text through
-- aggregate states, RowBinary and the shared variant of Dynamic.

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

SELECT 'RowBinary';
SELECT j, j.__source FROM format(RowBinary, 'j JSON(with_source=1)', formatRow('RowBinary', '{ "b" : "x", "a" : 1 }'::JSON(with_source=1)));
SELECT j, j.__source FROM format(RowBinary, 'j JSON(with_source=1)', formatRow('RowBinary', '{ "b" : "x", "a" : 1 }'::JSON(with_source=1)))
SETTINGS output_format_binary_write_json_as_string = 1, input_format_binary_read_json_as_string = 1;

SELECT 'shared variant of Dynamic';
SELECT d, d.`JSON(with_source=1)`.__source, isDynamicElementInSharedData(d)
FROM (SELECT materialize('{ "a" : 1 }'::JSON(with_source=1))::Dynamic(max_types=0) AS d);

-- A `Field` has no source, so the text is created from the object, the same in both encodings.
SELECT 'Field';
SELECT v[1], v[1].__source FROM
(
    SELECT finalizeAggregation(CAST(unhex(hex(groupArrayInsertAtState(j, 0))), 'AggregateFunction(groupArrayInsertAt, JSON(with_source=1), UInt8)')) AS v
    FROM (SELECT materialize('{ "a" : 1 }'::JSON(with_source=1)) AS j)
);
SELECT toString((SELECT materialize('{ "a" : 1 }'::JSON(with_source=1))::Dynamic(max_types=0)));
