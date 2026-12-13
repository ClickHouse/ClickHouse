-- The header of `obfuscate` is derived when the table function is analyzed, and the inner query is analyzed again
-- when it is read. The types of the two can differ, and the models of the obfuscator, chosen by the header, used to
-- cast the columns of the inner query to the column classes of the types of the header without a check.
-- Now the columns are converted to the types of the header.

-- `aggregate_functions_null_for_empty` is applied to the inner query in another way when it is read.
SELECT count() FROM
(
    SELECT * FROM obfuscate(
        SELECT s FROM view(SELECT any(toString(number)) AS s FROM numbers(10))
        SETTINGS aggregate_functions_null_for_empty = 1)
    LIMIT 1
);

-- The same with the structure that a table function infers from the data.
SELECT count() FROM
(
    SELECT * FROM obfuscate(
        SELECT x FROM format(JSONEachRow, '{"x":"1000000000000"}')
        SETTINGS input_format_json_try_infer_numbers_from_strings = 1)
    LIMIT 1
);

-- The types that do not change are obfuscated as before.
SELECT count(), uniqExact(toTypeName(s)), uniqExact(toTypeName(n)) FROM
(
    SELECT * FROM obfuscate(SELECT toString(number) AS s, number AS n FROM numbers(100)) LIMIT 100
);
