-- Only a whole value has its JSON text, so JSON types with the source are not allowed inside JSON types.

SELECT 'typed path with source';
SELECT '{}'::JSON(with_source=1, a JSON(with_source=1)); -- { serverError BAD_ARGUMENTS }
SELECT '{}'::JSON(a JSON(with_source=1)); -- { serverError BAD_ARGUMENTS }
SELECT '{}'::JSON(a Array(JSON(with_source=1))); -- { serverError BAD_ARGUMENTS }
SELECT '{}'::JSON(a Tuple(b Nullable(JSON(with_source=1)))); -- { serverError BAD_ARGUMENTS }
SELECT '{}'::JSON(a Map(String, JSON(with_source=1))); -- { serverError BAD_ARGUMENTS }
SELECT '{}'::JSON(a Variant(JSON(with_source=1), UInt64)); -- { serverError BAD_ARGUMENTS }
SELECT '{}'::JSON(a JSON(b JSON(with_source=1))); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_json_source_nested (json JSON(a JSON(with_source=1))) ENGINE = Memory; -- { serverError BAD_ARGUMENTS }

SELECT 'JSON with source inside other types';
SELECT ['{"a" : 1}'::JSON(with_source=1)] AS arr, arr[1].__source;
SELECT tuple('{"a" : 1}'::JSON(with_source=1)) AS tup, tup.1.__source;

SELECT 'null with input_format_null_as_default';
SELECT json.__source FROM format(JSONEachRow, 'json JSON(with_source=1)', '{"json" : null}') SETTINGS input_format_null_as_default = 1;
