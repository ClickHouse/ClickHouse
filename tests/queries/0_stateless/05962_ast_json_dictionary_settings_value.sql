-- The value of a dictionary setting is read by the SQL parser as a literal or as a map from strings to
-- strings. A JSON AST (`dialect = 'clickhouse_json'`) could carry a value of another kind: an array, a
-- tuple, or a map with a key or a value that is not a string. Such a value has no form that the parser
-- reads, so the dictionary was created and its stored definition could not be parsed again: `ATTACH`
-- failed with `SYNTAX_ERROR`, and so did the next start of the server. It is rejected when the JSON is read.

-- The values that the parser reads are accepted, and the query is written back in a form that is parsed.
WITH formatQueryFromJSON(parseQueryToJSON($$CREATE DICTIONARY d (k UInt64) PRIMARY KEY k SOURCE(NULL()) LAYOUT(FLAT()) LIFETIME(0) SETTINGS(x = {'a':'b'}, max_threads = 2, s = 'str', f = 1.5, n = NULL, b = true, i = -1, e = {})$$)) AS f
SELECT f, formatQuerySingleLine(f) = formatQuerySingleLine(formatQuerySingleLine(f)) FORMAT TSVRaw;

-- A value of a map that is not a string.
SELECT formatQueryFromJSON(replace(parseQueryToJSON($$CREATE DICTIONARY d (k UInt64) PRIMARY KEY k SOURCE(NULL()) LAYOUT(FLAT()) LIFETIME(0) SETTINGS(x = {'a':'b'}, max_threads = 2)$$), '{"field_type":"String","value":"b"}', '{"field_type":"UInt64","value":1}')); -- { serverError BAD_ARGUMENTS }

-- A key of a map that is not a string.
SELECT formatQueryFromJSON(replace(parseQueryToJSON($$CREATE DICTIONARY d (k UInt64) PRIMARY KEY k SOURCE(NULL()) LAYOUT(FLAT()) LIFETIME(0) SETTINGS(x = {'a':'b'}, max_threads = 2)$$), '{"field_type":"String","value":"a"}', '{"field_type":"UInt64","value":1}')); -- { serverError BAD_ARGUMENTS }

-- An element of a map that is not a pair.
SELECT formatQueryFromJSON(replace(parseQueryToJSON($$CREATE DICTIONARY d (k UInt64) PRIMARY KEY k SOURCE(NULL()) LAYOUT(FLAT()) LIFETIME(0) SETTINGS(x = {'a':'b'}, max_threads = 2)$$), '{"field_type":"String","value":"a"},', '')); -- { serverError BAD_ARGUMENTS }

-- A map as the value of a map.
SELECT formatQueryFromJSON(replace(parseQueryToJSON($$CREATE DICTIONARY d (k UInt64) PRIMARY KEY k SOURCE(NULL()) LAYOUT(FLAT()) LIFETIME(0) SETTINGS(x = {'a':'b'}, max_threads = 2)$$), '{"field_type":"String","value":"b"}', '{"field_type":"Map","value":[]}')); -- { serverError BAD_ARGUMENTS }

-- An array.
SELECT formatQueryFromJSON(replace(parseQueryToJSON($$CREATE DICTIONARY d (k UInt64) PRIMARY KEY k SOURCE(NULL()) LAYOUT(FLAT()) LIFETIME(0) SETTINGS(x = {'a':'b'}, max_threads = 2)$$), '{"field_type":"UInt64","value":2}', '{"field_type":"Array","value":[{"field_type":"UInt64","value":1}]}')); -- { serverError BAD_ARGUMENTS }

-- A tuple.
SELECT formatQueryFromJSON(replace(parseQueryToJSON($$CREATE DICTIONARY d (k UInt64) PRIMARY KEY k SOURCE(NULL()) LAYOUT(FLAT()) LIFETIME(0) SETTINGS(x = {'a':'b'}, max_threads = 2)$$), '{"field_type":"UInt64","value":2}', '{"field_type":"Tuple","value":[{"field_type":"String","value":"a"},{"field_type":"String","value":"b"}]}')); -- { serverError BAD_ARGUMENTS }
