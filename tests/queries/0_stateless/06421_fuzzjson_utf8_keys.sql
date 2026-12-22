-- https://github.com/ClickHouse/ClickHouse/issues/145527
-- `fuzzJSON` mutates object keys by whole UTF-8 code points, so a key from a valid template stays valid UTF-8.

SELECT countIf(NOT isValidUTF8(json)), countIf(position(json, 'é') > 0) > 0
FROM (SELECT json FROM fuzzJSON('{"é":1,"日本語":"ä"}', 42) LIMIT 1000);
