-- Member names that the lexer hands to ParserJSONPathMemberAccess as one Number token,
-- and the malformed transitions that can follow such a token.
-- Expected behaviour: docs/reference/functions/regular-functions/json-functions.mdx,
-- "JSONPath syntax" / "Supported operators": in `.key` the key "may begin with or
-- consist only of numbers", only the listed operators are supported, and the grammar is
-- "intentionally narrower" than RFC 9535, so anything else is a BAD_ARGUMENTS error.

-- Chained numeric member names: `$.12.5` is lexed as Number('.12'), Dot, Number('5'),
-- so the member names are `12` and `5`.
SELECT JSON_VALUE('{"12":{"5":7}}', '$.12.5');

-- A Number token whose decimal point is not its first character is not a member name:
-- after the quoted member `"a"` the lexer returns the single token `123.4`.
SELECT JSON_VALUE('{"a":1}', '$."a"123.4'); -- { serverError BAD_ARGUMENTS }

-- A bareword that does not start right after the number is not glued onto the member
-- name: in `$.1 abc` the space ends the member `1`, and `abc` is left over.
SELECT JSON_VALUE('{"1":2}', '$.1 abc'); -- { serverError BAD_ARGUMENTS }

-- An unterminated quote after a numeric member name is an error token, not the end of
-- the path.
SELECT JSON_VALUE('{"1":2}', '$.1"'); -- { serverError BAD_ARGUMENTS }

-- A quoted member name must not be empty: `.key` and `."key"` are the only dot forms,
-- and an identifier in quotes cannot be the empty string.
SELECT JSON_VALUE('{"a":1}', '$.""'); -- { serverError BAD_ARGUMENTS }
-- Temporary line to make the flaky check run this test.
