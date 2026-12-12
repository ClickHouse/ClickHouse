-- `ParserPartition::parseImpl` produces exactly one of three shapes: `PARTITION ALL` (`all` set,
-- with neither `value` nor `id`), a single `value` (a literal, a `tuple(...)` function, a cast or a
-- substitution), or a single string-literal/substitution `id`. `ASTPartition::readJSON` mirrors
-- that grammar at the JSON boundary: it accepts the `ALL` shape on its own, rejects `all` combined
-- with a target, rejects a `value` function that is not `tuple`, and re-derives `fields_count` from
-- the `value` shape with the same `arguments ? children.size() : 0` rule the parser uses.
-- Expected behaviour source: the `formatQueryFromJSON` FunctionDocumentation block in
-- `src/Functions/formatQueryFromJSON.cpp` (a JSON AST produced by `parseQueryToJSON` formats back
-- into the query it came from) and `ParserPartition::parseImpl` for the accepted shapes.
-- A cast `value`, which `ParserPartition::parseImpl` accepts, does not round-trip today:
-- https://github.com/ClickHouse/ClickHouse/issues/139338. This test does not use that shape; the
-- rejected function below is `plus`, whose rejection matches the parser (`PARTITION plus(1, 2)` is
-- a syntax error).

-- `PARTITION ALL` is the only parser shape with neither `value` nor `id`, so it is the only input
-- that reaches the `all` check of the "requires one of 'value', 'id', or 'all'" guard.
SELECT formatQueryFromJSON(parseQueryToJSON('OPTIMIZE TABLE t PARTITION ALL'));

-- `all` together with an `id` is parser-impossible, and `formatImpl` emits only `ALL` for it: the
-- `id` would be dropped silently and the statement would address every partition instead of one.
SELECT formatQueryFromJSON('{"type":"OptimizeQuery","table":{"type":"Identifier","name":"t"},"partition":{"type":"Partition","id":{"type":"Literal","value":{"field_type":"String","value":"p"}},"all":true}}'); -- { serverError BAD_ARGUMENTS }

-- A `value` function must be `tuple`. `OPTIMIZE TABLE t PARTITION plus(1, 2)` is a syntax error
-- (`parseImpl` returns false for a function that is neither `tuple` nor a cast), so the JSON
-- boundary must not accept the shape either.
SELECT formatQueryFromJSON('{"type":"OptimizeQuery","table":{"type":"Identifier","name":"t"},"partition":{"type":"Partition","value":{"type":"Function","name":"plus","arguments":{"type":"ExpressionList","children":[{"type":"Literal","value":{"field_type":"UInt64","value":1}},{"type":"Literal","value":{"field_type":"UInt64","value":2}}]}},"all":false,"fields_count":2}}'); -- { serverError BAD_ARGUMENTS }

-- An argument-less `tuple()` value carries `fields_count` = 0 and round-trips.
SELECT formatQueryFromJSON(parseQueryToJSON('OPTIMIZE TABLE t PARTITION tuple()'));

-- `writeJSON` omits a null child, so a `tuple` whose `arguments` list is absent is a shape the
-- serializer itself emits for an argument-less function (`ENGINE = Memory` is written as
-- `{"type":"Function","name":"Memory",...}` with no `arguments` key). `readJSON` must derive
-- `fields_count` = 0 for it, the `else` side of the parser's `arguments_ast ? ... : 0`.
SELECT formatQueryFromJSON(replace(parseQueryToJSON('OPTIMIZE TABLE t PARTITION tuple()'), ',"arguments":{"type":"ExpressionList"}', ''));

-- The derived count is really 0 and is really compared: the same JSON with `fields_count` forged
-- to 1 is rejected instead of being accepted as an arbitrary field count.
SELECT formatQueryFromJSON(replace(replace(parseQueryToJSON('OPTIMIZE TABLE t PARTITION tuple()'), ',"arguments":{"type":"ExpressionList"}', ''), '"fields_count":0', '"fields_count":1')); -- { serverError BAD_ARGUMENTS }
