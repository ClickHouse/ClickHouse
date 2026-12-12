-- `ASTTTLElement::readJSON` must reject the TTL element shapes that `ParserTTLElement` can never
-- produce, so a malformed `clickhouse_json` payload fails closed with `BAD_ARGUMENTS` instead of
-- building a TTL element whose displayed SQL disagrees with the operation that would be executed.
--
-- Expected behaviour source: the TTL grammar in
-- `docs/reference/engines/table-engines/mergetree-family/mergetree.mdx`
-- (`DELETE|RECOMPRESS codec_name|TO DISK 'xxx'|TO VOLUME 'xxx'`, and `GROUP BY ... SET ...`)
-- together with the `readJSON` contract comments in `src/Parsers/ASTTTLElement.cpp`: only `MOVE`
-- carries a destination, only `RECOMPRESS` carries a codec, only `GROUP BY` carries the grouping
-- fields, and every element of the grouping arrays is a node of the type the parser puts there.
--
-- Neighbouring shapes are covered by 04493 (a `MOVE` destination that is neither DISK nor VOLUME,
-- a non-array `group_by_key`), 05367 (`where_expr` outside `DELETE`, an empty `group_by_key` on
-- `GROUP BY`) and 04653 (a `recompression_codec` of the wrong shape, and one on a `DELETE` TTL).

-- `calculate_text_stack_trace = 0` keeps the six expected exceptions from symbolizing a stack
-- trace; it changes no result, only the cost of the run.
SET calculate_text_stack_trace = 0;

-- ---------------------------------------------------------------------------
-- A valid shape the validation must NOT reject: `TO VOLUME '<name>'` is the documented sibling of
-- `TO DISK '<name>'`, so a `MOVE` element with a VOLUME destination round-trips unchanged.
-- ---------------------------------------------------------------------------
SELECT formatQueryFromJSON(parseQueryToJSON('ALTER TABLE t MODIFY TTL d TO VOLUME \'v\''));

-- ---------------------------------------------------------------------------
-- Parser-impossible shapes, each rejected at the JSON boundary.
-- ---------------------------------------------------------------------------

-- A null element in `group_by_key`: `IAST::createFromJSON` needs an object for every element, and
-- the serializer only ever writes the parsed grouping expressions there.
SELECT formatQueryFromJSON(replace(parseQueryToJSON('ALTER TABLE t MODIFY TTL d GROUP BY x SET y = max(y)'), '"group_by_key":[', '"group_by_key":[null,')); -- { serverError BAD_ARGUMENTS }

-- A null element in `group_by_assignments`, for the same reason.
SELECT formatQueryFromJSON(replace(parseQueryToJSON('ALTER TABLE t MODIFY TTL d GROUP BY x SET y = max(y)'), '"group_by_assignments":[', '"group_by_assignments":[null,')); -- { serverError BAD_ARGUMENTS }

-- A `group_by_assignments` element that is not an assignment: `TTLDescription::getTTLFromAST` casts
-- every element of that array to `ASTAssignment`, so an identifier there would be a bad cast later.
SELECT formatQueryFromJSON(replace(parseQueryToJSON('ALTER TABLE t MODIFY TTL d GROUP BY x SET y = max(y)'), '"group_by_assignments":[', '"group_by_assignments":[{"type":"Identifier","name":"zz"},')); -- { serverError BAD_ARGUMENTS }

-- `RECOMPRESS` without a codec: the parser fills that slot through `ParserCodec` for every
-- `RECOMPRESS` element, and `formatImpl` would otherwise emit `RECOMPRESS` with nothing after it.
SELECT formatQueryFromJSON(replace(parseQueryToJSON('ALTER TABLE t MODIFY TTL d'), '"mode":"DELETE"', '"mode":"RECOMPRESS"')); -- { serverError BAD_ARGUMENTS }

-- A `destination_name` on a mode other than `MOVE`: only `TO DISK`/`TO VOLUME` name a destination,
-- and `formatImpl` drops the name for every other mode, so it would be silently lost.
SELECT formatQueryFromJSON(replace(parseQueryToJSON('ALTER TABLE t MODIFY TTL d'), '"destination_type":"DELETE"', '"destination_type":"DELETE","destination_name":"x"')); -- { serverError BAD_ARGUMENTS }

-- `group_by_assignments` on a mode other than `GROUP BY`, with no `group_by_key` beside them:
-- `formatImpl` drops both fields there, so the assignments would be silently lost.
SELECT formatQueryFromJSON(replace(replace(parseQueryToJSON('ALTER TABLE t MODIFY TTL d GROUP BY x SET y = max(y)'), '"mode":"GROUP_BY"', '"mode":"DELETE"'), '"group_by_key":[{"type":"Identifier","name":"x"}],', '')); -- { serverError BAD_ARGUMENTS }
