-- The value of `SET param_<name> = <literal>` is the literal's value, read once.
SET param_nl = 'a\nb', param_tab = 'a\tb', param_bs = 'a\\b', param_bsn = 'a\\nb', param_bsN = '\\N';
SELECT hex({nl:String}), hex({tab:String}), hex({bs:String}), hex({bsn:String}), hex({bsN:String}), {bsN:Nullable(String)} IS NULL;
SET param_raw = 'a
b';
SELECT hex({raw:String});
SET param_n = NULL, param_s = 'NULL';
SELECT {n:Nullable(String)} IS NULL, {n:Nullable(UInt8)} IS NULL, {s:Nullable(String)}, {s:Nullable(String)} IS NULL;
SELECT dynamicType({n:Dynamic}), isNull({n:Dynamic}), isNull({n:Variant(String, UInt64)});
SET param_nl2 = null, param_nf = NULL.foo, param_nq = `NULL`;
SELECT {nl2:Nullable(String)} IS NULL, {nf:String}, {nq:Nullable(String)} IS NULL;
SET param_arr = ['x', NULL], param_arr_nl = ['a\nb'], param_arr_text = '[1, 2]';
SELECT {arr:Array(Nullable(String))}, hex({arr_nl:Array(String)}[1]), {arr_text:Array(UInt8)};
SELECT hex({q:String}) SETTINGS param_q = 'a\nb';
SELECT hex(JSONExtractString(toString({j:JSON}), 'k')) SETTINGS param_j = '{"k":"a\\nb"}';
SELECT formatQuerySingleLine('SET param_a = \'a\\nb\', param_b = NULL, param_c = \'NULL\', param_d = [\'it\'\'s\'], param_e = 1');
-- A collection whose strings hold a quote or a control byte is formatted as the collection.
SET param_d = ['it''s'], param_m = {'k': 'O''Brien'}, param_z = ['a\0b'], param_r = ('it''s', [1, NULL], -0.);
SELECT {d:Array(String)}, {m:Map(String, String)}, hex({z:Array(String)}[1]), {r:Tuple(String, Array(Nullable(UInt8)), Float64)};
SELECT f, formatQuerySingleLine(f) = f FROM (SELECT formatQuerySingleLine('SET param_d = [\'it\'\'s\'], param_m = {\'k\': \'O\'\'Brien\'}, param_z = [\'a\\0b\']') AS f);
-- `_request_body` is read as the whole text: its value is stored as written, as before.
SET param__request_body = 'a\\b\nc';
SELECT hex({_request_body:String});
SET param__request_body = NULL;
SELECT {_request_body:Nullable(String)} IS NULL;
-- AST JSON: a value that no SQL text reads back is rejected.
SELECT formatQueryFromJSON(replace(parseQueryToJSON('SET param_a = 1'), '"value":"1"', '"value":"a\\\\bc"')); -- { serverError BAD_ARGUMENTS }
SELECT formatQueryFromJSON(parseQueryToJSON('SET param_d = [\'it\'\'s\'], param__request_body = \'a\\\\b\''));
-- ... and its collection is parsed under the AST JSON depth bound.
SELECT formatQueryFromJSON(parseQueryToJSON('SET param_d = [[[\'it\'\'s\']]]')) SETTINGS max_ast_depth = 20;
SELECT formatQueryFromJSON(parseQueryToJSON('SET param_d = ' || repeat('[', 40) || '\'it\'\'s\'' || repeat(']', 40))) SETTINGS max_ast_depth = 20; -- { serverError TOO_DEEP_RECURSION }
-- An `Identifier` gets the name as written, from a string literal or from a quoted identifier.
SET param_t1 = 'a\\b', param_t2 = `c\\d`;
CREATE TABLE {t1:Identifier} (x UInt8) ENGINE = Memory;
CREATE TABLE {t2:Identifier} (x UInt8) ENGINE = Memory;
SELECT hex(name) FROM system.tables WHERE database = currentDatabase() AND name IN ('a\\b', 'c\\d') ORDER BY name;
DROP TABLE {t1:Identifier};
DROP TABLE {t2:Identifier};
SELECT count() FROM {db:Identifier}.{tbl:Identifier} SETTINGS param_db = system, param_tbl = 'one';
