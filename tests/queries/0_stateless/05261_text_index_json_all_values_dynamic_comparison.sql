-- A `JSONAllValues` text index holds the default text of each value, while a value of a `Dynamic` or `Variant` path is
-- compared in its own type after converting the constant (a stored `true` equals `1`), and its cast to `String` follows
-- the query's format settings. So the index may skip rows only for a string search on the path, a string constant whose
-- conversions keep its tokens, a cast to `String` with the default output settings, or a typed subcolumn.

DROP TABLE IF EXISTS t_dynamic;
DROP TABLE IF EXISTS t_typed;
DROP TABLE IF EXISTS t_tokens;
DROP TABLE IF EXISTS t_string;
DROP TABLE IF EXISTS t_zero;
DROP TABLE IF EXISTS t_object;
DROP TABLE IF EXISTS t_fixed;
DROP TABLE IF EXISTS t_lc_fixed;
DROP TABLE IF EXISTS t_preprocessor;

CREATE TABLE t_dynamic (id UInt64, j JSON, INDEX idx JSONAllValues(j) TYPE text(tokenizer = 'splitByNonAlpha'))
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;

INSERT INTO t_dynamic VALUES
    (1, '{"x": 1.5}'), (2, '{"x": 2.5}'), (3, '{"x": 1.0}'), (4, '{"x": 1e20}'), (5, '{"x": 0.1}'), (6, '{"x": true}'), (7, '{"x": -3}'),
    (8, '{"a": [true]}'), (9, '{"a": [1]}'), (10, '{"a": [2.5]}'),
    (11, '{"s": "hello"}'), (12, '{"s": 42}'), (13, '{"s": "one two three"}');

SELECT arraySort(groupUniqArray(dynamicType(j.x))) FROM t_dynamic WHERE j.x IS NOT NULL;

-- Rows 3 and 6 (`1.0` and `true`) match the first four comparisons, rows 8 and 9 (`[true]`, `[1]`) the next two, row 6 the last two.
SELECT count() FROM t_dynamic WHERE j.x = 1.0;
SELECT count() FROM t_dynamic WHERE j.x = 1.0 SETTINGS use_skip_indexes = 0;
SELECT count() FROM t_dynamic WHERE j.x = true;
SELECT count() FROM t_dynamic WHERE j.x = true SETTINGS use_skip_indexes = 0;
SELECT count() FROM t_dynamic WHERE j.x = '1';
SELECT count() FROM t_dynamic WHERE j.x = '1' SETTINGS use_skip_indexes = 0;
SELECT count() FROM t_dynamic WHERE j.x::Float64 = 1;
SELECT count() FROM t_dynamic WHERE j.x::Float64 = 1 SETTINGS use_skip_indexes = 0;
SELECT count() FROM t_dynamic WHERE has(j.a::Array(Float64), 1);
SELECT count() FROM t_dynamic WHERE has(j.a::Array(Float64), 1) SETTINGS use_skip_indexes = 0;
SELECT count() FROM t_dynamic WHERE startsWith(j.a, [1]);
SELECT count() FROM t_dynamic WHERE startsWith(j.a, [1]) SETTINGS use_skip_indexes = 0;
SELECT count() FROM t_dynamic WHERE j.x::String = 'yes' SETTINGS bool_true_representation = 'yes';
SELECT count() FROM t_dynamic WHERE j.x::String = 'yes' SETTINGS bool_true_representation = 'yes', use_skip_indexes = 0;
SELECT count() FROM t_dynamic WHERE j.x::String IN ('yes', 'zzz') SETTINGS bool_true_representation = 'yes';
SELECT count() FROM t_dynamic WHERE j.x::String IN ('yes', 'zzz') SETTINGS bool_true_representation = 'yes', use_skip_indexes = 0;
SELECT count() FROM t_dynamic WHERE j.x = 1.0 SETTINGS force_data_skipping_indices = 'idx'; -- { serverError INDEX_NOT_USED }

-- A string search on the path and the `.:String` subcolumn read only `String` values, so they still use the index.
SELECT count() FROM t_dynamic WHERE hasToken(j.s, 'hello') SETTINGS dynamic_throw_on_type_mismatch = 0, force_data_skipping_indices = 'idx';
SELECT count() FROM t_dynamic WHERE hasToken(j.s, 'hello') SETTINGS dynamic_throw_on_type_mismatch = 0, use_skip_indexes = 0;
SELECT count() FROM t_dynamic WHERE hasTokenOrNull(j.s, 'two') SETTINGS dynamic_throw_on_type_mismatch = 0, force_data_skipping_indices = 'idx';
SELECT count() FROM t_dynamic WHERE match(j.s, 'one two three') SETTINGS dynamic_throw_on_type_mismatch = 0, force_data_skipping_indices = 'idx';
SELECT count() FROM t_dynamic WHERE fullMatch(j.s, 'one two three') SETTINGS dynamic_throw_on_type_mismatch = 0, force_data_skipping_indices = 'idx';
SELECT count() FROM t_dynamic WHERE j.s ILIKE '%THREE%' SETTINGS use_text_index_like_evaluation_by_dictionary_scan = 1, dynamic_throw_on_type_mismatch = 0, force_data_skipping_indices = 'idx';
SELECT count() FROM t_dynamic WHERE position(j.s, 'three') > 0 SETTINGS use_text_index_like_evaluation_by_dictionary_scan = 1, dynamic_throw_on_type_mismatch = 0, force_data_skipping_indices = 'idx';
SELECT count() FROM t_dynamic WHERE countSubstrings(j.s, 'three') > 0 SETTINGS use_text_index_like_evaluation_by_dictionary_scan = 1, dynamic_throw_on_type_mismatch = 0, force_data_skipping_indices = 'idx';
SELECT count() FROM t_dynamic WHERE j.s.:String = 'hello' SETTINGS force_data_skipping_indices = 'idx';
SELECT count() FROM t_dynamic WHERE j.s.:String IN ('hello', 'zzz') SETTINGS force_data_skipping_indices = 'idx';

CREATE TABLE t_typed (id UInt64, j JSON(v Variant(Bool, Float64), t Tuple(a Dynamic), f Float64, w Variant(String, Int64)),
    INDEX idx JSONAllValues(j) TYPE text(tokenizer = 'splitByNonAlpha'))
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;

INSERT INTO t_typed VALUES (1, '{"v": true, "t": {"a": true}, "f": 2.5, "w": "one two three"}'), (2, '{"v": 7.5, "t": {"a": 7.5}, "f": 3.5, "w": 7}');

-- Row 1 matches both: its `Bool` alternative and its `Dynamic` element hold `true`.
SELECT count() FROM t_typed WHERE j.v = 1;
SELECT count() FROM t_typed WHERE j.v = 1 SETTINGS use_skip_indexes = 0;
SELECT count() FROM t_typed WHERE j.t = tuple(1);
SELECT count() FROM t_typed WHERE j.t = tuple(1) SETTINGS use_skip_indexes = 0;

-- A path of one type still uses the index.
SELECT count() FROM t_typed WHERE j.f = 3.5 SETTINGS force_data_skipping_indices = 'idx';

-- A string search on a `Variant` path still uses the index.
SELECT count() FROM t_typed WHERE hasToken(j.w, 'two') SETTINGS variant_throw_on_type_mismatch = 0, force_data_skipping_indices = 'idx';

CREATE TABLE t_tokens (id UInt64, j JSON(v Variant(Array(String), String)), INDEX idx JSONAllValues(j) TYPE text(tokenizer = 'array'))
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;

INSERT INTO t_tokens VALUES (1, '{"v": ["abc"]}'), (2, '{"v": "xyz"}');

-- `hasAllTokens` and `hasPhrase` also take an array, whose elements are its tokens, while the index holds the text `['abc']`.
SELECT count() FROM t_tokens WHERE hasAllTokens(j.v, 'abc', 'array');
SELECT count() FROM t_tokens WHERE hasAllTokens(j.v, 'abc', 'array') SETTINGS use_skip_indexes = 0;
SELECT count() FROM t_tokens WHERE hasPhrase(j.v, 'abc', 'array');
SELECT count() FROM t_tokens WHERE hasPhrase(j.v, 'abc', 'array') SETTINGS use_skip_indexes = 0;

CREATE TABLE t_string (id UInt64, j JSON, INDEX idx JSONAllValues(j) TYPE text(tokenizer = 'splitByNonAlpha'))
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;

INSERT INTO t_string VALUES (1, '{"i": 1}'), (2, '{"b": true}'), (3, '{"d": "2020-01-01"}'), (4, '{"a": [1, 2]}'),
    (5, '{"s": "hello"}'), (6, '{"s": "world"}'), (7, '{"n": 42}'), (8, '{"n": 7}'), (9, '{"fa": [1.2345]}');

SELECT dynamicType(j.i), dynamicType(j.b), dynamicType(j.d), dynamicType(j.a), dynamicType(j.n) FROM t_string WHERE id IN (1, 2, 3, 4, 7) ORDER BY id;

-- Each constant converts to the stored value, whose text has other tokens: `1`, `true`, `2020-01-01`, `[1,2]`.
SELECT count() FROM t_string WHERE j.i = '01';
SELECT count() FROM t_string WHERE j.i = '01' SETTINGS use_skip_indexes = 0;
SELECT count() FROM t_string WHERE j.b = '1';
SELECT count() FROM t_string WHERE j.b = '1' SETTINGS use_skip_indexes = 0;
SELECT count() FROM t_string WHERE j.d = '20200101';
SELECT count() FROM t_string WHERE j.d = '20200101' SETTINGS use_skip_indexes = 0;
SELECT count() FROM t_string WHERE j.a = '[01, 2]';
SELECT count() FROM t_string WHERE j.a = '[01, 2]' SETTINGS use_skip_indexes = 0;

-- These constants keep their tokens in every conversion, and a cast to `String` has the index's text by default.
SELECT count() FROM t_string WHERE j.s = 'hello' SETTINGS force_data_skipping_indices = 'idx';
SELECT count() FROM t_string WHERE j.s = 'hello' SETTINGS use_skip_indexes = 0;
SELECT count() FROM t_string WHERE j.n = '42' SETTINGS force_data_skipping_indices = 'idx';
SELECT count() FROM t_string WHERE j.n = '42' SETTINGS use_skip_indexes = 0;
SELECT count() FROM t_string WHERE j.d = '2020-01-01' SETTINGS force_data_skipping_indices = 'idx';
SELECT count() FROM t_string WHERE j.d = '2020-01-01' SETTINGS use_skip_indexes = 0;
SELECT count() FROM t_string WHERE j.b::String = 'true' SETTINGS force_data_skipping_indices = 'idx';
SELECT count() FROM t_string WHERE j.s::String IN ('hello', 'zzz') SETTINGS force_data_skipping_indices = 'idx';
SELECT count() FROM t_string WHERE j.b::String = 'true' SETTINGS bool_true_representation = 'yes', force_data_skipping_indices = 'idx'; -- { serverError INDEX_NOT_USED }
SELECT count() FROM t_string WHERE j.fa::String = '[1.23]' SETTINGS output_format_float_precision = 2;
SELECT count() FROM t_string WHERE j.fa::String = '[1.23]' SETTINGS output_format_float_precision = 2, use_skip_indexes = 0;
-- Settings that do not change the text of a value keep the index for a cast to `String`.
SELECT count() FROM t_string WHERE j.b::String = 'true' SETTINGS format_csv_delimiter = ';', output_format_json_quote_denormals = 1, force_data_skipping_indices = 'idx';
SELECT count() FROM t_string WHERE j.s::String IN ('hello', 'zzz') SETTINGS format_csv_delimiter = ';', output_format_pretty_max_rows = 5, force_data_skipping_indices = 'idx';

CREATE TABLE t_zero (id UInt64, j JSON(v Variant(Float64, String), w Variant(FixedString(4), Int64)),
    INDEX idx JSONAllValues(j) TYPE text(tokenizer = 'array'))
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;

INSERT INTO t_zero VALUES (1, '{"v": -0.0}'), (2, '{"v": "zzz"}'), (3, '{"w": "ab"}');

-- `-0` equals `0`, and the `array` tokenizer keeps the sign.
SELECT count() FROM t_zero WHERE j.v = '0';
SELECT count() FROM t_zero WHERE j.v = '0' SETTINGS use_skip_indexes = 0;
SELECT count() FROM t_zero WHERE j.v = 'zzz' SETTINGS force_data_skipping_indices = 'idx';
SELECT count() FROM t_zero WHERE j.v::String = 'zzz' SETTINGS force_data_skipping_indices = 'idx';
SELECT count() FROM t_zero WHERE j.v::String IN ('zzz', 'yyy') SETTINGS force_data_skipping_indices = 'idx';

-- The index holds `ab` padded with zero bytes, which a cast to `String` drops.
SELECT count() FROM t_zero WHERE j.w::String = 'ab';
SELECT count() FROM t_zero WHERE j.w::String = 'ab' SETTINGS use_skip_indexes = 0;

-- The index holds `['O\'Brien']`, while a cast to `String` writes `['O''Brien']` with this setting.
INSERT INTO t_zero VALUES (4, '{"a": ["O\'Brien"]}');
SELECT count() FROM t_zero WHERE j.a::String = '[''O''''Brien'']' SETTINGS output_format_values_escape_quote_with_quote = 1;
SELECT count() FROM t_zero WHERE j.a::String = '[''O''''Brien'']' SETTINGS output_format_values_escape_quote_with_quote = 1, use_skip_indexes = 0;

-- A constant longer than a `FixedString` alternative: it equals a padded value if the rest of it is zero bytes.
INSERT INTO t_zero VALUES (5, '{"w": 12345}');
SELECT count() FROM t_zero WHERE j.w = '12345';
SELECT count() FROM t_zero WHERE j.w = '12345' SETTINGS use_skip_indexes = 0;

SET allow_suspicious_variant_types = 1;
CREATE TABLE t_fixed (id UInt64, j JSON(w Variant(FixedString(4), String)), INDEX idx JSONAllValues(j) TYPE text(tokenizer = 'array'))
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;

INSERT INTO t_fixed SELECT 1, CAST(tuple(toFixedString('ab', 4)), 'Tuple(w Variant(FixedString(4), String))');
INSERT INTO t_fixed VALUES (2, '{"w": "abcde"}');
SELECT count() FROM t_fixed WHERE j.w = 'ab\0\0\0';
SELECT count() FROM t_fixed WHERE j.w = 'ab\0\0\0' SETTINGS use_skip_indexes = 0;
SELECT count() FROM t_fixed WHERE j.w = 'abcde';
SELECT count() FROM t_fixed WHERE j.w = 'abcde' SETTINGS use_skip_indexes = 0;

CREATE TABLE t_object (id UInt64, j JSON(o Variant(JSON(a Float64), Int64)), INDEX idx JSONAllValues(j) TYPE text(tokenizer = 'array'))
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;

INSERT INTO t_object SELECT 1, CAST(tuple(CAST(CAST(map('a', inf), 'JSON(a Float64)'), 'Variant(JSON(a Float64), Int64)')), 'Tuple(o Variant(JSON(a Float64), Int64))');
INSERT INTO t_object SELECT 2, '{"o": 5}';

-- The index holds `{"a":"inf"}`, while a cast to `String` writes `{"a":null}`.
SELECT count() FROM t_object WHERE j.o::String = '{"a":null}';
SELECT count() FROM t_object WHERE j.o::String = '{"a":null}' SETTINGS use_skip_indexes = 0;

-- A `Dynamic` value can be an array of objects, which a cast to `String` writes with the JSON output settings.
INSERT INTO t_object VALUES (3, '{"a": [{"n": 42}]}'), (4, '{"a": [{"f": 1.5}]}'), (5, '{"a": [{"s": "x/y"}]}');
INSERT INTO t_object SETTINGS json_type_escape_dots_in_keys = 1 VALUES (6, '{"a": [{"x.y": 1}]}');
SELECT count() FROM t_object WHERE j.a::String = '[''{"n":42}'']' SETTINGS force_data_skipping_indices = 'idx';
SELECT count() FROM t_object WHERE j.a::String = '[''{"n":"42"}'']' SETTINGS output_format_json_quote_64bit_integers = 1;
SELECT count() FROM t_object WHERE j.a::String = '[''{"n":"42"}'']' SETTINGS output_format_json_quote_64bit_integers = 1, use_skip_indexes = 0;
SELECT count() FROM t_object WHERE j.a::String = '[''{"f":"1.5"}'']' SETTINGS output_format_json_quote_64bit_floats = 1;
SELECT count() FROM t_object WHERE j.a::String = '[''{"f":"1.5"}'']' SETTINGS output_format_json_quote_64bit_floats = 1, use_skip_indexes = 0;
SELECT count() FROM t_object WHERE j.a::String = '[''{"s":"x/y"}'']' SETTINGS output_format_json_escape_forward_slashes = 0;
SELECT count() FROM t_object WHERE j.a::String = '[''{"s":"x/y"}'']' SETTINGS output_format_json_escape_forward_slashes = 0, use_skip_indexes = 0;
SELECT count() FROM t_object WHERE j.a::String = '[''{"x.y":1}'']' SETTINGS json_type_escape_dots_in_keys = 1;
SELECT count() FROM t_object WHERE j.a::String = '[''{"x.y":1}'']' SETTINGS json_type_escape_dots_in_keys = 1, use_skip_indexes = 0;

-- A constant longer than a `LowCardinality(FixedString)` alternative.
CREATE TABLE t_lc_fixed (id UInt64, j JSON(w Variant(LowCardinality(FixedString(4)), Int64)), INDEX idx JSONAllValues(j) TYPE text(tokenizer = 'array'))
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;

INSERT INTO t_lc_fixed VALUES (1, '{"w": 12345}');
SELECT count() FROM t_lc_fixed WHERE j.w = '12345';
SELECT count() FROM t_lc_fixed WHERE j.w = '12345' SETTINGS use_skip_indexes = 0;

-- The preprocessor rejects `true`, the text of a `Bool` that equals `'1'`.
CREATE TABLE t_preprocessor (id UInt64, j JSON, INDEX idx JSONAllValues(j) TYPE text(tokenizer = 'array', preprocessor = toString(toUInt64(JSONAllValues(j)))))
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;

INSERT INTO t_preprocessor VALUES (1, '{"x": 1}');
SELECT count() FROM t_preprocessor WHERE j.x = '1';
SELECT count() FROM t_preprocessor WHERE j.x = '1' SETTINGS use_skip_indexes = 0;

DROP TABLE t_dynamic;
DROP TABLE t_typed;
DROP TABLE t_tokens;
DROP TABLE t_string;
DROP TABLE t_zero;
DROP TABLE t_fixed;
DROP TABLE t_object;
DROP TABLE t_lc_fixed;
DROP TABLE t_preprocessor;
