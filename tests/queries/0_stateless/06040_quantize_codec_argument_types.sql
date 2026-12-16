-- The `Quantized(...)` column codec checks the types of its arguments at DDL time, before it looks at their values.
-- It takes two to four arguments; the method is a string literal and the number of dimensions is an unsigned integer
-- literal. The meaning of the third and the fourth argument depends on the method:
-- `Quantized('prefix', dimensions, leading_dimensions, 'int8'|'bf16')` and `Quantized('product', dimensions, nbits, m)`
-- (docs/reference/statements/create/table/codec.mdx, section "Quantized", and
-- docs/reference/engines/table-engines/mergetree-family/annindexes.mdx, "Vector search with quantized codecs").
-- The existing negative tests only ever pass well-typed literals carrying an out-of-range value, so the type check of
-- each individual argument position is untested. Here every position in turn gets an argument that is not a literal at
-- all (a bare identifier) and a literal of the wrong type, and each one must be rejected on its own.

SET enable_quantized_codec = 1;

DROP TABLE IF EXISTS quantize_arg_types;

-- A fifth argument is a syntax error, even on top of the otherwise valid four-argument `product` form.
CREATE TABLE quantize_arg_types (id UInt32, vec Array(Float32) CODEC(Quantized('product', 8, 8, 2, 1))) ENGINE = MergeTree ORDER BY id; -- { serverError ILLEGAL_SYNTAX_FOR_CODEC_TYPE }

-- The method (first argument) must be a string literal, and an identifier is not one.
CREATE TABLE quantize_arg_types (id UInt32, vec Array(Float32) CODEC(Quantized(not_a_literal, 8))) ENGINE = MergeTree ORDER BY id; -- { serverError ILLEGAL_CODEC_PARAMETER }

-- The number of dimensions (second argument) must be an unsigned integer literal, and an identifier is not one.
CREATE TABLE quantize_arg_types (id UInt32, vec Array(Float32) CODEC(Quantized('int8', not_a_literal))) ENGINE = MergeTree ORDER BY id; -- { serverError ILLEGAL_CODEC_PARAMETER }

-- `prefix`: the number of leading dimensions (third argument) must be an unsigned integer literal; neither an
-- identifier nor a string literal spelling the number is accepted.
CREATE TABLE quantize_arg_types (id UInt32, vec Array(Float32) CODEC(Quantized('prefix', 8, not_a_literal, 'int8'))) ENGINE = MergeTree ORDER BY id; -- { serverError ILLEGAL_CODEC_PARAMETER }
CREATE TABLE quantize_arg_types (id UInt32, vec Array(Float32) CODEC(Quantized('prefix', 8, 'four', 'int8'))) ENGINE = MergeTree ORDER BY id; -- { serverError ILLEGAL_CODEC_PARAMETER }

-- `prefix`: the format (fourth argument) must be a string literal; neither an identifier nor a number is accepted.
CREATE TABLE quantize_arg_types (id UInt32, vec Array(Float32) CODEC(Quantized('prefix', 8, 4, not_a_literal))) ENGINE = MergeTree ORDER BY id; -- { serverError ILLEGAL_CODEC_PARAMETER }
CREATE TABLE quantize_arg_types (id UInt32, vec Array(Float32) CODEC(Quantized('prefix', 8, 4, 16))) ENGINE = MergeTree ORDER BY id; -- { serverError ILLEGAL_CODEC_PARAMETER }

-- `product`: the number of bits per code (third argument) must be an unsigned integer literal.
CREATE TABLE quantize_arg_types (id UInt32, vec Array(Float32) CODEC(Quantized('product', 8, not_a_literal, 2))) ENGINE = MergeTree ORDER BY id; -- { serverError ILLEGAL_CODEC_PARAMETER }
CREATE TABLE quantize_arg_types (id UInt32, vec Array(Float32) CODEC(Quantized('product', 8, 'eight', 2))) ENGINE = MergeTree ORDER BY id; -- { serverError ILLEGAL_CODEC_PARAMETER }

-- `product`: the number of subspaces m (fourth argument) must be an unsigned integer literal.
CREATE TABLE quantize_arg_types (id UInt32, vec Array(Float32) CODEC(Quantized('product', 8, 8, not_a_literal))) ENGINE = MergeTree ORDER BY id; -- { serverError ILLEGAL_CODEC_PARAMETER }
CREATE TABLE quantize_arg_types (id UInt32, vec Array(Float32) CODEC(Quantized('product', 8, 8, 'two'))) ENGINE = MergeTree ORDER BY id; -- { serverError ILLEGAL_CODEC_PARAMETER }

-- The same argument positions with well-typed literals are accepted and the codecs work, so the errors above are
-- about the types of the arguments and not about their values or about the number of arguments.
CREATE TABLE quantize_arg_types (id UInt32,
    flat Array(Float32) CODEC(Quantized('int8', 8)),
    prefixed Array(Float32) CODEC(Quantized('prefix', 8, 4, 'int8')),
    pq Array(Float32) CODEC(Quantized('product', 8, 8, 2))) ENGINE = MergeTree ORDER BY id;
INSERT INTO quantize_arg_types SELECT 1, arrayMap(j -> toFloat32(j), range(8)), arrayMap(j -> toFloat32(j), range(8)), arrayMap(j -> toFloat32(j), range(8));
SELECT 'well_typed_arguments_accepted', count() FROM quantize_arg_types;

DROP TABLE quantize_arg_types;
