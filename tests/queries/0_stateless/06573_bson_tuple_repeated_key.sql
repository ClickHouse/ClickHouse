-- A BSON document that repeats a key of a named `Tuple` is rejected with an error that the row skipping settings handle.

-- All the rows of a statement are read into one block.
SET input_format_parallel_parsing = 0;

-- {"t": {"a": 2, "a": 3}}
SELECT t FROM format(BSONEachRow, 't Tuple(a Int32, b Int32)', unhex('1b0000000374001300000010610002000000106100030000000000')); -- { serverError INCORRECT_DATA }
SELECT t FROM format(BSONEachRow, 't Tuple(a Int32, b Int32)', unhex('1b0000000374001300000010610002000000106100030000000000'))
SETTINGS input_format_skip_duplicated_fields = 1; -- { serverError INCORRECT_DATA }

-- {"t": [{"a": 1, "a": 2, "b": 3}]}
SELECT t FROM format(BSONEachRow, 't Array(Tuple(a Int32, b Int32))', unhex('2a000000047400220000000330001a000000106100010000001061000200000010620003000000000000')); -- { serverError INCORRECT_DATA }

-- {"t": {"a": 1, "b": 10}}, {"t": {"a": 2, "a": 3}}, {"t": {"b": 40, "a": 4}}
SELECT t.a, t.b FROM format(BSONEachRow, 't Tuple(a Int32, b Int32)', unhex(
    '1b00000003740013000000106100010000001062000a0000000000' ||
    '1b0000000374001300000010610002000000106100030000000000' ||
    '1b0000000374001300000010620028000000106100040000000000'))
SETTINGS input_format_allow_errors_num = 1;

-- {"t": {"a": 1, "b": 10}}, {"t": {"a": 2, "b": 3, "b": 4}}, {"t": {"b": 40, "a": 4}}
SELECT t.a, t.b FROM format(BSONEachRow, 't Tuple(a Int32, b Int32)', unhex(
    '1b00000003740013000000106100010000001062000a0000000000' ||
    '220000000374001a0000001061000200000010620003000000106200040000000000' ||
    '1b0000000374001300000010620028000000106100040000000000'))
SETTINGS input_format_allow_errors_num = 1;

-- The skipped row is the last one: {"t": {"a": 1, "b": 10}}, {"t": {"a": 2, "a": 3, "b": 4}}
-- The part stores every element separately, so reading it back checks that they have the same number of rows.
DROP TABLE IF EXISTS bson_tuple_repeated_key;
CREATE TABLE bson_tuple_repeated_key (t Tuple(a Int32, b Int32)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO bson_tuple_repeated_key SELECT t FROM format(BSONEachRow, 't Tuple(a Int32, b Int32)', unhex(
    '1b00000003740013000000106100010000001062000a0000000000' ||
    '220000000374001a0000001061000200000010610003000000106200040000000000'))
SETTINGS input_format_allow_errors_num = 1;
SELECT t.a, t.b FROM bson_tuple_repeated_key;
DROP TABLE bson_tuple_repeated_key;
