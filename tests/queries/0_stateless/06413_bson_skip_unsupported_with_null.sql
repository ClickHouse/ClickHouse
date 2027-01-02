SET input_format_bson_skip_fields_with_unsupported_types_in_schema_inference = 1;
SET input_format_parallel_parsing = 0;

-- {a: 1, u: /x/i} and {a: 2, u: null}, in both orders.
SELECT * FROM format(BSONEachRow, x'13000000106100010000000b750078006900000f000000106100020000000a750000');
SELECT * FROM format(BSONEachRow, x'0f000000106100020000000a75000013000000106100010000000b75007800690000');

-- A null-only field without an unsupported value must still fail inference.
SELECT * FROM format(BSONEachRow, x'0f000000106100020000000a750000'); -- { serverError CANNOT_EXTRACT_TABLE_STRUCTURE }
