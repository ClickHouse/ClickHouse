-- A negative value of a `STREAM CURSOR` leaf is parsed as a minus and an unsigned magnitude. The magnitude of
-- `Int64::min` is one greater than `Int64::max`, and it is accepted, so that a formatted cursor can be parsed back.

SELECT formatQuery('SELECT * FROM t STREAM CURSOR {''1'': {''block_number'': 1, ''block_offset'': -9223372036854775808}}');
SELECT formatQuery(formatQuery('SELECT * FROM t STREAM CURSOR {''1'': {''block_number'': 1, ''block_offset'': -9223372036854775808}}'));
SELECT formatQuery('SELECT * FROM t STREAM CURSOR {''1'': {''block_offset'': -9223372036854775807}}');

SELECT formatQuery('SELECT * FROM t STREAM CURSOR {''1'': {''block_offset'': -9223372036854775809}}'); -- { serverError SYNTAX_ERROR }
SELECT formatQuery('SELECT * FROM t STREAM CURSOR {''1'': {''block_offset'': -18446744073709551615}}'); -- { serverError SYNTAX_ERROR }
