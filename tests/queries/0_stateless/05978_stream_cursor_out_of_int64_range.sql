-- A `STREAM CURSOR` value is parsed as an unsigned integer but stored as `Int64`. A value above the
-- `Int64` range used to be reinterpreted as a negative number, and `INT64_MIN` then overflowed in
-- `limitReadRoundBounds` when the read budget (`max_rows_to_read`) deferred the partition.

SELECT parseQueryToJSON('SELECT * FROM t STREAM CURSOR {''1'': {''block_number'': 9223372036854775808}}'); -- { serverError BAD_ARGUMENTS }
SELECT parseQueryToJSON('SELECT * FROM t STREAM CURSOR {''1'': {''block_number'': 1, ''block_offset'': 18446744073709551615}}'); -- { serverError BAD_ARGUMENTS }

SELECT parseQueryToJSON('SELECT * FROM t STREAM CURSOR {''1'': {''block_number'': 9223372036854775807}}') IS NOT NULL;
