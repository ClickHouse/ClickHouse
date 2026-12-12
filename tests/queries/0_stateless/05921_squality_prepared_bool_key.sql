SET in_null_as_unknown = 1;

SELECT [toNullable(toUInt8(2))] IN [true];
SELECT count() FROM numbers(1) WHERE [toNullable(toUInt8(2))] IN [true];
SELECT [toNullable(toUInt8(2))] IN (SELECT [true]); -- { serverError NOT_IMPLEMENTED }

DROP TABLE IF EXISTS squality_prepared_bool_key_set;
CREATE TABLE squality_prepared_bool_key_set (k Array(Bool)) ENGINE = Set;
INSERT INTO squality_prepared_bool_key_set VALUES ([true]);
SELECT [toNullable(toUInt8(2))] IN squality_prepared_bool_key_set; -- { serverError NOT_IMPLEMENTED }
DROP TABLE squality_prepared_bool_key_set;
