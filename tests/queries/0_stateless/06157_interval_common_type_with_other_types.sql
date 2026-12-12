-- An interval and a value of another type have no common supertype: the result is an array of `Variant`.
SET use_variant_as_common_type = 1;

SELECT toTypeName(array(toIntervalDay(1), toUUID('00000000-0000-0000-0000-000000000001')));
SELECT toTypeName(array(toIntervalDay(1), 1));
SELECT toTypeName(array(toIntervalDay(1), toIntervalHour(2))), array(toIntervalDay(1), toIntervalHour(2));
SELECT toTypeName(array(toIntervalDay(1), NULL));

SELECT toTypeName(array(toIntervalDay(1), 1)) SETTINGS use_variant_as_common_type = 0; -- { serverError NO_COMMON_TYPE }
