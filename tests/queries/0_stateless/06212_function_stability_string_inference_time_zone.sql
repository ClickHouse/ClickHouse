-- A text parsed with the inference of its type into a `Variant` or a `Dynamic` depends on the settings of the inference,
-- and also on the default time zone, if a point in time without a time zone can be the result.
SET allow_unstable_functions_in_keys = 1;
SET allow_time_zone_dependent_functions_in_keys = 0;
SET allow_experimental_variant_type = 1;
SET allow_experimental_dynamic_type = 1;
SET allow_suspicious_variant_types = 1;

DROP TABLE IF EXISTS t_stability;
CREATE TABLE t_stability (s String) ENGINE = MergeTree
ORDER BY toUInt32(variantElement(CAST(s AS Variant(DateTime, UInt64)), 'DateTime'))
SETTINGS allow_nullable_key = 1; -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_stability (s String) ENGINE = MergeTree
ORDER BY toUInt32(dynamicElement(CAST(s AS Dynamic), 'DateTime'))
SETTINGS allow_nullable_key = 1; -- { serverError BAD_ARGUMENTS }

-- A point in time with an explicit fixed time zone is read in the same way with any default time zone.
CREATE TABLE t_stability (s String) ENGINE = MergeTree
ORDER BY toUInt32(variantElement(CAST(s AS Variant(DateTime('UTC'), UInt64)), 'DateTime(\'UTC\')'))
SETTINGS allow_nullable_key = 1;
DROP TABLE t_stability;

-- The settings of the inference are still checked.
SET allow_unstable_functions_in_keys = 0;
SET allow_time_zone_dependent_functions_in_keys = 1;
CREATE TABLE t_stability (s String) ENGINE = MergeTree
ORDER BY toUInt32(variantElement(CAST(s AS Variant(DateTime('UTC'), UInt64)), 'DateTime(\'UTC\')'))
SETTINGS allow_nullable_key = 1; -- { serverError BAD_ARGUMENTS }
