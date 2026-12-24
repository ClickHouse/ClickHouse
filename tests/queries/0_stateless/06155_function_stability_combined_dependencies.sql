-- A function can depend on a time zone and on the configuration at once: each setting allows only its own kind,
-- see `allow_unstable_functions_in_keys` and `allow_time_zone_dependent_functions_in_keys`.

DROP TABLE IF EXISTS t_stability;

-- The text of a `DateTime64` without a time zone depends on the default time zone and on
-- `date_time_64_output_format_cut_trailing_zeros_align_to_groups_of_thousands`.
SET allow_unstable_functions_in_keys = 1, allow_time_zone_dependent_functions_in_keys = 0;
CREATE TABLE t_stability (ts DateTime64(3)) ENGINE = MergeTree ORDER BY toString(ts); -- { serverError BAD_ARGUMENTS }
SET allow_unstable_functions_in_keys = 0, allow_time_zone_dependent_functions_in_keys = 1;
CREATE TABLE t_stability (ts DateTime64(3)) ENGINE = MergeTree ORDER BY toString(ts); -- { serverError BAD_ARGUMENTS }
SET allow_unstable_functions_in_keys = 1, allow_time_zone_dependent_functions_in_keys = 1;
CREATE TABLE t_stability (ts DateTime64(3)) ENGINE = MergeTree ORDER BY toString(ts);
DROP TABLE t_stability;

SET allow_unstable_functions_in_keys = 0, allow_time_zone_dependent_functions_in_keys = 0;

-- A text is put into a `Dynamic` as it is or with the inference of its type, depending on `cast_string_to_dynamic_use_inference`.
CREATE TABLE t_stability (s String) ENGINE = MergeTree ORDER BY dynamicType(CAST(s AS Dynamic)); -- { serverError BAD_ARGUMENTS }
-- A value of a `Variant` keeps its type.
CREATE TABLE t_stability (v Variant(String, UInt64)) ENGINE = MergeTree ORDER BY dynamicType(CAST(v AS Dynamic));
DROP TABLE t_stability;

-- A `Dynamic` can hold an interval, which is added to a point in time in the default time zone.
CREATE TABLE t_stability (d Dynamic, i Dynamic) ENGINE = MergeTree ORDER BY CAST(d + i AS Nullable(Int64)) SETTINGS allow_nullable_key = 1; -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_stability (d Dynamic, i Dynamic) ENGINE = MergeTree ORDER BY CAST(d * i AS Nullable(Int64)) SETTINGS allow_nullable_key = 1;
DROP TABLE t_stability;
