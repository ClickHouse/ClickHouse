-- A conversion whose result for a valid value depends on the session settings of `CAST` is not allowed in the keys
-- of a `MergeTree` table without `allow_unstable_functions_in_keys`: the settings of the key expression differ
-- between the `CREATE TABLE` and the server that loads the table after a restart.

SET allow_unstable_functions_in_keys = 0;
DROP TABLE IF EXISTS t_conv;

SELECT 'depends on the settings';
-- `cast_string_to_date_time_mode` chooses the parser.
CREATE TABLE t_conv (s String) ENGINE = MergeTree ORDER BY toDateTime(s, 'UTC'); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_conv (s String) ENGINE = MergeTree ORDER BY toUnixTimestamp(s, 'UTC'); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_conv (s String) ENGINE = MergeTree ORDER BY CAST(s AS DateTime('UTC')); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_conv (s String) ENGINE = MergeTree ORDER BY toDateTime64(s, 3, 'UTC'); -- { serverError BAD_ARGUMENTS }
-- `date_time_output_format` and the other `FormatSettings` change the text of a value written by its serialization.
CREATE TABLE t_conv (a Array(DateTime('UTC'))) ENGINE = MergeTree ORDER BY toString(a); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_conv (a Array(DateTime('UTC'))) ENGINE = MergeTree ORDER BY CAST(a AS String); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_conv (b Bool) ENGINE = MergeTree ORDER BY toString(b); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_conv (s String) ENGINE = MergeTree ORDER BY CAST(s AS Array(DateTime('UTC'))); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_conv (t Tuple(Float64, UInt8)) ENGINE = MergeTree ORDER BY toString(t); -- { serverError BAD_ARGUMENTS }
-- `date_time_64_output_format_cut_trailing_zeros_align_to_groups_of_thousands` changes the text of a `DateTime64`.
CREATE TABLE t_conv (t DateTime64(3, 'UTC')) ENGINE = MergeTree ORDER BY toString(t); -- { serverError BAD_ARGUMENTS }

SELECT 'does not depend on the settings';
-- The text of a tuple or an array of integers, strings and dates does not depend on the `FormatSettings`.
CREATE TABLE t_conv (s String, a Array(DateTime('UTC')), t DateTime('UTC'), t64 DateTime64(3, 'UTC'), n UInt64, f Float64,
    k Tuple(UInt64, String, Date), m Map(String, Array(UInt8)))
ENGINE = MergeTree
ORDER BY (parseDateTimeBestEffort(s, 'UTC'), parseDateTime64BestEffortUS(s, 3, 'UTC'), toDate(s), toString(t), toString(n), toString(f),
    CAST(a AS Array(String)), toUnixTimestamp(t), toDateTime(t64), toString(s), toString(k), toString(m), CAST(s AS Array(String)));
DROP TABLE t_conv;
-- A cast of a path of a `JSON` to `String` is the documented way to index it.
CREATE TABLE t_conv (j JSON, INDEX idx j.a::String TYPE bloom_filter) ENGINE = MergeTree ORDER BY tuple();
DROP TABLE t_conv;

SELECT 'allowed with the setting';
SET allow_unstable_functions_in_keys = 1;
CREATE TABLE t_conv (s String, a Array(DateTime('UTC')), t DateTime64(3, 'UTC'))
ENGINE = MergeTree ORDER BY (toDateTime(s, 'UTC'), toString(a), toString(t));
DROP TABLE t_conv;
