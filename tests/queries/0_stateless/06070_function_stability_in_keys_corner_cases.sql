-- Corner cases of the check of the functions in the keys and the skip indices of a `MergeTree` table,
-- see `allow_unstable_functions_in_keys` and `allow_time_zone_dependent_functions_in_keys`.

SET allow_unstable_functions_in_keys = 0;
SET allow_time_zone_dependent_functions_in_keys = 0;
SET enable_time_time64_type = 1;

DROP TABLE IF EXISTS t_stability;

SELECT 'not allowed';
-- `date_time_64_output_format_cut_trailing_zeros_align_to_groups_of_thousands` changes the text of a `Time64`.
CREATE TABLE t_stability (t Time64(6)) ENGINE = MergeTree ORDER BY toString(t); -- { serverError BAD_ARGUMENTS }
-- The settings `formatdatetime_*` change the output of these formatters.
CREATE TABLE t_stability (t DateTime('UTC')) ENGINE = MergeTree ORDER BY formatDateTime(t, '%M', 'UTC'); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_stability (t DateTime('UTC')) ENGINE = MergeTree ORDER BY formatDateTime(t, '%Y %c', 'UTC'); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_stability (t DateTime64(3, 'UTC')) ENGINE = MergeTree ORDER BY formatDateTime(t, '%f', 'UTC'); -- { serverError BAD_ARGUMENTS }
-- A date is formatted in the default time zone, even if a time zone is specified.
CREATE TABLE t_stability (d Date) ENGINE = MergeTree ORDER BY formatDateTimeInJodaSyntax(d, 'zzzz', 'UTC'); -- { serverError BAD_ARGUMENTS }
-- A date with a time of day is the midnight of the date in the default time zone plus the time.
CREATE TABLE t_stability (d Date, t Time) ENGINE = MergeTree ORDER BY d + t; -- { serverError BAD_ARGUMENTS }
-- The keys and the values are parsed from a text with `cast_string_to_date_time_mode`, whatever the structure is.
CREATE TABLE t_stability (a Array(Tuple(String, String))) ENGINE = MergeTree ORDER BY CAST(a AS Map(String, DateTime('UTC'))); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_stability (a Tuple(Array(String), Array(String))) ENGINE = MergeTree ORDER BY CAST(a AS Map(String, DateTime('UTC'))); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_stability (m Map(String, String)) ENGINE = MergeTree ORDER BY CAST(m AS Array(Tuple(String, DateTime('UTC')))); -- { serverError BAD_ARGUMENTS }
-- A sampling key that is not in the sorting key.
CREATE TABLE t_stability (id UInt64, t DateTime) ENGINE = MergeTree ORDER BY id SAMPLE BY intHash32(toStartOfDay(t))
    SETTINGS compatibility_allow_sampling_expression_not_in_primary_key = 1; -- { serverError BAD_ARGUMENTS }
-- The arithmetic of tuples applies the operator to their elements.
CREATE TABLE t_stability (d DateTime) ENGINE = MergeTree ORDER BY toUInt32((tuple(d) + tuple(INTERVAL 1 DAY)).1); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_stability (d DateTime) ENGINE = MergeTree ORDER BY toUInt32((tuple(d) - tuple(INTERVAL 1 MONTH)).1); -- { serverError BAD_ARGUMENTS }
-- The arithmetic of arrays applies the operator to their elements.
CREATE TABLE t_stability (d DateTime) ENGINE = MergeTree ORDER BY toUInt32(([tuple(d)] + [tuple(INTERVAL 1 DAY)])[1].1); -- { serverError BAD_ARGUMENTS }
-- The intervals of a tuple are added one by one.
CREATE TABLE t_stability (d DateTime) ENGINE = MergeTree ORDER BY toUInt32(addTupleOfIntervals(d, tuple(INTERVAL 1 DAY))); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_stability (d DateTime) ENGINE = MergeTree ORDER BY toUInt32(subtractTupleOfIntervals(d, tuple(INTERVAL 1 MONTH))); -- { serverError BAD_ARGUMENTS }
-- The preprocessor and the postprocessor of a text index determine the stored tokens.
CREATE TABLE t_stability (s String, INDEX i s TYPE text(tokenizer = splitByNonAlpha, preprocessor = removeGarbageParametersFromURL(s)))
    ENGINE = MergeTree ORDER BY tuple(); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_stability (s String, INDEX i s TYPE text(tokenizer = splitByNonAlpha, postprocessor = removeGarbageParametersFromURL(s)))
    ENGINE = MergeTree ORDER BY tuple(); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_stability (s String) ENGINE = MergeTree ORDER BY tuple();
ALTER TABLE t_stability ADD INDEX i s TYPE text(tokenizer = splitByNonAlpha, preprocessor = removeGarbageParametersFromURL(s)); -- { serverError BAD_ARGUMENTS }
DROP TABLE t_stability;

SELECT 'allowed';
CREATE TABLE t_stability (t Time, t64 Time64(3)) ENGINE = MergeTree ORDER BY (addSeconds(t, 1), addMinutes(t64, 1));
DROP TABLE t_stability;
CREATE TABLE t_stability (d Date, d32 Date32) ENGINE = MergeTree ORDER BY (toUnixTimestamp(d), toUnixTimestamp(d32));
DROP TABLE t_stability;
CREATE TABLE t_stability (x UInt32) ENGINE = MergeTree ORDER BY fromUnixTimestamp(x);
DROP TABLE t_stability;
CREATE TABLE t_stability (t DateTime('UTC')) ENGINE = MergeTree ORDER BY formatDateTime(t, '%Y-%m-%d %H:%i:%S %%M', 'UTC');
DROP TABLE t_stability;
CREATE TABLE t_stability (d Date32) ENGINE = MergeTree ORDER BY toStartOfInterval(d, INTERVAL 1 MONTH, 'Europe/Berlin');
DROP TABLE t_stability;
CREATE TABLE t_stability (a Array(Tuple(String, String))) ENGINE = MergeTree ORDER BY CAST(a AS Map(String, String));
DROP TABLE t_stability;
CREATE TABLE t_stability (d DateTime('UTC')) ENGINE = MergeTree ORDER BY toUInt32((tuple(d) + tuple(INTERVAL 1 DAY)).1);
DROP TABLE t_stability;
CREATE TABLE t_stability (s String, INDEX i s TYPE text(tokenizer = splitByNonAlpha, preprocessor = lower(s), postprocessor = upper(s)))
    ENGINE = MergeTree ORDER BY tuple();
DROP TABLE t_stability;
CREATE TABLE t_stability (a Array(DateTime('UTC'))) ENGINE = MergeTree ORDER BY a + [INTERVAL 1 DAY];
DROP TABLE t_stability;
CREATE TABLE t_stability (d DateTime('UTC')) ENGINE = MergeTree ORDER BY toUInt32(addTupleOfIntervals(d, tuple(INTERVAL 1 DAY)));
DROP TABLE t_stability;
-- The preprocessor of an `Array` index is applied to each element.
CREATE TABLE t_stability (a Array(String), INDEX i a TYPE text(tokenizer = splitByNonAlpha, preprocessor = lower(a)))
    ENGINE = MergeTree ORDER BY tuple();
ALTER TABLE t_stability DROP INDEX i;
ALTER TABLE t_stability ADD INDEX j a TYPE text(tokenizer = splitByNonAlpha, preprocessor = upper(a));
DROP TABLE t_stability;
-- The privileges to use the functions of a transform are not checked again when the index is kept.
SET allow_introspection_functions = 1;
CREATE TABLE t_stability (s String, INDEX i s TYPE text(tokenizer = splitByNonAlpha, postprocessor = demangle(s)))
    ENGINE = MergeTree ORDER BY tuple();
SET allow_introspection_functions = 0;
ALTER TABLE t_stability RENAME COLUMN s TO s2;
DROP TABLE t_stability;

SELECT 'an index that is dropped is not analyzed';
-- Its dictionary no longer exists, so its expression cannot be analyzed again.
DROP TABLE IF EXISTS t_stability_src;
DROP DICTIONARY IF EXISTS d_stability;
CREATE TABLE t_stability_src (id UInt64, parent UInt64) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_stability_src VALUES (1, 0), (2, 1);
CREATE DICTIONARY d_stability (id UInt64, parent UInt64 HIERARCHICAL) PRIMARY KEY id
    SOURCE(CLICKHOUSE(TABLE 't_stability_src' DB currentDatabase())) LIFETIME(0) LAYOUT(FLAT());
SET allow_unstable_functions_in_keys = 1;
CREATE TABLE t_stability (id UInt64, INDEX idx dictGetChildren('d_stability', id) TYPE bloom_filter) ENGINE = MergeTree ORDER BY id;
SET allow_unstable_functions_in_keys = 0;
SET check_table_dependencies = 0;
DROP DICTIONARY d_stability;
ALTER TABLE t_stability DROP INDEX idx;
SELECT count() FROM system.data_skipping_indices WHERE database = currentDatabase() AND table = 't_stability';
DROP TABLE t_stability;
DROP TABLE t_stability_src;
