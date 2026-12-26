-- `apply_string_filters_during_scan` pushes the substring that every match of a constant regular expression contains
-- into the scan, for `match` and for conditions that reject the result of `extract`, `extractAll`, `extractGroups` and
-- `extractAllGroupsVertical` on a string without a match. Every query runs with the setting disabled and enabled, and
-- both results must be equal; `sum(length(s))` changes if a substituted empty string leaks into the result.
-- With the setting enabled, a recognized condition must check and replace values.

DROP TABLE IF EXISTS t_string_filter_regexp;
DROP TABLE IF EXISTS t_string_filter_regexp_anchored;

-- The string filters are not applied when the read columns may be written to the columns cache (randomized in tests).
-- With parallel replicas another replica may do the read, and its `ProfileEvents` never reach this query's `query_log` row.
SET use_columns_cache = 0, use_query_condition_cache = 0, enable_parallel_replicas = 0;

CREATE TABLE t_string_filter_regexp (id UInt64, s String, n Nullable(String))
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, ratio_of_defaults_for_sparse_serialization = 1.0;

INSERT INTO t_string_filter_regexp
SELECT number, concat(repeat('x', 256), if(number % 100 = 0, 'needle42', '')) AS v, if(number % 7 = 0, NULL, v)
FROM numbers(100000);

SELECT 'applied';
SELECT 'match', count(), sum(length(s)) FROM t_string_filter_regexp PREWHERE match(s, 'needle([0-9]+)') SETTINGS apply_string_filters_during_scan = 0;
SELECT 'match', count(), sum(length(s)) FROM t_string_filter_regexp PREWHERE match(s, 'needle([0-9]+)') SETTINGS apply_string_filters_during_scan = 1, log_comment = '06412_regexp_applied_match';
SELECT 'extract equals', count(), sum(length(s)) FROM t_string_filter_regexp PREWHERE extract(s, 'needle([0-9]+)') = '42' SETTINGS apply_string_filters_during_scan = 0;
SELECT 'extract equals', count(), sum(length(s)) FROM t_string_filter_regexp PREWHERE extract(s, 'needle([0-9]+)') = '42' SETTINGS apply_string_filters_during_scan = 1, log_comment = '06412_regexp_applied_extract_equals';
SELECT 'equals extract', count(), sum(length(s)) FROM t_string_filter_regexp PREWHERE '42' = extract(s, 'needle([0-9]+)') SETTINGS apply_string_filters_during_scan = 0;
SELECT 'equals extract', count(), sum(length(s)) FROM t_string_filter_regexp PREWHERE '42' = extract(s, 'needle([0-9]+)') SETTINGS apply_string_filters_during_scan = 1, log_comment = '06412_regexp_applied_equals_extract';
SELECT 'notEmpty extract', count(), sum(length(s)) FROM t_string_filter_regexp PREWHERE notEmpty(extract(s, 'needle([0-9]+)')) SETTINGS apply_string_filters_during_scan = 0;
SELECT 'notEmpty extract', count(), sum(length(s)) FROM t_string_filter_regexp PREWHERE notEmpty(extract(s, 'needle([0-9]+)')) SETTINGS apply_string_filters_during_scan = 1, log_comment = '06412_regexp_applied_not_empty_extract';
SELECT 'extract not equals empty', count(), sum(length(s)) FROM t_string_filter_regexp PREWHERE extract(s, 'needle([0-9]+)') != '' SETTINGS apply_string_filters_during_scan = 0;
SELECT 'extract not equals empty', count(), sum(length(s)) FROM t_string_filter_regexp PREWHERE extract(s, 'needle([0-9]+)') != '' SETTINGS apply_string_filters_during_scan = 1, log_comment = '06412_regexp_applied_extract_not_equals_empty';
SELECT 'notEmpty extractGroups', count(), sum(length(s)) FROM t_string_filter_regexp PREWHERE notEmpty(extractGroups(s, 'needle([0-9]+)')) SETTINGS apply_string_filters_during_scan = 0;
SELECT 'notEmpty extractGroups', count(), sum(length(s)) FROM t_string_filter_regexp PREWHERE notEmpty(extractGroups(s, 'needle([0-9]+)')) SETTINGS apply_string_filters_during_scan = 1, log_comment = '06412_regexp_applied_not_empty_extract_groups';
SELECT 'notEmpty extractAll', count(), sum(length(s)) FROM t_string_filter_regexp PREWHERE notEmpty(extractAll(s, 'needle([0-9]+)')) SETTINGS apply_string_filters_during_scan = 0;
SELECT 'notEmpty extractAll', count(), sum(length(s)) FROM t_string_filter_regexp PREWHERE notEmpty(extractAll(s, 'needle([0-9]+)')) SETTINGS apply_string_filters_during_scan = 1, log_comment = '06412_regexp_applied_not_empty_extract_all';
SELECT 'length extractAll', count(), sum(length(s)) FROM t_string_filter_regexp PREWHERE length(extractAll(s, 'needle([0-9]+)')) > 0 SETTINGS apply_string_filters_during_scan = 0;
SELECT 'length extractAll', count(), sum(length(s)) FROM t_string_filter_regexp PREWHERE length(extractAll(s, 'needle([0-9]+)')) > 0 SETTINGS apply_string_filters_during_scan = 1, log_comment = '06412_regexp_applied_length_extract_all';
SELECT 'length extract', count(), sum(length(s)) FROM t_string_filter_regexp PREWHERE 0 < length(extract(s, 'needle([0-9]+)')) SETTINGS apply_string_filters_during_scan = 0;
SELECT 'length extract', count(), sum(length(s)) FROM t_string_filter_regexp PREWHERE 0 < length(extract(s, 'needle([0-9]+)')) SETTINGS apply_string_filters_during_scan = 1, log_comment = '06412_regexp_applied_length_extract';
SELECT 'has extractAll', count(), sum(length(s)) FROM t_string_filter_regexp PREWHERE has(extractAll(s, 'needle([0-9]+)'), '42') SETTINGS apply_string_filters_during_scan = 0;
SELECT 'has extractAll', count(), sum(length(s)) FROM t_string_filter_regexp PREWHERE has(extractAll(s, 'needle([0-9]+)'), '42') SETTINGS apply_string_filters_during_scan = 1, log_comment = '06412_regexp_applied_has_extract_all';
SELECT 'notEmpty extractAllGroupsVertical', count(), sum(length(s)) FROM t_string_filter_regexp PREWHERE notEmpty(extractAllGroupsVertical(s, 'needle([0-9]+)')) SETTINGS apply_string_filters_during_scan = 0;
SELECT 'notEmpty extractAllGroupsVertical', count(), sum(length(s)) FROM t_string_filter_regexp PREWHERE notEmpty(extractAllGroupsVertical(s, 'needle([0-9]+)')) SETTINGS apply_string_filters_during_scan = 1, log_comment = '06412_regexp_applied_not_empty_extract_all_groups_vertical';
SELECT 'extractAll and LIKE', count(), sum(length(s)) FROM t_string_filter_regexp PREWHERE notEmpty(extractAll(s, 'needle([0-9]+)')) AND s LIKE '%needle%' SETTINGS apply_string_filters_during_scan = 0;
SELECT 'extractAll and LIKE', count(), sum(length(s)) FROM t_string_filter_regexp PREWHERE notEmpty(extractAll(s, 'needle([0-9]+)')) AND s LIKE '%needle%' SETTINGS apply_string_filters_during_scan = 1, log_comment = '06412_regexp_applied_extract_all_and_like';
-- Two readers with different literals: `length` lies between the conjunct and its reader.
SELECT 'length extractAll and LIKE', count(), sum(length(s)) FROM t_string_filter_regexp PREWHERE length(extractAll(s, 'xxx+')) > 0 AND s LIKE '%needle%' SETTINGS apply_string_filters_during_scan = 0;
SELECT 'length extractAll and LIKE', count(), sum(length(s)) FROM t_string_filter_regexp PREWHERE length(extractAll(s, 'xxx+')) > 0 AND s LIKE '%needle%' SETTINGS apply_string_filters_during_scan = 1, log_comment = '06412_regexp_applied_length_extract_all_and_like';
SELECT 'match Nullable', count(), sum(length(n)) FROM t_string_filter_regexp PREWHERE match(n, 'needle([0-9]+)') SETTINGS apply_string_filters_during_scan = 0;
SELECT 'match Nullable', count(), sum(length(n)) FROM t_string_filter_regexp PREWHERE match(n, 'needle([0-9]+)') SETTINGS apply_string_filters_during_scan = 1, log_comment = '06412_regexp_applied_match_nullable';

SELECT 'not applied';
-- The empty result of `extract` is accepted.
SELECT 'extract equals empty', count(), sum(length(s)) FROM t_string_filter_regexp PREWHERE extract(s, 'needle([0-9]+)') = '' SETTINGS apply_string_filters_during_scan = 0;
SELECT 'extract equals empty', count(), sum(length(s)) FROM t_string_filter_regexp PREWHERE extract(s, 'needle([0-9]+)') = '' SETTINGS apply_string_filters_during_scan = 1, log_comment = '06412_regexp_not_applied_extract_equals_empty';
-- `extractAllGroupsHorizontal` returns an array of empty arrays on a string without a match.
SELECT 'notEmpty extractAllGroupsHorizontal', count(), sum(length(s)) FROM t_string_filter_regexp PREWHERE notEmpty(extractAllGroupsHorizontal(s, 'needle([0-9]+)')) SETTINGS apply_string_filters_during_scan = 0;
SELECT 'notEmpty extractAllGroupsHorizontal', count(), sum(length(s)) FROM t_string_filter_regexp PREWHERE notEmpty(extractAllGroupsHorizontal(s, 'needle([0-9]+)')) SETTINGS apply_string_filters_during_scan = 1, log_comment = '06412_regexp_not_applied_not_empty_extract_all_groups_horizontal';
-- Patterns without a required substring: case-insensitive, a top-level alternation, matching the empty string.
SELECT 'match case-insensitive', count(), sum(length(s)) FROM t_string_filter_regexp PREWHERE match(s, '(?i)NEEDLE') SETTINGS apply_string_filters_during_scan = 0;
SELECT 'match case-insensitive', count(), sum(length(s)) FROM t_string_filter_regexp PREWHERE match(s, '(?i)NEEDLE') SETTINGS apply_string_filters_during_scan = 1, log_comment = '06412_regexp_not_applied_match_case_insensitive';
SELECT 'match alternation', count(), sum(length(s)) FROM t_string_filter_regexp PREWHERE match(s, 'needle|xxx') SETTINGS apply_string_filters_during_scan = 0;
SELECT 'match alternation', count(), sum(length(s)) FROM t_string_filter_regexp PREWHERE match(s, 'needle|xxx') SETTINGS apply_string_filters_during_scan = 1, log_comment = '06412_regexp_not_applied_match_alternation';
SELECT 'match empty string', count(), sum(length(s)) FROM t_string_filter_regexp PREWHERE match(s, 'x*') SETTINGS apply_string_filters_during_scan = 0;
SELECT 'match empty string', count(), sum(length(s)) FROM t_string_filter_regexp PREWHERE match(s, 'x*') SETTINGS apply_string_filters_during_scan = 1, log_comment = '06412_regexp_not_applied_match_empty_string';
-- The comparison is true for the zero length.
SELECT 'length extract at zero', count(), sum(length(s)) FROM t_string_filter_regexp PREWHERE length(extract(s, 'needle([0-9]+)')) >= 0 SETTINGS apply_string_filters_during_scan = 0;
SELECT 'length extract at zero', count(), sum(length(s)) FROM t_string_filter_regexp PREWHERE length(extract(s, 'needle([0-9]+)')) >= 0 SETTINGS apply_string_filters_during_scan = 1, log_comment = '06412_regexp_not_applied_length_extract_at_zero';

SELECT 'guards';
-- Every value contains 'xxx', so `throwIf` must not fire: it would on the empty string substituted for a value without 'needle'.
SELECT 'throwIf on a shared reader', count(), sum(length(s)) FROM t_string_filter_regexp
PREWHERE throwIf(empty(extractAll(s, 'xxx+'))) = 0 AND notEmpty(extractAll(s, 'xxx+')) AND s LIKE '%needle%'
SETTINGS apply_string_filters_during_scan = 1, log_comment = '06412_regexp_guard_throw_if_on_shared_reader';
-- Another reader of the column must observe the original value.
SELECT 'another reader', count(), sum(length(s)) FROM t_string_filter_regexp PREWHERE notEmpty(extract(s, 'needle([0-9]+)')) AND length(s) > 260 SETTINGS apply_string_filters_during_scan = 0;
SELECT 'another reader', count(), sum(length(s)) FROM t_string_filter_regexp PREWHERE notEmpty(extract(s, 'needle([0-9]+)')) AND length(s) > 260 SETTINGS apply_string_filters_during_scan = 1, log_comment = '06412_regexp_guard_another_reader';

SELECT 'moved from WHERE';
SELECT 'WHERE match', count() FROM t_string_filter_regexp WHERE match(s, 'needle([0-9]+)')
SETTINGS apply_string_filters_during_scan = 1, optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1, log_comment = '06412_regexp_where_match';
SELECT 'WHERE notEmpty extractAll', count() FROM t_string_filter_regexp WHERE notEmpty(extractAll(s, 'needle([0-9]+)'))
SETTINGS apply_string_filters_during_scan = 1, optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1, log_comment = '06412_regexp_where_not_empty_extract_all';

-- An anchored literal (`^needle`, `needle$`, `^needle$`) is compared at its offset: every value contains 'needle',
-- so the filter replaces values only if it checks the anchor rather than searching for the substring.
CREATE TABLE t_string_filter_regexp_anchored (id UInt64, s String)
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, ratio_of_defaults_for_sparse_serialization = 1.0;

INSERT INTO t_string_filter_regexp_anchored
SELECT number, multiIf(
    number % 100 = 0, 'needle',
    number % 100 = 1, concat('needle', repeat('x', 256)),
    number % 100 = 2, concat(repeat('x', 256), 'needle'),
    concat(repeat('x', 128), 'needle', repeat('x', 128)))
FROM numbers(100000);

SELECT 'anchored';
SELECT 'match prefix', count(), sum(length(s)) FROM t_string_filter_regexp_anchored PREWHERE match(s, '^needle') SETTINGS apply_string_filters_during_scan = 0;
SELECT 'match prefix', count(), sum(length(s)) FROM t_string_filter_regexp_anchored PREWHERE match(s, '^needle') SETTINGS apply_string_filters_during_scan = 1, log_comment = '06412_regexp_anchored_match_prefix';
SELECT 'match suffix', count(), sum(length(s)) FROM t_string_filter_regexp_anchored PREWHERE match(s, 'needle$') SETTINGS apply_string_filters_during_scan = 0;
SELECT 'match suffix', count(), sum(length(s)) FROM t_string_filter_regexp_anchored PREWHERE match(s, 'needle$') SETTINGS apply_string_filters_during_scan = 1, log_comment = '06412_regexp_anchored_match_suffix';
SELECT 'match exact', count(), sum(length(s)) FROM t_string_filter_regexp_anchored PREWHERE match(s, '^needle$') SETTINGS apply_string_filters_during_scan = 0;
SELECT 'match exact', count(), sum(length(s)) FROM t_string_filter_regexp_anchored PREWHERE match(s, '^needle$') SETTINGS apply_string_filters_during_scan = 1, log_comment = '06412_regexp_anchored_match_exact';
SELECT 'extract prefix equals', count(), sum(length(s)) FROM t_string_filter_regexp_anchored PREWHERE extract(s, '^needle') = 'needle' SETTINGS apply_string_filters_during_scan = 0;
SELECT 'extract prefix equals', count(), sum(length(s)) FROM t_string_filter_regexp_anchored PREWHERE extract(s, '^needle') = 'needle' SETTINGS apply_string_filters_during_scan = 1, log_comment = '06412_regexp_anchored_extract_prefix_equals';
SELECT 'notEmpty extractAll suffix', count(), sum(length(s)) FROM t_string_filter_regexp_anchored PREWHERE notEmpty(extractAll(s, 'needle$')) SETTINGS apply_string_filters_during_scan = 0;
SELECT 'notEmpty extractAll suffix', count(), sum(length(s)) FROM t_string_filter_regexp_anchored PREWHERE notEmpty(extractAll(s, 'needle$')) SETTINGS apply_string_filters_during_scan = 1, log_comment = '06412_regexp_anchored_not_empty_extract_all_suffix';

SYSTEM FLUSH LOGS query_log;
SELECT log_comment,
    sum(ProfileEvents['StringValueFilterValuesChecked']) > 0,
    sum(ProfileEvents['StringValueFilterValuesReplaced']) > 0,
    sum(ProfileEvents['StringValueFilterBytesSkipped']) > 0
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND startsWith(log_comment, '06412_regexp_')
GROUP BY log_comment ORDER BY log_comment;

DROP TABLE t_string_filter_regexp;
DROP TABLE t_string_filter_regexp_anchored;
