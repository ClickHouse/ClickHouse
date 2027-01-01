-- A dictionary can return another value for the same key during the query, so the optimizations
-- that evaluate a condition on some rows of a group or of a key, but not on all of them, must not apply.
-- Each lookup of `d_06340` can change which key matches. Every check returns 1 if the result is consistent.
SET max_threads = 1, optimize_inverse_dictionary_lookup = 0;
SET optimize_move_to_prewhere = 1, optimize_move_to_prewhere_if_final = 1, query_plan_optimize_prewhere = 1;
SET query_plan_filter_push_down = 1;

CREATE VIEW src AS
    SELECT number AS k, toUInt8((number + intDiv((SELECT sum(query_count) FROM system.dictionaries WHERE name = 'd_06340'), 2)) % 2) AS f
    FROM numbers(2);
CREATE DICTIONARY d_06340 (k UInt64, f UInt8) PRIMARY KEY k SOURCE(CLICKHOUSE(TABLE 'src')) LAYOUT(DIRECT());

CREATE TABLE t (k UInt64, v UInt64) ENGINE = ReplacingMergeTree(v) ORDER BY k;
SYSTEM STOP MERGES t;
INSERT INTO t VALUES (0, 1), (1, 1);
INSERT INTO t VALUES (0, 2), (1, 2);
CREATE TABLE r (k UInt64, w UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO r VALUES (0, 10), (1, 11);

SELECT 'FINAL', countIf(v = 1) = 0 FROM t FINAL WHERE dictGet('d_06340', 'f', k) = 1;
SELECT 'HAVING', countIf(c != 2) = 0 FROM (SELECT count() AS c FROM t GROUP BY k HAVING dictGet('d_06340', 'f', k) = 1);
SELECT 'HAVING moved to WHERE', countIf(c != 2) = 0 FROM (SELECT count() AS c FROM t GROUP BY k HAVING dictGet('d_06340', 'f', k) = 1)
SETTINGS analyzer_compatibility_allow_non_aggregate_in_having = 1, query_plan_filter_push_down = 0;
SELECT 'LIMIT BY', countIf(v != 1) = 0 FROM (SELECT k, v FROM (SELECT k, v FROM t ORDER BY k, v LIMIT 1 BY k) WHERE dictGet('d_06340', 'f', k) = 1);
SELECT 'LEFT JOIN', countIf(b.w = 0) = 0 FROM t AS a LEFT JOIN r AS b ON a.k = b.k WHERE dictGet('d_06340', 'f', a.k) = 1;

-- `d` is a function of the key `k`, so it is calculated once for a group, and a change of the dictionary does not split the group.
SELECT 'GROUP BY', countIf(c != 2) = 0 FROM (SELECT k, dictGet('d_06340', 'f', k) AS d, count() AS c FROM t GROUP BY k, d HAVING d = 1)
SETTINGS optimize_group_by_function_keys = 1, group_by_use_nulls = 0;

DROP TABLE r;
DROP TABLE t;
DROP DICTIONARY d_06340;
DROP VIEW src;
