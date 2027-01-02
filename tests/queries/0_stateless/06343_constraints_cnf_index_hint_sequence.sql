-- With 'optimize_append_index' the CNF conversion uses table constraints "in order to append
-- index condition" (setting description in src/Core/Settings.cpp, rendered as the docs page
-- reference/settings/session-settings for optimize_append_index). The hint is only sound when
-- the comparison in WHERE and the relation the constraints prove between a primary key
-- expression and the compared column form one sequence of comparisons: for 'A <op1> C' and
-- 'I <op2> A' the pass appends 'indexHint(I <op> C)' (comment above createIndexHintGroup in
-- src/Analyzer/Passes/ConvertQueryToCNFPass.cpp). Opposite inequality directions (a > C with
-- i < a, or i <= b) and an unordered relation (i != c) are not a sequence, so nothing is
-- appended; a sequence (a < C with i < a) is, and the hint never changes the result.

DROP TABLE IF EXISTS cnf_sequence;

CREATE TABLE cnf_sequence
(
    i Int64,
    a Int64,
    b Int64,
    c Int64,
    CONSTRAINT i_less_a ASSUME i < a,
    CONSTRAINT i_less_or_equals_b ASSUME i <= b,
    CONSTRAINT i_not_equals_c ASSUME i != c
)
ENGINE = MergeTree ORDER BY i;

INSERT INTO cnf_sequence VALUES (1, 10, 10, 10), (2, 20, 20, 20), (3, 30, 30, 30);

SET convert_query_to_cnf = 1,
    optimize_using_constraints = 1,
    optimize_append_index = 1,
    optimize_substitute_columns = 0,
    optimize_extract_common_expressions = 0;

-- 1 when an 'indexHint' was appended to WHERE, 0 when it was not.

-- a > 15 is 'greater', the constraints give i < a: opposite directions, no sequence.
SELECT countIf(explain LIKE '%indexHint%') > 0
FROM (EXPLAIN QUERY TREE run_passes = 1 SELECT i FROM cnf_sequence WHERE a > 15);

-- b > 15 is 'greater', the constraints give i <= b: opposite directions, no sequence.
SELECT countIf(explain LIKE '%indexHint%') > 0
FROM (EXPLAIN QUERY TREE run_passes = 1 SELECT i FROM cnf_sequence WHERE b > 15);

-- c > 15 is 'greater', the constraints only give i != c, which orders nothing.
SELECT countIf(explain LIKE '%indexHint%') > 0
FROM (EXPLAIN QUERY TREE run_passes = 1 SELECT i FROM cnf_sequence WHERE c > 15);

-- a < 25 is 'less' and i < a, so i < 25 follows and the hint is appended.
SELECT countIf(explain LIKE '%indexHint%') > 0
FROM (EXPLAIN QUERY TREE run_passes = 1 SELECT i FROM cnf_sequence WHERE a < 25);

-- The appended hint is a no-op for the result.
SELECT count() FROM cnf_sequence WHERE a > 15;
SELECT count() FROM cnf_sequence WHERE b > 15;
SELECT count() FROM cnf_sequence WHERE c > 15;
SELECT i FROM cnf_sequence WHERE a < 25 ORDER BY i;

DROP TABLE cnf_sequence;
