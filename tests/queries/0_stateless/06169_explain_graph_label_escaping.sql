-- `EXPLAIN PIPELINE graph = 1` and `EXPLAIN AST graph = 1` escape `"` and `\` inside DOT labels.

DROP TABLE IF EXISTS t_dot_label;
CREATE TABLE t_dot_label (k String) ENGINE = Memory;
INSERT INTO t_dot_label VALUES ('x" URL="javascript:alert(1)" y="\\');

-- Once the escape pairs are removed, every `"` delimits a string, so the odd-numbered pieces are outside of one.
SELECT
    position(dot, 'URL=\\"javascript') > 0 AS escaped_inside_label,
    arrayExists((part, i) -> i % 2 = 1 AND position(part, 'URL') > 0, parts, arrayEnumerate(parts)) AS outside_label
FROM
(
    SELECT arrayStringConcat(groupArray(explain), '\n') AS dot, splitByChar('"', replaceRegexpAll(dot, '\\\\.', '')) AS parts
    FROM (EXPLAIN PIPELINE graph = 1, compact = 1, header = 1
          SELECT number FROM numbers(2) ORDER BY concat(toString(number), 'x" URL="javascript:alert(1)" y="\\'))
);

-- The same with a stored value: the scalar subquery is folded into a constant named after it.
SELECT
    position(dot, 'URL=\\"javascript') > 0 AS escaped_inside_label,
    arrayExists((part, i) -> i % 2 = 1 AND position(part, 'URL') > 0, parts, arrayEnumerate(parts)) AS outside_label
FROM
(
    SELECT arrayStringConcat(groupArray(explain), '\n') AS dot, splitByChar('"', replaceRegexpAll(dot, '\\\\.', '')) AS parts
    FROM (EXPLAIN PIPELINE graph = 1, compact = 1, header = 1
          SELECT k FROM t_dot_label ORDER BY k = (SELECT any(k) FROM t_dot_label))
);

SELECT explain FROM (EXPLAIN AST graph = 1 SELECT 'x" URL="javascript:alert(1)" y="\\' AS "a\"b") FORMAT TSVRaw;

DROP TABLE t_dot_label;
