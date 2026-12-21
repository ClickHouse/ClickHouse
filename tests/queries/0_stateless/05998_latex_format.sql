-- Column alignment, nested types and `NULL`.
SELECT * FROM
(
    SELECT 1 AS id, 'name1' AS name, [1, 2, 3] AS arr, CAST(NULL AS Nullable(String)) AS nullable, toLowCardinality('lc') AS low_cardinality, toDecimal32(1.11, 6) AS decimal, toDate('2026-12-02') AS d
    UNION ALL
    SELECT 30000, 'One more long string', [], 'x', 'lc2', toDecimal32(222.222222, 6), toDate('1970-01-01')
)
ORDER BY id
FORMAT LaTeX;

-- Escaping of the special characters in the values and in the column names.
SELECT '50% of R&D_budget' AS `profit_&_loss %`, '$#{}\\~^<>|' AS special, 'a--b---c -x' AS hyphens FORMAT LaTeX;
SELECT 'line1\nline2\ttab\r\0\x01\x7F' AS control, 'Привет, 世界' AS unicode FORMAT LaTeX;

-- The quotes and the backticks must not be typeset as curly quotes or form ligatures.
SELECT ['', 'a'] AS arr, '``code\'\' and "json"' AS quotes, '!`?`' AS marks FORMAT LaTeX;

-- The values nested in other data types are escaped too.
SELECT ['a&b', 'c_d'] AS arr, ('x%y', 1) AS tup, map('k_1', 'v#1') AS m, CAST('e&f' AS Enum('e&f' = 1)) AS e, toFixedString('g_h', 3) AS fs FORMAT LaTeX;

-- `[` or `*` at the start of a row must not be taken as an argument of the preceding `\\`.
SELECT arrayJoin([[1, 2], [3]]) AS arr, 1 AS x FORMAT LaTeX;
SELECT arrayJoin(['*', '  [x]', 'y']) AS s, '[z]' AS t FORMAT LaTeX;

-- An empty result still produces a complete table.
SELECT number, toString(number) AS s FROM numbers(0) FORMAT LaTeX;

-- The totals and the extremes are not written.
SELECT number % 2 AS k, sum(number) AS s FROM numbers(10) GROUP BY k WITH TOTALS ORDER BY k FORMAT LaTeX SETTINGS extremes = 1;

-- The format is selected by the `.tex` file extension. Parallel formatting writes the prefix and the suffix once.
INSERT INTO FUNCTION file(currentDatabase() || '_05998.tex') SELECT number AS n, 'a_b' AS s FROM numbers(200000) SETTINGS engine_file_truncate_on_insert = 1, output_format_parallel_formatting = 1, max_block_size = 1000;
SELECT count(), countIf(line = '\\begin{tabular}{rl}'), countIf(line = '\\end{tabular}'), countIf(line = '\\hline'), countIf(line LIKE '% & a\\\\_b \\\\\\\\') FROM file(currentDatabase() || '_05998.tex', LineAsString);
