-- Decimal-backed follow-up of https://github.com/ClickHouse/ClickHouse/issues/110551
-- (fix d162a786944, test 04545_group_by_use_nulls_grouping_sets_const_fold_equals.sql).
--
-- group_by_use_nulls = 1 promotes a GROUPING SETS key to Nullable in the query tree
-- (FunctionNode::wrap_with_nullable), while the function base of the same node keeps returning the
-- un-wrapped type, so constant folding in ActionsDAG produces a plain Const(Decimal(9, 2)). The
-- folded constant is re-checked against the base result type before it is used, with the scale of
-- the column compared against the declared scale and not only the physical TypeIndex
-- (columnMatchesType(..., strict_decimal_scale = true), contract comment in
-- src/Columns/validateColumnType.h), and then cast to the declared Nullable type. A dispatch that
-- read the scale of the wrong decimal width would print the value with a misplaced point, so the
-- fractional part is part of the assertion.
--
-- Documented behaviour of group_by_use_nulls (docs/en/operations/settings/settings.md): the keys of
-- the GROUPING SETS modifier become Nullable and hold NULL in the rows that do not belong to their
-- group, hence `\N` for the `number` key in the row of the second grouping set. A constant key keeps
-- its constant value, as the `1 = 1` key of the test named above already asserts.

SELECT 'Decimal32' AS p, number AS a, -toDecimal32(length(database) * 0 + 1.5, 2) AS b,
       toTypeName(b) AS t, indexHint(-toDecimal32(length(database) * 0 + 1.5, 2) != 0) AS c
FROM numbers(2)
GROUP BY GROUPING SETS ((a), (b))
ORDER BY a NULLS LAST
SETTINGS group_by_use_nulls = 1;

SELECT 'Decimal64' AS p, number AS a, -toDecimal64(length(database) * 0 + 1.5, 2) AS b,
       toTypeName(b) AS t, indexHint(-toDecimal64(length(database) * 0 + 1.5, 2) != 0) AS c
FROM numbers(2)
GROUP BY GROUPING SETS ((a), (b))
ORDER BY a NULLS LAST
SETTINGS group_by_use_nulls = 1;

SELECT 'Decimal128' AS p, number AS a, -toDecimal128(length(database) * 0 + 1.5, 2) AS b,
       toTypeName(b) AS t, indexHint(-toDecimal128(length(database) * 0 + 1.5, 2) != 0) AS c
FROM numbers(2)
GROUP BY GROUPING SETS ((a), (b))
ORDER BY a NULLS LAST
SETTINGS group_by_use_nulls = 1;

SELECT 'Decimal256' AS p, number AS a, -toDecimal256(length(database) * 0 + 1.5, 2) AS b,
       toTypeName(b) AS t, indexHint(-toDecimal256(length(database) * 0 + 1.5, 2) != 0) AS c
FROM numbers(2)
GROUP BY GROUPING SETS ((a), (b))
ORDER BY a NULLS LAST
SETTINGS group_by_use_nulls = 1;

SELECT 'Decimal512' AS p, number AS a, -toDecimal512(length(database) * 0 + 1.5, 2) AS b,
       toTypeName(b) AS t, indexHint(-toDecimal512(length(database) * 0 + 1.5, 2) != 0) AS c
FROM numbers(2)
GROUP BY GROUPING SETS ((a), (b))
ORDER BY a NULLS LAST
SETTINGS group_by_use_nulls = 1;
