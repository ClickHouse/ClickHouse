-- A `Map` that comes from a `Field` is inserted entry by entry.

SET allow_suspicious_variant_types = 1;

SELECT 'aggregate states';
SELECT k, argMax(m, n), min(m), max(m)
FROM (SELECT number AS n, n % 3 AS k, CAST(arrayMap(i -> (toString(i), n + i), range(k)), 'Map(String, UInt64)') AS m FROM numbers(9))
GROUP BY k ORDER BY k;

SELECT 'a map whose second entry does not fit into the first variant';
-- Without a template, every row is inserted as a `Field`.
SELECT v, variantType(v)
FROM format(Values, 'v Variant(Map(String, Array(UInt64)), Map(String, Array(String)))', $$
    (map('a', []::Array(UInt64), 'b', [2::UInt64])), (map('c', ['x'], 'd', [])), (NULL), (map('e', [3::UInt64])), (map('f', ['y']))
$$)
SETTINGS input_format_values_deduce_templates_of_expressions = 0;
