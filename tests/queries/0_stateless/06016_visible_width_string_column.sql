-- `visibleWidth` of a `String` column must equal the width of its text form, which `Nullable(String)` measures by serializing.

SELECT
    n,
    visibleWidth(s) AS w,
    w = visibleWidth(toNullable(s)),
    w = visibleWidth(toLowCardinality(s))
FROM
(
    SELECT
        number AS n,
        ['', 'abc', 'Съешь же ещё', '你好世界', 'a\tb', 'a\x7Fb', '\x1B[31mred\x1B[0m', 'e\xCC\x81', '\xFF\xFE', '\xE4\xBD', '😀', 'a\0b', repeat('x', 100)][number + 1] AS s
    FROM numbers(13)
)
ORDER BY n
SETTINGS function_visible_width_behavior = 1;

SELECT
    n,
    visibleWidth(s) AS w,
    w = visibleWidth(toNullable(s)),
    w = visibleWidth(toLowCardinality(s))
FROM
(
    SELECT
        number AS n,
        ['', 'abc', 'Съешь же ещё', '你好世界', 'a\tb', 'a\x7Fb', '\x1B[31mred\x1B[0m', 'e\xCC\x81', '\xFF\xFE', '\xE4\xBD', '😀', 'a\0b', repeat('x', 100)][number + 1] AS s
    FROM numbers(13)
)
ORDER BY n
SETTINGS function_visible_width_behavior = 0;

SELECT countIf(visibleWidth(s) != visibleWidth(toNullable(s))) FROM (SELECT randomString(number % 100) AS s FROM numbers(100000)) SETTINGS function_visible_width_behavior = 1;
SELECT countIf(visibleWidth(s) != visibleWidth(toNullable(s))) FROM (SELECT randomString(number % 100) AS s FROM numbers(100000)) SETTINGS function_visible_width_behavior = 0;
SELECT countIf(visibleWidth(s) != visibleWidth(toNullable(s))) FROM (SELECT randomStringUTF8(number % 50) AS s FROM numbers(100000)) SETTINGS function_visible_width_behavior = 1;
